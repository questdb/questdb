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

import io.questdb.cairo.CairoEngine;
import io.questdb.cairo.CairoException;
import io.questdb.cairo.SecurityContext;
import io.questdb.cairo.TableToken;
import io.questdb.cairo.TableWriter;
import io.questdb.cairo.TableWriterAPI;
import io.questdb.cairo.security.AllowAllSecurityContext;
import io.questdb.cairo.sql.OperationFuture;
import io.questdb.griffin.SqlExecutionContextImpl;
import io.questdb.griffin.engine.ops.AlterOperation;
import io.questdb.griffin.engine.ops.AlterOperationBuilder;
import io.questdb.griffin.engine.ops.OperationDispatcher;
import io.questdb.mp.SCSequence;
import io.questdb.std.datetime.microtime.MicrosFormatUtils;
import io.questdb.test.AbstractCairoTest;
import io.questdb.test.tools.TestUtils;
import org.junit.After;
import org.junit.Assert;
import org.junit.Before;
import org.junit.BeforeClass;
import org.junit.Test;

import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.locks.Lock;
import java.util.concurrent.locks.ReentrantReadWriteLock;

public class OperationDispatcherForceReauthorizeTest extends AbstractCairoTest {
    private static final ReentrantReadWriteLock ROLE_SWITCH_LOCK = new ReentrantReadWriteLock();
    private static final AtomicBoolean SIMULATED_REPLICA = new AtomicBoolean(false);

    @BeforeClass
    public static void setUpStatic() throws Exception {
        engineFactory = configuration -> new CairoEngine(configuration) {
            @Override
            public Lock getRoleSwitchReadLock() {
                return ROLE_SWITCH_LOCK.readLock();
            }

            @Override
            public boolean isForceAlterAllowed() {
                return true;
            }

            @Override
            public boolean isReadOnlyMode() {
                return SIMULATED_REPLICA.get() || super.isReadOnlyMode();
            }
        };
        AbstractCairoTest.setUpStatic();
    }

    @Before
    @Override
    public void setUp() {
        SIMULATED_REPLICA.set(false);
        CairoEngine.setRoleSwitchMintObserver(null);
        OperationDispatcher.setAsyncEnqueueObserver(null);
        super.setUp();
    }

    @After
    @Override
    public void tearDown() throws Exception {
        CairoEngine.setRoleSwitchMintObserver(null);
        OperationDispatcher.setAsyncEnqueueObserver(null);
        SIMULATED_REPLICA.set(false);
        super.tearDown();
    }

    @Test
    public void testForceWalBypassAsyncEnqueueReauthorizesInsideRoleSwitchLock() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t (ts TIMESTAMP, v INT) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("INSERT INTO t VALUES ('2024-01-01T00:00:00.000000Z', 1), ('2024-01-02T00:00:00.000000Z', 2)");
            drainWalQueue();

            final TableToken token = engine.verifyTableName("t");
            final AtomicInteger authorizeCalls = new AtomicInteger();
            final AtomicBoolean sawReadLockOnSecondAuth = new AtomicBoolean();
            final SecurityContext dynamicCtx = new AllowAllSecurityContext() {
                @Override
                public void authorizeAlterTableDropPartition(TableToken tableToken) {
                    if (authorizeCalls.incrementAndGet() == 2) {
                        sawReadLockOnSecondAuth.set(ROLE_SWITCH_LOCK.getReadHoldCount() > 0);
                    }
                    if (SIMULATED_REPLICA.get()) {
                        throw CairoException.readOnlyAccess();
                    }
                }
            };

            final AlterOperationBuilder builder = new AlterOperationBuilder()
                    .ofForceDropPartition(0, token, token.getTableId());
            builder.addPartitionToList(MicrosFormatUtils.parseTimestamp("2024-01-01T00:00:00.000000Z"), 0);
            final AlterOperation alterOp = builder.build();

            final OperationDispatcher<AlterOperation> dispatcher = new OperationDispatcher<>(engine, "test") {
                @Override
                protected long apply(AlterOperation operation, TableWriterAPI writerFronted) {
                    return writerFronted.apply(operation, true);
                }
            };

            try (SqlExecutionContextImpl ctx = new SqlExecutionContextImpl(engine, 1).with(dynamicCtx)) {
                final SCSequence eventSubSeq = new SCSequence();

                // Hold TableWriter so execute() enters the EntryUnavailableException async-enqueue fallback.
                try (TableWriter ignored = getWriter(token)) {
                    OperationDispatcher.setAsyncEnqueueObserver(() -> SIMULATED_REPLICA.set(true));
                    try (OperationFuture ignoredFuture = dispatcher.execute(alterOp, ctx, eventSubSeq, true)) {
                        Assert.fail("expected replica read-only rejection on re-authorization");
                    } catch (CairoException e) {
                        TestUtils.assertContains(e.getFlyweightMessage(), "read-only");
                    } finally {
                        OperationDispatcher.setAsyncEnqueueObserver(null);
                        SIMULATED_REPLICA.set(false);
                    }
                }
            }

            Assert.assertEquals(2, authorizeCalls.get());
            Assert.assertTrue("second authorize must run while holding roleSwitchReadLock", sawReadLockOnSecondAuth.get());
            assertQuery("SELECT * FROM t")
                    .noLeakCheck()
                    .timestamp("ts")
                    .expectSize()
                    .returns("ts\tv\n2024-01-01T00:00:00.000000Z\t1\n2024-01-02T00:00:00.000000Z\t2\n");
        });
    }

    @Test
    public void testForceWalBypassReauthorizesInsideRoleSwitchLockWhenRoleFlips() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t (ts TIMESTAMP, v INT) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("INSERT INTO t VALUES ('2024-01-01T00:00:00.000000Z', 1), ('2024-01-02T00:00:00.000000Z', 2)");
            drainWalQueue();

            final TableToken token = engine.verifyTableName("t");
            final AtomicInteger authorizeCalls = new AtomicInteger();
            final AtomicBoolean sawReadLockOnSecondAuth = new AtomicBoolean();
            final SecurityContext dynamicCtx = new AllowAllSecurityContext() {
                @Override
                public void authorizeAlterTableDropPartition(TableToken tableToken) {
                    if (authorizeCalls.incrementAndGet() == 2) {
                        sawReadLockOnSecondAuth.set(ROLE_SWITCH_LOCK.getReadHoldCount() > 0);
                    }
                    if (SIMULATED_REPLICA.get()) {
                        throw CairoException.readOnlyAccess();
                    }
                }
            };

            final AlterOperationBuilder builder = new AlterOperationBuilder()
                    .ofForceDropPartition(0, token, token.getTableId());
            builder.addPartitionToList(MicrosFormatUtils.parseTimestamp("2024-01-01T00:00:00.000000Z"), 0);
            final AlterOperation alterOp = builder.build();

            final OperationDispatcher<AlterOperation> dispatcher = new OperationDispatcher<>(engine, "test") {
                @Override
                protected long apply(AlterOperation operation, TableWriterAPI writerFronted) {
                    return writerFronted.apply(operation, true);
                }
            };

            try (SqlExecutionContextImpl ctx = new SqlExecutionContextImpl(engine, 1).with(dynamicCtx)) {
                // Flip to replica right after getTableWriter() and before applyFenced() acquires roleSwitchReadLock.
                CairoEngine.setRoleSwitchMintObserver(() -> SIMULATED_REPLICA.set(true));
                try (OperationFuture ignored = dispatcher.execute(alterOp, ctx, null, true)) {
                    Assert.fail("expected replica read-only rejection on re-authorization");
                } catch (CairoException e) {
                    TestUtils.assertContains(e.getFlyweightMessage(), "read-only");
                } finally {
                    CairoEngine.setRoleSwitchMintObserver(null);
                    SIMULATED_REPLICA.set(false);
                }
            }

            Assert.assertEquals("initial authorize + in-fence reauthorize", 2, authorizeCalls.get());
            Assert.assertTrue("re-authorization must run inside roleSwitchReadLock", sawReadLockOnSecondAuth.get());
            // Partition must NOT have been dropped.
            assertQuery("SELECT * FROM t")
                    .noLeakCheck()
                    .timestamp("ts")
                    .expectSize()
                    .returns("ts\tv\n2024-01-01T00:00:00.000000Z\t1\n2024-01-02T00:00:00.000000Z\t2\n");
        });
    }

    @Test
    public void testWithContextAndReauthorizeResetAuthorizationLatch() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t (ts TIMESTAMP, v INT) TIMESTAMP(ts) PARTITION BY DAY WAL");
            final TableToken token = engine.verifyTableName("t");

            final AtomicInteger authorizeCalls = new AtomicInteger();
            final SecurityContext countingCtx = new AllowAllSecurityContext() {
                @Override
                public void authorizeAlterTableDropPartition(TableToken tableToken) {
                    authorizeCalls.incrementAndGet();
                }
            };

            final AlterOperationBuilder builder = new AlterOperationBuilder()
                    .ofForceDropPartition(0, token, token.getTableId());
            builder.addPartitionToList(MicrosFormatUtils.parseTimestamp("2024-01-01T00:00:00.000000Z"), 0);
            try (
                    AlterOperation op = builder.build();
                    SqlExecutionContextImpl ctx = new SqlExecutionContextImpl(engine, 1).with(countingCtx)
            ) {
                op.withContext(ctx);
                op.authorize();
                op.authorize();
                Assert.assertEquals("authorize() latches within one context binding", 1, authorizeCalls.get());

                op.withContext(ctx);
                op.authorize();
                Assert.assertEquals("withContext() resets isAuthorized", 2, authorizeCalls.get());

                op.reauthorize();
                Assert.assertEquals("reauthorize() bypasses latch and re-runs authorize0()", 3, authorizeCalls.get());

                op.authorize();
                Assert.assertEquals("reauthorize() re-latches on success", 3, authorizeCalls.get());
            }
        });
    }
}
