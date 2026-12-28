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

package io.questdb.test.cutlass.line.tcp;

import io.questdb.PropertyKey;
import io.questdb.cairo.CairoEngine;
import io.questdb.cairo.TableModeState;
import io.questdb.cairo.TableReader;
import io.questdb.cairo.TableToken;
import io.questdb.cairo.TableWriterAPI;
import io.questdb.cairo.security.AllowAllSecurityContext;
import io.questdb.cutlass.line.tcp.DefaultLineTcpReceiverConfiguration;
import io.questdb.cutlass.line.tcp.LineTcpConnectionContext.IOContextResult;
import io.questdb.network.NetworkFacade;
import io.questdb.std.str.Path;
import io.questdb.test.AbstractCairoTest;
import io.questdb.test.tools.LogCapture;
import io.questdb.test.tools.TestUtils;
import org.junit.Assert;
import org.junit.BeforeClass;
import org.junit.Test;

import java.util.concurrent.atomic.AtomicReference;

/**
 * A connection whose rows meet a pending SET TYPE DELTA is disconnected, because ILP/TCP has no other way to report
 * the loss. For an ordinary table, a client that closes its own connection keeps the lines it sent; for a switching
 * table, the refused close-time commit drops those buffered rows and logs them at ERROR.
 */
public class LineTcpDeltaSwitchTest extends BaseLineTcpContextTest {
    private boolean isWriterStartDeferred;

    @BeforeClass
    public static void setUpStatic() throws Exception {
        engineFactory = conf -> new CairoEngine(conf) {
            @Override
            public boolean isDeltaTableSupported() {
                return true;
            }
        };
        AbstractCairoTest.setUpStatic();
    }

    @Test
    public void testClientCloseDuringSwitchDropsRowsAndLogsError() throws Exception {
        disconnectOnError = false;
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t (x LONG, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
            setupContext(null);
            final TableToken token = engine.verifyTableName("t");
            final LogCapture capture = new LogCapture();
            capture.start();
            try {
                try {
                    recvBuffer = """
                            t x=1i 1577836800000000000
                            t x=2i 1577836801000000000
                            """;
                    Assert.assertNotEquals(IOContextResult.NEEDS_DISCONNECT, context.handleIO(noNetworkIOJob));
                    engine.getDeltaTableCoordinator().beginSwitch(token);
                } finally {
                    // Client closes before the commit interval fires: close-time commit is refused and logged at ERROR.
                    closeContext();
                }
                capture.waitFor("E i.q.c.l.t.TableUpdateDetails dropping uncommitted ILP/TCP rows [table=" + token.getDirName() + ", uncommittedRows=2, reason=Delta table switch]", 10_000);
            } finally {
                capture.stop();
            }
            Assert.assertEquals("only the SWITCH is in the log", 1, engine.getTableSequencerAPI().lastTxn(token));
        });
    }

    @Test
    public void testClientCloseKeepsLinesOfABusyTable() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t (x LONG, timestamp TIMESTAMP) TIMESTAMP(timestamp) PARTITION BY DAY BYPASS WAL");
            useRecvBufferOf(4096);
            setupContext(null);
            try {
                final IOContextResult afterClose;
                try (TableWriterAPI ignored = engine.getTableWriterAPI(engine.verifyTableName("t"), "somebody else")) {
                    recvBuffer = lines(20);
                    context.handleIO(noNetworkIOJob);
                    recvBuffer = null; // the client has closed its connection
                    afterClose = context.handleIO(noNetworkIOJob);
                }
                finish(afterClose);
                assertRowCount(20);
            } finally {
                closeContext();
            }
        });
    }

    @Test
    public void testClientCloseKeepsLinesWhenTheQueueIsFull() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t (x LONG, timestamp TIMESTAMP) TIMESTAMP(timestamp) PARTITION BY DAY BYPASS WAL");
            useRecvBufferOf(131_072);
            // Nothing takes the lines off the queue until the client has closed its connection.
            isWriterStartDeferred = true;
            setupContext(null);
            try {
                recvBuffer = lines(1_000);
                Assert.assertEquals(IOContextResult.QUEUE_FULL, context.handleIO(noNetworkIOJob));
                recvBuffer = null; // the client has closed its connection
                final IOContextResult afterClose = context.handleIO(noNetworkIOJob);
                isWriterStartDeferred = false;
                startWriters();
                finish(afterClose);
                assertRowCount(1_000);
            } finally {
                closeContext();
            }
        });
    }

    @Test
    public void testMaxUncommittedRowsCommitThatMeetsASwitchDisconnects() throws Exception {
        disconnectOnError = false;
        node1.setProperty(PropertyKey.CAIRO_MAX_UNCOMMITTED_ROWS, 2);
        final AtomicReference<Throwable> error = new AtomicReference<>();
        final AtomicReference<TableToken> switched = new AtomicReference<>();
        // The commit asks for the INSERT permission after the scheduler's check of the table mode.
        securityContextFactoryOverride = (principalContext, interfaceId) -> new AllowAllSecurityContext() {
            @Override
            public void authorizeInsert(TableToken tableToken) {
                if (switched.compareAndSet(null, tableToken)) {
                    final Thread alter = new Thread(() -> {
                        try {
                            engine.getDeltaTableCoordinator().beginSwitch(tableToken);
                        } catch (Throwable th) {
                            error.set(th);
                        } finally {
                            Path.clearThreadLocals();
                        }
                    }, "alter-set-type-delta");
                    alter.start();
                    try {
                        alter.join(30_000);
                    } catch (InterruptedException e) {
                        throw new RuntimeException(e);
                    }
                }
            }
        };
        runInContext(() -> {
            execute("CREATE TABLE t (x LONG, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("CREATE TABLE t_ok (x LONG, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
            recvBuffer = """
                    t x=1i 1577836800000000000
                    t x=2i 1577836801000000000
                    t_ok x=1i 1577836802000000000
                    """;
            handleContextIO0();
            if (error.get() != null) {
                throw new AssertionError(error.get());
            }
            Assert.assertNotNull("the commit must have met the switch", switched.get());
            Assert.assertEquals("t", switched.get().getTableName());
            Assert.assertTrue(engine.getTableModeState(switched.get()) instanceof TableModeState.SwitchPending);
            Assert.assertTrue(disconnected);
            Assert.assertEquals(0, engine.getTableSequencerAPI().lastTxn(engine.verifyTableName("t_ok")));
        });
    }

    @Test
    public void testNewColumnThatMeetsASwitchDisconnects() throws Exception {
        disconnectOnError = false;
        runInContext(() -> {
            execute("CREATE TABLE t (x LONG, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
            recvBuffer = "t x=1i 1577836800000000000\n";
            Assert.assertNotEquals(IOContextResult.NEEDS_DISCONNECT, context.handleIO(noNetworkIOJob));
            final TableToken token = engine.verifyTableName("t");
            engine.getDeltaTableCoordinator().beginSwitch(token);
            // The switch refuses the new column, and with it the buffered row.
            recvBuffer = "t x=2i,y=3i 1577836801000000000\n";
            Assert.assertEquals(IOContextResult.NEEDS_DISCONNECT, context.handleIO(noNetworkIOJob));
            Assert.assertEquals("only the SWITCH is in the log", 1, engine.getTableSequencerAPI().lastTxn(token));
        });
    }

    @Test
    public void testTimedCommitThatMeetsASwitchDisconnects() throws Exception {
        disconnectOnError = false;
        runInContext(() -> {
            execute("CREATE TABLE t (x LONG, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
            recvBuffer = "t x=1i 1577836800000000000\n";
            Assert.assertNotEquals(IOContextResult.NEEDS_DISCONNECT, context.handleIO(noNetworkIOJob));
            final TableToken token = engine.verifyTableName("t");
            engine.getDeltaTableCoordinator().beginSwitch(token);
            // The commit timer meets the switch while the client is idle.
            context.commitWalTables(Long.MAX_VALUE);
            recvBuffer = "";
            Assert.assertEquals(IOContextResult.NEEDS_DISCONNECT, context.handleIO(noNetworkIOJob));
            Assert.assertEquals("only the SWITCH is in the log", 1, engine.getTableSequencerAPI().lastTxn(token));
        });
    }

    @Override
    protected void startWriters() {
        if (!isWriterStartDeferred) {
            super.startWriters();
        }
    }

    private static String lines(int count) {
        final StringBuilder sb = new StringBuilder();
        for (int i = 0; i < count; i++) {
            sb.append("t x=").append(i).append("i ").append((1_700_000_000L + i) * 1_000_000_000L).append('\n');
        }
        return sb.toString();
    }

    private void assertRowCount(int expected) throws Exception {
        TestUtils.assertEventually(() -> {
            try (TableReader reader = engine.getReader("t")) {
                Assert.assertEquals(expected, reader.size());
            }
        });
    }

    // LineTcpNetworkIOJob calls handleIO() again after QUEUE_FULL and TABLE_BUSY, and drops the connection with its
    // receive buffer after NEEDS_DISCONNECT.
    private void finish(IOContextResult result) throws Exception {
        final AtomicReference<IOContextResult> last = new AtomicReference<>(result);
        TestUtils.assertEventually(() -> {
            if (last.get() != IOContextResult.NEEDS_DISCONNECT) {
                last.set(context.handleIO(noNetworkIOJob));
            }
            Assert.assertEquals(IOContextResult.NEEDS_DISCONNECT, last.get());
        });
    }

    private void useRecvBufferOf(int size) {
        lineTcpConfiguration = new DefaultLineTcpReceiverConfiguration(configuration) {
            private final NetworkFacade nf = provideLineTcpNetworkFacade();

            @Override
            public int getMaxMeasurementSize() {
                return Math.min(size, 32_768);
            }

            @Override
            public long getMaxRecvBufferSize() {
                return size;
            }

            @Override
            public NetworkFacade getNetworkFacade() {
                return nf;
            }

            @Override
            public int getRecvBufferSize() {
                return size;
            }

            @Override
            public int getWriterQueueCapacity() {
                return 128;
            }
        };
        noNetworkIOJob = new NoNetworkIOJob(lineTcpConfiguration);
    }
}
