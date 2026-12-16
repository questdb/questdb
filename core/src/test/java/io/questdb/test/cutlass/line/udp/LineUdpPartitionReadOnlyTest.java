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

package io.questdb.test.cutlass.line.udp;

import io.questdb.ServerMain;
import io.questdb.cairo.*;
import io.questdb.client.cutlass.line.LineUdpSender;
import io.questdb.client.network.NetworkFacadeImpl;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.mp.SOCountDownLatch;
import io.questdb.network.Net;
import io.questdb.test.QueryAssertion;
import io.questdb.test.cairo.TableModel;
import io.questdb.test.cutlass.line.AbstractLinePartitionReadOnlyTest;
import io.questdb.test.tools.LogCapture;
import io.questdb.test.tools.TestUtils;
import org.junit.Assert;
import org.junit.Before;
import org.junit.Test;

import java.time.temporal.ChronoUnit;

import static io.questdb.test.tools.TestUtils.*;

public class LineUdpPartitionReadOnlyTest extends AbstractLinePartitionReadOnlyTest {

    private static void assertServerMainWithLineUDP(
            String tableName,
            Runnable test,
            SOCountDownLatch sendComplete,
            boolean isWritableGrowthExpected,
            String finallyExpected,
            boolean... partitionIsReadOnly
    ) throws Exception {
        assertMemoryLeak(() -> {
            try (
                    ServerMain qdb = new ServerMain(getServerMainArgs());
                    SqlExecutionContext context = TestUtils.createSqlExecutionCtx(qdb.getEngine())
            ) {
                qdb.start();
                CairoEngine engine = qdb.getEngine();

                // create a table with 4 partitions and 1111 rows
                CairoConfiguration cairoConfig = qdb.getConfiguration().getCairoConfiguration();
                TableToken tableToken;
                TableModel tableModel = new TableModel(cairoConfig, tableName, PartitionBy.DAY)
                        .col("l", ColumnType.LONG)
                        .col("i", ColumnType.INT)
                        .col("s", ColumnType.SYMBOL).symbolCapacity(32)
                        .timestamp("ts");
                tableToken = engine.lockTableName(tableName, 1, false, false, false);
                Assert.assertNotNull(tableToken);
                createTable(tableModel, cairoConfig, ColumnType.VERSION, 1, tableToken);
                engine.registerTableToken(tableToken);
                CharSequence insertSql = insertFromSelectPopulateTableStmt(tableModel, 1111, firstPartitionName, 4);
                engine.execute(insertSql, context);
                engine.unlockTableName(tableToken);
                Assert.assertNotNull(tableToken);

                // set partition read-only state
                final long[] partitionSizes = new long[partitionIsReadOnly.length];
                try (TableWriter writer = engine.getWriter(tableToken, "read-only-state")) {
                    TxWriter txWriter = writer.getTxWriter();
                    int partitionCount = txWriter.getPartitionCount();
                    Assert.assertTrue(partitionCount <= partitionIsReadOnly.length);
                    for (int i = 0; i < partitionCount; i++) {
                        txWriter.setPartitionReadOnly(i, partitionIsReadOnly[i]);
                        partitionSizes[i] = writer.getPartitionSize(i);
                    }
                    txWriter.bumpTruncateVersion();
                    txWriter.commit(writer.getDenseSymbolMapWriters()); // default commit mode
                }

                // check read only state
                checkPartitionReadOnlyState(engine, tableToken, partitionIsReadOnly);

                new QueryAssertion(engine, context, () -> {
                }, "SELECT min(ts), max(ts), count() FROM " + tableName + " SAMPLE BY 1d ALIGN TO CALENDAR")
                        .noLeakCheck()
                        .returnsOnce(TABLE_START_CONTENT);

                // UDP gives no delivery receipt and the receiver commits when it gets to it: the checks
                // wait for that commit
                if (isWritableGrowthExpected) {
                    test.run();
                    sendComplete.await();
                    TestUtils.assertEventually(() -> {
                        try (TableReader reader = engine.getReader(tableToken)) {
                            Assert.assertEquals(partitionIsReadOnly.length, reader.getPartitionCount());
                            for (int i = 0; i < partitionIsReadOnly.length; i++) {
                                if (!partitionIsReadOnly[i]) {
                                    Assert.assertTrue(partitionSizes[i] < reader.getTxFile().getPartitionSize(i));
                                }
                            }
                        }
                    });

                    try (TableReader reader = engine.getReader(tableToken)) {
                        for (int i = 0; i < partitionIsReadOnly.length; i++) {
                            if (partitionIsReadOnly[i]) {
                                Assert.assertEquals(partitionSizes[i], reader.getTxFile().getPartitionSize(i));
                            }
                        }
                    }
                } else {
                    final LogCapture capture = new LogCapture();
                    capture.start();
                    try {
                        test.run();
                        sendComplete.await();
                        // a commit into read-only partitions leaves the table as it was and logs this line
                        capture.waitFor("o3 ignoring write on read-only partition [table=" + tableName + ',');
                    } finally {
                        capture.stop();
                    }
                }

                // check read only state, no changes
                checkPartitionReadOnlyState(engine, tableToken, partitionIsReadOnly);

                if (finallyExpected != null) {
                    new QueryAssertion(engine, context, () -> {
                    }, "SELECT min(ts), max(ts), count() FROM " + tableName + " SAMPLE BY 1d ALIGN TO CALENDAR")
                            .noLeakCheck()
                            .returnsOnce(finallyExpected);
                }

                engine.unlockTableName(tableToken);
            }
        });
    }

    @Before
    public void setUp() {
        super.setUp();
        TestUtils.unchecked(() -> createDummyConfiguration(
                        "cairo.max.uncommitted.rows=500",
                        "cairo.commit.lag=2000",
                        "cairo.o3.max.lag=2000",
                        "line.udp.enabled=true"
                )
        );
    }

    @Test
    public void testActivePartitionReadOnlyAndNoO3UDP() throws Exception {
        String tableName = testName.getMethodName();
        int numEvents = 5000;
        SOCountDownLatch sendComplete = new SOCountDownLatch(1);
        assertServerMainWithLineUDP(
                tableName,
                () -> {
                    long[] timestampNano = {lastPartitionTs};
                    try (LineUdpSender sender = new LineUdpSender(NetworkFacadeImpl.INSTANCE, 0, Net.parseIPv4("127.0.0.1"), ILP_PORT, 200, 1)) {
                        for (int tick = 0; tick < numEvents; tick++) {
                            int tickerId = 0;
                            timestampNano[tickerId] += lineTsStep;
                            sender.metric(tableName)
                                    .tag("s", "lobster")
                                    .field("l", 88)
                                    .field("i", 2124)
                                    .at(timestampNano[tickerId], ChronoUnit.NANOS);
                        }
                        sender.flush();
                    } finally {
                        sendComplete.countDown();
                    }
                },
                sendComplete,
                false,
                TABLE_START_CONTENT,  // <-- read only, remains intact
                false, false, false, true
        );
    }

    @Test
    public void testActivePartitionReadOnlyAndO3OverActivePartitionUDP() throws Exception {
        final String tableName = testName.getMethodName();
        int numEvents = 5000;
        SOCountDownLatch sendComplete = new SOCountDownLatch(1);
        assertServerMainWithLineUDP(
                tableName,
                () -> {
                    long[] timestampNano = {firstPartitionTs, secondPartitionTs, thirdPartitionTs, lastPartitionTs, futurePartitionTs};
                    try (LineUdpSender sender = new LineUdpSender(NetworkFacadeImpl.INSTANCE, 0, Net.parseIPv4("127.0.0.1"), ILP_PORT, 200, 1)) {
                        for (int tick = 0; tick < numEvents; tick++) {
                            int tickerId = tick % timestampNano.length;
                            timestampNano[tickerId] += lineTsStep;
                            sender.metric(tableName)
                                    .tag("s", "lobster")
                                    .field("l", 88)
                                    .field("i", 2124)
                                    .at(timestampNano[tickerId], ChronoUnit.NANOS);
                        }
                        sender.flush();
                    } finally {
                        sendComplete.countDown();
                    }
                },
                sendComplete,
                true,
                null,
                false, false, false, true, false
        );
    }

    @Test
    public void testActivePartitionReadOnlyAndO3UnderActivePartitionUDP() throws Exception {
        final String tableName = testName.getMethodName();
        int numEvents = 5000;
        SOCountDownLatch sendComplete = new SOCountDownLatch(1);
        assertServerMainWithLineUDP(
                tableName,
                () -> {
                    long[] timestampNano = {firstPartitionTs, secondPartitionTs, thirdPartitionTs, lastPartitionTs};
                    try (LineUdpSender sender = new LineUdpSender(NetworkFacadeImpl.INSTANCE, 0, Net.parseIPv4("127.0.0.1"), ILP_PORT, 200, 1)) {
                        for (int tick = 0; tick < numEvents; tick++) {
                            int tickerId = tick % timestampNano.length;
                            timestampNano[tickerId] += lineTsStep;
                            sender.metric(tableName)
                                    .tag("s", "lobster")
                                    .field("l", 88)
                                    .field("i", 2124)
                                    .at(timestampNano[tickerId], ChronoUnit.NANOS);
                        }
                        sender.flush();
                    } finally {
                        sendComplete.countDown();
                    }
                },
                sendComplete,
                true,
                null,
                true, false, true, true
        );
    }

    @Test
    public void testTableIsReadOnlyUDP() throws Exception {
        final String tableName = testName.getMethodName();
        int numEvents = 5000;
        SOCountDownLatch sendComplete = new SOCountDownLatch(1);
        assertServerMainWithLineUDP(
                tableName,
                () -> {
                    long[] timestampNano = {firstPartitionTs, secondPartitionTs, thirdPartitionTs, lastPartitionTs};
                    try (LineUdpSender sender = new LineUdpSender(NetworkFacadeImpl.INSTANCE, 0, Net.parseIPv4("127.0.0.1"), ILP_PORT, 200, 1)) {
                        for (int tick = 0; tick < numEvents; tick++) {
                            int tickerId = tick % timestampNano.length;
                            timestampNano[tickerId] += lineTsStep;
                            sender.metric(tableName)
                                    .tag("s", "lobster")
                                    .field("l", 88)
                                    .field("i", 2124)
                                    .at(timestampNano[tickerId], ChronoUnit.NANOS);
                        }
                        sender.flush();
                    } finally {
                        sendComplete.countDown();
                    }
                },
                sendComplete,
                false,
                TABLE_START_CONTENT,
                true, true, true, true
        );
    }
}
