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

import io.questdb.cairo.sql.Record;
import io.questdb.griffin.QueryPendingException;
import io.questdb.griffin.engine.functions.test.TestLatchedCounterFunctionFactory;
import io.questdb.std.ObjList;
import io.questdb.test.AbstractBootstrapTest;
import io.questdb.test.TestServerMain;
import io.questdb.test.cutlass.pgwire.PGResultFormatCodesTest.RawPGClient;
import org.junit.Assert;
import org.junit.Test;

import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicIntegerArray;

public class PGJoinResumeTest extends AbstractBootstrapTest {
    @Test
    public void testBlockJoinEvaluatesEachPairOnceAcrossPortalPauses() throws Exception {
        assertMemoryLeak(() -> {
            createDummyConfiguration("debug.enable.test.factories=true", "debug.pg.force.send.fragmentation.chunk.size=31",
                    "pg.send.buffer.size=512", "pg.worker.count=1", "shared.query.worker.count=2");
            try (TestServerMain server = TestServerMain.createWithManualWalRun(getServerMainArgs())) {
                server.start();
                server.execute("create table probe as (select 0::int x)");
                server.execute("create table build as (select x::int y from long_sequence(5000))");
                final String sql = "select p.x, b.y from probe p left join build b on "
                        + "case when p.x < b.y then test_latched_counter() else false end";
                try (RawPGClient client = new RawPGClient(server.getPgWireServerPort(), "batch")) {
                    final String plan = client.query("explain " + sql, new short[0]).toString();
                    Assert.assertTrue(plan, plan.contains("Nested Loop Left Join"));
                    final AtomicIntegerArray evaluations = new AtomicIntegerArray(5001);
                    TestLatchedCounterFunctionFactory.reset(new TestLatchedCounterFunctionFactory.Callback() {
                        @Override
                        public boolean onGet(Record row, int count) {
                            evaluations.incrementAndGet(row.getInt(1));
                            return true;
                        }
                    });
                    try {
                        client.openPortal(sql);
                        int next = 1;
                        for (int quota : new int[]{1, 100, 1946, 1, 127, 1920, 1, 1000}) {
                            final RawPGClient.PortalPage page = client.fetch(quota);
                            final int rows = Math.min(quota, 5001 - next);
                            Assert.assertEquals(rows == quota ? "PortalSuspended" : "SELECT " + rows, page.terminal());
                            Assert.assertEquals(rows, page.rows().size());
                            for (int i = 0; i < rows; i++) {
                                Assert.assertEquals("0", page.rows().getQuick(i).getQuick(0));
                                Assert.assertEquals(next++, Integer.parseInt(page.rows().getQuick(i).getQuick(1)));
                            }
                        }
                        Assert.assertEquals(5001, next);
                        Assert.assertEquals(5000, TestLatchedCounterFunctionFactory.getCount());
                        for (int i = 1; i < next; i++) {
                            Assert.assertEquals(1, evaluations.get(i));
                        }
                    } finally {
                        TestLatchedCounterFunctionFactory.reset(null);
                    }
                }
            }
        });
    }

    @Test
    public void testDuplicateHashChainAcrossPortalAndSocketPauses() throws Exception {
        assertMemoryLeak(() -> {
            createDummyConfiguration(
                    "debug.pg.force.send.fragmentation.chunk.size=31",
                    "pg.send.buffer.size=512",
                    "pg.worker.count=1",
                    "shared.query.worker.count=2"
            );
            try (TestServerMain server = TestServerMain.createWithManualWalRun(getServerMainArgs())) {
                server.start();
                server.execute("create table probe as (select 7::int k)");
                server.execute("create table build5000 as (select 7::int k, (x-1)::int payload from long_sequence(5000))");
                server.execute("create table build200 as (select 7::int k, (x-1)::int payload from long_sequence(200))");
                final int port = server.getPgWireServerPort();
                for (String engine : new String[]{"legacy", "batch"}) {
                    try (RawPGClient client = new RawPGClient(port, engine); RawPGClient other = new RawPGClient(port, engine)) {
                        final boolean isLegacy = engine.equals("legacy");
                        assertChain(client, other, isLegacy, 5000);
                        assertChain(client, other, isLegacy, 200);
                    }
                }
            }
        });
    }

    @Test
    public void testPendingColumnGetterSendsTheDataRowWhole() throws Exception {
        // A getter that pends after the DataRow header and a column are in the send buffer: the row goes out once,
        // whole, when the query resumes. Legacy reads its projection in the getter, so it can make one pend.
        assertMemoryLeak(() -> {
            createDummyConfiguration("debug.enable.test.factories=true", "pg.worker.count=1", "shared.query.worker.count=2");
            try (TestServerMain server = TestServerMain.createWithManualWalRun(getServerMainArgs())) {
                server.start();
                final AtomicInteger pends = new AtomicInteger();
                TestLatchedCounterFunctionFactory.reset(new TestLatchedCounterFunctionFactory.Callback() {
                    @Override
                    public boolean onGet(Record row, int count) {
                        if (row.getLong(0) == 2 && pends.getAndIncrement() == 0) {
                            throw QueryPendingException.INSTANCE;
                        }
                        return true;
                    }
                });
                try {
                    for (boolean binary : new boolean[]{false, true}) {
                        try (Connection connection = DriverManager.getConnection(getPgConnectionUri(server.getPgWireServerPort())
                                + "?options=-cquery_engine%3Dlegacy&binaryTransfer=" + binary + "&prepareThreshold=1", "admin", "quest");
                             PreparedStatement statement = connection.prepareStatement("select x, test_latched_counter() c from long_sequence(3)")) {
                            for (int execution = 0; execution < 2; execution++) {
                                pends.set(0);
                                try (ResultSet rows = statement.executeQuery()) {
                                    for (long x = 1; x <= 3; x++) {
                                        Assert.assertTrue(rows.next());
                                        Assert.assertEquals(x, rows.getLong(1));
                                        Assert.assertTrue(rows.getBoolean(2));
                                    }
                                    Assert.assertFalse(rows.next());
                                }
                                Assert.assertEquals(2, pends.get());
                            }
                        }
                    }
                } finally {
                    TestLatchedCounterFunctionFactory.reset(null);
                }
            }
        });
    }

    /**
     * The rows of a key come in the order of the build, or from the last one on where LEGACY chains them.
     */
    private static void assertChain(RawPGClient client, RawPGClient other, boolean isLegacy, int count) throws Exception {
        final String sql = "select b.payload from probe p left join build" + count + " b on p.k=b.k";
        final String plan = client.query("explain " + sql, new short[0]).toString();
        Assert.assertTrue(plan, plan.contains(isLegacy ? "Hash Left Outer Join Light" : "Hash Left Join"));
        client.openPortal(sql);
        int next = 0;
        for (int consumed = 0; consumed < count; consumed += 100) {
            final RawPGClient.PortalPage page = client.fetch(100);
            Assert.assertEquals("PortalSuspended", page.terminal());
            Assert.assertEquals(100, page.rows().size());
            for (int row = 0; row < 100; row++) {
                Assert.assertEquals(isLegacy ? count - 1 - next : next, Integer.parseInt(page.rows().getQuick(row).getQuick(0)));
                next++;
            }
            if (consumed == 0) {
                final ObjList<ObjList<String>> independent = other.query("select count(), sum(payload) from build" + count, new short[0]);
                Assert.assertEquals(1, independent.size());
                Assert.assertEquals(count, Integer.parseInt(independent.getQuick(0).getQuick(0)));
                Assert.assertEquals((long) count * (count - 1) / 2, Long.parseLong(independent.getQuick(0).getQuick(1)));
            }
        }
        final RawPGClient.PortalPage done = client.fetch(100);
        Assert.assertEquals(0, done.rows().size());
        Assert.assertEquals("SELECT 0", done.terminal());
    }
}
