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

package io.questdb.test.griffin.engine.join;

import io.questdb.cairo.CairoException;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.griffin.engine.join.AsOfJoinFastRecordCursorFactory;
import io.questdb.griffin.engine.join.FilteredAsOfJoinFastRecordCursorFactory;
import io.questdb.griffin.engine.join.FilteredAsOfJoinNoKeyFastRecordCursorFactory;
import io.questdb.std.Misc;
import io.questdb.std.Unsafe;
import io.questdb.test.AbstractOomSweepTest;
import io.questdb.test.tools.TestUtils;
import org.junit.Assert;
import org.junit.Test;

/**
 * Verifies that a keyed ASOF JOIN backed by {@code AsOfJoinFastRecordCursorFactory}
 * (and its filtered variant) releases its resources when a native allocation fails
 * while the cursor is being opened.
 * <p>
 * The cursor reopens two {@code SingleRecordSink} heaps in {@code of()}; if the
 * second {@code reopen()} trips the RSS memory limit after the first has already
 * allocated, {@code getCursor()} throws and the half-opened cursor is orphaned
 * (the factory's {@code _close()} does not free the reusable cursor). That leaked
 * the first sink's 8-byte heap, tagged {@code NATIVE_RECORD_CHAIN}. The query
 * fuzzer's malloc fault injection surfaced this leak.
 * <p>
 * {@link AbstractOomSweepTest#assertCursorOpenOomSweep} drives the ceiling sweep; the two tests here
 * differ only in which factory they route the fault into.
 */
public class AsOfJoinFastOomTest extends AbstractOomSweepTest {

    @Test
    public void testFilteredKeyedAsOfJoinCleansUpWhenCursorRunsOutOfMemory() throws Exception {
        // The filter has to sit in the slave sub-query. As a top-level WHERE it becomes a post-join
        // Filter over a plain AsOf Join Fast, and this test would silently duplicate the one below.
        assertNoLeakOnCursorOom(
                "SELECT m.k1, m.v, s.v FROM master m ASOF JOIN (SELECT * FROM slave WHERE v > 0) s ON (k1, k2)",
                FilteredAsOfJoinFastRecordCursorFactory.class
        );
    }

    @Test
    public void testFilteredAsOfJoinFreesSlaveWhenFilterInitFails() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE master (k SYMBOL, v INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE slave (k SYMBOL, v INT, t2 TIMESTAMP, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("INSERT INTO master VALUES ('a', 1, '2024-01-01T00:00:01')");
            execute("INSERT INTO slave VALUES ('a', 2, '2024-01-01', '2024-01-01')");
            bindVariableService.clear();
            bindVariableService.setStr(0, "not a timestamp");
            final String[] queries = {
                    "SELECT m.v, s.v FROM master m ASOF JOIN (SELECT * FROM slave WHERE t2 > $1) s ON (k)",
                    "SELECT m.v, s.v FROM master m ASOF JOIN (SELECT * FROM slave WHERE t2 = $1) s ON (k)",
                    "SELECT m.v, s.v FROM master m ASOF JOIN (SELECT * FROM slave WHERE t2 > $1) s",
                    "SELECT m.v, s.v FROM master m ASOF JOIN (SELECT * FROM slave WHERE t2 = $1) s"
            };
            final Class<?>[] factories = {
                    FilteredAsOfJoinFastRecordCursorFactory.class, FilteredAsOfJoinFastRecordCursorFactory.class,
                    FilteredAsOfJoinNoKeyFastRecordCursorFactory.class, FilteredAsOfJoinNoKeyFastRecordCursorFactory.class
            };
            for (int i = 0; i < queries.length; i++) {
                try (RecordCursorFactory factory = select(queries[i])) {
                    if (!isBatchEngine()) {
                        // LEGACY selects FilteredAsOfJoinFast* factories; BATCH uses Asof Join Sweep over Filter.
                        TestUtils.assertFactoryInTree(factory, factories[i], queries[i]);
                    } else {
                        assertQuery(queries[i]).noLeakCheck().assertsPlanContaining("Asof Join Sweep", "filter: t2");
                    }
                    for (int attempt = 0; attempt < 3; attempt++) {
                        try (RecordCursor ignored = factory.getCursor(sqlExecutionContext)) {
                            Assert.fail();
                        } catch (Throwable e) {
                            TestUtils.assertContains(e.getMessage(), "not a timestamp");
                        }
                    }
                }
            }
        });
    }

    @Test
    public void testKeyedAsOfJoinCleansUpWhenCursorRunsOutOfMemory() throws Exception {
        assertNoLeakOnCursorOom(
                "SELECT m.k1, m.v, s.v FROM master m ASOF JOIN slave s ON (k1, k2)",
                AsOfJoinFastRecordCursorFactory.class
        );
    }

    @Test
    public void testMixedSymbolAndShortCircuitAsOfJoinCleansUpWhenCursorRunsOutOfMemory() throws Exception {
        assertMemoryLeak(() -> {
            execute(
                    """
                            CREATE TABLE master AS (
                                SELECT rnd_symbol('a', 'b', 'c') s1,
                                    rnd_symbol('a', 'b', 'c')::VARCHAR v1,
                                    rnd_symbol('x', 'y') k1,
                                    rnd_int() v,
                                    timestamp_sequence(0, 60 * 1_000_000L) ts
                                FROM long_sequence(200)
                            ) TIMESTAMP(ts) PARTITION BY DAY
                            """
            );
            execute(
                    """
                            CREATE TABLE slave AS (
                                SELECT rnd_symbol('c', 'b', 'a') a,
                                    rnd_symbol('y', 'x') k1,
                                    rnd_int() v,
                                    timestamp_sequence(0, 30 * 1_000_000L) ts
                                FROM long_sequence(200)
                            ) TIMESTAMP(ts) PARTITION BY DAY
                            """
            );
            final String query = "SELECT m.s1, m.v, s.v FROM master m ASOF JOIN slave s ON m.s1 = s.a AND m.v1 = s.a AND m.k1 = s.k1";
            // LEGACY routes this join to AsOfJoinFastRecordCursorFactory; BATCH plan is pinned below.
            if (!isBatchEngine()) {
                try (RecordCursorFactory factory = select(query)) {
                    TestUtils.assertFactoryInTree(factory, AsOfJoinFastRecordCursorFactory.class, query);
                }
            }
            assertQuery(query).noLeakCheck()
                    .withBatchPlanContaining("Asof Join Frame Lookup", "condition: m.s1 = s.a AND m.v1 = s.a AND m.k1 = s.k1")
                    .assertsPlanContaining("symbolKeyJoin: true", "keyCheck: s1=v1");
            assertCursorOpenOomSweepForEngine(query);
        });
    }

    private void assertCursorOpenOomSweepForEngine(String query) throws Exception {
        // LEGACY uses the base 8 KiB ceiling sweep; BATCH cursor open allocates larger native buffers,
        // so sweep up to 512 KiB and assert clean tracker release, zero busy readers, and recovery.
        if (!isBatchEngine()) {
            assertCursorOpenOomSweep(query);
            return;
        }
        drain(query);
        boolean hasOpenedUnderLimit = false;
        int maxOomSlack = -1;
        final int slackMax = 512 * 1024;
        final int slackStep = 1024;
        for (int slack = 0; slack <= slackMax; slack += slackStep) {
            try (RecordCursorFactory factory = select(query)) {
                RecordCursor cursor = null;
                Unsafe.setRssMemLimit(Unsafe.getRssMemUsed() + slack);
                try {
                    cursor = factory.getCursor(sqlExecutionContext);
                    hasOpenedUnderLimit = true;
                } catch (CairoException e) {
                    Assert.assertTrue("expected an out-of-memory error, got: " + e.getMessage(), e.isOutOfMemory());
                    maxOomSlack = slack;
                } finally {
                    Unsafe.setRssMemLimit(0);
                    Misc.free(cursor);
                }
            }
            Assert.assertNull(sqlExecutionContext.getMemoryTracker());
            Assert.assertEquals(0, engine.getBusyReaderCount());
        }
        Assert.assertTrue("cursor open only failed at the zero-slack endpoint", maxOomSlack > 0);
        Assert.assertTrue("sweep never opened the BATCH cursor under an armed ceiling", hasOpenedUnderLimit);
        Unsafe.setRssMemLimit(0);
        drain(query);
        Assert.assertNull(sqlExecutionContext.getMemoryTracker());
        Assert.assertEquals(0, engine.getBusyReaderCount());
    }

    private void assertNoLeakOnCursorOom(String query, Class<? extends RecordCursorFactory> expectedFactory) throws Exception {
        assertMemoryLeak(() -> {
            execute(
                    "CREATE TABLE master AS (" +
                            "  SELECT rnd_symbol('a','b','c') k1, rnd_symbol('x','y') k2, rnd_int() v," +
                            "  timestamp_sequence(0, 60 * 1_000_000L) ts" +
                            "  FROM long_sequence(200)" +
                            ") TIMESTAMP(ts) PARTITION BY DAY"
            );
            execute(
                    "CREATE TABLE slave AS (" +
                            "  SELECT rnd_symbol('a','b','c') k1, rnd_symbol('x','y') k2, rnd_int() v," +
                            "  timestamp_sequence(0, 30 * 1_000_000L) ts" +
                            "  FROM long_sequence(200)" +
                            ") TIMESTAMP(ts) PARTITION BY DAY"
            );

            // Confirm the query really exercises the cursor under test. The EXPLAIN type name cannot
            // do this: "AsOf Join Fast" is emitted by both the keyed and the no-key fast factory, and
            // is a substring of "Filtered AsOf Join Fast", so a name guard passes for four different
            // factories. Match the class instead - these factories are siblings, so no subclass of one
            // can pass for another.
            if (!isBatchEngine()) {
                // LEGACY routes keyed/filtered ASOF joins to distinct RecordCursorFactory subclasses.
                try (RecordCursorFactory factory = select(query)) {
                    TestUtils.assertFactoryInTree(factory, expectedFactory, query);
                }
            } else {
                assertQuery(query).noLeakCheck().assertsPlanContaining("Asof Join Frame Lookup");
            }

            assertCursorOpenOomSweepForEngine(query);
        });
    }
}
