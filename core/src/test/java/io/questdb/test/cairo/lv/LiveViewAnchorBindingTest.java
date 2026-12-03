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


package io.questdb.test.cairo.lv;

import io.questdb.PropertyKey;
import io.questdb.cairo.lv.LiveViewRefreshJob;
import io.questdb.griffin.SqlException;
import io.questdb.test.tools.TestUtils;
import org.junit.Assert;
import org.junit.Test;

/**
 * The new planner binds a live view's ANCHOR clause with the rest of its SELECT, against the input of its
 * window, and the window factory carries the anchor it compiles; the legacy planner anchors on the text
 * the definition stores.
 */
public class LiveViewAnchorBindingTest extends AbstractLiveViewTest {
    private static final String PREFIX = "CREATE LIVE VIEW %s FLUSH EVERY 1s START FROM BEGINNING AS ";

    @Test
    public void testAnchorOnAColumnTheSelectDoesNotRead() throws Exception {
        // The anchor reads l, which nothing else in the SELECT reads. Each partition restarts its sum
        // where its l changes: a at 00:02 and 00:05, b at 00:06.
        assertMemoryLeak(() -> {
            execute("CREATE TABLE base (ts TIMESTAMP, sym SYMBOL, x INT, l LONG) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute(String.format(PREFIX, "lv") + "SELECT ts, sym, sum(x) OVER w a FROM base "
                    + "WINDOW w AS (PARTITION BY sym ORDER BY ts ANCHOR EXPRESSION l)");
            try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                execute("""
                        INSERT INTO base VALUES
                        ('2024-01-01T00:00:00.000000Z', 'a', 1, 1),
                        ('2024-01-01T00:00:01.000000Z', 'b', 10, 1),
                        ('2024-01-01T00:00:02.000000Z', 'a', 2, 2),
                        ('2024-01-01T00:00:03.000000Z', 'b', 20, 1),
                        ('2024-01-01T00:00:04.000000Z', 'a', 4, 2)""");
                drainWalQueue();
                driveSeedToCompletion(job, "lv");
                driveRefreshToQuiescence(job);
                assertNoRefreshFaults("lv");
            }
            restartLiveViewsAndRecover();
            try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                execute("""
                        INSERT INTO base VALUES
                        ('2024-01-01T00:00:05.000000Z', 'a', 8, 3),
                        ('2024-01-01T00:00:06.000000Z', 'b', 40, 2),
                        ('2024-01-01T00:00:07.000000Z', 'a', 16, 3)""");
                drainWalQueue();
                driveRefreshToQuiescence(job);
                assertNoRefreshFaults("lv");
            }
            assertQuery("SELECT * FROM lv ORDER BY ts")
                    .noLeakCheck()
                    .expectSize()
                    .timestamp("ts")
                    .returns("""
                            ts\tsym\ta
                            2024-01-01T00:00:00.000000Z\ta\t1.0
                            2024-01-01T00:00:01.000000Z\tb\t10.0
                            2024-01-01T00:00:02.000000Z\ta\t2.0
                            2024-01-01T00:00:03.000000Z\tb\t30.0
                            2024-01-01T00:00:04.000000Z\ta\t6.0
                            2024-01-01T00:00:05.000000Z\ta\t8.0
                            2024-01-01T00:00:06.000000Z\tb\t40.0
                            2024-01-01T00:00:07.000000Z\ta\t24.0
                            """);
        });
    }

    @Test
    public void testAnchorAndPartitionKeysReadSelectAliases() throws Exception {
        // PARTITION BY s and ANCHOR EXPRESSION m name the SELECT aliases of sym and l. lv_e restarts a sum where
        // the m of its s changes; lv_d at each midnight.
        assertMemoryLeak(() -> {
            execute("CREATE TABLE base (ts TIMESTAMP, sym SYMBOL, x INT, l LONG) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute(String.format(PREFIX, "lv_e") + "SELECT ts, sym AS s, l AS m, sum(x) OVER w a FROM base "
                    + "WINDOW w AS (PARTITION BY s ORDER BY ts ANCHOR EXPRESSION m)");
            execute(String.format(PREFIX, "lv_d") + "SELECT ts, sym AS s, sum(x) OVER w a FROM base "
                    + "WINDOW w AS (PARTITION BY s ORDER BY ts ANCHOR DAILY '00:00')");
            execute("""
                    INSERT INTO base VALUES
                    ('2024-01-01T01:00:00.000000Z', 'a', 1, 1),
                    ('2024-01-01T02:00:00.000000Z', 'b', 10, 1),
                    ('2024-01-01T03:00:00.000000Z', 'a', 2, 2),
                    ('2024-01-02T01:00:00.000000Z', 'b', 20, 1),
                    ('2024-01-02T02:00:00.000000Z', 'a', 4, 2)""");
            refresh("lv_e", "lv_d");
            assertNoRefreshFaults("lv_e");
            assertQuery("SELECT * FROM lv_e ORDER BY ts")
                    .noLeakCheck()
                    .expectSize()
                    .timestamp("ts")
                    .returns("""
                            ts\ts\tm\ta
                            2024-01-01T01:00:00.000000Z\ta\t1\t1.0
                            2024-01-01T02:00:00.000000Z\tb\t1\t10.0
                            2024-01-01T03:00:00.000000Z\ta\t2\t2.0
                            2024-01-02T01:00:00.000000Z\tb\t1\t30.0
                            2024-01-02T02:00:00.000000Z\ta\t2\t6.0
                            """);
            assertNoRefreshFaults("lv_d");
            assertQuery("SELECT * FROM lv_d ORDER BY ts")
                    .noLeakCheck()
                    .expectSize()
                    .timestamp("ts")
                    .returns("""
                            ts\ts\ta
                            2024-01-01T01:00:00.000000Z\ta\t1.0
                            2024-01-01T02:00:00.000000Z\tb\t10.0
                            2024-01-01T03:00:00.000000Z\ta\t3.0
                            2024-01-02T01:00:00.000000Z\tb\t20.0
                            2024-01-02T02:00:00.000000Z\ta\t4.0
                            """);
        });
    }

    @Test
    public void testAnchorTakesAnyExpressionTheSelectTakes() throws Exception {
        // CASE, IN and BETWEEN anchors, which the stored anchor text does not render back faithfully. Each
        // anchor steps once, between the first two rows, so the sums are 1, then 2 and 2 + 4.
        assertMemoryLeak(() -> {
            execute("CREATE TABLE base (ts TIMESTAMP, sym SYMBOL, x INT, l LONG) TIMESTAMP(ts) PARTITION BY DAY WAL");
            final String[] anchors = {
                    "CASE WHEN l > 1 THEN 2 ELSE 1 END",
                    "CASE WHEN l IN (2, 3) THEN 1 ELSE 0 END",
                    "CASE WHEN l BETWEEN 2 AND 3 THEN 1 ELSE 0 END"
            };
            for (int i = 0; i < anchors.length; i++) {
                execute(String.format(PREFIX, "lv" + i) + "SELECT ts, sym, sum(x) OVER w a FROM base "
                        + "WINDOW w AS (PARTITION BY sym ORDER BY ts ANCHOR EXPRESSION " + anchors[i] + ")");
            }
            try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                execute("""
                        INSERT INTO base VALUES
                        ('2024-01-01T00:00:00.000000Z', 'a', 1, 1),
                        ('2024-01-01T00:00:01.000000Z', 'a', 2, 2),
                        ('2024-01-01T00:00:02.000000Z', 'a', 4, 3)""");
                drainWalQueue();
                for (int i = 0; i < anchors.length; i++) {
                    driveSeedToCompletion(job, "lv" + i);
                }
                driveRefreshToQuiescence(job);
            }
            for (int i = 0; i < anchors.length; i++) {
                assertNoRefreshFaults("lv" + i);
                assertQuery("SELECT ts, a FROM lv" + i + " ORDER BY ts")
                        .noLeakCheck()
                        .expectSize()
                        .timestamp("ts")
                        .returns("""
                                ts\ta
                                2024-01-01T00:00:00.000000Z\t1.0
                                2024-01-01T00:00:01.000000Z\t2.0
                                2024-01-01T00:00:02.000000Z\t6.0
                                """);
            }
        });
    }

    @Test
    public void testLegacyPlannerAnchorsOnTheStoredText() throws Exception {
        // The legacy planner compiles no anchor into the window factory: CREATE checks the stored anchor
        // text, and the refresh compiles the anchor from it, against the columns the SELECT reads besides
        // the anchor. ANCHOR DAILY '00:00' restarts the sum at midnight, ANCHOR EXPRESSION l where l changes.
        setProperty(PropertyKey.CAIRO_SQL_LEGACY_PLANNER_ENABLED, "true");
        assertMemoryLeak(() -> {
            execute("CREATE TABLE base (ts TIMESTAMP, sym SYMBOL, x INT, l LONG) TIMESTAMP(ts) PARTITION BY DAY WAL");
            final String constant = String.format(PREFIX, "lv_c") + "SELECT ts, sym, sum(x) OVER w a FROM base "
                    + "WINDOW w AS (PARTITION BY sym ORDER BY ts ANCHOR EXPRESSION length('hello'))";
            try {
                execute(constant);
                Assert.fail("the constant anchor must be refused");
            } catch (SqlException e) {
                Assert.assertEquals(constant.indexOf("ANCHOR"), e.getPosition());
                TestUtils.assertEquals("ANCHOR EXPRESSION must not be a constant", e.getFlyweightMessage());
            }
            Assert.assertNull(engine.getTableTokenIfExists("lv_c"));
            execute(String.format(PREFIX, "lv_d") + "SELECT ts, sym, sum(x) OVER w a FROM base "
                    + "WINDOW w AS (PARTITION BY sym ORDER BY ts ANCHOR DAILY '00:00')");
            execute(String.format(PREFIX, "lv_e") + "SELECT ts, sym, l, sum(x) OVER w a FROM base "
                    + "WINDOW w AS (PARTITION BY sym ORDER BY ts ANCHOR EXPRESSION l)");
            insertTwoDays();
            assertTwoDays();
        });
    }

    @Test
    public void testLegacyPlannerRefreshesAViewTheNewPlannerCreated() throws Exception {
        // A view the new planner created and refreshed takes rows after the server switched to the legacy
        // planner, which compiles the anchor from the stored text.
        assertMemoryLeak(() -> {
            execute("CREATE TABLE base (ts TIMESTAMP, sym SYMBOL, x INT, l LONG) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute(String.format(PREFIX, "lv_d") + "SELECT ts, sym, sum(x) OVER w a FROM base "
                    + "WINDOW w AS (PARTITION BY sym ORDER BY ts ANCHOR DAILY '00:00')");
            execute(String.format(PREFIX, "lv_e") + "SELECT ts, sym, l, sum(x) OVER w a FROM base "
                    + "WINDOW w AS (PARTITION BY sym ORDER BY ts ANCHOR EXPRESSION l)");
            execute("""
                    INSERT INTO base VALUES
                    ('2024-01-01T01:00:00.000000Z', 'a', 1, 1),
                    ('2024-01-01T03:00:00.000000Z', 'a', 2, 1)""");
            refresh("lv_d", "lv_e");

            setProperty(PropertyKey.CAIRO_SQL_LEGACY_PLANNER_ENABLED, "true");
            engine.getLiveViewRegistry().clear();
            engine.buildViewGraphs();

            execute("""
                    INSERT INTO base VALUES
                    ('2024-01-02T01:00:00.000000Z', 'a', 4, 1),
                    ('2024-01-02T03:00:00.000000Z', 'a', 8, 2)""");
            refresh("lv_d", "lv_e");
            assertTwoDays();
        });
    }

    private void assertTwoDays() throws Exception {
        assertNoRefreshFaults("lv_d");
        assertQuery("SELECT ts, a FROM lv_d ORDER BY ts")
                .noLeakCheck()
                .expectSize()
                .timestamp("ts")
                .returns("""
                        ts\ta
                        2024-01-01T01:00:00.000000Z\t1.0
                        2024-01-01T03:00:00.000000Z\t3.0
                        2024-01-02T01:00:00.000000Z\t4.0
                        2024-01-02T03:00:00.000000Z\t12.0
                        """);
        assertNoRefreshFaults("lv_e");
        assertQuery("SELECT ts, a FROM lv_e ORDER BY ts")
                .noLeakCheck()
                .expectSize()
                .timestamp("ts")
                .returns("""
                        ts\ta
                        2024-01-01T01:00:00.000000Z\t1.0
                        2024-01-01T03:00:00.000000Z\t3.0
                        2024-01-02T01:00:00.000000Z\t7.0
                        2024-01-02T03:00:00.000000Z\t8.0
                        """);
    }

    private void insertTwoDays() throws SqlException {
        execute("""
                INSERT INTO base VALUES
                ('2024-01-01T01:00:00.000000Z', 'a', 1, 1),
                ('2024-01-01T03:00:00.000000Z', 'a', 2, 1),
                ('2024-01-02T01:00:00.000000Z', 'a', 4, 1),
                ('2024-01-02T03:00:00.000000Z', 'a', 8, 2)""");
        refresh("lv_d", "lv_e");
    }

    private void refresh(String... viewNames) {
        drainWalQueue();
        try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
            for (String viewName : viewNames) {
                driveSeedToCompletion(job, viewName);
            }
            driveRefreshToQuiescence(job);
        }
    }
}
