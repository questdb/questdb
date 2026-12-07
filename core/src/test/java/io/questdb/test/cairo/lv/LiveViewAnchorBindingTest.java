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
import io.questdb.cairo.lv.LiveViewAnchor;
import io.questdb.cairo.lv.LiveViewDefinition;
import io.questdb.cairo.lv.LiveViewInstance;
import io.questdb.cairo.lv.LiveViewRefreshJob;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.griffin.LiveViewCompileMode;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.engine.window.WindowRecordCursorFactory;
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
    public void testAnchoredAndUnanchoredCallsOverTheSameFrameStayApart() throws Exception {
        // last_value(x) over the same frame, anchored and not, in either order: the merge of equal calls keeps them
        // apart. The sum restarts at each midnight; last_value reads the row.
        assertMemoryLeak(() -> {
            execute("CREATE TABLE base (ts TIMESTAMP, sym SYMBOL, x INT, l LONG) TIMESTAMP(ts) PARTITION BY DAY WAL");
            final String window = " FROM base WINDOW w AS (PARTITION BY sym ORDER BY ts ANCHOR DAILY '00:00')";
            final String unanchored = "last_value(x) OVER (PARTITION BY sym ORDER BY ts) b";
            execute(String.format(PREFIX, "lv0") + "SELECT ts, sum(x) OVER w a, last_value(x) OVER w c, " + unanchored + window);
            execute(String.format(PREFIX, "lv1") + "SELECT ts, " + unanchored + ", sum(x) OVER w a, last_value(x) OVER w c" + window);
            execute("""
                    INSERT INTO base VALUES
                    ('2024-01-01T01:00:00.000000Z', 'a', 1, 1),
                    ('2024-01-01T03:00:00.000000Z', 'a', 2, 1),
                    ('2024-01-02T01:00:00.000000Z', 'a', 4, 1),
                    ('2024-01-02T03:00:00.000000Z', 'a', 8, 2)""");
            refresh("lv0", "lv1");
            for (String viewName : viewNames(2)) {
                assertNoRefreshFaults(viewName);
                assertQuery("SELECT ts, a, b, c FROM " + viewName + " ORDER BY ts")
                        .noLeakCheck()
                        .expectSize()
                        .timestamp("ts")
                        .returns("""
                                ts\ta\tb\tc
                                2024-01-01T01:00:00.000000Z\t1.0\t1\t1
                                2024-01-01T03:00:00.000000Z\t3.0\t2\t2
                                2024-01-02T01:00:00.000000Z\t4.0\t4\t4
                                2024-01-02T03:00:00.000000Z\t12.0\t8\t8
                                """);
            }
        });
    }

    @Test
    public void testAnchorTakesAnyExpressionTheSelectTakes() throws Exception {
        // CASE, IN and BETWEEN anchors, which the parser rewrites into forms of its own. Each anchor steps once,
        // between the first two rows, so the sums are 1, then 2 and 2 + 4.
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
    public void testAnchoredWindowTakesTheNameItsClauseSpells() throws Exception {
        // The checkpoints of the anchor carry the name of the anchored window, which a restore compares letter for
        // letter with the name the view stores: the name as the WINDOW clause spells it, whatever letter case the
        // call names it in.
        assertMemoryLeak(() -> {
            execute("CREATE TABLE base (ts TIMESTAMP, sym SYMBOL, x INT, l LONG) TIMESTAMP(ts) PARTITION BY DAY WAL");
            final String select = "SELECT ts, sum(x) OVER wA a FROM base WINDOW Wa AS (PARTITION BY sym ORDER BY ts ANCHOR DAILY '00:00')";
            execute(String.format(PREFIX, "lv") + select);
            final LiveViewDefinition.LvAnchorSpec stored = engine.getLiveViewRegistry().getViewInstance("lv").getDefinition().getAnchorSpec();
            Assert.assertNotNull(stored);
            Assert.assertEquals("Wa", stored.windowName);
            sqlExecutionContext.setLiveViewCompileMode(LiveViewCompileMode.EXPLAIN);
            try (RecordCursorFactory factory = select(select)) {
                final LiveViewAnchor anchor = windowFactory(factory).getLiveViewAnchor();
                Assert.assertNotNull(anchor);
                Assert.assertEquals("Wa", anchor.getWindowName());
            } finally {
                sqlExecutionContext.setLiveViewCompileMode(LiveViewCompileMode.NONE);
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
    public void testLegacyPlannerRefreshesAnchorsTheNewPlannerCreated() throws Exception {
        // The new planner creates the views and refreshes the first two rows, then the server switches to the
        // legacy planner, which compiles each anchor from the text the view stores. The anchor of a row steps
        // when l moves into or out of 2..3, so each view restarts its sum at the second and the fourth row:
        // 1, 2, 2 + 4, 8. A legacy anchor that read another expression would restart the sums elsewhere.
        assertMemoryLeak(() -> {
            execute("CREATE TABLE base (ts TIMESTAMP, sym SYMBOL, x INT, l LONG) TIMESTAMP(ts) PARTITION BY DAY WAL");
            final String[] anchors = {
                    "CASE WHEN l > 1 AND l < 4 THEN 2 ELSE 1 END",
                    "CASE WHEN l IN (2, 3) THEN 1 ELSE 0 END",
                    "CASE WHEN l BETWEEN 2 AND 3 THEN 1 ELSE 0 END",
                    "CASE WHEN NOT l IN (2, 3) THEN 0 ELSE 1 END",
                    "CASE WHEN l NOT BETWEEN 2 AND 3 THEN 0 ELSE 1 END",
                    "(l BETWEEN 2 AND 3)::int + 1"
            };
            final byte[][] identities = new byte[anchors.length][];
            for (int i = 0; i < anchors.length; i++) {
                final String select = "SELECT ts, sym, l, sum(x) OVER w a FROM base "
                        + "WINDOW w AS (PARTITION BY sym ORDER BY ts ANCHOR EXPRESSION " + anchors[i] + ")";
                execute(String.format(PREFIX, "lv" + i) + select);
                identities[i] = checkpointIdentity(select);
            }
            execute("""
                    INSERT INTO base VALUES
                    ('2024-01-01T00:00:00.000000Z', 'a', 1, 1),
                    ('2024-01-01T00:00:01.000000Z', 'a', 2, 2)""");
            refresh(viewNames(anchors.length));

            setProperty(PropertyKey.CAIRO_SQL_LEGACY_PLANNER_ENABLED, "true");
            engine.getLiveViewRegistry().clear();
            engine.buildViewGraphs();
            execute("""
                    INSERT INTO base VALUES
                    ('2024-01-01T00:00:02.000000Z', 'a', 4, 3),
                    ('2024-01-01T00:00:03.000000Z', 'a', 8, 5)""");
            refresh(viewNames(anchors.length));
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
                                2024-01-01T00:00:03.000000Z\t8.0
                                """);
                // the legacy planner compiles the window to the identity the new planner wrote its checkpoints with
                final String select = "SELECT ts, sym, l, sum(x) OVER w a FROM base "
                        + "WINDOW w AS (PARTITION BY sym ORDER BY ts ANCHOR EXPRESSION " + anchors[i] + ")";
                Assert.assertArrayEquals(anchors[i], identities[i], checkpointIdentity(select));
            }
        });
    }

    @Test
    public void testLegacyPlannerRefreshesAnchorsOnSelectAliases() throws Exception {
        // PARTITION BY s and ANCHOR EXPRESSION m name the SELECT aliases of sym and l, in a view the new planner
        // creates and the legacy planner refreshes after the switch. lv_e restarts a sum where the m of its s
        // changes; lv_d at each midnight.
        assertMemoryLeak(() -> {
            execute("CREATE TABLE base (ts TIMESTAMP, sym SYMBOL, x INT, l LONG) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute(String.format(PREFIX, "lv_e") + "SELECT ts, sym AS s, l AS m, sum(x) OVER w a FROM base "
                    + "WINDOW w AS (PARTITION BY s ORDER BY ts ANCHOR EXPRESSION m)");
            execute(String.format(PREFIX, "lv_d") + "SELECT ts, sym AS s, sum(x) OVER w a FROM base "
                    + "WINDOW w AS (PARTITION BY s ORDER BY ts ANCHOR DAILY '00:00')");
            execute("""
                    INSERT INTO base VALUES
                    ('2024-01-01T01:00:00.000000Z', 'a', 1, 1),
                    ('2024-01-01T02:00:00.000000Z', 'b', 10, 1)""");
            refresh("lv_e", "lv_d");

            setProperty(PropertyKey.CAIRO_SQL_LEGACY_PLANNER_ENABLED, "true");
            engine.getLiveViewRegistry().clear();
            engine.buildViewGraphs();
            execute("""
                    INSERT INTO base VALUES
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
    public void testLegacyPlannerRefusesToRefreshAnAnchorOnAColumnTheSelectDoesNotRead() throws Exception {
        // The legacy planner compiles the anchor against the columns the SELECT reads, which leave out l. The
        // view fails on the missing column, which no retry brings back, rather than resetting its window by
        // anything else, and says so.
        assertMemoryLeak(() -> {
            execute("CREATE TABLE base (ts TIMESTAMP, sym SYMBOL, x INT, l LONG) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute(String.format(PREFIX, "lv") + "SELECT ts, sym, sum(x) OVER w a FROM base "
                    + "WINDOW w AS (PARTITION BY sym ORDER BY ts ANCHOR EXPRESSION l)");
            execute("INSERT INTO base VALUES ('2024-01-01T00:00:00.000000Z', 'a', 1, 1)");
            refresh("lv");

            setProperty(PropertyKey.CAIRO_SQL_LEGACY_PLANNER_ENABLED, "true");
            engine.getLiveViewRegistry().clear();
            engine.buildViewGraphs();
            execute("INSERT INTO base VALUES ('2024-01-01T00:00:01.000000Z', 'a', 2, 2)");
            refresh("lv");
            final LiveViewInstance instance = engine.getLiveViewRegistry().getViewInstance("lv");
            Assert.assertNotNull(instance);
            Assert.assertTrue(instance.isInvalid());
            TestUtils.assertEquals("live view anchor does not compile under the legacy planner [error=Invalid column: l]",
                    instance.getInvalidationReason());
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

    // the encoded checkpoint identity of the first window function the SELECT compiles to, as a live view compiles it
    private static byte[] checkpointIdentity(String select) throws Exception {
        sqlExecutionContext.setLiveViewCompileMode(LiveViewCompileMode.EXPLAIN);
        try (RecordCursorFactory factory = select(select)) {
            return windowFactory(factory).getWindowFunctions().getQuick(0).checkpointFunctionIdentity().getEncoded();
        } finally {
            sqlExecutionContext.setLiveViewCompileMode(LiveViewCompileMode.NONE);
        }
    }

    private static String[] viewNames(int count) {
        final String[] names = new String[count];
        for (int i = 0; i < count; i++) {
            names[i] = "lv" + i;
        }
        return names;
    }

    private static WindowRecordCursorFactory windowFactory(RecordCursorFactory factory) {
        RecordCursorFactory root = factory;
        while (!(root instanceof WindowRecordCursorFactory)) {
            root = root.getBaseFactory();
        }
        return (WindowRecordCursorFactory) root;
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
