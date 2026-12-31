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

package io.questdb.test.cairo.lv;

import io.questdb.cairo.lv.LiveViewInstance;
import io.questdb.cairo.lv.LiveViewRefreshJob;
import org.junit.Assert;
import org.junit.Test;

public class LiveViewAnchorQuotedNameTest extends AbstractLiveViewTest {
    // Names that do not read back as themselves without their quotes: two names, an unbalanced bracket, two
    // statements, a comparison, a geohash, a variable, a bind variable, a number, a keyword, two constants, no token
    // at all, a multi-byte name, and a name that needs no quotes.
    private static final String[] NAMES = {"l l", "l[", "a;b", "a=b", "#u33d", "@c", "$1", "1x", "select", "null", "true", " ", "日付", "y"};
    private static final String PREFIX = "CREATE LIVE VIEW %s FLUSH EVERY 1s START FROM BEGINNING AS ";

    @Test
    public void testADailyAnchorOnAQuotedTimestampKeepsItsQuotes() throws Exception {
        // ANCHOR DAILY desugars to a floor of the ORDER BY column, in each of its three forms.
        assertMemoryLeak(() -> {
            execute("CREATE TABLE d (\"my ts\" TIMESTAMP, sym SYMBOL, x INT) TIMESTAMP(\"my ts\") PARTITION BY DAY WAL");
            final String[][] cases = {
                    {"'00:00'", "timestamp_floor('1d', \"my ts\")", "1.0", "3.0", "4.0", "12.0"},
                    {"'01:30'", "timestamp_floor('1d', \"my ts\", '1970-01-01T01:30:00.000000Z'::timestamp)", "1.0", "2.0", "6.0", "8.0"},
                    {
                            "'01:30' 'UTC'",
                            "timestamp_floor_utc('1d', \"my ts\", '1970-01-01T01:30:00.000000Z'::timestamp, '+00:00', 'UTC')",
                            "1.0", "2.0", "6.0", "8.0"
                    },
                    // 01:30 in Berlin is 00:30Z in January
                    {
                            "'01:30' 'Europe/Berlin'",
                            "timestamp_floor_utc('1d', \"my ts\", '1970-01-01T01:30:00.000000Z'::timestamp, '+00:00', 'Europe/Berlin')",
                            "1.0", "3.0", "4.0", "12.0"
                    },
            };
            for (int i = 0; i < cases.length; i++) {
                execute(String.format(PREFIX, "lv" + i) + "SELECT \"my ts\", sym, sum(x) OVER w a FROM d "
                        + "WINDOW w AS (PARTITION BY sym ORDER BY \"my ts\" ANCHOR DAILY " + cases[i][0] + ")");
                assertAnchorText("lv" + i, cases[i][1]);
            }
            try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                execute("""
                        INSERT INTO d VALUES
                        ('2024-01-01T01:00:00.000000Z', 'a', 1),
                        ('2024-01-01T03:00:00.000000Z', 'a', 2),
                        ('2024-01-02T01:00:00.000000Z', 'a', 4),
                        ('2024-01-02T03:00:00.000000Z', 'a', 8)""");
                drainWalQueue();
                for (int i = 0; i < cases.length; i++) {
                    driveSeedToCompletion(job, "lv" + i);
                }
                driveRefreshToQuiescence(job);
                for (int i = 0; i < cases.length; i++) {
                    assertNoRefreshFaults("lv" + i);
                    assertQuery("SELECT \"my ts\", a FROM lv" + i + " ORDER BY \"my ts\"")
                            .noLeakCheck()
                            .expectSize()
                            .timestamp("my ts")
                            .returns("my ts\ta\n"
                                    + "2024-01-01T01:00:00.000000Z\t" + cases[i][2] + "\n"
                                    + "2024-01-01T03:00:00.000000Z\t" + cases[i][3] + "\n"
                                    + "2024-01-02T01:00:00.000000Z\t" + cases[i][4] + "\n"
                                    + "2024-01-02T03:00:00.000000Z\t" + cases[i][5] + "\n");
                }
            }
        });
    }

    @Test
    public void testAnAnchorOnAQuotedNameKeepsItsQuotes() throws Exception {
        // The anchor steps from 1 to 2 between the first two rows, so the sums are 1, then 2 and 2 + 4.
        assertMemoryLeak(() -> {
            for (int i = 0; i < NAMES.length; i++) {
                final String quoted = '"' + NAMES[i] + '"';
                execute("CREATE TABLE t" + i + " (ts TIMESTAMP, sym SYMBOL, x INT, " + quoted + " LONG) TIMESTAMP(ts) PARTITION BY DAY WAL");
                execute(String.format(PREFIX, "lv" + i) + "SELECT ts, sym, " + quoted + ", sum(x) OVER w a FROM t" + i
                        + " WINDOW w AS (PARTITION BY sym ORDER BY ts ANCHOR EXPRESSION " + quoted + ")");
                assertAnchorText("lv" + i, quoted);
            }
            try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                for (int i = 0; i < NAMES.length; i++) {
                    execute("INSERT INTO t" + i + """
                             VALUES
                            ('2024-01-01T00:00:00.000000Z', 'a', 1, 1),
                            ('2024-01-01T00:00:01.000000Z', 'a', 2, 2),
                            ('2024-01-01T00:00:02.000000Z', 'a', 4, 2)""");
                }
                drainWalQueue();
                for (int i = 0; i < NAMES.length; i++) {
                    driveSeedToCompletion(job, "lv" + i);
                }
                driveRefreshToQuiescence(job);
                for (int i = 0; i < NAMES.length; i++) {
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
            }
        });
    }

    @Test
    public void testAnAnchorOnAQuotedNameKeepsItsColumnAfterARestart() throws Exception {
        // Without its quotes, "l l" reads back as the column l, which steps where "l l" does not.
        assertMemoryLeak(() -> {
            execute("CREATE TABLE base (ts TIMESTAMP, sym SYMBOL, x INT, \"l l\" LONG, l LONG) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute(String.format(PREFIX, "lv") + "SELECT ts, sym, \"l l\", l, sum(x) OVER w a FROM base "
                    + "WINDOW w AS (PARTITION BY sym ORDER BY ts ANCHOR EXPRESSION \"l l\")");
            try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                execute("""
                        INSERT INTO base VALUES
                        ('2024-01-01T00:00:00.000000Z', 'a', 1, 1, 7),
                        ('2024-01-01T00:00:01.000000Z', 'a', 2, 2, 7),
                        ('2024-01-01T00:00:02.000000Z', 'a', 4, 2, 8)""");
                drainWalQueue();
                driveSeedToCompletion(job, "lv");
                driveRefreshToQuiescence(job);
                assertNoRefreshFaults("lv");
            }
            restartLiveViewsAndRecover();
            assertAnchorText("lv", "\"l l\"");
            try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                execute("""
                        INSERT INTO base VALUES
                        ('2024-01-01T00:00:03.000000Z', 'a', 8, 2, 8),
                        ('2024-01-01T00:00:04.000000Z', 'a', 16, 3, 8)""");
                drainWalQueue();
                driveRefreshToQuiescence(job);
                assertNoRefreshFaults("lv");
            }
            assertQuery("SELECT ts, \"l l\", l, a FROM lv ORDER BY ts")
                    .noLeakCheck()
                    .expectSize()
                    .timestamp("ts")
                    .returns("""
                            ts\tl l\tl\ta
                            2024-01-01T00:00:00.000000Z\t1\t7\t1.0
                            2024-01-01T00:00:01.000000Z\t2\t7\t2.0
                            2024-01-01T00:00:02.000000Z\t2\t8\t6.0
                            2024-01-01T00:00:03.000000Z\t2\t8\t14.0
                            2024-01-01T00:00:04.000000Z\t3\t8\t16.0
                            """);
        });
    }

    private void assertAnchorText(String viewName, String expected) {
        final LiveViewInstance instance = engine.getLiveViewRegistry().getViewInstance(viewName);
        Assert.assertNotNull(viewName, instance);
        Assert.assertEquals(viewName, expected, instance.getDefinition().getAnchorSpec().anchorExpressionSql);
    }
}
