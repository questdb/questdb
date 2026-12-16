/*******************************************************************************
 *     ___                  _   ____  ____
 *    / _ \ _   _  ___  ___| |_|  _ \| __ )
 *   | | | | | | |/ _ \/ __| __| | | |  _ \
 *   | |_| | |_| |  __/\__ \ |_| |_| | |_) |
 *    \__\_\\__,_|\___||___/\__|____/|____/
 *
 *  Copyright (c) 2014-2019 Appsicle
 *  Copyright (c) 2019-2024 QuestDB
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
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.ColumnTypes;
import io.questdb.cairo.TableReader;
import io.questdb.cairo.lv.LiveViewCheckpointRepairPlan;
import io.questdb.cairo.lv.LiveViewInstance;
import io.questdb.cairo.lv.LiveViewRefreshJob;
import io.questdb.griffin.engine.window.WindowFunction;
import io.questdb.std.LongList;
import io.questdb.std.ObjList;
import org.junit.After;
import org.junit.Assert;
import org.junit.Before;
import org.junit.Test;

/**
 * Views over the bounded-frame statistical functions, partitioned by anything but one SYMBOL column. Every function class
 * holds its own copy of the partition key's column types, by which checkpoints write and read the keys. Each test commits
 * rows, restarts, commits late rows and restarts again, and compares the view's printed rows with the plain window query
 * after every step, so equal means equal bits. Rows come one a second, one partition after the other, two per partition in
 * a commit, and every commit seals one checkpoint.
 */
public class LiveViewCheckpointStatFrameKeyTest extends AbstractLiveViewTest {
    // Function, frame, class. %d is three times the number of partitions, so a frame holds about four rows.
    private static final String[][] CALLS = {
            {"stddev_samp(px)", "RANGE BETWEEN '%d' SECOND PRECEDING AND CURRENT ROW", "StdDevOverPartitionRangeFrameFunction"},
            {"var_pop(px)", "ROWS BETWEEN 4 PRECEDING AND CURRENT ROW", "StdDevOverPartitionRowsFrameFunction"},
            {"corr(px, qty)", "RANGE BETWEEN '%d' SECOND PRECEDING AND '1' SECOND PRECEDING", "BivarStatOverPartitionRangeFrameFunction"},
            {"covar_samp(px, qty)", "ROWS BETWEEN 5 PRECEDING AND 1 PRECEDING", "BivarStatOverPartitionRowsFrameFunction"},
            {"ksum(dy)", "RANGE BETWEEN '%d' SECOND PRECEDING AND CURRENT ROW", "KSumOverPartitionRangeFrameFunction"},
    };
    // Column, type, value of most partitions, value of the one partition that differs in this column alone, type in a
    // checkpoint: a live view keys a SYMBOL by its string.
    private static final String[][] KEY_COLUMNS = {
            {"sym", "SYMBOL", "'S0'", "'S1'", "STRING"},
            {"s", "STRING", "'st'", "''", "STRING"},
            {"c", "CHAR", "'x'", "'y'", "CHAR"},
            {"b", "BOOLEAN", "true", "false", "BOOLEAN"},
            {"b8", "BYTE", "1", "-1", "BYTE"},
            {"b16", "SHORT", "1", "-1", "SHORT"},
            {"i", "INT", "1", "-2_147_483_647", "INT"},
            {"ip", "IPv4", "'10.0.0.1'", "'255.255.255.255'", "IPv4"},
            {"f", "FLOAT", "1.5", "-1.5", "FLOAT"},
            {"l", "LONG", "5_000_000_000", "-9_223_372_036_854_775_807", "LONG"},
            {"dt", "DATE", "'2026-01-01'", "'1969-12-31T23:59:59.999Z'", "DATE"},
            {"t", "TIMESTAMP", "'2026-01-01'", "'1969-12-31T23:59:59.999999Z'", "TIMESTAMP"},
            {"tn", "TIMESTAMP_NS", "'2026-01-01'", "'1969-12-31T23:59:59.999999999Z'", "TIMESTAMP_NS"},
            {"d", "DOUBLE", "0.1", "1e300", "DOUBLE"},
            {"g5", "GEOHASH(1c)", "#u", "#v", "GEOHASH(1c)"},
            {"g10", "GEOHASH(2c)", "#u3", "#u4", "GEOHASH(2c)"},
            {"g20", "GEOHASH(4c)", "#u33d", "#u33e", "GEOHASH(4c)"},
            {"g40", "GEOHASH(8c)", "#u33d8b12", "#u33d8b13", "GEOHASH(8c)"},
    };
    // A view of all the calls and one of ksum alone.
    private static final String[] KEY_PAIR_VIEWS = {"lv", "lv_ksum"};
    private static final String LOCALIZED = "localized rebuild/null";
    private static final String RESUME = "resume from anchor/incomplete dependency";
    private int second;

    @After
    public void resetClock() {
        setCurrentMicros(-1);
    }

    @Before
    public void setUpCadence() {
        setProperty(PropertyKey.CAIRO_LIVE_VIEW_CHECKPOINT_ROWS, 1);
        setCurrentMicros(0);
        second = 0;
    }

    @Test
    public void testCompositeSymbolKey() throws Exception {
        assertMemoryLeak(() -> {
            final String[] partitions = {"'S0', 'X0'", "'S0', 'X1'", "'S1', 'X0'", "'S1', null", "null, 'X1'", "null, null"};
            final String[] selects = assertKeyPair(partitions);
            // S0 trades on both exchanges at one timestamp: in one commit at 00:02:00, then by a late X1 row that joins
            // the X0 row of 00:01:12. Nothing may take the two for duplicates of each other.
            try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                Assert.assertEquals(120, second);
                final StringBuilder tie = new StringBuilder();
                appendRow(tie, 120_000_000L, partitions[0], 120);
                appendRow(tie, 120_000_000L, partitions[1], 121);
                second++;
                execute(tie.toString());
                driveRefreshToQuiescence(job);
                assertViews("tie", KEY_PAIR_VIEWS, selects, null);
                final StringBuilder lateTie = new StringBuilder();
                appendRow(lateTie, 72_000_000L, partitions[1], 122);
                execute(lateTie.toString());
                driveRefreshToQuiescence(job);
                assertViews("late tie", KEY_PAIR_VIEWS, selects, RESUME);
            }
            restart(KEY_PAIR_VIEWS);
            try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                commit(job, partitions);
                assertViews("ties + restart", KEY_PAIR_VIEWS, selects, null);
            }
            for (String view : KEY_PAIR_VIEWS) {
                assertQuery("SELECT ts, sym, exchange FROM " + view + " WHERE ts IN ('2026-01-01T00:01:12', '2026-01-01T00:02:00') ORDER BY ts, sym, exchange")
                        .noLeakCheck()
                        .timestamp("ts")
                        .returns("""
                                ts\tsym\texchange
                                2026-01-01T00:01:12.000000Z\tS0\tX0
                                2026-01-01T00:01:12.000000Z\tS0\tX1
                                2026-01-01T00:02:00.000000Z\tS0\tX0
                                2026-01-01T00:02:00.000000Z\tS0\tX1
                                """);
                // A view keyed by one SYMBOL carries the dedup keys (ts, sym), on which a repair may upsert its rows.
                // Here they would name two rows.
                try (TableReader reader = engine.getReader(view)) {
                    for (int i = 0, n = reader.getMetadata().getColumnCount(); i < n; i++) {
                        Assert.assertFalse(view + "." + reader.getMetadata().getColumnName(i), reader.getMetadata().isDedupKey(i));
                    }
                }
            }
        });
    }

    @Test
    public void testCompositeSymbolKeyCopiedAside() throws Exception {
        // Without the isolated repair runtime a localized rebuild first copies every partition's state aside in memory,
        // which keys it by the same types. Only a ksum view rebuilds locally.
        setProperty(PropertyKey.CAIRO_LIVE_VIEW_CHECKPOINT_REPAIR_ISOLATED_RUNTIME_ENABLED, "false");
        assertMemoryLeak(() -> {
            final String[] partitions = {"'S0', 'X0'", "'S0', 'X1'", "'S1', 'X0'", "'S1', null", "null, 'X1'", "null, null"};
            createBase("sym SYMBOL, exchange SYMBOL");
            final String[] selects = {"SELECT ts, sym, exchange, " + call(4, "sym, exchange", partitions.length) + " AS v4 FROM fx"};
            final String[] views = {"lv_ksum"};
            createView(views[0], selects[0]);
            try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                for (int i = 0; i < 8; i++) {
                    commit(job, partitions);
                }
                assertViews("in order", views, selects, null);
                setProperty(PropertyKey.CAIRO_LIVE_VIEW_CHECKPOINT_REPAIR_REPLAY_MAX_ROWS, 1);
                insertLate(partitions, 6, 0);
                driveUntilParked(job, views[0]);
                Assert.assertTrue(engine.getLiveViewRegistry().getViewInstance(views[0]).getSuspendedRepair().getOverlay().isCaptured());
                setProperty(PropertyKey.CAIRO_LIVE_VIEW_CHECKPOINT_REPAIR_REPLAY_MAX_ROWS, 1_000_000);
                driveRefreshToQuiescence(job);
                assertViews("copied aside", views, selects, LOCALIZED);
                commit(job, partitions);
                assertViews("copied aside + in order", views, selects, null);
            }
        });
    }

    @Test
    public void testCompositeSymbolKeyWithUniqueFirstColumn() throws Exception {
        // One exchange per symbol: keys cut to their first column stay distinct, so no restore would refuse them.
        assertMemoryLeak(() -> assertKeyPair(new String[]{"'S0', 'X0'", "'S1', 'X1'", "'S2', 'X2'"}));
    }

    @Test
    public void testEveryKeyType() throws Exception {
        assertMemoryLeak(() -> {
            final int n = KEY_COLUMNS.length;
            final StringBuilder ddl = new StringBuilder();
            final StringBuilder key = new StringBuilder();
            final StringBuilder types = new StringBuilder("[");
            final String[] partitions = new String[n + 2];
            for (int p = 0; p < partitions.length; p++) {
                final StringBuilder sb = new StringBuilder();
                for (int j = 0; j < n; j++) {
                    sb.append(j > 0 ? ", " : "").append(p == n + 1 ? "null" : KEY_COLUMNS[j][j == p ? 3 : 2]);
                }
                partitions[p] = sb.toString();
            }
            for (int j = 0; j < n; j++) {
                ddl.append(j > 0 ? ", " : "").append(KEY_COLUMNS[j][0]).append(' ').append(KEY_COLUMNS[j][1]);
                key.append(j > 0 ? ", " : "").append(KEY_COLUMNS[j][0]);
                types.append(j > 0 ? ", " : "").append(KEY_COLUMNS[j][4]);
            }
            types.append(']');
            createBase(ddl.toString());
            final String k = key.toString();
            final String[] keys = {k, k, k, k, k};
            final String select = select(k, partitions.length, keys);
            createView("lv", select);
            run(partitions, new String[]{"lv"}, new String[]{select}, new String[][]{
                    {types.toString(), types.toString(), types.toString(), types.toString(), types.toString()}
            });
        });
    }

    @Test
    public void testKeyPerWindow() throws Exception {
        // The generator collects every window's key types in one list that it reuses, and the last window's key differs
        // from all the others: a function that kept the list instead of a copy would end up with that key's types. RANGE
        // functions of one view must share their key.
        assertMemoryLeak(() -> {
            createBase("sym SYMBOL, exchange SYMBOL, i INT, l LONG, s STRING");
            final String[] partitions = {
                    "'S0', 'X0', 1, 5_000_000_000, 'st'",
                    "'S0', 'X1', 1, 5_000_000_001, ''",
                    "'S1', 'X0', -1, 5_000_000_000, null",
                    "'S1', 'X1', null, null, 'st'",
                    "null, 'X0', -1, 5_000_000_001, ''",
            };
            final String select = select("sym, exchange, i, l, s", partitions.length,
                    "i, sym", "l", "i, sym", "s, l % 2, exchange", "i, sym")
                    .replace(" FROM fx", ", avg(dy) OVER (PARTITION BY exchange ORDER BY ts ROWS BETWEEN 3 PRECEDING AND CURRENT ROW) AS v5 FROM fx");
            createView("lv", select);
            run(partitions, new String[]{"lv"}, new String[]{select}, new String[][]{
                    {"[INT, STRING]", "[LONG]", "[INT, STRING]", "[STRING, LONG, STRING]", "[INT, STRING]"}
            });
        });
    }

    @Test
    public void testUnsupportedKeyTypeAnywhereInTheKeyIsRejected() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE fx (ts TIMESTAMP, sym SYMBOL, u UUID, v VARCHAR, l256 LONG256, d8 DECIMAL(2, 0), d16 DECIMAL(4, 0), d32 DECIMAL(9, 2), d64 DECIMAL(18, 2), "
                    + "d128 DECIMAL(38, 2), d256 DECIMAL(76, 2), arr DOUBLE[], bin BINARY, px DOUBLE, qty DOUBLE, dy DOUBLE) TIMESTAMP(ts) PARTITION BY DAY WAL");
            for (String col : new String[]{"u", "v", "l256", "d8", "d16", "d32", "d64", "d128", "d256", "arr", "bin"}) {
                for (String key : new String[]{col, "sym, " + col, col + ", sym"}) {
                    for (String[] call : CALLS) {
                        final String sql = "CREATE LIVE VIEW lv FLUSH EVERY 1s START FROM NOW AS SELECT ts, sym, "
                                + call[0] + " OVER (PARTITION BY " + key + " ORDER BY ts " + String.format(call[1], 10) + ") AS v FROM fx";
                        final String fn = call[0].substring(0, call[0].indexOf('('));
                        assertExceptionNoLeakCheck(sql, sql.indexOf("lv "),
                                "live view select cannot use window function " + fn + "(); incremental snapshot is not supported for this function yet");
                    }
                }
            }
        });
    }

    private static void appendRow(StringBuilder sql, long micros, String key, int n) {
        sql.append(sql.isEmpty() ? "INSERT INTO fx VALUES (" : ", (").append("'2026-01-01'::TIMESTAMP + ").append(micros).append("L, ")
                .append(key).append(", ")
                .append(n % 11 == 5 ? "null" : Double.toString(100 + (n * 37 % 101) * 0.01)).append(", ")
                .append(n % 13 == 7 ? "null" : Double.toString(10 + (n * 53 % 97) * 0.1)).append(", ")
                .append(n % 17 == 9 ? "null" : Double.toString((n * 29 % 64) * 0.25)).append(')');
    }

    private static String call(int call, String key, int partitions) {
        return CALLS[call][0] + " OVER (PARTITION BY " + key + " ORDER BY ts " + String.format(CALLS[call][1], 3 * partitions) + ")";
    }

    private static String select(String keyColumns, int partitions, String... keys) {
        final StringBuilder sql = new StringBuilder("SELECT ts, ").append(keyColumns);
        for (int i = 0; i < CALLS.length; i++) {
            sql.append(", ").append(call(i, keys[i], partitions)).append(" AS v").append(i);
        }
        return sql.append(" FROM fx").toString();
    }

    private static String typeNames(ColumnTypes types) {
        final StringBuilder sb = new StringBuilder("[");
        for (int i = 0, n = types.getColumnCount(); i < n; i++) {
            sb.append(i > 0 ? ", " : "").append(ColumnType.nameOf(types.getColumnType(i)));
        }
        return sb.append(']').toString();
    }

    // Returns the selects of KEY_PAIR_VIEWS.
    private String[] assertKeyPair(String[] partitions) throws Exception {
        createBase("sym SYMBOL, exchange SYMBOL");
        final String key = "sym, exchange";
        final String select = select(key, partitions.length, key, key, key, key, key);
        final String ksum = "SELECT ts, sym, exchange, " + call(4, key, partitions.length) + " AS v4 FROM fx";
        final String[] selects = {select, ksum};
        for (int i = 0; i < selects.length; i++) {
            createView(KEY_PAIR_VIEWS[i], selects[i]);
        }
        final String t = "[STRING, STRING]";
        run(partitions, KEY_PAIR_VIEWS, selects, new String[][]{{t, t, t, t, t}, {null, null, null, null, t}});
        return selects;
    }

    // keyTypes holds the key types of each of CALLS, null where the view lacks the function.
    private void assertFunctions(String view, String[] keyTypes) {
        final ObjList<WindowFunction> functions = unwrapWindowFunctions(engine.getLiveViewRegistry().getViewInstance(view));
        int f = 0;
        for (int c = 0; c < CALLS.length; c++) {
            if (keyTypes[c] != null) {
                final WindowFunction function = functions.getQuick(f++);
                Assert.assertEquals(CALLS[c][2], function.getClass().getSimpleName());
                Assert.assertEquals(CALLS[c][0], keyTypes[c], typeNames(function.getCheckpointKeyColumnTypes()));
            }
        }
    }

    // lateRoute is the route and denial of the late row's repair: a stat view resumes from the root below the late row, a
    // ksum view rebuilds around it. Null after an in-order commit.
    private void assertViews(String step, String[] views, String[] selects, String lateRoute) throws Exception {
        for (int i = 0; i < views.length; i++) {
            // Columns 2 and 3 are key columns: they order the rows of one timestamp.
            assertViewPrintsLikePlain("SELECT * FROM " + views[i] + " ORDER BY 1, 2, 3", "(" + selects[i] + ") ORDER BY 1, 2, 3", "ts");
            assertNoRefreshFaults(views[i]);
            final LiveViewInstance instance = engine.getLiveViewRegistry().getViewInstance(views[i]);
            Assert.assertEquals(step, 0, instance.getCheckpointSealFailures());
            if (lateRoute != null) {
                Assert.assertEquals(step, "lv_ksum".equals(views[i]) ? LOCALIZED : RESUME,
                        LiveViewCheckpointRepairPlan.dispositionName(instance.getCheckpointRepairLastDisposition(), instance.getCheckpointRepairLastDenialReason())
                                + "/" + LiveViewCheckpointRepairPlan.denialReasonName(instance.getCheckpointRepairLastDenialReason()));
            }
        }
    }

    private void commit(LiveViewRefreshJob job, String[] partitions) throws Exception {
        final StringBuilder sql = new StringBuilder();
        for (int i = 0; i < 2 * partitions.length; i++) {
            appendRow(sql, second * 1_000_000L, partitions[second % partitions.length], second);
            second++;
        }
        execute(sql.toString());
        driveRefreshToQuiescence(job);
    }

    private void commitLate(LiveViewRefreshJob job, String[] partitions, int round, int partition) throws Exception {
        insertLate(partitions, round, partition);
        driveRefreshToQuiescence(job);
    }

    private void createBase(String keyColumns) throws Exception {
        execute("CREATE TABLE fx (ts TIMESTAMP, " + keyColumns + ", px DOUBLE, qty DOUBLE, dy DOUBLE) TIMESTAMP(ts) PARTITION BY DAY WAL");
    }

    private void createView(String name, String select) throws Exception {
        execute("CREATE LIVE VIEW " + name + " FLUSH EVERY 100ms START FROM BEGINNING AS " + select);
    }

    private void insertLate(String[] partitions, int round, int partition) throws Exception {
        final StringBuilder sql = new StringBuilder();
        appendRow(sql, (round * partitions.length + partition) * 1_000_000L + 500_000L, partitions[partition], 1 + round);
        execute(sql.toString());
    }

    private void run(String[] partitions, String[] views, String[] selects, String[][] keyTypes) throws Exception {
        try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
            for (int i = 0; i < 6; i++) {
                commit(job, partitions);
            }
            assertViews("in order", views, selects, null);
            // One checkpoint per commit, so a restart has a newest one to miss.
            for (String view : views) {
                Assert.assertEquals(6, checkpointTimelineIds(engine.getLiveViewRegistry().getViewInstance(view)).size());
            }
        }
        restart(views);
        try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
            commit(job, partitions);
            assertViews("restart + 1", views, selects, null);
            commit(job, partitions);
            assertViews("restart + 2", views, selects, null);
            commitLate(job, partitions, 6, 0);
            assertViews("late 1", views, selects, RESUME);
            commitLate(job, partitions, 8, 1);
            assertViews("late 2", views, selects, RESUME);
            commit(job, partitions);
            assertViews("late + in order", views, selects, null);
        }
        restart(views);
        try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
            commit(job, partitions);
            assertViews("second restart", views, selects, null);
            // Last, so that a wrong list of types first shows as what it does to the rows.
            for (int i = 0; i < views.length; i++) {
                assertFunctions(views[i], keyTypes[i]);
            }
        }
    }

    private void restart(String[] views) {
        restartLiveViewsAndRecover();
        for (String view : views) {
            assertRestoredFromTimeline(view);
            final LiveViewInstance instance = engine.getLiveViewRegistry().getViewInstance(view);
            final LongList ids = checkpointTimelineIds(instance);
            Assert.assertEquals("the newest checkpoint must restore", ids.getLast(), instance.getCheckpointRestoreCheckpointId());
        }
    }
}
