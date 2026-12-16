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

import io.questdb.cairo.lv.LiveViewRefreshJob;
import io.questdb.cairo.lv.LiveViewRefreshSqlExecutionContext;
import io.questdb.griffin.CompiledQuery;
import io.questdb.griffin.SqlCompiler;
import io.questdb.griffin.SqlException;
import io.questdb.std.Chars;
import io.questdb.std.Misc;
import io.questdb.std.datetime.microtime.MicrosFormatUtils;
import org.junit.Assert;
import org.junit.Test;

/**
 * Live views must be a pure deterministic function of the base table so that seeding, crash
 * recovery, localized O3 repair, checkpoint replay, and symmetric replica refresh all converge on
 * identical rows. Date-variable TICK literals are rejected at CREATE and refresh recompile, and
 * date-variable row values in {@code ts IN <col>} act as NULL during refresh instead of resolving
 * against epoch 0 ({@code 1970-01-01}).
 */
public class LiveViewTickExprTest extends AbstractLiveViewTest {

    private static final long CLOCK_2024_01_02 = MicrosFormatUtils.parseTimestamp("2024-01-02T12:00:00.000000Z");

    @Test
    public void testCreateLiveViewRejectsDateVariableLiterals() throws Exception {
        assertMemoryLeak(() -> {
            setCurrentMicros(CLOCK_2024_01_02);
            execute("CREATE TABLE base (ts TIMESTAMP, ts2 TIMESTAMP, x INT) TIMESTAMP(ts) PARTITION BY DAY WAL");
            final String prefix = "CREATE LIVE VIEW lv_bad FLUSH EVERY 100ms START FROM BEGINNING AS "
                    + "SELECT ts, x, count(*) OVER (PARTITION BY 0 ORDER BY ts ROWS BETWEEN 1000000 PRECEDING AND CURRENT ROW) AS rn "
                    + "FROM base WHERE ";
            final String[][] cases = {
                    {"ts IN '$today'", "$today"},
                    {"ts IN '$now' AND ts IN '2024-01-01' AND ts IN '2024-01-02'", "$now"},
                    {"ts NOT IN '$now' AND ts IN '2024-01-01' AND ts IN '2024-01-02'", "$now"},
                    {"ts != '$tomorrow' AND ts IN '2024-01-01' AND ts IN '2024-01-02'", "$tomorrow"},
                    {"ts2 IN '$today'", "$today"},
                    {"ts2 NOT IN '$now - 1h..$now'", "$now"},
                    {"ts2 IN '$TODAY'", "$today"},
                    {"ts IN '$yesterday' OR x < 0", "$yesterday"},
                    {"timestamp_floor('h', ts) IN '$tomorrow'", "$tomorrow"},
                    {"ts2 IN concat('$', 'today')", "$today"}
            };
            for (String[] c : cases) {
                final String sql = prefix + c[0];
                try {
                    execute(sql);
                    Assert.fail("CREATE LIVE VIEW must reject date-variable literal: " + sql);
                } catch (SqlException e) {
                    Assert.assertTrue(
                            "unexpected error [sql=" + sql + ", msg=" + e.getFlyweightMessage() + ']',
                            Chars.contains(e.getFlyweightMessage(), "non-deterministic function cannot be used in live view: " + c[1])
                    );
                }
            }
            Assert.assertNull(engine.getTableTokenIfExists("lv_bad"));
        });
    }

    @Test
    public void testRefreshContextRecompileRejectsDateVariableLiteral() throws Exception {
        assertMemoryLeak(() -> {
            setCurrentMicros(CLOCK_2024_01_02);
            execute("CREATE TABLE base (ts TIMESTAMP, ts2 TIMESTAMP, x INT) TIMESTAMP(ts) PARTITION BY DAY WAL");
            try (LiveViewRefreshSqlExecutionContext ctx = new LiveViewRefreshSqlExecutionContext(engine, 0)) {
                ctx.setLiveViewCompile(true);
                try (SqlCompiler compiler = engine.getSqlCompiler()) {
                    for (String where : new String[]{
                            "ts2 IN '$today'",
                            "ts IN '$now - 1h..$now' OR x < 0",
                            "ts IN '$now' AND ts IN '2024-01-01' AND ts IN '2024-01-02'",
                            "ts NOT IN '$now' AND ts IN '2024-01-01' AND ts IN '2024-01-02'",
                            "ts != '$tomorrow' AND ts IN '2024-01-01' AND ts IN '2024-01-02'"
                    }) {
                        CompiledQuery cq = null;
                        try {
                            cq = compiler.compile(
                                    "SELECT ts, x, count(*) OVER (PARTITION BY 0 ORDER BY ts ROWS BETWEEN 100 PRECEDING AND CURRENT ROW) AS rn FROM base WHERE " + where,
                                    ctx
                            );
                            Misc.free(cq.getRecordCursorFactory());
                            Assert.fail("refresh recompile must reject date-variable literal: " + where);
                        } catch (SqlException e) {
                            Assert.assertTrue(
                                    "unexpected error [msg=" + e.getFlyweightMessage() + ']',
                                    Chars.contains(e.getFlyweightMessage(), "non-deterministic function cannot be used in live view: ")
                            );
                        }
                    }
                } finally {
                    ctx.setLiveViewCompile(false);
                }
            }
        });
    }

    @Test
    public void testRowValueDateVariableActsAsNullInLiveViewSeedAndIncrementalRefresh() throws Exception {
        assertMemoryLeak(() -> {
            setCurrentMicros(CLOCK_2024_01_02);
            execute("CREATE TABLE base (ts TIMESTAMP, s STRING, vc VARCHAR) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("""
                    INSERT INTO base VALUES
                    ('1970-01-01T01:00:00.000000Z', '$today', '$today'),
                    ('2024-01-02T01:00:00.000000Z', '$today', '$today'),
                    ('2024-01-02T02:00:00.000000Z', '2024-01-02', '2024-01-02')
                    """);
            drainWalQueue();

            execute("CREATE LIVE VIEW lv_in FLUSH EVERY 100ms START FROM BEGINNING AS "
                    + "SELECT ts, s, count(*) OVER (PARTITION BY 0 ORDER BY ts ROWS BETWEEN 1000000 PRECEDING AND CURRENT ROW) AS rn "
                    + "FROM base WHERE ts IN s");
            execute("CREATE LIVE VIEW lv_not_in FLUSH EVERY 100ms START FROM BEGINNING AS "
                    + "SELECT ts, s, count(*) OVER (PARTITION BY 0 ORDER BY ts ROWS BETWEEN 1000000 PRECEDING AND CURRENT ROW) AS rn "
                    + "FROM base WHERE ts NOT IN s");
            execute("CREATE LIVE VIEW lv_vc FLUSH EVERY 100ms START FROM BEGINNING AS "
                    + "SELECT ts, vc, count(*) OVER (PARTITION BY 0 ORDER BY ts ROWS BETWEEN 1000000 PRECEDING AND CURRENT ROW) AS rn "
                    + "FROM base WHERE ts IN vc");

            execute("CREATE TABLE base_inc (ts TIMESTAMP, s STRING) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("CREATE LIVE VIEW lv_inc FLUSH EVERY 100ms START FROM NOW AS "
                    + "SELECT ts, s, count(*) OVER (PARTITION BY 0 ORDER BY ts ROWS BETWEEN 1000000 PRECEDING AND CURRENT ROW) AS rn "
                    + "FROM base_inc WHERE ts IN s");

            try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                driveSeedToCompletion(job, "lv_in");
                driveSeedToCompletion(job, "lv_not_in");
                driveSeedToCompletion(job, "lv_vc");
                driveRefreshToQuiescence(job);

                // Incremental batch containing both epoch and clock-day date-variable rows plus a static row.
                execute("""
                        INSERT INTO base VALUES
                        ('1970-01-01T03:00:00.000000Z', '$now - 1h..$now', '$now - 1h..$now'),
                        ('2024-01-02T13:00:00.000000Z', '[2024-01-02, $today]', '[2024-01-02, $today]'),
                        ('2024-01-02T14:00:00.000000Z', '2024-01-02', '2024-01-02')
                        """);
                execute("""
                        INSERT INTO base_inc VALUES
                        ('1970-01-01T03:00:00.000000Z', '$today'),
                        ('2024-01-02T13:00:00.000000Z', '$today'),
                        ('2024-01-02T14:00:00.000000Z', '2024-01-02')
                        """);
                drainWalQueue();
                driveRefreshToQuiescence(job);
            }

            assertQuery("SELECT view_name, view_status FROM live_views() ORDER BY view_name")
                    .noLeakCheck()
                    .inferRandomAccess()
                    .sizeMayVary()
                    .returns("""
                            view_name\tview_status
                            lv_in\tactive
                            lv_inc\tactive
                            lv_not_in\tactive
                            lv_vc\tactive
                            """);

            for (String lv : new String[]{"lv_in", "lv_inc", "lv_not_in", "lv_vc"}) {
                assertNoRefreshFaults(lv);
            }

            // Only static '2024-01-02' rows match; no 1970-01-01 matches are fabricated.
            assertQuery("SELECT ts, s, rn FROM lv_in ORDER BY ts")
                    .noLeakCheck()
                    .timestamp("ts")
                    .expectSize()
                    .returns("""
                            ts\ts\trn
                            2024-01-02T02:00:00.000000Z\t2024-01-02\t1
                            2024-01-02T14:00:00.000000Z\t2024-01-02\t2
                            """);
            assertQuery("SELECT ts, vc, rn FROM lv_vc ORDER BY ts")
                    .noLeakCheck()
                    .timestamp("ts")
                    .expectSize()
                    .returns("""
                            ts\tvc\trn
                            2024-01-02T02:00:00.000000Z\t2024-01-02\t1
                            2024-01-02T14:00:00.000000Z\t2024-01-02\t2
                            """);
            assertQuery("SELECT ts, s, rn FROM lv_inc ORDER BY ts")
                    .noLeakCheck()
                    .timestamp("ts")
                    .expectSize()
                    .returns("""
                            ts\ts\trn
                            2024-01-02T14:00:00.000000Z\t2024-01-02\t1
                            """);
            // NOT IN is the exact negation of IN: all date-variable rows pass.
            assertQuery("SELECT ts, s, rn FROM lv_not_in ORDER BY ts")
                    .noLeakCheck()
                    .timestamp("ts")
                    .expectSize()
                    .returns("""
                            ts\ts\trn
                            1970-01-01T01:00:00.000000Z\t$today\t1
                            1970-01-01T03:00:00.000000Z\t$now - 1h..$now\t2
                            2024-01-02T01:00:00.000000Z\t$today\t3
                            2024-01-02T13:00:00.000000Z\t[2024-01-02, $today]\t4
                            """);

            // User's own SELECT still resolves '$today' against the query clock (2024-01-02).
            assertQuery("SELECT ts, s, count(*) OVER (PARTITION BY 0 ORDER BY ts ROWS BETWEEN 1000000 PRECEDING AND CURRENT ROW) AS rn FROM base_inc WHERE ts IN s")
                    .noLeakCheck()
                    .noRandomAccess()
                    .timestamp("ts")
                    .sizeMayVary()
                    .returns("""
                            ts\ts\trn
                            2024-01-02T13:00:00.000000Z\t$today\t1
                            2024-01-02T14:00:00.000000Z\t2024-01-02\t2
                            """);
        });
    }
}
