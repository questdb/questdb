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

package io.questdb.test.griffin;

import io.questdb.PropertyKey;
import io.questdb.cairo.CairoException;
import io.questdb.cairo.SqlJitMode;
import io.questdb.cairo.TableToken;
import io.questdb.cairo.security.ReadOnlySecurityContext;
import io.questdb.cairo.view.ViewDefinition;
import io.questdb.griffin.SqlExecutionContextImpl;
import io.questdb.jit.JitUtil;
import io.questdb.mp.WorkerPool;
import io.questdb.std.ObjList;
import io.questdb.test.AbstractCairoTest;
import io.questdb.test.mp.TestWorkerPool;
import org.junit.BeforeClass;
import org.junit.Test;

public class ParallelGroupByOverViewTest extends AbstractCairoTest {
    // 2026-12-09T12:00:00Z
    private static final long NOW_MICROS = 1_796_817_600_000_000L;
    private static final String XLON_HOURLY = """
            ts\ts
            2026-12-08T10:00:00.000000Z\t100
            2026-12-09T09:00:00.000000Z\t40
            2026-12-09T10:00:00.000000Z\t100
            """;

    @BeforeClass
    public static void setUpStatic() throws Exception {
        // JIT does not support ARM, and the plans must read the same there
        setProperty(PropertyKey.CAIRO_SQL_JIT_MODE, SqlJitMode.toString(SqlJitMode.JIT_MODE_DISABLED));
        AbstractCairoTest.setUpStatic();
    }

    @Test
    public void testCastingSubqueryKeepsItsProjection() throws Exception {
        assertMemoryLeak(() -> {
            createTrades();
            assertQuery("""
                    SELECT client, sum(volume) v
                    FROM (SELECT client, last_qty::DOUBLE AS volume FROM trades WHERE venue = 'XLON')
                    GROUP BY client ORDER BY client""")
                    .noLeakCheck()
                    .expectSize()
                    .withPlan("""
                            Encode sort light
                              keys: [client]
                                GroupBy vectorized: false
                                  keys: [client]
                                  values: [sum(volume)]
                                    VirtualRecord
                                      functions: [client,last_qty::double]
                                        Async Filter workers: 1
                                          filter: venue='XLON'
                                            PageFrame
                                                Row forward scan
                                                Frame forward scan on: trades
                            """)
                    .returns("""
                            client\tv
                            CL0\t210.0
                            CL1\t30.0
                            """);
            // a cast to the column's own type binds as a column reference
            assertQuery("""
                    SELECT client, sum(px) v
                    FROM (SELECT client, last_px::DOUBLE AS px FROM trades WHERE venue = 'XLON')
                    GROUP BY client ORDER BY client""")
                    .noLeakCheck()
                    .expectSize()
                    .withPlanContaining("GroupBy vectorized: false", "VirtualRecord\n")
                    .returns("""
                            client\tv
                            CL0\t12.5
                            CL1\t3.0
                            """);
        });
    }

    @Test
    public void testColumnsOfJoinAggregateWithTheJoin() throws Exception {
        assertMemoryLeak(() -> {
            createTrades();
            assertQuery("""
                    SELECT account, sum(volume) v
                    FROM (SELECT a.client AS account, b.last_qty AS volume FROM trades a JOIN trades b ON (exec_id))
                    GROUP BY account ORDER BY account""")
                    .noLeakCheck()
                    .expectSize()
                    .withPlanContaining("Async Hash Join Group By workers: 1", "keys: [account]", "values: [sum(b.last_qty)]")
                    .returns("""
                            account\tv
                            CL0\t230
                            CL1\t230
                            CL2\t50
                            """);
        });
    }

    @Test
    public void testColumnSelectedTwiceKeepsItsProjection() throws Exception {
        assertMemoryLeak(() -> {
            createTrades();
            execute("CREATE VIEW twice AS (SELECT client AS c1, client AS c2, last_qty FROM trades WHERE venue = 'XLON')");
            assertQuery("SELECT c1, c2, sum(last_qty) s FROM twice GROUP BY c1, c2 ORDER BY c1")
                    .noLeakCheck()
                    .expectSize()
                    .withPlanContaining("GroupBy vectorized: false", "SelectedRecord")
                    .returns("""
                            c1\tc2\ts
                            CL0\tCL0\t210
                            CL1\tCL1\t30
                            """);
            assertQuery("SELECT c1, count_distinct(c2) d, sum(last_qty) s FROM twice GROUP BY c1 ORDER BY c1")
                    .noLeakCheck()
                    .expectSize()
                    .withPlanContaining("GroupBy vectorized: false", "SelectedRecord")
                    .returns("""
                            c1\td\ts
                            CL0\t1\t210
                            CL1\t1\t30
                            """);
            assertQuery("SELECT c1, c2, sum(last_qty) s FROM twice GROUP BY ROLLUP(c1, c2) ORDER BY c1, c2")
                    .noLeakCheck()
                    .expectSize()
                    .withPlanContaining("groupingSets: true", "SelectedRecord")
                    .returns("""
                            c1\tc2\ts
                            \t\t240
                            CL0\t\t210
                            CL0\tCL0\t210
                            CL1\t\t30
                            CL1\tCL1\t30
                            """);
        });
    }

    @Test
    public void testComputedColumnOverRenamingSubquery() throws Exception {
        assertMemoryLeak(() -> {
            createTrades();
            assertQuery("""
                    SELECT account, volume * 2 doubled
                    FROM (SELECT client AS account, last_qty AS volume FROM trades WHERE venue = 'XLON')
                    WHERE volume > 50""")
                    .noLeakCheck()
                    .withPlan("""
                            VirtualRecord
                              functions: [client,last_qty*2]
                                Async Filter workers: 1
                                  filter: (venue='XLON' and 50<last_qty)
                                    PageFrame
                                        Row forward scan
                                        Frame forward scan on: trades
                            """)
                    .returns("""
                            account\tdoubled
                            CL0\t200
                            CL0\t120
                            """);
        });
    }

    @Test
    public void testDashboardViewTotalsAndBreakdowns() throws Exception {
        assertMemoryLeak(() -> {
            createTrades();
            createTradesDash();
            assertQuery("DECLARE @clients := ('CL0',) SELECT count() c, sum(size) s FROM trades_dash")
                    .noLeakCheck()
                    .expectSize()
                    .noRandomAccess()
                    .withPlan("""
                            Async Group By workers: 1
                              vectorized: false
                              values: [count(*),sum(last_qty)]
                              filter: client in [CL0]
                                PageFrame
                                    Row forward scan
                                    Interval forward scan on: trades
                                      intervals: [("2026-12-09T00:00:00.000000Z","2026-12-09T12:00:00.000000Z")]
                            """)
                    .returns("""
                            c\ts
                            4\t130
                            """);
            assertQuery("DECLARE @clients := ('CL0',) SELECT sym, sum(size) s, avg(price) p FROM trades_dash GROUP BY sym ORDER BY sym")
                    .noLeakCheck()
                    .expectSize()
                    .withPlan("""
                            Encode sort light
                              keys: [sym]
                                Async Group By workers: 1
                                  keys: [sym]
                                  values: [sum(last_qty),avg(last_px)]
                                  filter: client in [CL0]
                                    PageFrame
                                        Row forward scan
                                        Interval forward scan on: trades
                                          intervals: [("2026-12-09T00:00:00.000000Z","2026-12-09T12:00:00.000000Z")]
                            """)
                    .returns("""
                            sym\ts\tp
                            EURUSD\t50\t2.5
                            GBPUSD\t80\t4.0
                            """);
            assertQuery("""
                    DECLARE @from := '2026-12-08', @to := '2026-12-09T09:07:00Z', @clients := ('CL0', 'CL1'), @venues := ('XLON',)
                    SELECT client, sum(size) s FROM trades_dash GROUP BY client ORDER BY client""")
                    .noLeakCheck()
                    .expectSize()
                    .withPlan("""
                            Encode sort light
                              keys: [client]
                                Async Group By workers: 1
                                  keys: [client]
                                  values: [sum(last_qty)]
                                  filter: (client in [CL0,CL1] and venue in [XLON])
                                    PageFrame
                                        Row forward scan
                                        Interval forward scan on: trades
                                          intervals: [("2026-12-08T00:00:00.000000Z","2026-12-09T09:07:00.000000Z")]
                            """)
                    .returns("""
                            client\ts
                            CL0\t110
                            """);
        });
    }

    @Test
    public void testDeclaredTimestampOfTheTable() throws Exception {
        assertMemoryLeak(() -> {
            createTrades();
            final String source = "(SELECT ts, client, last_qty FROM trades WHERE venue = 'XLON') TIMESTAMP(ts)";
            assertQuery("SELECT client, sum(last_qty) v FROM " + source + " GROUP BY client ORDER BY client")
                    .noLeakCheck()
                    .expectSize()
                    .withPlan("""
                            Encode sort light
                              keys: [client]
                                Async Group By workers: 1
                                  keys: [client]
                                  values: [sum(last_qty)]
                                  filter: venue='XLON'
                                    PageFrame
                                        Row forward scan
                                        Frame forward scan on: trades
                            """)
                    .returns("""
                            client\tv
                            CL0\t210
                            CL1\t30
                            """);
            assertQuery("SELECT ts, sum(last_qty) s FROM " + source + " SAMPLE BY 1h")
                    .noLeakCheck()
                    .noRandomAccess()
                    .timestamp("ts")
                    .withPlan("""
                            Async Stream Group By workers: 1
                              keys: [ts]
                              keyFunctions: [timestamp_floor_utc('1h',ts)]
                              values: [sum(last_qty)]
                              filter: venue='XLON'
                                PageFrame
                                    Row forward scan
                                    Frame forward scan on: trades
                            """)
                    .returns(XLON_HOURLY);
            assertQuery("SELECT ts, sum(last_qty) s FROM " + source + " WHERE ts IN '2026-12-09' SAMPLE BY 30m FILL(NULL)")
                    .noLeakCheck()
                    .inferRandomAccess()
                    .sizeMayVary()
                    .timestamp("ts")
                    .withPlanContaining("Sample By Fill\n", "    Async Stream Group By workers: 1\n", "      filter: venue='XLON'\n")
                    .withPlanNotContaining("SelectedRecord")
                    .returns("""
                            ts\ts
                            2026-12-09T09:00:00.000000Z\t40
                            2026-12-09T09:30:00.000000Z\tnull
                            2026-12-09T10:00:00.000000Z\t100
                            """);
            assertQuery("SELECT ts, last_qty * 2 doubled FROM " + source + " WHERE last_qty > 50")
                    .noLeakCheck()
                    .timestamp("ts")
                    .returns("""
                            ts\tdoubled
                            2026-12-08T10:00:00.000000Z\t200
                            2026-12-09T10:07:00.000000Z\t120
                            """);
        });
    }

    @Test
    public void testDeclaredTimestampOtherThanTheTables() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE quotes (ts TIMESTAMP, recv TIMESTAMP, v LONG) TIMESTAMP(ts) PARTITION BY DAY");
            execute("""
                    INSERT INTO quotes VALUES
                    ('2026-12-09T09:00:00Z', '2026-12-09T09:59:00Z', 1),
                    ('2026-12-09T09:30:00Z', '2026-12-09T10:01:00Z', 2),
                    ('2026-12-09T10:30:00Z', '2026-12-09T10:31:00Z', 4)
                    """);
            assertQuery("SELECT recv, sum(v) s FROM (SELECT ts, recv, v FROM quotes) TIMESTAMP(recv) SAMPLE BY 1h")
                    .noLeakCheck()
                    .expectSize()
                    .timestamp("recv")
                    .withPlanContaining("keyFunctions: [timestamp_floor_utc('1h',recv)]")
                    .returns("""
                            recv\ts
                            2026-12-09T09:00:00.000000Z\t1
                            2026-12-09T10:00:00.000000Z\t6
                            """);

            execute("CREATE TABLE unordered (ts TIMESTAMP, v LONG)");
            execute("""
                    INSERT INTO unordered VALUES
                    ('2026-12-09T09:10:00Z', 1),
                    ('2026-12-09T09:50:00Z', 2),
                    ('2026-12-09T10:10:00Z', 4)
                    """);
            assertQuery("SELECT ts, sum(v) s FROM (SELECT ts, v FROM unordered) TIMESTAMP(ts) SAMPLE BY 1h")
                    .noLeakCheck()
                    .inferRandomAccess()
                    .sizeMayVary()
                    .timestamp("ts")
                    .returns("""
                            ts\ts
                            2026-12-09T09:00:00.000000Z\t3
                            2026-12-09T10:00:00.000000Z\t4
                            """);
        });
    }

    @Test
    public void testMultiWorkerRunOverNativeAndParquetPartitions() throws Exception {
        final int rowCount = 4_000;
        final long[] sums = new long[4];
        final long[] counts = new long[4];
        for (int x = 1; x <= rowCount; x++) {
            if (x % 5 != 0) {
                sums[x % 4] += x;
                counts[x % 4]++;
            }
        }
        final StringBuilder expected = new StringBuilder("account\tvolume\tc\n");
        for (int i = 0; i < 4; i++) {
            expected.append("CL").append(i).append('\t').append(sums[i]).append('\t').append(counts[i]).append('\n');
        }
        final int rowsPerDay = 1_000;
        final StringBuilder expectedDaily = new StringBuilder("event_ts\tvolume\n");
        for (int day = 0; day < rowCount / rowsPerDay; day++) {
            long sum = 0;
            for (int x = day * rowsPerDay + 1; x <= (day + 1) * rowsPerDay; x++) {
                sum += x % 5 != 0 ? x : 0;
            }
            expectedDaily.append("2026-12-0").append(day + 1).append("T00:00:00.000000Z\t").append(sum).append('\n');
        }
        assertMemoryLeak(() -> {
            final WorkerPool pool = new TestWorkerPool(4);
            executeWithPool(pool, (engine, compiler, ctx) -> {
                execute(compiler, "CREATE TABLE fills (ts TIMESTAMP, client SYMBOL, venue SYMBOL, last_qty LONG) TIMESTAMP(ts) PARTITION BY DAY", ctx);
                execute(compiler, """
                        INSERT INTO fills
                        SELECT timestamp_sequence('2026-12-01', 86_400_000_000L / 1_000), ('CL' || (x % 4))::SYMBOL,
                               CASE WHEN x % 5 = 0 THEN 'CHIX' ELSE 'XLON' END::SYMBOL, x
                        FROM long_sequence(4_000)""", ctx);
                execute(compiler, "ALTER TABLE fills CONVERT PARTITION TO PARQUET WHERE ts < '2026-12-03'", ctx);
                execute(compiler, "CREATE VIEW fills_xlon AS (SELECT last_qty AS size, client AS account, ts AS event_ts FROM fills WHERE venue = 'XLON')", ctx);
                final int[] jitModes = JitUtil.isJitSupported()
                        ? new int[]{SqlJitMode.JIT_MODE_DISABLED, SqlJitMode.JIT_MODE_ENABLED}
                        : new int[]{SqlJitMode.JIT_MODE_DISABLED};
                for (int jitMode : jitModes) {
                    ctx.setJitMode(jitMode);
                    assertQuery("SELECT account, sum(size) volume, count() c FROM fills_xlon GROUP BY account ORDER BY account")
                            .noLeakCheck()
                            .expectSize()
                            .withEngine(engine)
                            .withContext(ctx)
                            .withPlanContaining(
                                    "Group By workers: 4",
                                    "values: [sum(last_qty),count(*)]",
                                    "filter: venue='XLON'"
                            )
                            .withPlanNotContaining("SelectedRecord")
                            .returns(expected);
                    assertQuery("SELECT event_ts, sum(size) volume FROM fills_xlon SAMPLE BY 1d")
                            .noLeakCheck()
                            .noRandomAccess()
                            .timestamp("event_ts")
                            .withEngine(engine)
                            .withContext(ctx)
                            .withPlanContaining(
                                    "Stream Group By workers: 4",
                                    "values: [sum(last_qty)]",
                                    "filter: venue='XLON'"
                            )
                            .withPlanNotContaining("SelectedRecord")
                            .returns(expectedDaily);
                }
            });
        });
    }

    @Test
    public void testOuterFilterBindVariableOrderAndLimit() throws Exception {
        assertMemoryLeak(() -> {
            createTrades();
            createXlonView();
            bindVariableService.clear();
            bindVariableService.setLong(0, 10);
            assertQuery("SELECT account, sum(volume) v FROM xlon WHERE volume > $1 GROUP BY account ORDER BY v DESC LIMIT 1")
                    .noLeakCheck()
                    .expectSize()
                    .withPlan("""
                            Long Top K lo: 1
                              keys: [v desc]
                                Async Group By workers: 1
                                  keys: [account]
                                  values: [sum(last_qty)]
                                  filter: (venue='XLON' and $0::long<last_qty)
                                    PageFrame
                                        Row forward scan
                                        Frame forward scan on: trades
                            """)
                    .returns("""
                            account\tv
                            CL0\t200
                            """);
            assertQuery("SELECT account, sum(volume) v FROM xlon GROUP BY account ORDER BY account LIMIT -1")
                    .noLeakCheck()
                    .expectSize()
                    .withPlan("""
                            Encode sort light lo: -1
                              keys: [account]
                                Async Group By workers: 1
                                  keys: [account]
                                  values: [sum(last_qty)]
                                  filter: venue='XLON'
                                    PageFrame
                                        Row forward scan
                                        Frame forward scan on: trades
                            """)
                    .returns("""
                            account\tv
                            CL1\t30
                            """);
        });
    }

    @Test
    public void testRenamedTimestamp() throws Exception {
        assertMemoryLeak(() -> {
            createTrades();
            createXlonView();
            assertQuery("SELECT timestamp_floor('1h', event_ts) h, sum(volume) v FROM xlon GROUP BY h ORDER BY h")
                    .noLeakCheck()
                    .noRandomAccess()
                    .timestamp("h")
                    .withPlan("""
                            Async Stream Group By workers: 1
                              keys: [h]
                              keyFunctions: [timestamp_floor('hour',ts)]
                              values: [sum(last_qty)]
                              filter: venue='XLON'
                                PageFrame
                                    Row forward scan
                                    Frame forward scan on: trades
                            """)
                    .returns("""
                            h\tv
                            2026-12-08T10:00:00.000000Z\t100
                            2026-12-09T09:00:00.000000Z\t40
                            2026-12-09T10:00:00.000000Z\t100
                            """);
            assertQuery("SELECT account, max(event_ts) last FROM xlon GROUP BY account ORDER BY account")
                    .noLeakCheck()
                    .expectSize()
                    .withPlan("""
                            Encode sort light
                              keys: [account]
                                Async Group By workers: 1
                                  keys: [account]
                                  values: [max(ts)]
                                  filter: venue='XLON'
                                    PageFrame
                                        Row forward scan
                                        Frame forward scan on: trades
                            """)
                    .returns("""
                            account\tlast
                            CL0\t2026-12-09T10:07:00.000000Z
                            CL1\t2026-12-09T09:10:00.000000Z
                            """);
        });
    }

    @Test
    public void testRenamingSubqueryCteAndStackedViews() throws Exception {
        assertMemoryLeak(() -> {
            createTrades();
            createXlonView();
            final String plan = """
                    Encode sort light
                      keys: [account]
                        Async Group By workers: 1
                          keys: [account]
                          values: [sum(last_qty)]
                          filter: venue='XLON'
                            PageFrame
                                Row forward scan
                                Frame forward scan on: trades
                    """;
            final String rows = """
                    account\tv
                    CL0\t210
                    CL1\t30
                    """;
            assertQuery("""
                    SELECT account, sum(volume) v
                    FROM (SELECT client AS account, last_qty AS volume FROM trades WHERE venue = 'XLON')
                    GROUP BY account ORDER BY account""")
                    .noLeakCheck().expectSize().withPlan(plan).returns(rows);
            assertQuery("""
                    WITH x AS (SELECT client AS account, last_qty AS volume FROM trades WHERE venue = 'XLON')
                    SELECT account, sum(volume) v FROM x GROUP BY account ORDER BY account""")
                    .noLeakCheck().expectSize().withPlan(plan).returns(rows);
            assertQuery("SELECT account, sum(volume) v FROM xlon GROUP BY account ORDER BY account")
                    .noLeakCheck().expectSize().withPlan(plan).returns(rows);

            execute("CREATE VIEW xlon_large AS (SELECT volume AS vol, account AS acct FROM xlon WHERE volume > 10)");
            assertQuery("SELECT acct, sum(vol) v FROM xlon_large GROUP BY acct ORDER BY acct")
                    .noLeakCheck()
                    .expectSize()
                    .withPlan("""
                            Encode sort light
                              keys: [acct]
                                Async Group By workers: 1
                                  keys: [acct]
                                  values: [sum(last_qty)]
                                  filter: (venue='XLON' and 10<last_qty)
                                    PageFrame
                                        Row forward scan
                                        Frame forward scan on: trades
                            """)
                    .returns("""
                            acct\tv
                            CL0\t200
                            CL1\t30
                            """);
        });
    }

    @Test
    public void testSampleByDashboardChart() throws Exception {
        assertMemoryLeak(() -> {
            createTrades();
            createTradesDash();
            assertQuery("DECLARE @clients := ('CL0',) SELECT ts, count() c, sum(size) s FROM trades_dash SAMPLE BY 5m")
                    .noLeakCheck()
                    .noRandomAccess()
                    .timestamp("ts")
                    .withPlan("""
                            Async Stream Group By workers: 1
                              keys: [ts]
                              keyFunctions: [timestamp_floor_utc('5m',ts)]
                              values: [count(*),sum(last_qty)]
                              filter: client in [CL0]
                                PageFrame
                                    Row forward scan
                                    Interval forward scan on: trades
                                      intervals: [("2026-12-09T00:00:00.000000Z","2026-12-09T12:00:00.000000Z")]
                            """)
                    .returns("""
                            ts\tc\ts
                            2026-12-09T09:00:00.000000Z\t1\t10
                            2026-12-09T09:05:00.000000Z\t1\t20
                            2026-12-09T10:00:00.000000Z\t1\t40
                            2026-12-09T10:05:00.000000Z\t1\t60
                            """);
            assertQuery("SELECT ts, count() c FROM trades_dash SAMPLE BY 1h")
                    .noLeakCheck()
                    .noRandomAccess()
                    .timestamp("ts")
                    .withPlan("""
                            Async Stream Group By workers: 1
                              keys: [ts]
                              keyFunctions: [timestamp_floor_utc('1h',ts)]
                              values: [count(*)]
                                PageFrame
                                    Row forward scan
                                    Interval forward scan on: trades
                                      intervals: [("2026-12-09T00:00:00.000000Z","2026-12-09T12:00:00.000000Z")]
                            """)
                    .returns("""
                            ts\tc
                            2026-12-09T09:00:00.000000Z\t3
                            2026-12-09T10:00:00.000000Z\t3
                            """);
        });
    }

    @Test
    public void testSampleByFillRangeAndTimeZone() throws Exception {
        assertMemoryLeak(() -> {
            createTrades();
            execute("CREATE VIEW xlon_plain AS (SELECT ts, client, last_qty FROM trades WHERE venue = 'XLON')");
            final String[][] fills = {{"NULL", "null", "null"}, {"PREV", "prev", "40"}, {"0", "value", "0"}};
            for (String[] fill : fills) {
                assertQuery("SELECT ts, sum(last_qty) s FROM xlon_plain WHERE ts IN '2026-12-09' SAMPLE BY 30m FILL(" + fill[0] + ")")
                        .noLeakCheck()
                        .inferRandomAccess()
                        .sizeMayVary()
                        .timestamp("ts")
                        .withPlanContaining(
                                "Sample By Fill\n  stride: '30m'\n  fill: " + fill[1] + "\n",
                                "    Async Stream Group By workers: 1\n",
                                "      filter: venue='XLON'\n"
                        )
                        .withPlanNotContaining("SelectedRecord")
                        .returns("ts\ts\n"
                                + "2026-12-09T09:00:00.000000Z\t40\n"
                                + "2026-12-09T09:30:00.000000Z\t" + fill[2] + "\n"
                                + "2026-12-09T10:00:00.000000Z\t100\n");
            }
            assertQuery("SELECT ts, sum(last_qty) s FROM xlon_plain SAMPLE BY 1h FROM '2026-12-09T08:00' TO '2026-12-09T11:00' FILL(NULL)")
                    .noLeakCheck()
                    .inferRandomAccess()
                    .sizeMayVary()
                    .timestamp("ts")
                    .withPlanContaining(
                            "Sample By Fill\n  range: ('2026-12-09T08:00','2026-12-09T11:00')\n",
                            "    Async Stream Group By workers: 1\n",
                            "      filter: venue='XLON'\n"
                    )
                    .withPlanNotContaining("SelectedRecord")
                    .returns("""
                            ts\ts
                            2026-12-09T08:00:00.000000Z\tnull
                            2026-12-09T09:00:00.000000Z\t40
                            2026-12-09T10:00:00.000000Z\t100
                            """);
            // Tokyo days start at 15:00 UTC
            assertQuery("SELECT ts, sum(last_qty) s FROM xlon_plain SAMPLE BY 1d ALIGN TO CALENDAR TIME ZONE 'Asia/Tokyo'")
                    .noLeakCheck()
                    .expectSize()
                    .timestamp("ts")
                    .withPlan("""
                            Encode sort light
                              keys: [ts]
                                Async Group By workers: 1
                                  keys: [ts]
                                  keyFunctions: [timestamp_floor_utc('1d',ts,null,'00:00','Asia/Tokyo')]
                                  values: [sum(last_qty)]
                                  filter: venue='XLON'
                                    PageFrame
                                        Row forward scan
                                        Frame forward scan on: trades
                            """)
                    .returns("""
                            ts\ts
                            2026-12-07T15:00:00.000000Z\t100
                            2026-12-08T15:00:00.000000Z\t140
                            """);
        });
    }

    @Test
    public void testSampleByOverViewSubqueryAndCte() throws Exception {
        assertMemoryLeak(() -> {
            createTrades();
            createXlonView();
            execute("CREATE VIEW xlon_plain AS (SELECT ts, client, last_qty FROM trades WHERE venue = 'XLON')");
            final String plan = """
                    Async Stream Group By workers: 1
                      keys: [ts]
                      keyFunctions: [timestamp_floor_utc('1h',ts)]
                      values: [sum(last_qty)]
                      filter: venue='XLON'
                        PageFrame
                            Row forward scan
                            Frame forward scan on: trades
                    """;
            assertQuery("SELECT ts, sum(last_qty) s FROM xlon_plain SAMPLE BY 1h")
                    .noLeakCheck().noRandomAccess().timestamp("ts").withPlan(plan).returns(XLON_HOURLY);
            assertQuery("SELECT ts, sum(last_qty) s FROM (SELECT ts, last_qty FROM trades WHERE venue = 'XLON') SAMPLE BY 1h")
                    .noLeakCheck().noRandomAccess().timestamp("ts").withPlan(plan).returns(XLON_HOURLY);
            assertQuery("WITH x AS (SELECT ts, last_qty FROM trades WHERE venue = 'XLON') SELECT ts, sum(last_qty) s FROM x SAMPLE BY 1h")
                    .noLeakCheck().noRandomAccess().timestamp("ts").withPlan(plan).returns(XLON_HOURLY);
            assertQuery("SELECT event_ts ts, sum(volume) s FROM xlon SAMPLE BY 1h")
                    .noLeakCheck().noRandomAccess().timestamp("ts").withPlan(plan).returns(XLON_HOURLY);

            assertQuery("SELECT ts, sum(last_qty) s FROM xlon_plain WHERE client = 'CL0' SAMPLE BY 1h ORDER BY ts DESC LIMIT 2")
                    .noLeakCheck()
                    .noRandomAccess()
                    .timestampDesc("ts")
                    .withPlanContaining("Async Stream Group By workers: 1", "filter: (venue='XLON' and client='CL0')")
                    .withPlanNotContaining("SelectedRecord")
                    .returns("""
                            ts\ts
                            2026-12-09T10:00:00.000000Z\t100
                            2026-12-09T09:00:00.000000Z\t10
                            """);
            assertQuery("SELECT event_ts, account, sum(volume) s FROM xlon SAMPLE BY 1h ORDER BY event_ts, account")
                    .noLeakCheck()
                    .timestamp("event_ts")
                    .withPlanContaining(
                            "Async Stream Group By workers: 1",
                            "keys: [event_ts,account]",
                            "values: [sum(last_qty)]",
                            "filter: venue='XLON'"
                    )
                    .withPlanNotContaining("SelectedRecord")
                    .returns("""
                            event_ts\taccount\ts
                            2026-12-08T10:00:00.000000Z\tCL0\t100
                            2026-12-09T09:00:00.000000Z\tCL0\t10
                            2026-12-09T09:00:00.000000Z\tCL1\t30
                            2026-12-09T10:00:00.000000Z\tCL0\t100
                            """);
        });
    }

    @Test
    public void testSampleByShapesThatKeepTheCursor() throws Exception {
        assertMemoryLeak(() -> {
            createTrades();
            execute("CREATE VIEW xlon_plain AS (SELECT ts, client, last_qty FROM trades WHERE venue = 'XLON')");
            execute("CREATE VIEW xlon_ids AS (SELECT ts, exec_id FROM trades WHERE venue = 'XLON')");
            assertQuery("SELECT ts, sum(q) s FROM trades JOIN (SELECT exec_id, last_qty q FROM trades) ON (exec_id) SAMPLE BY 1d")
                    .noLeakCheck()
                    .inferRandomAccess()
                    .sizeMayVary()
                    .timestamp("ts")
                    .withPlanNotContaining("Sample By\n")
                    .returns("""
                            ts\ts
                            2026-12-08T00:00:00.000000Z\t300
                            2026-12-09T00:00:00.000000Z\t210
                            """);
            assertSampleByCursor(
                    "SELECT ts, sum(last_qty) s FROM (SELECT ts, last_qty FROM trades WHERE venue = 'XLON' LIMIT 100) SAMPLE BY 1h",
                    XLON_HOURLY
            );
            assertSampleByCursor(
                    "SELECT ts, sum(last_qty) s FROM (SELECT ts, last_qty FROM trades WHERE venue = 'XLON' ORDER BY ts) SAMPLE BY 1h",
                    XLON_HOURLY
            );
            assertSampleByCursor(
                    "SELECT ts, sum(q) s FROM (SELECT ts, last_qty * 2 q FROM trades WHERE venue = 'XLON') SAMPLE BY 1h",
                    """
                            ts\ts
                            2026-12-08T10:00:00.000000Z\t200
                            2026-12-09T09:00:00.000000Z\t80
                            2026-12-09T10:00:00.000000Z\t200
                            """
            );
            assertSampleByCursor(
                    "SELECT ts, sum(q) s FROM (SELECT ts, last_qty::DOUBLE q FROM trades WHERE venue = 'XLON') SAMPLE BY 1h",
                    """
                            ts\ts
                            2026-12-08T10:00:00.000000Z\t100.0
                            2026-12-09T09:00:00.000000Z\t40.0
                            2026-12-09T10:00:00.000000Z\t100.0
                            """
            );
            assertSampleByCursor(
                    "SELECT ts, c1, c2, sum(last_qty) s FROM (SELECT ts, client c1, client c2, last_qty FROM trades WHERE venue = 'XLON') SAMPLE BY 1h",
                    """
                            ts\tc1\tc2\ts
                            2026-12-08T10:00:00.000000Z\tCL0\tCL0\t100
                            2026-12-09T09:00:00.000000Z\tCL0\tCL0\t10
                            2026-12-09T09:00:00.000000Z\tCL1\tCL1\t30
                            2026-12-09T10:00:00.000000Z\tCL0\tCL0\t100
                            """
            );
            assertSampleByCursor(
                    "SELECT ts, sum(px) s FROM (SELECT ts, last_px::DOUBLE px FROM trades WHERE venue = 'XLON') SAMPLE BY 1h",
                    """
                            ts\ts
                            2026-12-08T10:00:00.000000Z\t1.5
                            2026-12-09T09:00:00.000000Z\t4.0
                            2026-12-09T10:00:00.000000Z\t10.0
                            """
            );
            assertSampleByCursor(
                    "SELECT ts, sum(q) s FROM xlon_ids JOIN (SELECT exec_id, last_qty q FROM trades) ON (exec_id) SAMPLE BY 1h",
                    XLON_HOURLY
            );
            assertSampleByCursor("SELECT ts, sum(last_qty) s FROM xlon_plain SAMPLE BY 1h ALIGN TO FIRST OBSERVATION", XLON_HOURLY);
            assertSampleByCursor(
                    "SELECT ts, sum(last_qty) s FROM xlon_plain WHERE ts IN '2026-12-09' SAMPLE BY 30m FILL(LINEAR)",
                    """
                            ts\ts
                            2026-12-09T09:00:00.000000Z\t40
                            2026-12-09T09:30:00.000000Z\t70
                            2026-12-09T10:00:00.000000Z\t100
                            """
            );
        });
    }

    @Test
    public void testSampleByFirstLastReadsTheIndex() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE ticks (ts TIMESTAMP, sym SYMBOL INDEX, px LONG) TIMESTAMP(ts) PARTITION BY DAY");
            execute("""
                    INSERT INTO ticks VALUES
                    ('2026-12-08T10:00:00Z', 'A', 1), ('2026-12-08T10:10:00Z', 'B', 2), ('2026-12-08T10:20:00Z', 'A', 3),
                    ('2026-12-08T10:30:00Z', 'A', 4), ('2026-12-08T11:00:00Z', 'A', 5)
                    """);
            assertQuery("SELECT ts, sym, first(px) f, last(px) l FROM (SELECT ts, sym, px FROM ticks WHERE sym = 'A') SAMPLE BY 1h")
                    .noLeakCheck()
                    .noRandomAccess()
                    .timestamp("ts")
                    .withPlanContaining("SampleByFirstLast")
                    .returns("""
                            ts\tsym\tf\tl
                            2026-12-08T10:00:00.000000Z\tA\t1\t4
                            2026-12-08T11:00:00.000000Z\tA\t5\t5
                            """);
        });
    }

    @Test
    public void testSampleByLimitStopsTheCursorWhereGroupByCannotStream() throws Exception {
        assertMemoryLeak(() -> {
            createTrades();
            execute("CREATE VIEW xlon_plain AS (SELECT ts, client, last_qty FROM trades WHERE venue = 'XLON')");
            final String sampleBy = "SELECT ts, count_distinct(client) c FROM xlon_plain SAMPLE BY 1h";
            final String firstTwo = """
                    ts\tc
                    2026-12-08T10:00:00.000000Z\t1
                    2026-12-09T09:00:00.000000Z\t2
                    """;
            assertSampleByCursor(sampleBy + " LIMIT 2", firstTwo);
            assertSampleByCursor("SELECT * FROM (" + sampleBy + ") LIMIT 2", firstTwo);
            assertSampleByCursor(sampleBy + " ORDER BY ts LIMIT 2", firstTwo);
            assertSampleByCursor(
                    "SELECT ts, sum(last_qty) s FROM xlon_plain SAMPLE BY 1d ALIGN TO CALENDAR TIME ZONE 'Europe/London' LIMIT 1",
                    """
                            ts\ts
                            2026-12-08T00:00:00.000000Z\t100
                            """
            );
            // no early stop to keep: all buckets, or an order that reads them all
            assertQuery(sampleBy).noLeakCheck().assertsPlanContaining("Async Group By");
            assertQuery(sampleBy + " ORDER BY c DESC LIMIT 2").noLeakCheck().assertsPlanContaining("Async Group By");
            assertQuery(sampleBy + " ORDER BY ts DESC LIMIT 2").noLeakCheck().assertsPlanContaining("Async Group By");
            assertQuery("SELECT ts, sum(last_qty) s FROM xlon_plain SAMPLE BY 1h LIMIT 2").noLeakCheck().assertsPlanContaining("Async Stream Group By");
        });
    }

    @Test
    public void testSampleByOverLatestOnSubQueryIsRejected() throws Exception {
        assertMemoryLeak(() -> {
            createTrades();
            // LATEST ON over a sub-query emits no timestamp order, so first() and last() would read the wrong rows
            assertExceptionNoLeakCheck(
                    "SELECT ts, first(q) f, last(q) l FROM (SELECT ts, client, last_qty q FROM trades) WHERE q > 0 "
                            + "LATEST ON ts PARTITION BY client SAMPLE BY 1d FILL(NULL)",
                    0,
                    "base query does not provide designated TIMESTAMP column"
            );
        });
    }

    @Test
    public void testSubQueryInAggregateArgumentAndKey() throws Exception {
        assertMemoryLeak(() -> {
            createTrades();
            createXlonView();
            final String sellers = "(SELECT client FROM trades WHERE side = 'SELL' AND venue = 'XLON')";
            assertQuery("SELECT account, sum(CASE WHEN account IN " + sellers + " THEN volume ELSE 0 END) v FROM xlon GROUP BY account ORDER BY account")
                    .noLeakCheck()
                    .expectSize()
                    .withPlanContaining("Async Group By workers: 1", "keys: [account]")
                    .withPlanNotContaining("GroupBy vectorized")
                    .returns("""
                            account\tv
                            CL0\t0
                            CL1\t30
                            """);
            assertQuery("SELECT account IN " + sellers + " seller, sum(volume) v FROM xlon GROUP BY seller ORDER BY seller")
                    .noLeakCheck()
                    .expectSize()
                    .withPlanContaining("Async Group By workers: 1", "keys: [seller]")
                    .withPlanNotContaining("GroupBy vectorized")
                    .returns("""
                            seller\tv
                            false\t210
                            true\t30
                            """);
            assertQuery("SELECT event_ts, sum(CASE WHEN account IN " + sellers + " THEN volume ELSE 0 END) v FROM xlon SAMPLE BY 1h")
                    .noLeakCheck()
                    .noRandomAccess()
                    .timestamp("event_ts")
                    .withPlanContaining("Async Stream Group By workers: 1", "keys: [event_ts]")
                    .returns("""
                            event_ts\tv
                            2026-12-08T10:00:00.000000Z\t0
                            2026-12-09T09:00:00.000000Z\t30
                            2026-12-09T10:00:00.000000Z\t0
                            """);
            // a sub-query cannot read the columns of the view it would otherwise be remapped with
            final String correlated = "SELECT account, sum(CASE WHEN volume IN (SELECT last_qty FROM trades WHERE client = xlon.account) THEN volume ELSE 0 END) v FROM xlon GROUP BY account";
            assertQuery(correlated)
                    .noLeakCheck()
                    .fails(correlated.indexOf("xlon.account"), "Invalid table name or alias");
        });
    }

    @Test
    public void testSwappedAndShadowingColumns() throws Exception {
        assertMemoryLeak(() -> {
            createTrades();
            execute("CREATE VIEW swapped AS (SELECT side AS client, client AS side, last_qty FROM trades WHERE venue = 'XLON')");
            assertQuery("SELECT client, side, sum(last_qty) s FROM swapped GROUP BY client, side ORDER BY client")
                    .noLeakCheck()
                    .expectSize()
                    .withPlan("""
                            Encode sort light
                              keys: [client]
                                Async Group By workers: 1
                                  keys: [client,side]
                                  values: [sum(last_qty)]
                                  filter: venue='XLON'
                                    PageFrame
                                        Row forward scan
                                        Frame forward scan on: trades
                            """)
                    .returns("""
                            client\tside\ts
                            BUY\tCL0\t210
                            SELL\tCL1\t30
                            """);

            execute("CREATE VIEW shadowing AS (SELECT side AS venue, last_qty FROM trades WHERE venue = 'XLON')");
            assertQuery("SELECT venue, sum(last_qty) s FROM shadowing WHERE venue = 'BUY' GROUP BY venue")
                    .noLeakCheck()
                    .expectSize()
                    .withPlan("""
                            Async Group By workers: 1
                              keys: [venue]
                              values: [sum(last_qty)]
                              filter: (venue='XLON' and side='BUY')
                                PageFrame
                                    Row forward scan
                                    Frame forward scan on: trades
                            """)
                    .returns("""
                            venue\ts
                            BUY\t210
                            """);
        });
    }

    @Test
    public void testViewPermissionHoldsWithoutTablePermission() throws Exception {
        assertMemoryLeak(() -> {
            createTrades();
            createXlonView();
            try (SqlExecutionContextImpl viewOnly = new SqlExecutionContextImpl(engine, 1)) {
                viewOnly.with(new ViewOnlySecurityContext("xlon"), null, null);
                viewOnly.setJitMode(SqlJitMode.JIT_MODE_DISABLED);
                assertQuery("SELECT account, sum(volume) v FROM xlon GROUP BY account ORDER BY account")
                        .noLeakCheck()
                        .expectSize()
                        .withContext(viewOnly)
                        .withPlan("""
                                Encode sort light
                                  keys: [account]
                                    Async Group By workers: 1
                                      keys: [account]
                                      values: [sum(last_qty)]
                                      filter: venue='XLON'
                                        PageFrame
                                            Row forward scan
                                            Frame forward scan on: trades
                                """)
                        .returns("""
                                account\tv
                                CL0\t210
                                CL1\t30
                                """);
                assertQuery("SELECT event_ts, sum(volume) v FROM xlon SAMPLE BY 1h")
                        .noLeakCheck()
                        .noRandomAccess()
                        .timestamp("event_ts")
                        .withContext(viewOnly)
                        .withPlan("""
                                Async Stream Group By workers: 1
                                  keys: [event_ts]
                                  keyFunctions: [timestamp_floor_utc('1h',ts)]
                                  values: [sum(last_qty)]
                                  filter: venue='XLON'
                                    PageFrame
                                        Row forward scan
                                        Frame forward scan on: trades
                                """)
                        .returns(XLON_HOURLY.replace("ts\ts", "event_ts\tv"));
                assertQuery("SELECT client, sum(last_qty) v FROM trades GROUP BY client")
                        .noLeakCheck()
                        .withContext(viewOnly)
                        .failsWith("Access denied to table trades");
                assertQuery("SELECT ts, sum(last_qty) v FROM trades SAMPLE BY 1h")
                        .noLeakCheck()
                        .withContext(viewOnly)
                        .failsWith("Access denied to table trades");
            }
        });
    }

    private void assertSampleByCursor(String sql, String expected) throws Exception {
        assertQuery(sql)
                .noLeakCheck()
                .inferRandomAccess()
                .sizeMayVary()
                .timestamp("ts")
                .withPlanContaining("Sample By\n")
                .withPlanNotContaining("Async Stream Group By", "Async Group By")
                .returns(expected);
    }

    private void createTrades() throws Exception {
        setCurrentMicros(NOW_MICROS);
        execute("""
                CREATE TABLE trades (
                    ts TIMESTAMP, exec_id VARCHAR, instrument SYMBOL, last_px DOUBLE, last_qty LONG,
                    side SYMBOL, client SYMBOL, venue SYMBOL
                ) TIMESTAMP(ts) PARTITION BY DAY""");
        execute("""
                INSERT INTO trades VALUES
                ('2026-12-08T10:00:00Z', 'E1', 'EURUSD', 1.5, 100, 'BUY', 'CL0', 'XLON'),
                ('2026-12-08T11:00:00Z', 'E2', 'EURUSD', 2.5, 200, 'SELL', 'CL1', 'CHIX'),
                ('2026-12-09T09:00:00Z', 'E3', 'EURUSD', 1.0, 10, 'BUY', 'CL0', 'XLON'),
                ('2026-12-09T09:05:00Z', 'E4', 'GBPUSD', 2.0, 20, 'SELL', 'CL0', 'CHIX'),
                ('2026-12-09T09:10:00Z', 'E5', 'GBPUSD', 3.0, 30, 'SELL', 'CL1', 'XLON'),
                ('2026-12-09T10:00:00Z', 'E6', 'EURUSD', 4.0, 40, 'BUY', 'CL0', 'XLON'),
                ('2026-12-09T10:02:00Z', 'E7', 'USDJPY', 5.0, 50, 'SELL', 'CL2', 'CHIX'),
                ('2026-12-09T10:07:00Z', 'E8', 'GBPUSD', 6.0, 60, 'BUY', 'CL0', 'XLON')
                """);
    }

    private void createTradesDash() throws Exception {
        execute("""
                CREATE VIEW trades_dash AS (
                    DECLARE OVERRIDABLE @from := timestamp_floor('d', now()),
                            OVERRIDABLE @to := now(),
                            OVERRIDABLE @clients := ('*',),
                            OVERRIDABLE @venues := ('*',)
                    SELECT ts, exec_id AS trade_id, instrument AS sym, last_px AS price, last_qty AS size, side, client, venue
                    FROM trades
                    WHERE ts >= @from AND ts <= @to
                      AND ('*' IN @clients OR client IN @clients)
                      AND ('*' IN @venues OR venue IN @venues)
                )""");
    }

    private void createXlonView() throws Exception {
        execute("CREATE VIEW xlon AS (SELECT client AS account, last_qty AS volume, ts AS event_ts FROM trades WHERE venue = 'XLON')");
    }

    private static final class ViewOnlySecurityContext extends ReadOnlySecurityContext {
        private final String allowedView;

        private ViewOnlySecurityContext(String allowedView) {
            this.allowedView = allowedView;
        }

        @Override
        public void authorizeSelect(TableToken tableToken, ObjList<CharSequence> columnNames) {
            throw CairoException.authorization().put("Access denied to table ").put(tableToken.getTableName());
        }

        @Override
        public void authorizeSelect(ViewDefinition viewDefinition) {
            if (!allowedView.equalsIgnoreCase(viewDefinition.getViewToken().getTableName())) {
                throw CairoException.authorization().put("Access denied to view ").put(viewDefinition.getViewToken().getTableName());
            }
        }

        @Override
        public void authorizeSelectOnAnyColumn(TableToken tableToken) {
            throw CairoException.authorization().put("Access denied to table ").put(tableToken.getTableName());
        }
    }
}
