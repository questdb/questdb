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
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.cairo.view.ViewDefinition;
import io.questdb.griffin.SqlCompiler;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContextImpl;
import io.questdb.griffin.engine.functions.test.TestLatchedCounterFunctionFactory;
import io.questdb.jit.JitUtil;
import io.questdb.mp.WorkerPool;
import io.questdb.std.ObjList;
import io.questdb.test.AbstractCairoTest;
import io.questdb.test.mp.TestWorkerPool;
import io.questdb.test.tools.TestUtils;
import org.junit.Assert;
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
    public void testBucketFilterAboveFill() throws Exception {
        assertMemoryLeak(() -> {
            createTrades();
            createXlonPlainView();
            assertQuery("""
                    SELECT * FROM (
                        SELECT ts, sum(last_qty) s FROM xlon_plain WHERE ts IN '2026-12-09' SAMPLE BY 30m FILL(NULL)
                    ) WHERE ts >= '2026-12-09T09:30'""")
                    .noLeakCheck()
                    .inferRandomAccess()
                    .sizeMayVary()
                    .timestamp("ts")
                    .withPlanContaining("Async Stream Group By workers: 1")
                    .returns("""
                            ts\ts
                            2026-12-09T09:30:00.000000Z\tnull
                            2026-12-09T10:00:00.000000Z\t100
                            """);
        });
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
                              functions: [account,volume*2]
                                SelectedRecord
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
    public void testDeclaredTimestampOfTheTableKeepsProjection() throws Exception {
        assertMemoryLeak(() -> {
            createTrades();
            final String source = "(SELECT ts, client, last_qty FROM trades WHERE venue = 'XLON') TIMESTAMP(ts)";
            assertQuery("SELECT client, sum(last_qty) v FROM " + source + " GROUP BY client ORDER BY client")
                    .noLeakCheck()
                    .expectSize()
                    .withPlanContaining("SelectedRecord")
                    .returns("""
                            client\tv
                            CL0\t210
                            CL1\t30
                            """);
            assertQuery("SELECT ts, sum(last_qty) s FROM " + source + " SAMPLE BY 1h")
                    .noLeakCheck()
                    .inferRandomAccess()
                    .sizeMayVary()
                    .timestamp("ts")
                    .withPlanContaining("SelectedRecord")
                    .returns(XLON_HOURLY);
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
    public void testExplicitTimestampOverNonScanLatestByPreservedUnderGrouping() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE latest_src (ts TIMESTAMP, sym SYMBOL, val DOUBLE) TIMESTAMP(ts) PARTITION BY DAY");
            execute("""
                    INSERT INTO latest_src VALUES
                    ('2026-01-01T00:00:00Z', 'A', 10.0),
                    ('2026-01-01T00:30:00Z', 'A', 20.0),
                    ('2026-01-01T00:45:00Z', 'B', 40.0),
                    ('2026-01-01T01:15:00Z', 'C', 60.0),
                    ('2026-01-01T01:30:00Z', 'D', -5.0)""");

            // Explicit TIMESTAMP(ts) over non-scan LATEST ON (filtered and unfiltered) must not be absorbed
            // beneath SAMPLE BY or twap() because the light LatestBy factory drops the designated timestamp.
            assertQuery("""
                    SELECT ts, avg(val) a
                    FROM (((SELECT ts, sym, val FROM latest_src WHERE val > 0) LATEST ON ts PARTITION BY sym) TIMESTAMP(ts))
                    SAMPLE BY 1h""")
                    .noLeakCheck()
                    .noRandomAccess()
                    .timestamp("ts")
                    .returns("""
                            ts\ta
                            2026-01-01T00:00:00.000000Z\t30.0
                            2026-01-01T01:00:00.000000Z\t60.0
                            """);

            assertQuery("""
                    SELECT ts, avg(val) a
                    FROM (((SELECT ts, sym, val FROM latest_src) LATEST ON ts PARTITION BY sym) TIMESTAMP(ts))
                    SAMPLE BY 1h FILL(0)""")
                    .noLeakCheck()
                    .noRandomAccess()
                    .timestamp("ts")
                    .returns("""
                            ts\ta
                            2026-01-01T00:00:00.000000Z\t30.0
                            2026-01-01T01:00:00.000000Z\t27.5
                            """);

            execute("CREATE VIEW v_latest_ts AS (((SELECT ts, sym, val FROM latest_src WHERE val > 0) LATEST ON ts PARTITION BY sym) TIMESTAMP(ts))");
            assertQuery("SELECT ts, sum(val) s FROM v_latest_ts SAMPLE BY 1h")
                    .noLeakCheck()
                    .noRandomAccess()
                    .timestamp("ts")
                    .returns("""
                            ts\ts
                            2026-01-01T00:00:00.000000Z\t60.0
                            2026-01-01T01:00:00.000000Z\t60.0
                            """);

            assertQuery("SELECT twap(val, ts) t FROM v_latest_ts")
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .returns("""
                            t
                            33.333333333333336
                            """);

            // WHERE / LIMIT between non-scan LATEST ON and TIMESTAMP(ts)
            assertQuery("""
                    SELECT ts, sum(val) s
                    FROM ((SELECT ts, sym, val FROM ((SELECT ts, sym, val FROM latest_src) LATEST ON ts PARTITION BY sym) WHERE val > 0 LIMIT 10) TIMESTAMP(ts))
                    SAMPLE BY 1h""")
                    .noLeakCheck()
                    .noRandomAccess()
                    .timestamp("ts")
                    .returns("""
                            ts\ts
                            2026-01-01T00:00:00.000000Z\t60.0
                            2026-01-01T01:00:00.000000Z\t60.0
                            """);

            // EXCEPT over non-scan LATEST ON with explicit TIMESTAMP(ts)
            assertQuery("""
                    SELECT ts, sum(val) s
                    FROM ((((SELECT ts, sym, val FROM latest_src WHERE val > 0) LATEST ON ts PARTITION BY sym)
                           EXCEPT
                           (SELECT ts, sym, val FROM latest_src WHERE sym = 'C')) TIMESTAMP(ts))
                    SAMPLE BY 1h""")
                    .noLeakCheck()
                    .noRandomAccess()
                    .timestamp("ts")
                    .returns("""
                            ts\ts
                            2026-01-01T00:00:00.000000Z\t60.0
                            """);
        });
    }

    @Test
    public void testGroupByReadTwiceOverRenamingViewMatchesItself() throws Exception {
        assertMemoryLeak(() -> {
            final WorkerPool pool = new TestWorkerPool(4);
            executeWithPool(pool, (engine, compiler, ctx) -> {
                execute(compiler, "CREATE TABLE trades_b1 (ts TIMESTAMP, sym SYMBOL, venue SYMBOL, qty LONG) TIMESTAMP(ts) PARTITION BY DAY", ctx);
                execute(compiler, """
                        INSERT INTO trades_b1
                        SELECT
                            timestamp_sequence('2026-01-01', 3_600_000_000L),
                            'S' || (x % 5),
                            CASE WHEN x % 2 = 0 THEN 'XLON' ELSE 'XNAS' END,
                            ((x * 137) % 10_000) + 1
                        FROM long_sequence(10_000)""", ctx);
                execute(compiler, """
                        CREATE VIEW v_b1 AS (
                            SELECT ts event_ts, sym instrument, qty vol
                            FROM trades_b1
                            WHERE venue = 'XLON'
                        )""", ctx);
                execute(compiler, "CREATE TABLE thresholds (id INT, lim LONG)", ctx);
                execute(compiler, "INSERT INTO thresholds VALUES (1, 0), (2, 10_000_000)", ctx);

                final String maxSubquery = """
                        WITH m AS (SELECT instrument, sum(vol) s FROM v_b1 GROUP BY instrument)
                        SELECT count() FROM m WHERE s = (SELECT max(s) FROM m)""";
                final String selfJoin = """
                        WITH m AS (SELECT instrument, sum(vol) s FROM v_b1 GROUP BY instrument)
                        SELECT count() FROM m a JOIN m b ON a.instrument = b.instrument AND a.s = b.s""";
                final String perGroupMax = """
                        WITH m AS (SELECT instrument, sum(vol) s FROM v_b1 GROUP BY instrument)
                        SELECT count() FROM m a
                        JOIN (SELECT instrument, max(s) top FROM m GROUP BY instrument) b
                        ON a.instrument = b.instrument AND a.s = b.top""";
                final String lateralOverFiltered = """
                        WITH m AS (SELECT instrument, sum(vol) s FROM v_b1 GROUP BY instrument)
                        SELECT count() FROM m
                        CROSS JOIN LATERAL (SELECT count() c FROM thresholds WHERE thresholds.lim < m.s) l
                        WHERE l.c >= 1""";

                for (String sql : new String[]{maxSubquery, selfJoin, perGroupMax, lateralOverFiltered}) {
                    assertQuery(sql).noLeakCheck().withEngine(engine).withContext(ctx).assertsPlanContaining("Group By workers: 4");
                    assertQuery(sql).noLeakCheck().withEngine(engine).withContext(ctx).assertsPlanNotContaining("Async Filter", "Async JIT Filter");
                }

                for (int i = 0; i < 6; i++) {
                    assertQuery(maxSubquery).noLeakCheck().expectSize().noRandomAccess().withEngine(engine).withContext(ctx).returns("count\n1\n");
                    assertQuery(selfJoin).noLeakCheck().expectSize().noRandomAccess().withEngine(engine).withContext(ctx).returns("count\n5\n");
                    assertQuery(perGroupMax).noLeakCheck().expectSize().noRandomAccess().withEngine(engine).withContext(ctx).returns("count\n5\n");
                    assertQuery(lateralOverFiltered).noLeakCheck().expectSize().noRandomAccess().withEngine(engine).withContext(ctx).returns("count\n5\n");
                }
            });
        });
    }

    @Test
    public void testKeyFilterAboveKeyedFill() throws Exception {
        assertMemoryLeak(() -> {
            createTrades();
            createXlonPlainView();
            final String subQuery = "(SELECT ts, client, last_qty FROM trades WHERE venue = 'XLON')";
            final String[][] sources = {{"", "xlon_plain"}, {"", subQuery}, {"WITH x AS " + subQuery + " ", "x"}};
            // CL1 trades in the first bucket only
            final String[][] fills = {{"NULL", "null"}, {"PREV", "30"}, {"0", "0"}};
            for (String[] source : sources) {
                for (String[] fill : fills) {
                    assertSampleByCursor(
                            source[0] + "SELECT * FROM (SELECT ts, client, sum(last_qty) s FROM " + source[1]
                                    + " WHERE ts IN '2026-12-09' SAMPLE BY 30m FILL(" + fill[0] + ")) WHERE client = 'CL1'",
                            "ts\tclient\ts\n"
                                    + "2026-12-09T09:00:00.000000Z\tCL1\t30\n"
                                    + "2026-12-09T09:30:00.000000Z\tCL1\t" + fill[1] + "\n"
                                    + "2026-12-09T10:00:00.000000Z\tCL1\t" + fill[1] + "\n"
                    );
                }
            }
            // a filter over the view returns what it returns over the view's stored rows
            execute("CREATE VIEW filled AS (SELECT ts, client, sum(last_qty) s FROM xlon_plain WHERE ts IN '2026-12-09' SAMPLE BY 30m FILL(NULL))");
            execute("CREATE TABLE filled_rows AS (SELECT * FROM filled)");
            final String[] queries = {
                    "SELECT * FROM %s WHERE client IN ('CL1', 'CL2')",
                    "SELECT * FROM %s WHERE client = 'CL1' AND ts >= '2026-12-09T09:30'",
                    "SELECT count() c, avg(s) a FROM %s WHERE client = 'CL1'",
                    "SELECT * FROM (SELECT * FROM %s PIVOT (sum(s) FOR client IN ('CL1') GROUP BY ts)) ORDER BY ts"
            };
            for (String query : queries) {
                assertSqlCursors(query.formatted("filled_rows"), query.formatted("filled"));
            }
        });
    }

    @Test
    public void testKeyedFillHoldsOneBucketInMemory() throws Exception {
        assertMemoryLeak(() -> {
            // 200 hours of 1,000 accounts, one row each
            execute("""
                    CREATE TABLE positions AS (
                        SELECT timestamp_sequence('2026-01-01', 3_600_000L) ts, x % 1_000 account, x qty FROM long_sequence(200_000)
                    ) TIMESTAMP(ts) PARTITION BY DAY""");
            setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 2 * 1024 * 1024L);
            final String[] queries = {
                    "SELECT ts, account, sum(qty) s FROM %s SAMPLE BY 1h FILL(PREV)",
                    "SELECT ts, account, count_distinct(qty) c FROM %s SAMPLE BY 1h"
            };
            for (String query : queries) {
                Assert.assertEquals(query, 200_000, countRows(query.formatted("(SELECT ts, account, qty FROM positions WHERE qty > 0)")));
                // the table by name holds every group, which shows that the limit is low enough
                try {
                    countRows(query.formatted("positions WHERE qty > 0"));
                    Assert.fail(query);
                } catch (CairoException e) {
                    TestUtils.assertContains(e.getFlyweightMessage(), "query memory limit exceeded");
                }
            }
        });
    }

    @Test
    public void testLatestByOrderBySubqueryInTemporalJoinsFailsCleanly() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t (ts TIMESTAMP, k SYMBOL, v LONG) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE t2 (ts TIMESTAMP, k SYMBOL, v LONG) TIMESTAMP(ts) PARTITION BY DAY");
            execute("INSERT INTO t VALUES ('2026-01-01T00:00:00Z', 'A', 1), ('2026-01-01T01:00:00Z', 'B', 2)");
            execute("INSERT INTO t2 VALUES ('2026-01-01T00:30:00Z', 'A', 10), ('2026-01-01T01:30:00Z', 'B', 20)");
            for (String joinType : new String[]{"ASOF JOIN", "LT JOIN", "SPLICE JOIN"}) {
                // Non-scan LATEST ON ... ORDER BY inside an order-discarding aggregate must throw SqlException, never crash.
                assertQuery("SELECT count() FROM t2 a " + joinType
                        + " (SELECT * FROM (SELECT * FROM t) LATEST ON ts PARTITION BY k ORDER BY ts DESC) b")
                        .noLeakCheck()
                        .failsWith("TIMESTAMP column is required but not provided");
                assertQuery("SELECT count() FROM t2 a " + joinType
                        + " (SELECT * FROM (SELECT * FROM t WHERE v > 0) LATEST ON ts PARTITION BY k ORDER BY ts DESC) b")
                        .noLeakCheck()
                        .failsWith("TIMESTAMP column is required but not provided");
                assertQuery("SELECT count() FROM t2 a " + joinType
                        + " (SELECT * FROM (SELECT * FROM t) LATEST ON ts PARTITION BY k ORDER BY k) b")
                        .noLeakCheck()
                        .failsWith("right side of time series join has no timestamp");
            }
        });
    }

    @Test
    public void testLatestOnOverKeyedSampleByCopiesNoRows() throws Exception {
        assertMemoryLeak(() -> {
            createTrades();
            createXlonPlainView();
            final String latest = "SELECT * FROM (SELECT ts, client, sum(last_qty) s FROM xlon_plain SAMPLE BY 1h) LATEST ON ts PARTITION BY client";
            assertQuery(latest).noLeakCheck().assertsPlanContaining("Sample By\n");
            assertQuery(latest).noLeakCheck().assertsPlanNotContaining("Materialize", "Group By");
            assertQuery("SELECT * FROM (" + latest + ") ORDER BY client")
                    .noLeakCheck()
                    .inferRandomAccess()
                    .inferTimestamp()
                    .sizeMayVary()
                    .returns("""
                            ts\tclient\ts
                            2026-12-09T10:00:00.000000Z\tCL0\t100
                            2026-12-09T09:00:00.000000Z\tCL1\t30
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
    public void testOrderedRightJoinViewWithTimestampUnderSampleBy() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE a (ts TIMESTAMP, id INT, sym SYMBOL INDEX) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE b (ts TIMESTAMP, id INT) TIMESTAMP(ts) PARTITION BY DAY");
            execute("INSERT INTO a VALUES ('2026-01-01T00:00:00Z', 1, 'x'), ('2026-01-01T01:00:00Z', 2, 'x')");
            execute("INSERT INTO b VALUES ('2026-01-01T00:00:00Z', 1), ('2026-01-01T01:00:00Z', 2)");
            execute("CREATE VIEW v_join_ts AS ((SELECT a.ts FROM a RIGHT JOIN b ON a.id = b.id WHERE a.sym = 'x' ORDER BY a.ts) TIMESTAMP(ts))");
            assertQuery("SELECT ts, count() FROM v_join_ts SAMPLE BY 1h")
                    .noLeakCheck()
                    .inferRandomAccess()
                    .sizeMayVary()
                    .timestamp("ts")
                    .returns("""
                            ts\tcount
                            2026-01-01T00:00:00.000000Z\t1
                            2026-01-01T01:00:00.000000Z\t1
                            """);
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

            // Renaming over a non-scan without column qualifiers keeps its SelectedRecord projection boundary.
            assertQuery("""
                    SELECT account, sum(volume) v
                    FROM (
                        SELECT client AS account, last_qty AS volume
                        FROM (SELECT ts, client, last_qty FROM trades WHERE venue = 'XLON') LATEST ON ts PARTITION BY client
                    )
                    GROUP BY account ORDER BY account""")
                    .noLeakCheck()
                    .expectSize()
                    .withPlanContaining("values: [sum(volume)]", "SelectedRecord", "LatestBy")
                    .returns("""
                            account\tv
                            CL0\t60
                            CL1\t30
                            """);
        });
    }

    @Test
    public void testSampleByClientStopsEarly() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE hours (ts TIMESTAMP, client SYMBOL, qty LONG) TIMESTAMP(ts) PARTITION BY DAY");
            execute("INSERT INTO hours SELECT timestamp_sequence('2026-01-01', 3_600_000_000L), 'CL' || (x % 4), x FROM long_sequence(24_000)");
            final String[] queries = {
                    "SELECT ts, count_distinct(client) c FROM (SELECT ts, client FROM hours WHERE test_latched_counter()) SAMPLE BY 1h",
                    "SELECT ts, sum(qty) s FROM (SELECT ts, qty FROM hours WHERE test_latched_counter()) SAMPLE BY 1d ALIGN TO CALENDAR TIME ZONE 'Europe/London'"
            };
            for (String query : queries) {
                TestLatchedCounterFunctionFactory.reset(null);
                try (
                        RecordCursorFactory factory = select(query);
                        RecordCursor cursor = factory.getCursor(sqlExecutionContext)
                ) {
                    Assert.assertTrue(cursor.hasNext());
                    Assert.assertTrue(cursor.hasNext());
                }
                final int count = TestLatchedCounterFunctionFactory.getCount();
                Assert.assertTrue(query + " read " + count + " rows", count > 0 && count < 24_000);
            }
        });
    }

    @Test
    public void testSampleByCoveringIndexKeepsCursor() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE ticks (ts TIMESTAMP, sym SYMBOL INDEX TYPE POSTING INCLUDE (qty), qty LONG) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL");
            execute("""
                    INSERT INTO ticks VALUES
                    ('2026-12-09T09:00:00Z', 'A', 1),
                    ('2026-12-09T09:30:00Z', 'B', 2),
                    ('2026-12-09T10:00:00Z', 'C', 3),
                    ('2026-12-09T10:30:00Z', 'A', 4)""");
            execute("CREATE VIEW v_multi AS (SELECT ts, qty FROM ticks WHERE sym IN ('A', 'B'))");
            execute("CREATE VIEW v_single AS (SELECT ts, qty FROM ticks WHERE sym = 'A')");
            execute("CREATE VIEW v_multi_dup AS (SELECT ts, qty, qty AS qty2 FROM ticks WHERE sym IN ('A', 'B'))");
            // multi-key covering posting index stays on the Sample By cursor to avoid materializing every matched row
            assertQuery("SELECT ts, sum(qty) s FROM v_multi SAMPLE BY 1h")
                    .noLeakCheck()
                    .noRandomAccess()
                    .timestamp("ts")
                    .withPlanContaining("Sample By\n", "Covering")
                    .withPlanNotContaining("Async Stream Group By", "Materialize")
                    .returns("""
                            ts\ts
                            2026-12-09T09:00:00.000000Z\t3
                            2026-12-09T10:00:00.000000Z\t4
                            """);
            // unabsorbed SelectedRecord or inner ORDER BY over a covering index also keeps the Sample By cursor
            assertQuery("SELECT ts, sum(qty) s, sum(qty2) s2 FROM v_multi_dup SAMPLE BY 1h")
                    .noLeakCheck()
                    .noRandomAccess()
                    .timestamp("ts")
                    .withPlanContaining("Sample By\n", "Covering")
                    .withPlanNotContaining("Async Stream Group By")
                    .returns("""
                            ts\ts\ts2
                            2026-12-09T09:00:00.000000Z\t3\t3
                            2026-12-09T10:00:00.000000Z\t4\t4
                            """);
            assertQuery("SELECT ts, sum(qty) s FROM (SELECT ts, qty FROM ticks WHERE sym IN ('A', 'B') ORDER BY ts) SAMPLE BY 1h")
                    .noLeakCheck()
                    .noRandomAccess()
                    .timestamp("ts")
                    .withPlanContaining("Sample By\n", "Covering")
                    .withPlanNotContaining("Async Stream Group By")
                    .returns("""
                            ts\ts
                            2026-12-09T09:00:00.000000Z\t3
                            2026-12-09T10:00:00.000000Z\t4
                            """);
            // single-key covering posting index also keeps the Sample By cursor to avoid opening all partition readers upfront
            assertQuery("SELECT ts, sum(qty) s FROM v_single SAMPLE BY 1h")
                    .noLeakCheck()
                    .noRandomAccess()
                    .timestamp("ts")
                    .withPlanContaining("Sample By\n", "Covering")
                    .withPlanNotContaining("Async Stream Group By")
                    .returns("""
                            ts\ts
                            2026-12-09T09:00:00.000000Z\t1
                            2026-12-09T10:00:00.000000Z\t4
                            """);
            assertQuery("SELECT ts, sum(qty) s FROM v_single SAMPLE BY 1h LIMIT 1")
                    .noLeakCheck()
                    .noRandomAccess()
                    .timestamp("ts")
                    .withPlanContaining("Sample By\n", "Covering")
                    .withPlanNotContaining("Async Stream Group By")
                    .returns("""
                            ts\ts
                            2026-12-09T09:00:00.000000Z\t1
                            """);
            assertQuery("SELECT ts, sum(qty) s FROM v_single SAMPLE BY 1h FILL(NULL) LIMIT 1")
                    .noLeakCheck()
                    .noRandomAccess()
                    .timestamp("ts")
                    .withPlanContaining("Sample By\n", "Covering")
                    .withPlanNotContaining("Async Stream Group By")
                    .returns("""
                            ts\ts
                            2026-12-09T09:00:00.000000Z\t1
                            """);

            // Covering SYMBOL_PATTERN keeps the Sample By cursor when parallel filter is disabled, while parallel
            // filter enabled (default) continues to run Async Stream Group By.
            execute("CREATE VIEW v_pat AS (SELECT ts, qty FROM ticks WHERE sym LIKE 'A%')");
            assertQuery("SELECT ts, sum(qty) s FROM v_pat SAMPLE BY 1h")
                    .noLeakCheck()
                    .noRandomAccess()
                    .timestamp("ts")
                    .withPlanContaining("Async Stream Group By", "AdaptiveSymbolPattern")
                    .returns("""
                            ts\ts
                            2026-12-09T09:00:00.000000Z\t1
                            2026-12-09T10:00:00.000000Z\t4
                            """);
            sqlExecutionContext.setParallelFilterEnabled(false);
            try {
                assertQuery("SELECT ts, sum(qty) s FROM v_pat SAMPLE BY 1h")
                        .noLeakCheck()
                        .noRandomAccess()
                        .timestamp("ts")
                        .withPlanContaining("Sample By\n", "AdaptiveSymbolPattern")
                        .withPlanNotContaining("Async Stream Group By")
                        .returns("""
                                ts\ts
                                2026-12-09T09:00:00.000000Z\t1
                                2026-12-09T10:00:00.000000Z\t4
                                """);
            } finally {
                sqlExecutionContext.setParallelFilterEnabled(configuration.isSqlParallelFilterEnabled());
            }
        });
    }

    @Test
    public void testSampleByCursorWhereGroupByCannotStream() throws Exception {
        assertMemoryLeak(() -> {
            createTrades();
            createXlonPlainView();
            final String sampleBy = "SELECT ts, count_distinct(client) c FROM xlon_plain SAMPLE BY 1h";
            final String firstTwo = """
                    ts\tc
                    2026-12-08T10:00:00.000000Z\t1
                    2026-12-09T09:00:00.000000Z\t2
                    """;
            final String all = firstTwo + "2026-12-09T10:00:00.000000Z\t1\n";
            assertSampleByCursor(sampleBy, all);
            assertSampleByCursor(sampleBy + " LIMIT 2", firstTwo);
            assertSampleByCursor("SELECT * FROM (" + sampleBy + ") LIMIT 2", firstTwo);
            assertSampleByCursor(sampleBy + " ORDER BY ts LIMIT 2", firstTwo);
            assertSampleByCursor(
                    "SELECT * FROM (" + sampleBy + ") WHERE c > 1 LIMIT 1",
                    """
                            ts\tc
                            2026-12-09T09:00:00.000000Z\t2
                            """
            );
            assertSampleByCursor(
                    "SELECT ts, sum(last_qty) s FROM xlon_plain SAMPLE BY 1d ALIGN TO CALENDAR TIME ZONE 'Europe/London' LIMIT 1",
                    """
                            ts\ts
                            2026-12-08T00:00:00.000000Z\t100
                            """
            );
            assertQuery("SELECT * FROM (" + sampleBy + " UNION ALL " + sampleBy + ") LIMIT 4")
                    .noLeakCheck()
                    .inferRandomAccess()
                    .sizeMayVary()
                    .withPlanContaining("Sample By\n")
                    .withPlanNotContaining("Group By")
                    .returns(all + "2026-12-08T10:00:00.000000Z\t1\n");
            assertQuery(sampleBy + " ORDER BY c DESC LIMIT 1")
                    .noLeakCheck()
                    .inferRandomAccess()
                    .sizeMayVary()
                    .withPlanContaining("Sample By\n")
                    .withPlanNotContaining("Group By")
                    .returns("""
                            ts\tc
                            2026-12-09T09:00:00.000000Z\t2
                            """);
            assertQuery(sampleBy + " ORDER BY ts DESC LIMIT 2")
                    .noLeakCheck()
                    .inferRandomAccess()
                    .sizeMayVary()
                    .timestampDesc("ts")
                    .withPlanContaining("Sample By\n")
                    .withPlanNotContaining("Group By")
                    .returns("""
                            ts\tc
                            2026-12-09T10:00:00.000000Z\t1
                            2026-12-09T09:00:00.000000Z\t2
                            """);
            assertQuery("SELECT ts, sum(last_qty) s FROM xlon_plain SAMPLE BY 1h LIMIT 2")
                    .noLeakCheck()
                    .assertsPlanContaining("Sample By\n");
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
    public void testSampleByFillPrevOverUuidKeepsTheCursor() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE orders (ts TIMESTAMP, id UUID) TIMESTAMP(ts) PARTITION BY DAY");
            execute("""
                    INSERT INTO orders VALUES
                    ('2026-12-09T09:00:00Z', '11111111-1111-1111-1111-111111111111'),
                    ('2026-12-09T11:00:00Z', '22222222-2222-2222-2222-222222222222')
                    """);
            assertSampleByCursor(
                    "SELECT ts, last(id) l FROM (SELECT ts, id FROM orders) SAMPLE BY 1h FILL(PREV)",
                    """
                            ts\tl
                            2026-12-09T09:00:00.000000Z\t11111111-1111-1111-1111-111111111111
                            2026-12-09T10:00:00.000000Z\t11111111-1111-1111-1111-111111111111
                            2026-12-09T11:00:00.000000Z\t22222222-2222-2222-2222-222222222222
                            """
            );
            // Without FILL, UUID aggregates are not restricted by prev-slot eligibility and still stream in parallel.
            assertQuery("SELECT ts, last(id) l FROM (SELECT ts, id FROM orders) SAMPLE BY 1h")
                    .noLeakCheck()
                    .noRandomAccess()
                    .timestamp("ts")
                    .withPlanContaining("Async Stream Group By")
                    .withPlanNotContaining("Sample By\n")
                    .returns("""
                            ts\tl
                            2026-12-09T09:00:00.000000Z\t11111111-1111-1111-1111-111111111111
                            2026-12-09T11:00:00.000000Z\t22222222-2222-2222-2222-222222222222
                            """);
        });
    }

    @Test
    public void testSampleByFillRangeAndTimeZone() throws Exception {
        assertMemoryLeak(() -> {
            createTrades();
            createXlonPlainView();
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
            assertQuery("SELECT ts, last(last_qty) l FROM xlon_plain WHERE ts IN '2026-12-09' SAMPLE BY 30m FILL(PREV)")
                    .noLeakCheck()
                    .inferRandomAccess()
                    .sizeMayVary()
                    .timestamp("ts")
                    .withPlanContaining("Async Stream Group By workers: 1")
                    .returns("""
                            ts\tl
                            2026-12-09T09:00:00.000000Z\t30
                            2026-12-09T09:30:00.000000Z\t30
                            2026-12-09T10:00:00.000000Z\t60
                            """);
            // Tokyo days start at 15:00 UTC
            assertSampleByCursor(
                    "SELECT ts, sum(last_qty) s FROM xlon_plain SAMPLE BY 1d ALIGN TO CALENDAR TIME ZONE 'Asia/Tokyo'",
                    """
                            ts\ts
                            2026-12-07T15:00:00.000000Z\t100
                            2026-12-08T15:00:00.000000Z\t140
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
            assertQuery("SELECT ts, first(sym) k, first(px) f, last(px) l FROM (SELECT ts, sym, px FROM ticks WHERE sym = 'A') SAMPLE BY 1h")
                    .noLeakCheck()
                    .noRandomAccess()
                    .timestamp("ts")
                    .withPlanContaining("SampleByFirstLast")
                    .returns("""
                            ts\tk\tf\tl
                            2026-12-08T10:00:00.000000Z\tA\t1\t4
                            2026-12-08T11:00:00.000000Z\tA\t5\t5
                            """);
        });
    }

    @Test
    public void testSampleByInLateralBodyKeepsTheCursor() throws Exception {
        assertMemoryLeak(() -> {
            createTrades();
            createXlonPlainView();
            execute("CREATE TABLE sizes (n LONG)");
            execute("INSERT INTO sizes VALUES (1), (2)");
            // the LIMIT keys the buckets by its outer column
            assertQuery("""
                    SELECT o.n, l.ts, l.s
                    FROM sizes o
                    JOIN LATERAL (
                        SELECT ts, sum(last_qty) s FROM xlon_plain WHERE ts IN '2026-12-09' SAMPLE BY 30m FILL(NULL) LIMIT o.n
                    ) l
                    ORDER BY o.n, l.ts""")
                    .noLeakCheck()
                    .inferRandomAccess()
                    .sizeMayVary()
                    .withPlanContaining("Sample By\n")
                    .withPlanNotContaining("timestamp_floor_utc")
                    .returns("""
                            n\tts\ts
                            1\t2026-12-09T09:00:00.000000Z\t40
                            2\t2026-12-09T09:00:00.000000Z\t40
                            2\t2026-12-09T09:30:00.000000Z\tnull
                            """);
        });
    }

    @Test
    public void testSampleByLimitFillRangeAndTimestampOverView() throws Exception {
        assertMemoryLeak(() -> {
            createTrades();
            createXlonView();
            createXlonPlainView();
            // negative LIMIT directly above SAMPLE BY keeps the lazy Sample By cursor
            assertQuery("SELECT event_ts, sum(volume) s FROM xlon SAMPLE BY 1h LIMIT -2")
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .timestamp("event_ts")
                    .withPlanContaining("Sample By\n")
                    .withPlanNotContaining("Async Stream Group By")
                    .returns("""
                            event_ts\ts
                            2026-12-09T09:00:00.000000Z\t40
                            2026-12-09T10:00:00.000000Z\t100
                            """);
            // ORDER BY ts DESC LIMIT 2
            assertQuery("SELECT event_ts, sum(volume) s FROM xlon SAMPLE BY 1h ORDER BY event_ts DESC LIMIT 2")
                    .noLeakCheck()
                    .inferRandomAccess()
                    .expectSize()
                    .timestampDesc("event_ts")
                    .withPlanContaining("Async Stream Group By workers: 1")
                    .withPlanNotContaining("Sample By\n")
                    .returns("""
                            event_ts\ts
                            2026-12-09T10:00:00.000000Z\t100
                            2026-12-09T09:00:00.000000Z\t40
                            """);
            // FILL(NULL)
            assertQuery("SELECT event_ts, sum(volume) s FROM xlon WHERE event_ts IN '2026-12-09' SAMPLE BY 30m FILL(NULL)")
                    .noLeakCheck()
                    .noRandomAccess()
                    .timestamp("event_ts")
                    .withPlanContaining("Async Stream Group By workers: 1")
                    .withPlanNotContaining("Sample By\n")
                    .returns("""
                            event_ts\ts
                            2026-12-09T09:00:00.000000Z\t40
                            2026-12-09T09:30:00.000000Z\tnull
                            2026-12-09T10:00:00.000000Z\t100
                            """);
            // FILL(PREV)
            assertQuery("SELECT event_ts, sum(volume) s FROM xlon WHERE event_ts IN '2026-12-09' SAMPLE BY 30m FILL(PREV)")
                    .noLeakCheck()
                    .noRandomAccess()
                    .timestamp("event_ts")
                    .withPlanContaining("Async Stream Group By workers: 1")
                    .withPlanNotContaining("Sample By\n")
                    .returns("""
                            event_ts\ts
                            2026-12-09T09:00:00.000000Z\t40
                            2026-12-09T09:30:00.000000Z\t40
                            2026-12-09T10:00:00.000000Z\t100
                            """);
            // FROM/TO
            assertQuery("SELECT event_ts, sum(volume) s FROM xlon SAMPLE BY 1h FROM '2026-12-09T08:00:00Z' TO '2026-12-09T11:00:00Z' FILL(0)")
                    .noLeakCheck()
                    .noRandomAccess()
                    .timestamp("event_ts")
                    .withPlanContaining("Async Stream Group By workers: 1")
                    .withPlanNotContaining("Sample By\n")
                    .returns("""
                            event_ts\ts
                            2026-12-09T08:00:00.000000Z\t0
                            2026-12-09T09:00:00.000000Z\t40
                            2026-12-09T10:00:00.000000Z\t100
                            """);
            // TIMESTAMP(event_ts) over renaming view keeps its declaring projection
            assertQuery("SELECT event_ts, sum(volume) s FROM (SELECT event_ts, volume FROM xlon) TIMESTAMP(event_ts) SAMPLE BY 1h")
                    .noLeakCheck()
                    .noRandomAccess()
                    .timestamp("event_ts")
                    .withPlanContaining("Stream Group By", "SelectedRecord")
                    .withPlanNotContaining("Sample By\n")
                    .returns(XLON_HOURLY.replace("ts\ts", "event_ts\ts"));
            // unread bucket with a non-bucket key keeps the Sample By cursor
            assertQuery("SELECT account, sum(volume) s FROM xlon SAMPLE BY 1h")
                    .noLeakCheck()
                    .noRandomAccess()
                    .withPlanContaining("Sample By\n", "keys: [account]")
                    .withPlanNotContaining("Async Stream Group By")
                    .returns("""
                            account\ts
                            CL0\t100
                            CL0\t10
                            CL1\t30
                            CL0\t100
                            """);
        });
    }

    @Test
    public void testSampleByLimitOverMultiPartitionViewOpensSinglePartition() throws Exception {
        assertMemoryLeak(() -> {
            // 30 daily partitions, 2_000 rows per day
            execute("CREATE TABLE multi_p AS ("
                    + "SELECT timestamp_sequence('2026-01-01', 43_200_000L) ts, x::DOUBLE d "
                    + "FROM long_sequence(60_000)"
                    + ") TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE VIEW v_multi_p AS (SELECT ts, d FROM multi_p)");

            final String expected3 = """
                    ts\tcount\tsum
                    2026-01-01T00:00:00.000000Z\t84\t3570.0
                    2026-01-01T01:00:00.000000Z\t83\t10458.0
                    2026-01-01T02:00:00.000000Z\t83\t17347.0
                    """;

            for (String sql : new String[]{
                    "SELECT ts, count(*), sum(d) FROM v_multi_p SAMPLE BY 1h LIMIT 3",
                    "SELECT ts, count(*), sum(d) FROM v_multi_p SAMPLE BY 1h ORDER BY ts LIMIT 3",
                    "SELECT ts, count(*), sum(d) FROM v_multi_p SAMPLE BY 1h ORDER BY ts ASC LIMIT 3",
                    "SELECT * FROM (SELECT ts, count(*), sum(d) FROM v_multi_p SAMPLE BY 1h) WHERE sum > 0 LIMIT 3"
            }) {
                engine.releaseInactive();
                assertQuery(sql)
                        .noLeakCheck()
                        .noRandomAccess()
                        .timestamp("ts")
                        .withPlanContaining("Sample By\n")
                        .withPlanNotContaining("Async Stream Group By")
                        .returns(expected3);
                try (var reader = engine.getReader("multi_p")) {
                    Assert.assertEquals(sql, 1, reader.getOpenPartitionCount());
                }
            }

            final String expectedSum3 = """
                    ts\tsum
                    2026-01-01T00:00:00.000000Z\t3570.0
                    2026-01-01T01:00:00.000000Z\t10458.0
                    2026-01-01T02:00:00.000000Z\t17347.0
                    """;
            engine.releaseInactive();
            assertQuery("SELECT DISTINCT ts, sum(d) FROM v_multi_p SAMPLE BY 1h LIMIT 3")
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .timestamp("ts")
                    .withPlanContaining("Sample By\n")
                    .withPlanNotContaining("Async Stream Group By")
                    .returns(expectedSum3);
            try (var reader = engine.getReader("multi_p")) {
                Assert.assertEquals(1, reader.getOpenPartitionCount());
            }

            engine.releaseInactive();
            assertQuery("(SELECT ts, sum(d) FROM v_multi_p SAMPLE BY 1h) UNION ALL (SELECT ts, sum(d) FROM v_multi_p SAMPLE BY 1h) LIMIT 3")
                    .noLeakCheck()
                    .noRandomAccess()
                    .withPlanContaining("Sample By\n")
                    .withPlanNotContaining("Async Stream Group By")
                    .returns(expectedSum3);
            try (var reader = engine.getReader("multi_p")) {
                Assert.assertEquals(1, reader.getOpenPartitionCount());
            }

            engine.releaseInactive();
            assertQuery("SELECT ts, sum(c) FROM (SELECT ts, count(*) c FROM v_multi_p SAMPLE BY 1m) SAMPLE BY 1h LIMIT 1")
                    .noLeakCheck()
                    .noRandomAccess()
                    .timestamp("ts")
                    .withPlanContaining("Sample By\n")
                    .withPlanNotContaining("Async Stream Group By")
                    .returns("""
                            ts\tsum
                            2026-01-01T00:00:00.000000Z\t84
                            """);
            try (var reader = engine.getReader("multi_p")) {
                Assert.assertEquals(1, reader.getOpenPartitionCount());
            }

            // DESC order requires reading all buckets, so parallel stream GROUP BY still runs.
            assertQuery("SELECT ts, count(*), sum(d) FROM v_multi_p SAMPLE BY 1h ORDER BY ts DESC LIMIT 3")
                    .noLeakCheck()
                    .expectSize()
                    .timestampDesc("ts")
                    .withPlanContaining("Async Stream Group By")
                    .returns("""
                            ts\tcount\tsum
                            2026-01-30T23:00:00.000000Z\t83\t4976597.0
                            2026-01-30T22:00:00.000000Z\t83\t4969708.0
                            2026-01-30T21:00:00.000000Z\t84\t5022570.0
                            """);

            // Non-timestamp ASC sort and ASC NULLS LAST still require reading all buckets, so parallel stream GROUP BY runs.
            assertQuery("SELECT ts, sum(d) s FROM v_multi_p SAMPLE BY 1h ORDER BY s ASC LIMIT 3")
                    .noLeakCheck()
                    .expectSize()
                    .withPlanContaining("Async Stream Group By")
                    .returns("""
                            ts\ts
                            2026-01-01T00:00:00.000000Z\t3570.0
                            2026-01-01T01:00:00.000000Z\t10458.0
                            2026-01-01T02:00:00.000000Z\t17347.0
                            """);
            assertQuery("SELECT ts, sum(d) s FROM v_multi_p SAMPLE BY 1h ORDER BY ts ASC NULLS LAST LIMIT 3")
                    .noLeakCheck()
                    .expectSize()
                    .withPlanContaining("Async Stream Group By")
                    .returns(expectedSum3.replace("sum", "s"));
            // Direct-ref outer projection over FILL reaches isAscendingTimestampSort's timestamp-column check.
            assertQuery("SELECT * FROM (SELECT ts, sum(d) s FROM v_multi_p SAMPLE BY 1h FILL(NULL)) ORDER BY s ASC LIMIT 3")
                    .noLeakCheck()
                    .expectSize()
                    .withPlanContaining("Sample By Fill", "Async Stream Group By")
                    .returns("""
                            ts\ts
                            2026-01-01T00:00:00.000000Z\t3570.0
                            2026-01-01T01:00:00.000000Z\t10458.0
                            2026-01-01T02:00:00.000000Z\t17347.0
                            """);

            // D1: streaming window functions over view SAMPLE BY under LIMIT keep lazy Sample By cursor (1/30 partitions).
            assertQuery("SELECT ts, s, sum(s) OVER (ORDER BY ts) r FROM (SELECT ts, sum(d) s FROM v_multi_p SAMPLE BY 1h) LIMIT 3")
                    .noLeakCheck()
                    .noRandomAccess()
                    .timestamp("ts")
                    .withPlanContaining("Sample By\n")
                    .withPlanNotContaining("Async Stream Group By")
                    .returns("""
                            ts\ts\tr
                            2026-01-01T00:00:00.000000Z\t3570.0\t3570.0
                            2026-01-01T01:00:00.000000Z\t10458.0\t14028.0
                            2026-01-01T02:00:00.000000Z\t17347.0\t31375.0
                            """);
            for (String sql : new String[]{
                    "SELECT ts, s, sum(s) OVER (ORDER BY ts) r FROM (SELECT ts, sum(d) s FROM v_multi_p SAMPLE BY 1h) LIMIT 3",
                    "SELECT ts, s, row_number() OVER () r FROM (SELECT ts, sum(d) s FROM v_multi_p SAMPLE BY 1h) LIMIT 3",
                    "SELECT ts, s, lag(s) OVER (ORDER BY ts) r FROM (SELECT ts, sum(d) s FROM v_multi_p SAMPLE BY 1h) LIMIT 3"
            }) {
                assertLazySampleByPlanAndPartitions(sql, "multi_p", 1);
            }
            // Blocking windows (non-timestamp ORDER BY or MULTI_PASS) still drain all rows, so parallel SAMPLE BY runs.
            assertQuery("SELECT ts, s, sum(s) OVER (ORDER BY s) r FROM (SELECT ts, sum(d) s FROM v_multi_p SAMPLE BY 1h) LIMIT 3")
                    .noLeakCheck()
                    .assertsPlanContaining("Async Stream Group By");
            assertQuery("SELECT ts, s, sum(s) OVER (ORDER BY ts ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING) r FROM (SELECT ts, sum(d) s FROM v_multi_p SAMPLE BY 1h) LIMIT 3")
                    .noLeakCheck()
                    .assertsPlanContaining("Async Stream Group By");

            // D2: ASOF/LT joins over view SAMPLE BY under LIMIT keep lazy Sample By cursor (1/30 partitions).
            execute("CREATE TABLE rates AS ("
                    + "SELECT timestamp_sequence('2026-01-01', 43_200_000L) ts, (x % 10)::DOUBLE rate "
                    + "FROM long_sequence(60_000)"
                    + ") TIMESTAMP(ts) PARTITION BY DAY");
            for (String sql : new String[]{
                    "SELECT a.ts, a.s, b.rate FROM (SELECT ts, sum(d) s FROM v_multi_p SAMPLE BY 1h) a ASOF JOIN rates b LIMIT 3",
                    "SELECT a.ts, a.s, b.rate FROM (SELECT ts, sum(d) s FROM v_multi_p SAMPLE BY 1h) a ASOF JOIN rates b TOLERANCE 2h LIMIT 3",
                    "SELECT a.ts, a.s, b.rate FROM (SELECT ts, sum(d) s FROM v_multi_p SAMPLE BY 1h) a LT JOIN rates b LIMIT 3",
                    "SELECT a.ts, a.rate, b.s FROM rates a ASOF JOIN (SELECT ts, sum(d) s FROM v_multi_p SAMPLE BY 1h) b LIMIT 3",
                    "SELECT a.ts, a.rate, b.s FROM rates a LT JOIN (SELECT ts, sum(d) s FROM v_multi_p SAMPLE BY 1h) b LIMIT 3"
            }) {
                assertLazySampleByPlanAndPartitions(sql, "multi_p", 1);
            }
            // Relational hash join slave drains its input, so parallel SAMPLE BY runs on the hashed slave.
            assertQuery("SELECT a.ts, a.rate, b.s FROM rates a INNER JOIN (SELECT ts, sum(d) s FROM v_multi_p SAMPLE BY 1h) b ON a.ts = b.ts LIMIT 3")
                    .noLeakCheck()
                    .assertsPlanContaining("Async Stream Group By");

            // D4: multi-key ORDER BY starting with ascending designated timestamp keeps lazy Sample By cursor (1/30 partitions).
            for (String sql : new String[]{
                    "SELECT ts, count(*) c, sum(d) s FROM v_multi_p SAMPLE BY 1h ORDER BY ts ASC, s DESC LIMIT 3",
                    "(SELECT ts, sum(d) s FROM v_multi_p SAMPLE BY 1h) UNION ALL (SELECT ts, sum(d) s FROM v_multi_p SAMPLE BY 1h) ORDER BY ts ASC, s DESC LIMIT 3"
            }) {
                assertLazySampleByPlanAndPartitions(sql, "multi_p", 1);
            }

            // Siblings: WINDOW JOIN, HORIZON JOIN, UNION, EXCEPT left branch, and nested stream GROUP BY under LIMIT.
            assertLazySampleByPlanAndPartitions(
                    "SELECT a.ts, a.s, sum(b.rate) r FROM (SELECT ts, sum(d) s FROM v_multi_p SAMPLE BY 1h) a WINDOW JOIN rates b RANGE BETWEEN 1 HOUR PRECEDING AND CURRENT ROW LIMIT 3",
                    "multi_p",
                    1
            );
            // INTERSECT left branch streams lazily (Sample By, 1/30 partitions) while right branch hashes in parallel (Async Stream Group By).
            final String intersectSql = "SELECT ts, s FROM (SELECT ts, sum(d) s FROM v_multi_p SAMPLE BY 1h) INTERSECT SELECT ts, sum(d) s FROM v_multi_p WHERE ts < '2026-01-01T06:00:00Z' SAMPLE BY 1h LIMIT 3";
            assertQuery(intersectSql).noLeakCheck().assertsPlanContaining("Sample By\n", "Hash\n            Async Stream Group By");
            engine.releaseInactive();
            Assert.assertTrue(countRows(intersectSql) > 0);
            try (var reader = engine.getReader("multi_p")) {
                Assert.assertEquals(1, reader.getOpenPartitionCount());
            }
            assertLazySampleByPlanAndPartitions(
                    "(SELECT ts, sum(d) s FROM v_multi_p SAMPLE BY 1h) UNION (SELECT ts, sum(d) s FROM v_multi_p SAMPLE BY 1h) LIMIT 3",
                    "multi_p",
                    1
            );
            assertLazySampleByPlanAndPartitions(
                    "SELECT ts, s FROM (SELECT ts, sum(d) s FROM v_multi_p SAMPLE BY 1h) EXCEPT SELECT ts, rate FROM rates WHERE ts < '2026-01-01T00:00:00Z' LIMIT 3",
                    "multi_p",
                    1
            );
            assertLazySampleByPlanAndPartitions(
                    "SELECT timestamp_floor('1d', ts) day_ts, sum(s) FROM (SELECT ts, sum(d) s FROM v_multi_p SAMPLE BY 1h) LIMIT 1",
                    "multi_p",
                    2
            );
            // EXCEPT right branch builds a hash set, so parallel SAMPLE BY still runs on the right branch.
            assertQuery("SELECT ts, rate FROM rates WHERE ts < '2026-01-01T01:00:00Z' EXCEPT SELECT ts, s FROM (SELECT ts, sum(d) s FROM v_multi_p SAMPLE BY 1h) LIMIT 3")
                    .noLeakCheck()
                    .assertsPlanContaining("Async Stream Group By");
        });
    }

    @Test
    public void testSampleByLoweredToGroupByOverView() throws Exception {
        assertMemoryLeak(() -> {
            createTrades();
            createXlonView();
            createXlonPlainView();
            // TIMESTAMP(ts) keeps its declaring projection and lowers to serial Stream Group By
            assertQuery("SELECT ts, client, sum(last_qty) s FROM (SELECT ts, client, last_qty FROM trades WHERE venue = 'XLON') TIMESTAMP(ts) SAMPLE BY 1h ORDER BY ts, client")
                    .noLeakCheck()
                    .inferRandomAccess()
                    .inferTimestamp()
                    .sizeMayVary()
                    .withPlanContaining("Stream Group By", "SelectedRecord")
                    .withPlanNotContaining("Sample By\n")
                    .returns("""
                            ts\tclient\ts
                            2026-12-08T10:00:00.000000Z\tCL0\t100
                            2026-12-09T09:00:00.000000Z\tCL0\t10
                            2026-12-09T09:00:00.000000Z\tCL1\t30
                            2026-12-09T10:00:00.000000Z\tCL0\t100
                            """);
            // ROLLUP and sub-millisecond strides lower to AggregatePlan
            assertQuery("SELECT event_ts, account, sum(volume) s FROM xlon SAMPLE BY 1h ROLLUP(account) ORDER BY event_ts, account")
                    .noLeakCheck()
                    .inferRandomAccess()
                    .inferTimestamp()
                    .sizeMayVary()
                    .withPlanNotContaining("Sample By\n")
                    .returns("""
                            event_ts\taccount\ts
                            2026-12-08T10:00:00.000000Z\t\t100
                            2026-12-08T10:00:00.000000Z\tCL0\t100
                            2026-12-09T09:00:00.000000Z\t\t40
                            2026-12-09T09:00:00.000000Z\tCL0\t10
                            2026-12-09T09:00:00.000000Z\tCL1\t30
                            2026-12-09T10:00:00.000000Z\t\t100
                            2026-12-09T10:00:00.000000Z\tCL0\t100
                            """);
            assertQuery("SELECT ts, client, sum(CASE WHEN client IN (SELECT client FROM trades WHERE last_px = 2.5) THEN last_qty ELSE 0 END) s "
                    + "FROM xlon_plain SAMPLE BY 1h ROLLUP(client) ORDER BY ts, client")
                    .noLeakCheck()
                    .inferRandomAccess()
                    .inferTimestamp()
                    .sizeMayVary()
                    .withPlanNotContaining("Sample By\n")
                    .returns("""
                            ts\tclient\ts
                            2026-12-08T10:00:00.000000Z\t\t0
                            2026-12-08T10:00:00.000000Z\tCL0\t0
                            2026-12-09T09:00:00.000000Z\t\t30
                            2026-12-09T09:00:00.000000Z\tCL0\t0
                            2026-12-09T09:00:00.000000Z\tCL1\t30
                            2026-12-09T10:00:00.000000Z\t\t0
                            2026-12-09T10:00:00.000000Z\tCL0\t0
                            """);
            assertQuery("SELECT ts, CASE WHEN client IN (SELECT client FROM trades WHERE last_px = 2.5) THEN 'x' ELSE 'y' END k, sum(last_qty) s "
                    + "FROM xlon_plain SAMPLE BY 1500n ORDER BY ts, k")
                    .noLeakCheck()
                    .inferRandomAccess()
                    .inferTimestamp()
                    .sizeMayVary()
                    .withPlanNotContaining("Sample By\n")
                    .returns("""
                            ts\tk\ts
                            2026-12-08T10:00:00.000000Z\ty\t100
                            2026-12-09T09:00:00.000000Z\ty\t10
                            2026-12-09T09:10:00.000000Z\tx\t30
                            2026-12-09T10:00:00.000000Z\ty\t40
                            2026-12-09T10:07:00.000000Z\ty\t60
                            """);
        });
    }

    @Test
    public void testSampleByOrderedByAggregateStreams() throws Exception {
        assertMemoryLeak(() -> {
            createTrades();
            createXlonPlainView();
            assertQuery("SELECT ts, sum(last_qty) s FROM xlon_plain WHERE ts IN '2026-12-09' SAMPLE BY 30m ORDER BY s DESC LIMIT 1")
                    .noLeakCheck()
                    .inferRandomAccess()
                    .sizeMayVary()
                    .withPlanContaining("Async Stream Group By workers: 1")
                    .withPlanNotContaining("Long Top K")
                    .returns("""
                            ts\ts
                            2026-12-09T10:00:00.000000Z\t100
                            """);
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
    public void testSampleByOverLiveViewKeepsTheCursor() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE base (ts TIMESTAMP, k SYMBOL, v LONG) TIMESTAMP(ts) PARTITION BY DAY WAL");
            drainWalQueue();
            execute("""
                    CREATE LIVE VIEW lv FLUSH EVERY 1s START FROM BEGINNING AS
                    SELECT ts, v, sum(v) OVER (PARTITION BY k ORDER BY ts ROWS BETWEEN 1 PRECEDING AND CURRENT ROW) s FROM base""");
            final String query = "SELECT ts, sum(v) s FROM (SELECT ts, v FROM lv) SAMPLE BY 1h";
            assertQuery(query).noLeakCheck().assertsPlanContaining("Sample By\n");
            assertQuery(query).noLeakCheck().assertsPlanNotContaining("Group By");
        });
    }

    @Test
    public void testSampleByOverTableByName() throws Exception {
        assertMemoryLeak(() -> {
            createTrades();
            assertQuery("""
                    SELECT * FROM (
                        SELECT ts, client, sum(last_qty) s FROM trades WHERE venue = 'XLON' AND ts IN '2026-12-09' SAMPLE BY 30m FILL(NULL)
                    ) WHERE client = 'CL1'""")
                    .noLeakCheck()
                    .inferRandomAccess()
                    .sizeMayVary()
                    .timestamp("ts")
                    .withPlanContaining("Async Stream Group By workers: 1", "filter: (venue='XLON' and client='CL1')")
                    .returns("""
                            ts\tclient\ts
                            2026-12-09T09:00:00.000000Z\tCL1\t30
                            """);
            assertQuery("SELECT ts, count_distinct(client) c FROM trades SAMPLE BY 1h").noLeakCheck().assertsPlanContaining("Async Group By");
        });
    }

    @Test
    public void testSampleByOverViewStreamsOrKeepsTheCursor() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE ticks (ts TIMESTAMP, sym SYMBOL INDEX, px DOUBLE, qty LONG) TIMESTAMP(ts) PARTITION BY DAY");
            execute("INSERT INTO ticks VALUES ('2026-12-09T09:00:00Z', 'A', 1.0, 1), ('2026-12-09T10:00:00Z', 'B', 2.0, 2)");
            final String[] sources = {
                    "(SELECT ts, sym, px, qty FROM ticks WHERE qty > 0)",
                    "(SELECT ts, sym, px, qty FROM ticks WHERE sym IN ('A', 'B'))"
            };
            final String[] streamed = {
                    "SELECT ts, sum(qty) s FROM %s SAMPLE BY 1h",
                    "SELECT ts, first(px) o, max(px) h, last(px) c FROM %s SAMPLE BY 1h",
                    "SELECT ts, first(px) f, last(px) l FROM %s SAMPLE BY 1h",
                    "SELECT ts, sum(qty) s FROM %s SAMPLE BY 1h FROM '2026-12-09' TO '2026-12-10'",
                    "SELECT ts, sum(qty) s FROM %s SAMPLE BY 1h FILL(NULL)",
                    "SELECT ts, 'x' k, sum(qty) s FROM %s SAMPLE BY 1h FILL(PREV)",
                    "SELECT ts, last(qty) l FROM %s SAMPLE BY 1h FILL(0)"
            };
            final String[] sampled = {
                    "SELECT ts, sym, sum(qty) s FROM %s SAMPLE BY 1h",
                    "SELECT ts, lower(sym) k, sum(qty) s FROM %s SAMPLE BY 1h",
                    "SELECT ts, sym, sum(qty) s FROM %s SAMPLE BY 1h FILL(NULL)",
                    "SELECT ts, sum(qty) s, count_distinct(sym) c FROM %s SAMPLE BY 1h",
                    "SELECT ts, twap(px, ts) t FROM %s SAMPLE BY 1h",
                    "SELECT ts, string_agg(sym::STRING, ',') a FROM %s SAMPLE BY 1h",
                    "SELECT ts, sum(qty) s FROM %s SAMPLE BY 1d ALIGN TO CALENDAR TIME ZONE 'Europe/London'",
                    "SELECT ts, sum(qty * rnd_double()) s FROM %s SAMPLE BY 1h",
                    "SELECT ts, sum(qty) s FROM (SELECT * FROM %s WHERE ts <= systimestamp()) SAMPLE BY 1h",
                    "SELECT ts, sum(qty) s FROM (SELECT * FROM %s WHERE rnd_double() >= 0) SAMPLE BY 1h"
            };
            for (int s = 0; s < sources.length; s++) {
                final String source = sources[s];
                final boolean isSymbolIndexScan = s == 1;
                for (boolean isParallel : new boolean[]{true, false}) {
                    for (boolean isStreamEnabled : new boolean[]{true, false}) {
                        sqlExecutionContext.setParallelGroupByEnabled(isParallel);
                        sqlExecutionContext.setStreamGroupByEnabled(isStreamEnabled);
                        for (String query : streamed) {
                            assertStreamOrCursor(query.formatted(source), !isSymbolIndexScan && isParallel && isStreamEnabled);
                        }
                        for (String query : sampled) {
                            assertStreamOrCursor(query.formatted(source), false);
                        }
                    }
                }
            }
        });
    }

    @Test
    public void testSampleByOverViewSubqueryAndCte() throws Exception {
        assertMemoryLeak(() -> {
            createTrades();
            createXlonView();
            createXlonPlainView();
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
                    .inferRandomAccess()
                    .expectSize()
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
                    .inferRandomAccess()
                    .sizeMayVary()
                    .timestamp("event_ts")
                    .withPlanContaining("Sample By\n", "keys: [event_ts,account]", "filter: venue='XLON'")
                    .withPlanNotContaining("Group By")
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
    public void testSampleByReadTwiceMatchesItself() throws Exception {
        assertMemoryLeak(() -> {
            final WorkerPool pool = new TestWorkerPool(4);
            executeWithPool(pool, (engine, compiler, ctx) -> {
                // Adding up the days of a month in the opposite order changes the last digit of its sum, also per symbol.
                // January sums to 660000001.2, February to 990000001.8 and March to 770000001.4. B leads February.
                execute(compiler, "CREATE TABLE fills (ts TIMESTAMP, sym SYMBOL, px DOUBLE, qty LONG, oid LONG) TIMESTAMP(ts) PARTITION BY DAY", ctx);
                execute(compiler, """
                        INSERT INTO fills VALUES
                        ('2026-01-05T01:00:00Z', 'A', 100000000.1, 1, 1), ('2026-01-05T02:00:00Z', 'B', 10000000.1, 1, 2),
                        ('2026-01-06T01:00:00Z', 'A', 100000000.1, 1, 3), ('2026-01-06T02:00:00Z', 'B', 10000000.1, 1, 4),
                        ('2026-01-07T01:00:00Z', 'A', 400000000.4, 1, 5), ('2026-01-07T02:00:00Z', 'B', 40000000.4, 1, 6),
                        ('2026-02-05T01:00:00Z', 'A', 10000000.1, 1, 7), ('2026-02-05T02:00:00Z', 'B', 100000000.1, 1, 8),
                        ('2026-02-06T01:00:00Z', 'A', 50000000.5, 1, 9), ('2026-02-06T02:00:00Z', 'B', 500000000.5, 1, 10),
                        ('2026-02-07T01:00:00Z', 'A', 30000000.3, 1, 11), ('2026-02-07T02:00:00Z', 'B', 300000000.3, 1, 12),
                        ('2026-03-05T01:00:00Z', 'A', 100000000.1, 1, 13), ('2026-03-05T02:00:00Z', 'B', 10000000.1, 1, 14),
                        ('2026-03-06T01:00:00Z', 'A', 400000000.4, 1, 15), ('2026-03-06T02:00:00Z', 'B', 40000000.4, 1, 16),
                        ('2026-03-07T01:00:00Z', 'A', 200000000.2, 1, 17), ('2026-03-07T02:00:00Z', 'B', 20000000.2, 1, 18)
                        """, ctx);
                execute(compiler, "CREATE TABLE levels (id INT, y DOUBLE)", ctx);
                execute(compiler, "INSERT INTO levels VALUES (1, 700000000.0), (2, 800000000.0), (3, 1000000000.0)", ctx);
                execute(compiler, "CREATE VIEW fills_view AS (SELECT ts, sym, px, qty, oid FROM fills WHERE px > 0)", ctx);
                execute(compiler, "CREATE VIEW monthly AS (SELECT ts, sum(px) s FROM fills_view SAMPLE BY 1M)", ctx);
                final String sums = "WITH m AS (SELECT ts, sum(px) s FROM fills_view SAMPLE BY 1M) ";
                final String join = "SELECT a.ts, b.ts ts2 FROM m a JOIN m b ON (s) ORDER BY a.ts DESC";
                final String months = """
                        ts\tts2
                        2026-03-01T00:00:00.000000Z\t2026-03-01T00:00:00.000000Z
                        2026-02-01T00:00:00.000000Z\t2026-02-01T00:00:00.000000Z
                        2026-01-01T00:00:00.000000Z\t2026-01-01T00:00:00.000000Z
                        """;
                final String[][] streamedQueries = {
                        {sums + join, months},
                        {"SELECT a.ts, b.ts ts2 FROM monthly a JOIN monthly b ON (s) ORDER BY a.ts DESC", months},
                        // every row of a month has the same qty, so any oid of the month ties
                        {"WITH m AS (SELECT ts, arg_max(oid, qty) s FROM fills_view SAMPLE BY 1M) " + join, months},
                        {
                                sums + "SELECT ts FROM (SELECT ts, s FROM m WHERE s = (SELECT max(s) FROM m) ORDER BY ts DESC)",
                                """
                                ts
                                2026-02-01T00:00:00.000000Z
                                """
                        },
                        {
                                sums + "SELECT ts FROM (SELECT * FROM (SELECT ts, s FROM m ORDER BY ts DESC LIMIT 2) UNION SELECT ts, s FROM m) ORDER BY ts",
                                """
                                ts
                                2026-01-01T00:00:00.000000Z
                                2026-02-01T00:00:00.000000Z
                                2026-03-01T00:00:00.000000Z
                                """
                        },
                        {
                                sums + "SELECT ts FROM (SELECT * FROM (SELECT ts, s FROM m ORDER BY ts DESC LIMIT 2) EXCEPT SELECT ts, s FROM m) ORDER BY ts",
                                "ts\n"
                        },
                        {
                                sums + "SELECT m.ts, l.c FROM m CROSS JOIN LATERAL (SELECT count() c FROM levels WHERE levels.y > m.s) l ORDER BY m.ts DESC",
                                """
                                ts\tc
                                2026-03-01T00:00:00.000000Z\t2
                                2026-02-01T00:00:00.000000Z\t1
                                2026-01-01T00:00:00.000000Z\t3
                                """
                        },
                        // the comma binds looser than RIGHT JOIN, so each month pairs with every level
                        {
                                sums + "SELECT m.ts, id, CASE WHEN v > 0 THEN 1 ELSE 0 END c "
                                        + "FROM m, UNNEST(ARRAY[m.s]) a(v) RIGHT JOIN levels ON levels.y > v ORDER BY m.ts DESC, id",
                                """
                                ts\tid\tc
                                2026-03-01T00:00:00.000000Z\t1\t0
                                2026-03-01T00:00:00.000000Z\t2\t1
                                2026-03-01T00:00:00.000000Z\t3\t1
                                2026-02-01T00:00:00.000000Z\t1\t0
                                2026-02-01T00:00:00.000000Z\t2\t0
                                2026-02-01T00:00:00.000000Z\t3\t1
                                2026-01-01T00:00:00.000000Z\t1\t1
                                2026-01-01T00:00:00.000000Z\t2\t1
                                2026-01-01T00:00:00.000000Z\t3\t1
                                """
                        },
                        // binding runs the IN list, before it binds the source that must return the same sums
                        // per-day frames sum each day first, then merge in ascending day order:
                        // Mar: (110000000.2 + 440000000.8) + 220000000.4 = 7.700000014E8
                        // Feb: (110000000.2 + 550000001.0) + 330000000.6 = 9.900000018000001E8
                        // Jan: (110000000.2 + 110000000.2) + 440000000.8 = 6.600000011999999E8
                        {
                                "SELECT * FROM monthly PIVOT (count() FOR s IN (SELECT s FROM monthly ORDER BY ts DESC))",
                                """
                                7.700000014E8\t9.900000018000001E8\t6.600000011999999E8
                                1\t1\t1
                                """
                        }
                };
                for (String[] query : streamedQueries) {
                    assertQuery(query[0])
                            .noLeakCheck()
                            .inferRandomAccess()
                            .inferTimestamp()
                            .sizeMayVary()
                            .withEngine(engine)
                            .withContext(ctx)
                            .withPlanContaining("Stream Group By workers: 4")
                            .withPlanNotContaining("Sample By\n")
                            .returns(query[1]);
                }
                // keyed SAMPLE BY over a view keeps the Sample By cursor
                assertQuery("WITH m AS (SELECT ts, sym, sum(px) s FROM fills_view SAMPLE BY 1M) "
                        + "SELECT a.ts, a.sym FROM m a JOIN (SELECT ts, max(s) top FROM m) b ON a.ts = b.ts AND a.s = b.top ORDER BY a.ts DESC")
                        .noLeakCheck()
                        .inferRandomAccess()
                        .inferTimestamp()
                        .sizeMayVary()
                        .withEngine(engine)
                        .withContext(ctx)
                        .withPlanContaining("Sample By\n")
                        .withPlanNotContaining("Stream Group By workers")
                        .returns("""
                                ts\tsym
                                2026-03-01T00:00:00.000000Z\tA
                                2026-02-01T00:00:00.000000Z\tB
                                2026-01-01T00:00:00.000000Z\tA
                                """);
                // with its own TIMESTAMP clause the projection stays intact and lowers to serial Stream Group By
                assertQuery("WITH m AS (SELECT ts, sum(px) s FROM (SELECT ts, px FROM fills WHERE qty > 0) TIMESTAMP(ts) SAMPLE BY 1M) " + join)
                        .noLeakCheck()
                        .inferRandomAccess()
                        .inferTimestamp()
                        .sizeMayVary()
                        .withEngine(engine)
                        .withContext(ctx)
                        .withPlanContaining("Stream Group By", "SelectedRecord")
                        .withPlanNotContaining("Sample By\n")
                        .returns(months);
            });
        });
    }

    @Test
    public void testSampleByReadTwicePlans() throws Exception {
        assertMemoryLeak(() -> {
            createTrades();
            createXlonPlainView();
            execute("CREATE VIEW chix_plain AS (SELECT ts, client, last_qty FROM trades WHERE venue = 'CHIX')");
            final String hourly = "SELECT ts, sum(last_qty) s FROM xlon_plain SAMPLE BY 1h";
            final String chixHourly = "SELECT ts, sum(last_qty) s FROM chix_plain SAMPLE BY 1h";
            final String[] multi = {
                    "SELECT a.ts, a.s, b.s s2 FROM (" + hourly + ") a JOIN (" + chixHourly + ") b ON (ts)",
                    "SELECT a.ts, a.s, b.s s2 FROM (" + hourly + ") a ASOF JOIN (" + chixHourly + ") b",
                    "(" + hourly + ") UNION ALL (" + chixHourly + ")",
                    "SELECT ts, sum(s) s FROM (" + hourly + ") SAMPLE BY 1d",
                    "SELECT ts, sum(CASE WHEN client IN (SELECT client FROM (SELECT ts, client, sum(last_qty) s FROM chix_plain SAMPLE BY 1h)) "
                            + "THEN last_qty ELSE 0 END) s FROM xlon_plain SAMPLE BY 1h",
                    "SELECT * FROM (" + hourly + ") PIVOT (count() FOR s IN (SELECT DISTINCT s FROM (" + hourly + ")))",
                    "SELECT m.ts, l.c FROM (" + hourly + ") m CROSS JOIN LATERAL (SELECT count() c FROM trades WHERE trades.last_qty > m.s) l"
            };
            final String unknownColumn = "SELECT nope FROM (" + hourly + ") a JOIN (" + hourly + ") b ON (ts)";
            final String[] single = {
                    "SELECT a.ts, a.s, b.s s2 FROM (" + hourly + ") a JOIN (SELECT ts, sum(last_qty) s FROM trades SAMPLE BY 1h) b ON (ts)",
                    "SELECT * FROM (" + hourly + ") PIVOT (count() FOR s IN (SELECT DISTINCT last_qty FROM trades))",
                    "SELECT m.ts, v FROM (" + hourly + ") m, UNNEST(ARRAY[1.0]) a(v) JOIN trades ON trades.last_px > v"
            };
            try (SqlCompiler compiler = engine.getSqlCompiler()) {
                for (String query : multi) {
                    assertQuery(query).noLeakCheck().withCompiler(compiler).assertsPlanContaining("Async Stream Group By");
                    assertQuery(hourly).noLeakCheck().withCompiler(compiler).assertsPlanContaining("Async Stream Group By");
                }
                try {
                    compiler.compile(unknownColumn, sqlExecutionContext);
                    Assert.fail();
                } catch (SqlException e) {
                    TestUtils.assertContains(e.getFlyweightMessage(), "Invalid column: nope");
                }
                assertQuery(hourly).noLeakCheck().withCompiler(compiler).assertsPlanContaining("Async Stream Group By");
                for (String query : single) {
                    assertQuery(query).noLeakCheck().withCompiler(compiler).assertsPlanContaining("Async Stream Group By");
                    assertQuery(query).noLeakCheck().withCompiler(compiler).assertsPlanNotContaining("Sample By\n");
                }
            }
        });
    }

    @Test
    public void testSampleByShapesThatKeepTheCursor() throws Exception {
        assertMemoryLeak(() -> {
            createTrades();
            createXlonPlainView();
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
            // FILL(LINEAR) keeps the interpolating Sample By cursor, with parallel stream pre-aggregation below it
            assertQuery("SELECT ts, sum(last_qty) s FROM xlon_plain WHERE ts IN '2026-12-09' SAMPLE BY 30m FILL(LINEAR)")
                    .noLeakCheck()
                    .inferRandomAccess()
                    .sizeMayVary()
                    .timestamp("ts")
                    .withPlanContaining("Sample By\n  fill: linear", "Async Stream Group By workers: 1")
                    .returns("""
                            ts\ts
                            2026-12-09T09:00:00.000000Z\t40
                            2026-12-09T09:30:00.000000Z\t70
                            2026-12-09T10:00:00.000000Z\t100
                            """);
        });
    }

    @Test
    public void testSampleByUnreadBucketOverViewStreams() throws Exception {
        assertMemoryLeak(() -> {
            createTrades();
            createTradesDash();
            assertQuery("SELECT sum(size) s FROM trades_dash SAMPLE BY 5m")
                    .noLeakCheck()
                    .noRandomAccess()
                    .withPlanContaining("Async Stream Group By workers: 1")
                    .withPlanNotContaining("Sample By\n")
                    .returns("""
                            s
                            10
                            20
                            30
                            90
                            60
                            """);
        });
    }

    @Test
    public void testStreamGroupByLimitWithParallelFilterDisabledOpensSinglePartition() throws Exception {
        assertMemoryLeak(() -> {
            sqlExecutionContext.setParallelFilterEnabled(false);
            try {
                execute("CREATE TABLE events AS ("
                        + "SELECT timestamp_sequence('2026-01-01', 43_200_000L) ts, x::DOUBLE v, (x % 10)::LONG extra "
                        + "FROM long_sequence(60_000)"
                        + ") TIMESTAMP(ts) PARTITION BY DAY");
                execute("CREATE VIEW v_renamed_filtered AS (SELECT ts event_ts, v volume FROM events WHERE extra >= 0)");

                // D3: limited stream GROUP BY over filtered renaming view stays on serial Stream Group By (1/30 partitions).
                final String d3Sql = "SELECT timestamp_floor('1h', event_ts) b, sum(volume) s FROM v_renamed_filtered LIMIT 3";
                assertQuery(d3Sql).noLeakCheck().assertsPlanContaining("Stream Group By");
                assertQuery(d3Sql).noLeakCheck().assertsPlanNotContaining("Async Stream Group By");
                engine.releaseInactive();
                Assert.assertTrue(countRows(d3Sql) > 0);
                try (var reader = engine.getReader("events")) {
                    Assert.assertEquals(1, reader.getOpenPartitionCount());
                }

                // Unlimited stream GROUP BY still steals the serial filter and runs in parallel.
                assertQuery("SELECT timestamp_floor('1h', event_ts) b, sum(volume) s FROM v_renamed_filtered")
                        .noLeakCheck()
                        .assertsPlanContaining("Async Stream Group By");

                // Hash GROUP BY under LIMIT still drains all rows, so it still steals the serial filter and runs in parallel.
                assertQuery("SELECT volume % 5 k, sum(volume) s FROM v_renamed_filtered LIMIT 3")
                        .noLeakCheck()
                        .assertsPlanContaining("Async Group By");
            } finally {
                sqlExecutionContext.setParallelFilterEnabled(configuration.isSqlParallelFilterEnabled());
            }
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

    private void assertLazySampleByPlanAndPartitions(String sql, String tableName, int maxOpenPartitions) throws Exception {
        assertQuery(sql).noLeakCheck().assertsPlanContaining("Sample By\n");
        assertQuery(sql).noLeakCheck().assertsPlanNotContaining("Async Stream Group By");
        engine.releaseInactive();
        Assert.assertTrue("expected at least 1 row for: " + sql, countRows(sql) > 0);
        try (var reader = engine.getReader(tableName)) {
            final int open = reader.getOpenPartitionCount();
            Assert.assertTrue(sql + ": expected <= " + maxOpenPartitions + " open partitions, got " + open, open <= maxOpenPartitions);
        }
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

    private void assertStreamOrCursor(String sql, boolean isStream) throws Exception {
        assertQuery(sql).noLeakCheck().assertsPlanContaining(isStream ? "Stream Group By" : "Sample By\n");
        assertQuery(sql).noLeakCheck().assertsPlanNotContaining("Async Group By", "GroupBy", isStream ? "Sample By\n" : "Stream Group By");
    }

    private long countRows(String sql) throws Exception {
        try (
                RecordCursorFactory factory = select(sql);
                RecordCursor cursor = factory.getCursor(sqlExecutionContext)
        ) {
            long count = 0;
            while (cursor.hasNext()) {
                count++;
            }
            return count;
        }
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

    private void createXlonPlainView() throws Exception {
        execute("CREATE VIEW xlon_plain AS (SELECT ts, client, last_qty FROM trades WHERE venue = 'XLON')");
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
