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

package io.questdb.test.griffin.engine.functions.groupby;

import io.questdb.PropertyKey;
import io.questdb.cairo.CairoEngine;
import io.questdb.cairo.SqlJitMode;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.mp.WorkerPool;
import io.questdb.std.Numbers;
import io.questdb.test.AbstractCairoTest;
import io.questdb.test.QueryAssertion;
import io.questdb.test.mp.TestWorkerPool;
import org.junit.Before;
import org.junit.Test;

/**
 * Runs mode() over every nullable argument type it accepts on 4 workers with 100-row page frames, so
 * each group's partial results from several workers meet in merge(). Table {@code tab} holds 40 daily
 * partitions of 100 rows, one page frame each, and three groups spread over all of them:
 * <ul>
 *     <li>{@code nulls}: every value is NULL;</li>
 *     <li>{@code some}: value X on the days divisible by 4, NULL on the others;</li>
 *     <li>{@code vals}: value A on two rows in three, value B on the third.</li>
 * </ul>
 * The mode of {@code nulls} is NULL, of {@code some} X, and of {@code vals} A. Column {@code dz} holds
 * -0.0 for X and A, and 1.0 for B, so its mode is 0.0 for both {@code some} and {@code vals}. Column
 * {@code l256} is NULL throughout, and mode() reads it through {@code ::long}, since LONG256 does not
 * convert to LONG implicitly. BYTE, SHORT and BOOLEAN have no NULL and stay out.
 */
public class ModeParallelGroupByTest extends AbstractCairoTest {
    private static final String ALL_MODES = """
            mode(i) i, mode(l) l, mode(dt) dt, mode(t) t, mode(tn) tn, mode(l256::long) l256, mode(f) f, mode(d) d,
            mode(dz) dz, mode(ch) ch, mode(s) s, mode(ip) ip, mode(u) u, mode(v) v, mode(sym) sym""";
    private static final String ALL_MODES_HEADER = "i\tl\tdt\tt\ttn\tl256\tf\td\tdz\tch\ts\tip\tu\tv\tsym\n";
    private static final String NULLS_ROW = "null\tnull\tnull\tnull\tnull\tnull\tnull\tnull\tnull\t\t\t\t\t\t\n";
    private static final String SOME_ROW = "0\t0\t3000\t3000000\t3000000000\tnull\t3.5\t3.25\t0.0\tc\tsc\t3.3.3.3\t"
            + "33333333-3333-3333-3333-333333333333\tvc\uD83D\uDE00\tyc\n";
    private static final String VALS_ROW = "-2147483647\t-9223372036854775807\t1000\t1000000\t1000000000\tnull\t1.5\t1.25\t0.0\ta\tsa\t1.1.1.1\t"
            + "11111111-1111-1111-1111-111111111111\tva\u0105\tya\n";
    private static final String KEYED_ALL_MODES = "k\t" + ALL_MODES_HEADER
            + "nulls\t" + NULLS_ROW
            + "some\t" + SOME_ROW
            + "vals\t" + VALS_ROW;
    private static final String SUBSET_MODES = "mode(v) v, mode(s) s, mode(sym) sym, mode(l) l";

    @Override
    @Before
    public void setUp() {
        setProperty(PropertyKey.CAIRO_SQL_PAGE_FRAME_MAX_ROWS, 100);
        setProperty(PropertyKey.CAIRO_SQL_PARALLEL_GROUPBY_ENABLED, "true");
        setProperty(PropertyKey.CAIRO_SQL_PARALLEL_HORIZON_JOIN_ENABLED, "true");
        super.setUp();
    }

    @Test
    public void testBindVariableFilter() throws Exception {
        runWithPool((engine, ctx) -> {
            createTab(engine, ctx);
            for (String key : new String[]{"nulls", "some", "vals"}) {
                ctx.getBindVariableService().clear();
                ctx.getBindVariableService().setStr(0, key);
                assertModeQuery(
                        engine,
                        ctx,
                        "SELECT " + ALL_MODES + " FROM tab WHERE k = $1",
                        ALL_MODES_HEADER + rowOf(key),
                        "Group By workers: 4",
                        "Group By"
                );
            }
        });
    }

    @Test
    public void testColumnAddedAfterData() throws Exception {
        // The first 20 days predate the columns, so their partitions read the columns as NULL.
        runWithPool((engine, ctx) -> {
            engine.execute("CREATE TABLE c (ts TIMESTAMP, k SYMBOL) TIMESTAMP(ts) PARTITION BY DAY", ctx);
            engine.execute("""
                    INSERT INTO c SELECT ((x - 1) * 864_000_000L)::TIMESTAMP, CASE WHEN x % 2 = 0 THEN 'nulls' ELSE 'vals' END
                    FROM long_sequence(2_000)""", ctx);
            engine.execute("ALTER TABLE c ADD COLUMN v VARCHAR, s STRING, sym SYMBOL, l LONG", ctx);
            engine.execute("""
                    INSERT INTO c SELECT
                        ((x + 1_999) * 864_000_000L)::TIMESTAMP,
                        CASE WHEN x % 2 = 0 THEN 'nulls' ELSE 'vals' END,
                        CASE WHEN x % 2 = 1 THEN 'va' END,
                        CASE WHEN x % 2 = 1 THEN 'sa' END,
                        CASE WHEN x % 2 = 1 THEN 'ya' END,
                        CASE WHEN x % 2 = 1 THEN 7L END
                    FROM long_sequence(2_000)""", ctx);
            assertModeQuery(
                    engine,
                    ctx,
                    "SELECT k, " + SUBSET_MODES + " FROM c ORDER BY k",
                    """
                            k\tv\ts\tsym\tl
                            nulls\t\t\t\tnull
                            vals\tva\tsa\tya\t7
                            """,
                    "Group By workers: 4",
                    "Group By"
            );
        });
    }

    @Test
    public void testConstantAndBindVariableNullArgument() throws Exception {
        // A NULL constant argument makes every partial of every group NULL-only.
        runWithPool((engine, ctx) -> {
            createTab(engine, ctx);
            final String expected = """
                    k\tv\ts\tsym\tl
                    nulls\t\t\t\tnull
                    some\t\t\t\tnull
                    vals\t\t\t\tnull
                    """;
            assertModeQuery(
                    engine,
                    ctx,
                    "SELECT k, mode(NULL::VARCHAR) v, mode(NULL::STRING) s, mode(NULL::SYMBOL) sym, mode(NULL::LONG) l FROM tab ORDER BY k",
                    expected,
                    "Group By workers: 4",
                    "Group By"
            );
            ctx.getBindVariableService().clear();
            ctx.getBindVariableService().setVarchar(0, null);
            ctx.getBindVariableService().setStr(1, null);
            ctx.getBindVariableService().setLong(2, Numbers.LONG_NULL);
            assertModeQuery(
                    engine,
                    ctx,
                    "SELECT k, mode($1::VARCHAR) v, mode($2::STRING) s, mode(NULL::SYMBOL) sym, mode($3::LONG) l FROM tab ORDER BY k",
                    expected,
                    "Group By workers: 4",
                    "Group By"
            );
        });
    }

    @Test
    public void testCte() throws Exception {
        runWithPool((engine, ctx) -> {
            createTab(engine, ctx);
            assertModeQuery(
                    engine,
                    ctx,
                    "WITH m AS (SELECT k, " + ALL_MODES + " FROM tab) SELECT * FROM m ORDER BY k",
                    KEYED_ALL_MODES,
                    "Group By workers: 4",
                    "Group By"
            );
        });
    }

    @Test
    public void testGroupByOverModeResult() throws Exception {
        // The NULL mode of group nulls forms a group of its own.
        runWithPool((engine, ctx) -> {
            createTab(engine, ctx);
            assertModeQuery(
                    engine,
                    ctx,
                    "SELECT s, sym, count() c FROM (SELECT k, mode(s) s, mode(sym) sym FROM tab) ORDER BY s",
                    """
                            s\tsym\tc
                            \t\t1
                            sa\tya\t1
                            sc\tyc\t1
                            """,
                    "Group By workers: 4",
                    "Group By"
            );
        });
    }

    @Test
    public void testHorizonJoinKeyed() throws Exception {
        // Every trade matches the price row of its own group just before it, so each group aggregates
        // exactly the rows it holds in tab.
        runWithPool((engine, ctx) -> {
            createTab(engine, ctx);
            createTrades(engine, ctx);
            assertModeQuery(
                    engine,
                    ctx,
                    "SELECT t.k, " + prefixed("p") + " FROM t HORIZON JOIN tab p ON (k) LIST (0s) AS h ORDER BY t.k",
                    KEYED_ALL_MODES,
                    "Async Horizon Join workers: 4",
                    "Horizon Join"
            );
        });
    }

    @Test
    public void testHorizonJoinMulti() throws Exception {
        runWithPool((engine, ctx) -> {
            createTab(engine, ctx);
            createTrades(engine, ctx);
            assertModeQuery(
                    engine,
                    ctx,
                    """
                            SELECT t.k, mode(p.v) pv, mode(p.sym) psym, mode(q.s) qs, mode(q.l) ql
                            FROM t
                            HORIZON JOIN tab p ON (k)
                            HORIZON JOIN tab q ON (k)
                                LIST (0s) AS h
                            ORDER BY t.k""",
                    """
                            k\tpv\tpsym\tqs\tql
                            nulls\t\t\t\tnull
                            some\tvc\uD83D\uDE00\tyc\tsc\t0
                            vals\tva\u0105\tya\tsa\t-9223372036854775807
                            """,
                    "Async Multi Horizon Join",
                    "Horizon Join"
            );
        });
    }

    @Test
    public void testHorizonJoinNotKeyed() throws Exception {
        runWithPool((engine, ctx) -> {
            createTab(engine, ctx);
            createTrades(engine, ctx);
            for (int jitMode : new int[]{SqlJitMode.JIT_MODE_ENABLED, SqlJitMode.JIT_MODE_DISABLED}) {
                ctx.setJitMode(jitMode);
                for (String key : new String[]{"nulls", "some", "vals"}) {
                    assertModeQuery(
                            engine,
                            ctx,
                            "SELECT " + prefixed("p") + " FROM t HORIZON JOIN tab p ON (k) LIST (0s) AS h WHERE t.k = '" + key + "'",
                            ALL_MODES_HEADER + rowOf(key),
                            "Horizon Join workers: 4",
                            "Horizon Join"
                    );
                }
            }
        });
    }

    @Test
    public void testIndexedSymbolFilter() throws Exception {
        // An IN list over an indexed symbol reads the index, a serial plan.
        runWithPool((engine, ctx) -> {
            createTab(engine, ctx);
            engine.execute("ALTER TABLE tab ALTER COLUMN k ADD INDEX", ctx);
            assertModeQuery(
                    engine,
                    ctx,
                    "SELECT k, " + ALL_MODES + " FROM tab WHERE k IN ('nulls', 'vals') ORDER BY k",
                    "k\t" + ALL_MODES_HEADER + "nulls\t" + NULLS_ROW + "vals\t" + VALS_ROW,
                    "FilterOnValues",
                    "Frame Scan"
            );
        });
    }

    @Test
    public void testJoinOverModeResults() throws Exception {
        runWithPool((engine, ctx) -> {
            createTab(engine, ctx);
            assertModeQuery(
                    engine,
                    ctx,
                    """
                            SELECT a.k, a.s, b.sym
                            FROM (SELECT k, mode(s) s FROM tab) a
                            JOIN (SELECT k, mode(sym) sym FROM tab) b ON a.k = b.k
                            ORDER BY a.k""",
                    """
                            k\ts\tsym
                            nulls\t\t
                            some\tsc\tyc
                            vals\tsa\tya
                            """,
                    "Group By workers: 4",
                    "Hash Join"
            );
        });
    }

    @Test
    public void testKeyed() throws Exception {
        runWithPool((engine, ctx) -> {
            createTab(engine, ctx);
            final String sql = "SELECT k, " + ALL_MODES + " FROM tab ORDER BY k";
            assertModeQuery(engine, ctx, sql, KEYED_ALL_MODES, "Group By workers: 4", "Group By");
            // The serial plan never merges and must agree.
            ctx.setParallelGroupByEnabled(false);
            assertModeQuery(engine, ctx, sql, KEYED_ALL_MODES, "GroupBy", "Group By");
        });
    }

    @Test
    public void testKeyedSharded() throws Exception {
        // A sharding threshold of 1 splits every worker's map into shards, which merge() combines shard by shard.
        setProperty(PropertyKey.CAIRO_SQL_PARALLEL_GROUPBY_SHARDING_THRESHOLD, 1);
        runWithPool((engine, ctx) -> {
            createTab(engine, ctx);
            assertModeQuery(engine, ctx, "SELECT k, " + ALL_MODES + " FROM tab ORDER BY k", KEYED_ALL_MODES, "Group By workers: 4", "Group By");
        });
    }

    @Test
    public void testLimit() throws Exception {
        runWithPool((engine, ctx) -> {
            createTab(engine, ctx);
            assertModeQuery(
                    engine,
                    ctx,
                    "SELECT k, " + ALL_MODES + " FROM tab ORDER BY k LIMIT 2",
                    "k\t" + ALL_MODES_HEADER + "nulls\t" + NULLS_ROW + "some\t" + SOME_ROW,
                    "Group By workers: 4",
                    "Top K"
            );
            assertModeQuery(
                    engine,
                    ctx,
                    "SELECT k, " + ALL_MODES + " FROM tab ORDER BY k LIMIT -1",
                    "k\t" + ALL_MODES_HEADER + "vals\t" + VALS_ROW,
                    "Group By workers: 4",
                    "Top K"
            );
        });
    }

    @Test
    public void testMaterializedView() throws Exception {
        // The refresh runs on the test thread; column dz carries -0.0 into the stored result.
        assertMemoryLeak(() -> {
            final SqlExecutionContext ctx = sqlExecutionContext;
            createTab(engine, ctx, true);
            engine.execute("""
                    CREATE MATERIALIZED VIEW mv AS (
                        SELECT ts, k, mode(v) v, mode(s) s, mode(sym) sym, mode(l) l, mode(dz) dz
                        FROM tab SAMPLE BY 10d
                    ) PARTITION BY MONTH""", ctx);
            drainWalAndMatViewQueues();
            final String bucket = """
                    #ts\tnulls\t\t\t\tnull\tnull
                    #ts\tsome\tvc\uD83D\uDE00\tsc\tyc\t0\t0.0
                    #ts\tvals\tva\u0105\tsa\tya\t-9223372036854775807\t0.0
                    """;
            assertModeQuery(
                    engine,
                    ctx,
                    "SELECT * FROM mv ORDER BY ts, k",
                    "ts\tk\tv\ts\tsym\tl\tdz\n"
                            + bucket.replace("#ts", "1970-01-01T00:00:00.000000Z")
                            + bucket.replace("#ts", "1970-01-11T00:00:00.000000Z")
                            + bucket.replace("#ts", "1970-01-21T00:00:00.000000Z")
                            + bucket.replace("#ts", "1970-01-31T00:00:00.000000Z"),
                    "mv",
                    "mv"
            );
        });
    }

    @Test
    public void testNotKeyed() throws Exception {
        runWithPool((engine, ctx) -> {
            createTab(engine, ctx);
            for (int jitMode : new int[]{SqlJitMode.JIT_MODE_ENABLED, SqlJitMode.JIT_MODE_DISABLED}) {
                ctx.setJitMode(jitMode);
                for (String key : new String[]{"nulls", "some", "vals"}) {
                    assertModeQuery(
                            engine,
                            ctx,
                            "SELECT " + ALL_MODES + " FROM tab WHERE k = '" + key + "'",
                            ALL_MODES_HEADER + rowOf(key),
                            "Group By workers: 4",
                            "Group By"
                    );
                }
            }
        });
    }

    @Test
    public void testSampleByFill() throws Exception {
        // Days 10 to 19 are filtered out, so the bucket of 1970-01-11 comes from the fill.
        runWithPool((engine, ctx) -> {
            createTab(engine, ctx);
            final String sql = "SELECT * FROM (SELECT ts, k, " + SUBSET_MODES + " FROM tab "
                    + "WHERE ts < '1970-01-11' OR ts >= '1970-01-21' SAMPLE BY 10d FILL(%s)) ORDER BY ts, k";
            final String bucket = """
                    #ts\tnulls\t\t\t\tnull
                    #ts\tsome\tvc\uD83D\uDE00\tsc\tyc\t0
                    #ts\tvals\tva\u0105\tsa\tya\t-9223372036854775807
                    """;
            final String nullBucket = """
                    #ts\tnulls\t\t\t\tnull
                    #ts\tsome\t\t\t\tnull
                    #ts\tvals\t\t\t\tnull
                    """;
            final String header = "ts\tk\tv\ts\tsym\tl\n";
            assertModeQuery(
                    engine,
                    ctx,
                    String.format(sql, "NULL"),
                    header
                            + bucket.replace("#ts", "1970-01-01T00:00:00.000000Z")
                            + nullBucket.replace("#ts", "1970-01-11T00:00:00.000000Z")
                            + bucket.replace("#ts", "1970-01-21T00:00:00.000000Z")
                            + bucket.replace("#ts", "1970-01-31T00:00:00.000000Z"),
                    "Group By workers: 4",
                    "Stream Group By"
            );
            assertModeQuery(
                    engine,
                    ctx,
                    String.format(sql, "PREV"),
                    header
                            + bucket.replace("#ts", "1970-01-01T00:00:00.000000Z")
                            + bucket.replace("#ts", "1970-01-11T00:00:00.000000Z")
                            + bucket.replace("#ts", "1970-01-21T00:00:00.000000Z")
                            + bucket.replace("#ts", "1970-01-31T00:00:00.000000Z"),
                    "Group By workers: 4",
                    "Stream Group By"
            );
        });
    }

    @Test
    public void testSubquery() throws Exception {
        runWithPool((engine, ctx) -> {
            createTab(engine, ctx);
            assertModeQuery(
                    engine,
                    ctx,
                    "SELECT * FROM (SELECT k, " + ALL_MODES + " FROM tab) WHERE k <> 'none' ORDER BY k",
                    KEYED_ALL_MODES,
                    "Group By workers: 4",
                    "Group By"
            );
        });
    }

    @Test
    public void testUnion() throws Exception {
        runWithPool((engine, ctx) -> {
            createTab(engine, ctx);
            assertModeQuery(
                    engine,
                    ctx,
                    "SELECT * FROM (SELECT k, " + ALL_MODES + " FROM tab WHERE k = 'nulls' "
                            + "UNION ALL SELECT k, " + ALL_MODES + " FROM tab WHERE k = 'vals') ORDER BY k",
                    "k\t" + ALL_MODES_HEADER + "nulls\t" + NULLS_ROW + "vals\t" + VALS_ROW,
                    "Group By workers: 4",
                    "Union All"
            );
        });
    }

    @Test
    public void testWindowFunctionOverModeResult() throws Exception {
        runWithPool((engine, ctx) -> {
            createTab(engine, ctx);
            assertModeQuery(
                    engine,
                    ctx,
                    "SELECT k, sym, row_number() OVER (ORDER BY k) rn FROM (SELECT k, mode(sym) sym FROM tab) ORDER BY k",
                    """
                            k\tsym\trn
                            nulls\t\t1
                            some\tyc\t2
                            vals\tya\t3
                            """,
                    "Group By workers: 4",
                    "Cached Window"
            );
        });
    }

    private static void assertModeQuery(
            CairoEngine engine,
            SqlExecutionContext ctx,
            String sql,
            String expected,
            String planFragment,
            String batchPlanFragment
    ) throws Exception {
        new QueryAssertion(engine, ctx, () -> {
        }, sql)
                .noLeakCheck()
                .withPlanContaining(planFragment)
                .withBatchPlanContaining(batchPlanFragment)
                .sizeMayVary()
                .inferRandomAccess()
                .inferTimestamp()
                .returns(expected);
    }

    private static void createTab(CairoEngine engine, SqlExecutionContext ctx) throws Exception {
        createTab(engine, ctx, false);
    }

    private static void createTab(CairoEngine engine, SqlExecutionContext ctx, boolean isWal) throws Exception {
        engine.execute("""
                CREATE TABLE tab (
                    ts TIMESTAMP, k SYMBOL,
                    i INT, l LONG, dt DATE, t TIMESTAMP, tn TIMESTAMP_NS, l256 LONG256,
                    f FLOAT, d DOUBLE, dz DOUBLE,
                    ch CHAR, s STRING, ip IPV4, u UUID, v VARCHAR, sym SYMBOL
                ) TIMESTAMP(ts) PARTITION BY DAY""" + (isWal ? " WAL" : " BYPASS WAL"), ctx);
        // g: 1 is value X, 2 value A, 3 value B, 0 NULL. Row 1 belongs to group some and holds X, so
        // the symbols yc of sym and some of k take key 0.
        engine.execute("""
                INSERT INTO tab
                SELECT
                    ts, k,
                    CASE g WHEN 1 THEN 0 WHEN 2 THEN -2_147_483_647 WHEN 3 THEN 2_147_483_647 END,
                    CASE g WHEN 1 THEN 0L WHEN 2 THEN -9_223_372_036_854_775_807L WHEN 3 THEN 9_223_372_036_854_775_807L END,
                    CASE g WHEN 1 THEN 3_000L::DATE WHEN 2 THEN 1_000L::DATE WHEN 3 THEN 2_000L::DATE END,
                    CASE g WHEN 1 THEN 3_000_000L::TIMESTAMP WHEN 2 THEN 1_000_000L::TIMESTAMP WHEN 3 THEN 2_000_000L::TIMESTAMP END,
                    CASE g WHEN 1 THEN 3_000_000_000L::TIMESTAMP_NS WHEN 2 THEN 1_000_000_000L::TIMESTAMP_NS WHEN 3 THEN 2_000_000_000L::TIMESTAMP_NS END,
                    NULL::LONG256,
                    CASE g WHEN 1 THEN 3.5::FLOAT WHEN 2 THEN 1.5::FLOAT WHEN 3 THEN 2.5::FLOAT END,
                    CASE g WHEN 1 THEN 3.25 WHEN 2 THEN 1.25 WHEN 3 THEN 2.25 END,
                    CASE g WHEN 1 THEN -1.0 * 0.0 WHEN 2 THEN -1.0 * 0.0 WHEN 3 THEN 1.0 END,
                    CASE g WHEN 1 THEN 'c' WHEN 2 THEN 'a' WHEN 3 THEN 'b' END,
                    CASE g WHEN 1 THEN 'sc' WHEN 2 THEN 'sa' WHEN 3 THEN 'sb' END,
                    CASE g WHEN 1 THEN '3.3.3.3'::IPV4 WHEN 2 THEN '1.1.1.1'::IPV4 WHEN 3 THEN '2.2.2.2'::IPV4 END,
                    CASE g
                        WHEN 1 THEN '33333333-3333-3333-3333-333333333333'::UUID
                        WHEN 2 THEN '11111111-1111-1111-1111-111111111111'::UUID
                        WHEN 3 THEN '22222222-2222-2222-2222-222222222222'::UUID
                    END,
                    CASE g WHEN 1 THEN 'vc\uD83D\uDE00'::VARCHAR WHEN 2 THEN 'va\u0105'::VARCHAR WHEN 3 THEN 'vb'::VARCHAR END,
                    CASE g WHEN 1 THEN 'yc' WHEN 2 THEN 'ya' WHEN 3 THEN 'yb' END
                FROM (
                    SELECT
                        ((x - 1) * 864_000_000L)::TIMESTAMP ts,
                        CASE x % 3 WHEN 0 THEN 'nulls' WHEN 1 THEN 'some' ELSE 'vals' END k,
                        CASE
                            WHEN x % 3 = 1 AND ((x - 1) / 100) % 4 = 0 THEN 1
                            WHEN x % 3 = 2 AND (x / 3) % 3 <> 0 THEN 2
                            WHEN x % 3 = 2 THEN 3
                            ELSE 0
                        END g
                    FROM long_sequence(4_000)
                )""", ctx);
    }

    private static void createTrades(CairoEngine engine, SqlExecutionContext ctx) throws Exception {
        engine.execute("CREATE TABLE t (ts TIMESTAMP, k SYMBOL) TIMESTAMP(ts) PARTITION BY DAY", ctx);
        engine.execute("""
                INSERT INTO t SELECT
                    ((x - 1) * 864_000_000L + 1)::TIMESTAMP,
                    CASE x % 3 WHEN 0 THEN 'nulls' WHEN 1 THEN 'some' ELSE 'vals' END
                FROM long_sequence(4_000)""", ctx);
    }

    private static String prefixed(String alias) {
        return ALL_MODES.replace("mode(", "mode(" + alias + ".");
    }

    private static String rowOf(String key) {
        return switch (key) {
            case "nulls" -> NULLS_ROW;
            case "some" -> SOME_ROW;
            default -> VALS_ROW;
        };
    }

    private static void runWithPool(PoolRunnable runnable) throws Exception {
        assertMemoryLeak(() -> {
            final WorkerPool pool = new TestWorkerPool(4);
            executeWithPool(pool, (engine, compiler, ctx) -> runnable.run(engine, ctx));
        });
    }

    @FunctionalInterface
    private interface PoolRunnable {
        void run(CairoEngine engine, SqlExecutionContext ctx) throws Exception;
    }
}
