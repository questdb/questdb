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

package io.questdb.test.cairo.fuzz;

import io.questdb.PropertyKey;
import io.questdb.cairo.CairoEngine;
import io.questdb.cairo.SqlJitMode;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.mp.WorkerPool;
import io.questdb.std.Rnd;
import io.questdb.std.str.StringSink;
import io.questdb.test.AbstractCairoTest;
import io.questdb.test.mp.TestWorkerPool;
import io.questdb.test.tools.TestUtils;
import org.junit.Before;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.Parameterized;

import java.util.Arrays;
import java.util.Collection;

/**
 * Compares the parallel LATEST ON with the serial one over random tables and random queries. Not a fuzz test in
 * the traditional sense, but it runs on worker threads, and it should run in CI as often as the other fuzz tests.
 */
@RunWith(Parameterized.class)
public class ParallelLatestByFuzzTest extends AbstractCairoTest {
    private static final String[] FILTERS = {
            "v_long > 50",
            "v_long % 3 = 0",
            "v_double < 0.3",
            "k_int IN (1, 3, 5)",
            "k_sym = 's1'",
            "k_varchar LIKE '%1%'",
            "k_str IS NOT NULL AND v_long < 70",
            "k_long BETWEEN 2 AND 40",
            "top_col > 10",
            "top_col IS NULL",
            // regexp_replace() is not thread-safe, so every worker filters through its own copy
            "regexp_replace(k_varchar, '1', 'x') LIKE '%x%'",
            "k_uuid != null",
            "v_double > 0.9 OR v_long < 5"
    };
    private static final String[] KEYS = {
            "k_varchar", "k_long", "k_int", "k_str", "k_uuid", "k_double", "k_varchar, k_sym", "k_int, k_long",
            "k_sym, k_varchar, k_int", "top_col", "k_varchar, top_col"
    };
    private final boolean convertToParquet;
    private final boolean enableJitCompiler;
    private final Rnd rnd = TestUtils.generateRandom(LOG);

    public ParallelLatestByFuzzTest(boolean enableJitCompiler, boolean convertToParquet) {
        this.enableJitCompiler = enableJitCompiler;
        this.convertToParquet = convertToParquet;
    }

    @Parameterized.Parameters(name = "JIT={0} parquet={1}")
    public static Collection<Object[]> data() {
        // only run a single combination per CI run
        final Rnd rnd = TestUtils.generateRandom(LOG);
        return Arrays.asList(new Object[][]{{rnd.nextBoolean(), rnd.nextBoolean()}});
    }

    @Override
    @Before
    public void setUp() {
        // A small threshold makes the high-cardinality keys shard the maps.
        setProperty(PropertyKey.CAIRO_SQL_PARALLEL_GROUPBY_SHARDING_THRESHOLD, 1 + rnd.nextInt(1_000));
        setProperty(PropertyKey.CAIRO_SQL_PARALLEL_WORK_STEALING_THRESHOLD, 1);
        setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_ROW_GROUP_SIZE, 50 + rnd.nextInt(500));
        super.setUp();
    }

    @Test
    public void testParallelLatestByMatchesSerial() throws Exception {
        assertMemoryLeak(() -> {
            final WorkerPool pool = new TestWorkerPool(4, TestUtils.getWorkerPoolMode(rnd));
            TestUtils.execute(
                    pool,
                    (engine, _, ctx) -> {
                        ctx.setJitMode(enableJitCompiler ? SqlJitMode.JIT_MODE_ENABLED : SqlJitMode.JIT_MODE_DISABLED);
                        ctx.changePageFrameSizes(1, 1 + rnd.nextInt(300));
                        createTable(engine, ctx);
                        for (int i = 0; i < 60; i++) {
                            assertParallelMatchesSerial(engine, ctx, nextQuery());
                        }
                    },
                    configuration,
                    LOG
            );
        });
    }

    private static void assertParallelMatchesSerial(CairoEngine engine, SqlExecutionContext ctx, String query) throws Exception {
        final StringSink plan = new StringSink();
        final StringSink actual = new StringSink();
        final StringSink expected = new StringSink();
        ctx.setParallelLatestByEnabled(true);
        TestUtils.printSql(engine, ctx, "EXPLAIN " + query, plan);
        TestUtils.assertContains(plan, "Latest By");
        TestUtils.printSql(engine, ctx, query, actual);
        ctx.setParallelLatestByEnabled(false);
        try {
            plan.clear();
            TestUtils.printSql(engine, ctx, "EXPLAIN " + query, plan);
            TestUtils.assertContains(plan, "LatestByAllFiltered");
            TestUtils.printSql(engine, ctx, query, expected);
        } finally {
            ctx.setParallelLatestByEnabled(true);
        }
        TestUtils.assertEquals(query, expected, actual);
    }

    private void createTable(CairoEngine engine, SqlExecutionContext ctx) throws SqlException {
        final int keyCardinality = 2 + rnd.nextInt(rnd.nextBoolean() ? 20 : 5_000);
        final int rowCount = 5_000 + rnd.nextInt(20_000);
        engine.execute(
                "CREATE TABLE tab AS (SELECT" +
                        " ('k' || rnd_int(0, " + keyCardinality + ", 0))::VARCHAR k_varchar," +
                        " rnd_long(0, " + keyCardinality + ", 2) k_long," +
                        " rnd_int(0, 7, 2) k_int," +
                        " rnd_str('a', 'b', 'c', null) k_str," +
                        " rnd_symbol('s1', 's2', 's3', null) k_sym," +
                        " rnd_uuid4() k_uuid," +
                        " rnd_int(0, 9, 0)::DOUBLE k_double," +
                        " rnd_long(0, 100, 2) v_long," +
                        " rnd_double(2) v_double," +
                        // duplicate timestamps make ties, the random steps make sparse and dense partitions
                        " timestamp_sequence(0, rnd_long(0, 2_000_000, 0)) ts" +
                        " FROM long_sequence(" + rowCount + ")) TIMESTAMP(ts) PARTITION BY HOUR",
                ctx
        );
        // a column added later has a column top in the older partitions
        engine.execute("ALTER TABLE tab ADD COLUMN top_col LONG", ctx);
        // out-of-order rows land in the older partitions
        engine.execute(
                "INSERT INTO tab SELECT" +
                        " ('k' || rnd_int(0, " + keyCardinality + ", 0))::VARCHAR," +
                        " rnd_long(0, " + keyCardinality + ", 2)," +
                        " rnd_int(0, 7, 2)," +
                        " rnd_str('a', 'b', 'c', null)," +
                        " rnd_symbol('s1', 's2', 's3', null)," +
                        " rnd_uuid4()," +
                        " rnd_int(0, 9, 0)::DOUBLE," +
                        " rnd_long(0, 100, 2)," +
                        " rnd_double(2)," +
                        " rnd_timestamp(0, " + (rowCount * 1_000_000L) + ", 0)," +
                        " rnd_long(0, 20, 2)" +
                        " FROM long_sequence(" + (1 + rnd.nextInt(2_000)) + ")",
                ctx
        );
        if (convertToParquet) {
            // A row in a later partition makes the generated partitions convertible.
            engine.execute("INSERT INTO tab(ts) VALUES ('2000-01-01')", ctx);
            engine.execute("ALTER TABLE tab CONVERT PARTITION TO PARQUET WHERE ts < '2000-01-01'", ctx);
        }
    }

    private String nextQuery() {
        final StringSink sql = new StringSink();
        sql.put("SELECT * FROM tab");
        final boolean hasInterval = rnd.nextInt(4) == 0;
        final boolean hasFilter = rnd.nextBoolean();
        if (hasInterval || hasFilter) {
            sql.put(" WHERE ");
            if (hasInterval) {
                final long lo = rnd.nextLong(10_000) * 1_000_000L;
                sql.put("ts BETWEEN ").put(lo).put(" AND ").put(lo + rnd.nextLong(10_000) * 1_000_000L);
                if (hasFilter) {
                    sql.put(" AND ");
                }
            }
            if (hasFilter) {
                sql.put(FILTERS[rnd.nextInt(FILTERS.length)]);
            }
        }
        sql.put(" LATEST ON ts PARTITION BY ").put(KEYS[rnd.nextInt(KEYS.length)]);
        return sql.toString();
    }
}
