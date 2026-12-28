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

import io.questdb.cairo.CairoEngine;
import io.questdb.cairo.SqlJitMode;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.griffin.QueryEngine;
import io.questdb.griffin.SqlCompiler;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.engine.join.AsyncWindowJoinFastRecordCursorFactory;
import io.questdb.griffin.engine.join.AsyncWindowJoinRecordCursorFactory;
import io.questdb.griffin.engine.table.AsyncGroupByNotKeyedRecordCursorFactory;
import io.questdb.griffin.engine.table.AsyncGroupByRecordCursorFactory;
import io.questdb.griffin.engine.table.AsyncGroupingSetsRecordCursorFactory;
import io.questdb.griffin.engine.table.AsyncHorizonJoinNotKeyedRecordCursorFactory;
import io.questdb.griffin.engine.table.AsyncHorizonJoinProjectionRecordCursorFactory;
import io.questdb.griffin.engine.table.AsyncHorizonJoinRecordCursorFactory;
import io.questdb.griffin.engine.table.AsyncJitFilteredRecordCursorFactory;
import io.questdb.griffin.engine.table.AsyncMultiHorizonJoinNotKeyedRecordCursorFactory;
import io.questdb.griffin.engine.table.AsyncMultiHorizonJoinRecordCursorFactory;
import io.questdb.griffin.engine.table.AsyncStreamGroupByRecordCursorFactory;
import io.questdb.griffin.engine.table.AsyncTopKRecordCursorFactory;
import io.questdb.jit.CompiledCountOnlyFilter;
import io.questdb.jit.CompiledFilter;
import io.questdb.jit.JitUtil;
import io.questdb.mp.WorkerPool;
import io.questdb.std.Rnd;
import io.questdb.test.AbstractCairoTest;
import io.questdb.test.mp.TestWorkerPool;
import io.questdb.test.tools.TestUtils;
import org.jetbrains.annotations.Nullable;
import org.junit.Assert;
import org.junit.Assume;
import org.junit.Before;
import org.junit.Test;

import java.util.concurrent.atomic.AtomicLong;

/**
 * Verifies JIT-compiled filters run on Parquet partitions under late materialization across
 * every async factory and window-join reducer, and still fall back to Java when a filter column
 * itself has a column top.
 */
public class ParquetLateMaterializationJitTest extends AbstractCairoTest {
    // Keeps about 1.5% of the rows, well under the 20% late materialization threshold.
    private static final String FILTER = "(v = 7 OR v = -7 OR v = 42)";
    private final Rnd rnd = TestUtils.generateRandom(LOG);

    @Before
    public void requireJit() {
        Assume.assumeTrue(JitUtil.isJitSupported());
    }

    @Test
    public void testFilterOnColumnWithColumnTop() throws Exception {
        // createTables() adds n after day 1, so only day 1 has a column top on n.
        runChecks(
                // Day 1 only, filtering on n: column top forces Java fallback.
                fallback(
                        "SELECT id, n, s FROM {t} WHERE ts IN '2024-01-01' AND n > 0.9 AND v > 50",
                        AsyncJitFilteredRecordCursorFactory.class,
                        "Async JIT Filter"
                ),
                fallback(
                        "SELECT count(), sum(n), min(id) FROM {t} WHERE ts IN '2024-01-01' AND n > 0.9 AND v > 50",
                        AsyncGroupByNotKeyedRecordCursorFactory.class,
                        "Async JIT Group By"
                ),
                // Day 2 only, filtering on n: no column top, JIT runs.
                compiled(
                        "SELECT id, n, s FROM {t} WHERE ts IN '2024-01-02' AND n > 0.9 AND v > 50",
                        AsyncJitFilteredRecordCursorFactory.class
                ),
                compiled(
                        "SELECT count(), sum(n), min(id) FROM {t} WHERE ts IN '2024-01-02' AND n > 0.9 AND v > 50",
                        AsyncGroupByNotKeyedRecordCursorFactory.class
                ),
                // Day 1 only, filtering on v: unrelated to n's column top, JIT runs.
                compiled(
                        "SELECT id, n, s FROM {t} WHERE ts IN '2024-01-01' AND " + FILTER,
                        AsyncJitFilteredRecordCursorFactory.class
                ),
                compiled(
                        "SELECT count(), sum(n), min(id) FROM {t} WHERE ts IN '2024-01-01' AND " + FILTER,
                        AsyncGroupByNotKeyedRecordCursorFactory.class
                ),
                // All days, filtering on n: day 1 falls back to Java, days 2 and 3 run JIT.
                compiled(
                        "SELECT id, n, s FROM {t} WHERE n > 0.9 AND v > 50",
                        AsyncJitFilteredRecordCursorFactory.class,
                        2
                ),
                compiled(
                        "SELECT count(), sum(n), min(id) FROM {t} WHERE n > 0.9 AND v > 50",
                        AsyncGroupByNotKeyedRecordCursorFactory.class,
                        2
                )
        );
    }

    @Test
    public void testFilteredSelect() throws Exception {
        runChecks(
                compiled("SELECT id, v, sym, s, n, ts FROM {t} WHERE " + FILTER, AsyncJitFilteredRecordCursorFactory.class),
                compiled("SELECT * FROM {t} WHERE " + FILTER + " AND sym = 'b'", AsyncJitFilteredRecordCursorFactory.class),
                countOnly("SELECT count() FROM {t} WHERE " + FILTER, AsyncJitFilteredRecordCursorFactory.class)
        );
    }

    @Test
    public void testGroupByKeyed() throws Exception {
        runChecks(
                compiled(
                        "SELECT sym, count(), sum(v), sum(n), min(s) FROM {t} WHERE " + FILTER + " ORDER BY sym",
                        AsyncGroupByRecordCursorFactory.class
                ),
                compiled(
                        "SELECT sym, max(n) FROM {t} WHERE " + FILTER + " AND v > 0 ORDER BY sym",
                        AsyncGroupByRecordCursorFactory.class
                )
        );
    }

    @Test
    public void testGroupByNotKeyed() throws Exception {
        runChecks(
                compiled(
                        "SELECT count(), sum(v), sum(n), max(s) FROM {t} WHERE " + FILTER,
                        AsyncGroupByNotKeyedRecordCursorFactory.class
                ),
                compiled(
                        "SELECT count(), avg(n) FROM {t} WHERE " + FILTER + " AND v > 0",
                        AsyncGroupByNotKeyedRecordCursorFactory.class
                )
        );
    }

    @Test
    public void testGroupingSets() throws Exception {
        // GROUPING SETS decode whole frames, so only real column tops matter: day 1 has one on n.
        runChecks(
                // Day 1 only, filtering on v: unrelated to n's column top, JIT runs.
                compiled(
                        "SELECT sym, grouping_id(sym) g, count(), sum(v), max(n) FROM {t} WHERE ts IN '2024-01-01' AND "
                                + FILTER + " GROUP BY ROLLUP(sym) ORDER BY g, sym",
                        AsyncGroupingSetsRecordCursorFactory.class
                ),
                // Day 1 only, filtering on n: column top forces Java fallback.
                fallback(
                        "SELECT sym, grouping_id(sym) g, count(), sum(v) FROM {t} WHERE ts IN '2024-01-01' AND n > 0.9 AND v > 50"
                                + " GROUP BY ROLLUP(sym) ORDER BY g, sym",
                        AsyncGroupingSetsRecordCursorFactory.class,
                        "Async JIT Group By"
                ),
                // All days, filtering on n: day 1 falls back to Java, days 2 and 3 run JIT.
                compiled(
                        "SELECT sym, grouping_id(sym) g, count(), sum(v) FROM {t} WHERE n > 0.9 AND v > 50"
                                + " GROUP BY ROLLUP(sym) ORDER BY g, sym",
                        AsyncGroupingSetsRecordCursorFactory.class,
                        2
                )
        );
    }

    @Test
    public void testHorizonJoin() throws Exception {
        final String masterFilter = FILTER.replace("v", "t.v");
        runChecks(
                compiled(
                        "SELECT h.offset, t.sym, count(), sum(p.price), sum(t.n) FROM {t} AS t "
                                + "HORIZON JOIN p ON (t.sym = p.sym) RANGE FROM 0s TO 1m STEP 30s AS h "
                                + "WHERE " + masterFilter + " ORDER BY h.offset, t.sym",
                        AsyncHorizonJoinRecordCursorFactory.class
                ),
                compiled(
                        "SELECT count(), sum(p.price), avg(t.n) FROM {t} AS t "
                                + "HORIZON JOIN p ON (t.sym = p.sym) RANGE FROM 0s TO 1m STEP 30s AS h "
                                + "WHERE " + masterFilter,
                        AsyncHorizonJoinNotKeyedRecordCursorFactory.class
                ),
                compiled(
                        "SELECT t.id, h.offset, p.price, t.n FROM {t} AS t "
                                + "HORIZON JOIN p ON (t.sym = p.sym) RANGE FROM 0s TO 1m STEP 30s AS h "
                                + "WHERE " + masterFilter + " ORDER BY t.id, h.offset",
                        AsyncHorizonJoinProjectionRecordCursorFactory.class
                ),
                compiled(
                        "SELECT h.offset, t.sym, count(), sum(p1.price), sum(p2.price), sum(t.n) FROM {t} AS t "
                                + "HORIZON JOIN p AS p1 ON (t.sym = p1.sym) "
                                + "HORIZON JOIN p AS p2 ON (t.sym = p2.sym) "
                                + "RANGE FROM 0s TO 1m STEP 30s AS h "
                                + "WHERE " + masterFilter + " ORDER BY h.offset, t.sym",
                        AsyncMultiHorizonJoinRecordCursorFactory.class
                ),
                compiled(
                        "SELECT count(), sum(p1.price), avg(p2.price), sum(t.n) FROM {t} AS t "
                                + "HORIZON JOIN p AS p1 ON (t.sym = p1.sym) "
                                + "HORIZON JOIN p AS p2 ON (t.sym = p2.sym) "
                                + "RANGE FROM 0s TO 1m STEP 30s AS h "
                                + "WHERE " + masterFilter,
                        AsyncMultiHorizonJoinNotKeyedRecordCursorFactory.class
                )
        );
    }

    @Test
    public void testMixedParquetAndNativePartitions() throws Exception {
        runChecks(
                4,
                (engine, context) -> {
                    // Append a 4th day that stays native in xp alongside the 3 Parquet days.
                    engine.execute(
                            """
                                    INSERT INTO x
                                    SELECT 8_640 + x, rnd_long(-100, 100, 5), rnd_symbol('a', 'b', 'c', NULL), rnd_varchar(1, 40, 3),
                                           timestamp_sequence('2024-01-04', 30_000_000L), rnd_double(4)
                                    FROM long_sequence(2_880)
                                    """,
                            context
                    );
                    engine.execute("INSERT INTO xp SELECT * FROM x WHERE ts >= '2024-01-04'", context);
                },
                // 3 Parquet days (3 frames) + 1 native day (2 frames under 4 workers) = 5 frames;
                // requiring >= 4 calls proves Parquet partitions also ran JIT, not just the native day.
                compiled("SELECT id, v, sym, s, n, ts FROM {t} WHERE " + FILTER, AsyncJitFilteredRecordCursorFactory.class, 4),
                compiled(
                        "SELECT sym, count(), sum(v), sum(n) FROM {t} WHERE " + FILTER + " ORDER BY sym",
                        AsyncGroupByRecordCursorFactory.class,
                        4
                )
        );
    }

    @Test
    public void testSampleBy() throws Exception {
        runChecks(
                compiled(
                        "SELECT ts, count(), sum(v), last(n) FROM {t} WHERE " + FILTER + " SAMPLE BY 1h ALIGN TO CALENDAR",
                        AsyncStreamGroupByRecordCursorFactory.class
                ),
                compiled(
                        "SELECT ts, sym, count() FROM {t} WHERE " + FILTER + " SAMPLE BY 6h ALIGN TO CALENDAR ORDER BY ts, sym",
                        AsyncStreamGroupByRecordCursorFactory.class
                )
        );
    }

    @Test
    public void testSteadyStateSelectivity() throws Exception {
        // With no worker pool, the owner thread reduces all 3 Parquet days sequentially on the
        // same SelectivityStats instance, so day 3 runs after sampleCount reaches MIN_SAMPLES (2).
        runChecks(
                0,
                null,
                compiled("SELECT id, v, sym, s, n, ts FROM {t} WHERE " + FILTER, AsyncJitFilteredRecordCursorFactory.class, 3),
                compiled(
                        "SELECT sym, count(), sum(v), sum(n), min(s) FROM {t} WHERE " + FILTER + " ORDER BY sym",
                        AsyncGroupByRecordCursorFactory.class,
                        3
                )
        );
    }

    @Test
    public void testTopK() throws Exception {
        runChecks(
                compiled(
                        "SELECT id, v, n FROM {t} WHERE " + FILTER + " ORDER BY v DESC, id LIMIT 7",
                        AsyncTopKRecordCursorFactory.class
                ),
                compiled(
                        "SELECT id, s FROM {t} WHERE " + FILTER + " ORDER BY n, id LIMIT 7",
                        AsyncTopKRecordCursorFactory.class
                )
        );
    }

    @Test
    public void testWindowJoin() throws Exception {
        final String masterFilter = FILTER.replace("v", "a.v");
        runChecks(
                windowJoin(
                        "SELECT a.ts, a.id, a.n, count() c, sum(b.price) FROM {t} a "
                                + "WINDOW JOIN p b ON (a.sym = b.sym) RANGE BETWEEN 2 MINUTE PRECEDING AND CURRENT ROW "
                                + "WHERE " + masterFilter + " ORDER BY a.ts, a.id",
                        AsyncWindowJoinFastRecordCursorFactory.class,
                        "FILTER_AND_AGGREGATE_VECT_PREVAILING"
                ),
                windowJoin(
                        "SELECT a.ts, a.id, a.n, sum(b.price) FROM {t} a "
                                + "WINDOW JOIN p b ON (b.price > 50) RANGE BETWEEN 1 MINUTE PRECEDING AND CURRENT ROW EXCLUDE PREVAILING "
                                + "WHERE " + masterFilter + " ORDER BY a.ts, a.id",
                        AsyncWindowJoinRecordCursorFactory.class,
                        "FILTER_AND_AGGREGATE"
                ),
                windowJoin(
                        "SELECT a.ts, a.id, a.n, sum(b.price) FROM {t} a "
                                + "WINDOW JOIN p b RANGE BETWEEN abs(a.v) SECONDS PRECEDING AND CURRENT ROW EXCLUDE PREVAILING "
                                + "WHERE " + masterFilter + " ORDER BY a.ts, a.id",
                        AsyncWindowJoinRecordCursorFactory.class,
                        "FILTER_AND_AGGREGATE_DYNAMIC"
                ),
                windowJoin(
                        "SELECT a.ts, a.id, a.n, sum(b.price) FROM {t} a "
                                + "WINDOW JOIN p b RANGE BETWEEN abs(a.v) SECONDS PRECEDING AND CURRENT ROW INCLUDE PREVAILING "
                                + "WHERE " + masterFilter + " ORDER BY a.ts, a.id",
                        AsyncWindowJoinRecordCursorFactory.class,
                        "FILTER_AND_AGGREGATE_DYNAMIC_PREVAILING"
                ),
                windowJoin(
                        "SELECT a.ts, a.id, a.n, sum(b.price) FROM {t} a "
                                + "WINDOW JOIN p b ON (a.sym = b.sym) RANGE BETWEEN abs(a.v) SECONDS PRECEDING AND CURRENT ROW INCLUDE PREVAILING "
                                + "WHERE " + masterFilter + " ORDER BY a.ts, a.id",
                        AsyncWindowJoinRecordCursorFactory.class,
                        "FILTER_AND_AGGREGATE_DYNAMIC_PREVAILING_JOIN_FILTERED"
                ),
                windowJoin(
                        "SELECT a.ts, a.id, a.s, avg(b.price) FROM {t} a "
                                + "WINDOW JOIN p b RANGE BETWEEN 1 MINUTE PRECEDING AND 1 MINUTE FOLLOWING EXCLUDE PREVAILING "
                                + "WHERE " + masterFilter + " ORDER BY a.ts, a.id",
                        AsyncWindowJoinRecordCursorFactory.class,
                        "FILTER_AND_AGGREGATE_VECT"
                ),
                windowJoin(
                        "SELECT a.ts, a.id, a.s, avg(b.price) FROM {t} a "
                                + "WINDOW JOIN p b RANGE BETWEEN 1 MINUTE PRECEDING AND 1 MINUTE FOLLOWING INCLUDE PREVAILING "
                                + "WHERE " + masterFilter + " ORDER BY a.ts, a.id",
                        AsyncWindowJoinRecordCursorFactory.class,
                        "FILTER_AND_AGGREGATE_VECT_PREVAILING"
                ),
                windowJoin(
                        // SumNormalisation factors out a.n into sum(b.price) + count(b.price) * a.n, enabling vectorization.
                        "SELECT a.ts, a.id, a.s, sum(b.price + a.n) FROM {t} a "
                                + "WINDOW JOIN p b RANGE BETWEEN 1 MINUTE PRECEDING AND CURRENT ROW INCLUDE PREVAILING "
                                + "WHERE " + masterFilter + " ORDER BY a.ts, a.id",
                        AsyncWindowJoinRecordCursorFactory.class,
                        "FILTER_AND_AGGREGATE_VECT_PREVAILING"
                ),
                windowJoin(
                        "SELECT a.ts, a.id, a.s, max(abs(b.price - a.n)) FROM {t} a "
                                + "WINDOW JOIN p b RANGE BETWEEN 1 MINUTE PRECEDING AND CURRENT ROW INCLUDE PREVAILING "
                                + "WHERE " + masterFilter + " ORDER BY a.ts, a.id",
                        AsyncWindowJoinRecordCursorFactory.class,
                        "FILTER_AND_AGGREGATE_PREVAILING"
                ),
                windowJoin(
                        "SELECT a.ts, a.id, a.n, sum(b.price) FROM {t} a "
                                + "WINDOW JOIN p b ON (b.price > 50) RANGE BETWEEN 1 MINUTE PRECEDING AND CURRENT ROW INCLUDE PREVAILING "
                                + "WHERE " + masterFilter + " ORDER BY a.ts, a.id",
                        AsyncWindowJoinRecordCursorFactory.class,
                        "FILTER_AND_AGGREGATE_PREVAILING_JOIN_FILTERED"
                )
        );
    }

    private static QueryCheck compiled(String query, Class<? extends RecordCursorFactory> expectedFactory) {
        return compiled(query, expectedFactory, 1);
    }

    private static QueryCheck compiled(String query, Class<? extends RecordCursorFactory> expectedFactory, long minJitCalls) {
        return new QueryCheck(query, expectedFactory, JitExpectation.COMPILED, minJitCalls, null, null);
    }

    private static QueryCheck countOnly(String query, Class<? extends RecordCursorFactory> expectedFactory) {
        return new QueryCheck(query, expectedFactory, JitExpectation.COUNT_ONLY, 1, null, null);
    }

    private static QueryCheck fallback(
            String query,
            Class<? extends RecordCursorFactory> expectedFactory,
            String requiredPlanSnippet
    ) {
        return new QueryCheck(query, expectedFactory, JitExpectation.FALLBACK, 0, requiredPlanSnippet, null);
    }

    private static RecordCursorFactory findFactoryInTree(
            RecordCursorFactory factory,
            Class<? extends RecordCursorFactory> expected,
            String query
    ) {
        for (RecordCursorFactory f = factory; f != null; f = f.getBaseFactory()) {
            if (expected.isInstance(f)) {
                return f;
            }
        }
        throw new AssertionError(
                "expected " + expected.getSimpleName() + " in the factory tree, but top was "
                        + factory.getClass().getSimpleName() + ": " + query
        );
    }

    private static QueryCheck windowJoin(
            String query,
            Class<? extends RecordCursorFactory> expectedFactory,
            String expectedReducer
    ) {
        return new QueryCheck(query, expectedFactory, JitExpectation.COMPILED, 1, null, expectedReducer);
    }

    private void createTables(CairoEngine engine, SqlExecutionContext context) throws Exception {
        // x is the native reference; xp gets the same rows and the same column top on n, then
        // converts every partition to Parquet so no native frame can mask a Parquet fallback.
        for (String table : new String[]{"x", "xp"}) {
            engine.execute(
                    "CREATE TABLE " + table + " (id LONG, v LONG, sym SYMBOL, s VARCHAR, ts TIMESTAMP)"
                            + " TIMESTAMP(ts) PARTITION BY DAY",
                    context
            );
        }
        engine.execute(
                """
                        INSERT INTO x
                        SELECT x, rnd_long(-100, 100, 5), rnd_symbol('a', 'b', 'c', NULL), rnd_varchar(1, 40, 3),
                               timestamp_sequence('2024-01-01', 30_000_000L)
                        FROM long_sequence(2_880)
                        """,
                context
        );
        engine.execute("INSERT INTO xp SELECT * FROM x", context);
        for (String table : new String[]{"x", "xp"}) {
            engine.execute("ALTER TABLE " + table + " ADD COLUMN n DOUBLE", context);
        }
        engine.execute(
                """
                        INSERT INTO x
                        SELECT 2_880 + x, rnd_long(-100, 100, 5), rnd_symbol('a', 'b', 'c', NULL), rnd_varchar(1, 40, 3),
                               timestamp_sequence('2024-01-02', 30_000_000L), rnd_double(4)
                        FROM long_sequence(5_760)
                        """,
                context
        );
        engine.execute("INSERT INTO xp SELECT * FROM x WHERE ts >= '2024-01-02'", context);
        engine.execute(
                """
                        CREATE TABLE p AS (
                            SELECT rnd_symbol('a', 'b', 'c') sym, rnd_double() * 100 price,
                                   timestamp_sequence('2024-01-01', 45_000_000L) ts
                            FROM long_sequence(5_760)
                        ) TIMESTAMP(ts) PARTITION BY DAY
                        """,
                context
        );
        // Convert all 3 days of xp to Parquet: QuestDB leaves the active partition native during
        // CONVERT PARTITION TO PARQUET, so insert a sentinel day 4, convert days 1-3, then drop day 4.
        engine.execute(
                "INSERT INTO xp VALUES (999_999, 0, 'a', 'sentinel', '2024-01-04T00:00:00.000000Z', 0.0)",
                context
        );
        engine.execute("ALTER TABLE xp CONVERT PARTITION TO PARQUET WHERE ts < '2024-01-04'", context);
        engine.execute("ALTER TABLE xp DROP PARTITION LIST '2024-01-04'", context);
        assertQuery("SELECT count() FROM table_partitions('xp') WHERE isParquet = false")
                .withEngine(engine)
                .withContext(context)
                .noLeakCheck()
                .noRandomAccess()
                .expectSize()
                .returns("count\n0\n");
    }

    private void executeChecks(
            CairoEngine engine,
            SqlCompiler compiler,
            SqlExecutionContext context,
            QueryCheck... checks
    ) throws Exception {
        final AtomicLong compiledCalls = new AtomicLong();
        final AtomicLong countOnlyCalls = new AtomicLong();

        for (QueryCheck check : checks) {
            final String nativeQuery = check.query.replace("{t}", "x");
            final String parquetQuery = check.query.replace("{t}", "xp");

            if (check.requiredPlanSnippet != null) {
                assertQuery(parquetQuery)
                        .withEngine(engine)
                        .withCompiler(compiler)
                        .withContext(context)
                        .noLeakCheck()
                        .assertsPlanContaining(check.requiredPlanSnippet);
            }

            try (
                    RecordCursorFactory nativeFactory = compiler.compile(nativeQuery, context).getRecordCursorFactory();
                    RecordCursorFactory parquetFactory = compiler.compile(parquetQuery, context).getRecordCursorFactory()
            ) {
                final RecordCursorFactory matched = findFactoryInTree(parquetFactory, check.expectedFactory, parquetQuery);
                if (check.expectedReducer != null) {
                    final String actualReducer;
                    if (matched instanceof AsyncWindowJoinRecordCursorFactory windowJoin) {
                        actualReducer = windowJoin.getReducerName();
                    } else if (matched instanceof AsyncWindowJoinFastRecordCursorFactory fastWindowJoin) {
                        actualReducer = fastWindowJoin.getReducerName();
                    } else {
                        throw new AssertionError("expectedReducer applies only to window join factories: " + matched.getClass().getSimpleName());
                    }
                    Assert.assertEquals("unexpected reducer for " + parquetQuery, check.expectedReducer, actualReducer);
                }

                compiledCalls.set(0);
                countOnlyCalls.set(0);
                CompiledFilter.setTestCallCounter(compiledCalls);
                CompiledCountOnlyFilter.setTestCallCounter(countOnlyCalls);
                try (RecordCursor cursor = parquetFactory.getCursor(context)) {
                    //noinspection StatementWithEmptyBody
                    while (cursor.hasNext()) {
                    }
                } finally {
                    CompiledFilter.setTestCallCounter(null);
                    CompiledCountOnlyFilter.setTestCallCounter(null);
                }

                switch (check.jitExpectation) {
                    case COMPILED -> Assert.assertTrue(
                            "expected CompiledFilter calls >= " + check.minJitCalls + " for " + parquetQuery
                                    + " (compiled=" + compiledCalls.get() + ", countOnly=" + countOnlyCalls.get() + ")",
                            compiledCalls.get() >= check.minJitCalls
                    );
                    case COUNT_ONLY -> Assert.assertTrue(
                            "expected CompiledCountOnlyFilter calls >= " + check.minJitCalls + " for " + parquetQuery
                                    + " (compiled=" + compiledCalls.get() + ", countOnly=" + countOnlyCalls.get() + ")",
                            countOnlyCalls.get() >= check.minJitCalls
                    );
                    case FALLBACK -> Assert.assertEquals(
                            "expected Java fallback (0 JIT calls) for " + parquetQuery,
                            0L,
                            compiledCalls.get() + countOnlyCalls.get()
                    );
                }

                try (
                        RecordCursor nativeCursor = nativeFactory.getCursor(context);
                        RecordCursor parquetCursor = parquetFactory.getCursor(context)
                ) {
                    TestUtils.assertEquals(
                            nativeCursor,
                            nativeFactory.getMetadata(),
                            parquetCursor,
                            parquetFactory.getMetadata(),
                            false
                    );
                }
            }
        }
    }

    private void runChecks(QueryCheck... checks) throws Exception {
        runChecks(4, null, checks);
    }

    private void runChecks(int workerCount, @Nullable TableSetup extraSetup, QueryCheck... checks) throws Exception {
        assertMemoryLeak(() -> {
            final WorkerPool pool = workerCount > 0 ? new TestWorkerPool(workerCount, TestUtils.getWorkerPoolMode(rnd)) : null;
            TestUtils.execute(
                    pool,
                    (engine, compiler, context) -> {
                        context.setQueryEngine(QueryEngine.LEGACY);
                        context.setJitMode(SqlJitMode.JIT_MODE_ENABLED);
                        context.setParallelWindowJoinEnabled(true);
                        createTables(engine, context);
                        if (extraSetup != null) {
                            extraSetup.run(engine, context);
                        }
                        executeChecks(engine, compiler, context, checks);
                    },
                    configuration,
                    LOG
            );
        });
    }

    private enum JitExpectation {
        COMPILED,
        COUNT_ONLY,
        FALLBACK
    }

    private record QueryCheck(
            String query,
            Class<? extends RecordCursorFactory> expectedFactory,
            JitExpectation jitExpectation,
            long minJitCalls,
            @Nullable String requiredPlanSnippet,
            @Nullable String expectedReducer
    ) {
    }

    @FunctionalInterface
    private interface TableSetup {
        void run(CairoEngine engine, SqlExecutionContext context) throws Exception;
    }
}
