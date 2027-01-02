/*+*****************************************************************************
 *     ___                  _   ____  ____
 *    / _ \ _   _  ___  ___| |_|  _ \| __ )
 *   | | | | | | |/ _ \/ __| __| | | |  _ \
 *   | |_| | |_| |  __/\__ \ |_| |_| | |_) |
 *    \__\_\__,_|\___||___/\__|____/|____/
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

package io.questdb.test.griffin.batch;

import io.questdb.Metrics;
import io.questdb.PropertyKey;
import io.questdb.cairo.CairoEngine;
import io.questdb.cairo.CairoException;
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.CursorPrinter;
import io.questdb.cairo.TimestampDriver;
import io.questdb.cairo.security.AllowAllSecurityContext;
import io.questdb.cairo.sql.AtomicBooleanCircuitBreaker;
import io.questdb.cairo.sql.NetworkSqlExecutionCircuitBreaker;
import io.questdb.cairo.sql.Record;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.cairo.sql.RecordMetadata;
import io.questdb.cairo.sql.StaticSymbolTable;
import io.questdb.cairo.sql.SymbolTable;
import io.questdb.cutlass.parquet.CopyExportRequestJob;
import io.questdb.cutlass.parquet.HybridColumnMaterializer;
import io.questdb.griffin.DefaultSqlExecutionCircuitBreakerConfiguration;
import io.questdb.griffin.QueryEngine;
import io.questdb.griffin.SqlCompiler;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.SqlExecutionContextImpl;
import io.questdb.griffin.engine.table.parquet.ParquetEncoding;
import io.questdb.mp.WorkerPoolMode;
import io.questdb.std.FilesFacade;
import io.questdb.std.Misc;
import io.questdb.std.datetime.millitime.MillisecondClock;
import io.questdb.std.str.Path;
import io.questdb.std.str.StringSink;
import io.questdb.test.AbstractCairoTest;
import io.questdb.test.mp.TestWorkerPool;
import io.questdb.test.tools.ParquetTestUtils;
import io.questdb.test.tools.TestUtils;
import org.jetbrains.annotations.NotNull;
import org.junit.Assert;
import org.junit.Before;
import org.junit.BeforeClass;
import org.junit.Test;

import java.io.File;
import java.util.Arrays;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.IntUnaryOperator;

/**
 * Direct {@link QueryEngine#BATCH} regression tests for Wave-2 batch engine bugfixes:
 * <ul>
 *     <li>A14: {@code BatchFill} and {@code KeyedFill} report {@link StaticSymbolTable#containsNullValue()} as
 *     {@code true} when gap rows can synthesize {@link SymbolTable#VALUE_IS_NULL}.</li>
 *     <li>A15: {@code WINDOW JOIN} reuses a single heap/state per master row for growing aggregates
 *     ({@code approx_percentile}, {@code count_distinct}, {@code string_agg}), keeping memory bounded under tight
 *     per-query limits.</li>
 *     <li>A16: {@code LATEST ON} preserves {@code RECORD} column fields via {@code KeptRecords} across serial and
 *     parallel paths.</li>
 *     <li>A17: {@code SAMPLE BY ... FILL(LINEAR)} enforces ascending designated timestamp order through ordered
 *     stream grouping (intra-batch, cross-batch, large-batch interior dips, NULL after non-NULL, cross-morsel,
 *     microsecond and nanosecond precisions).</li>
 *     <li>A18: {@code BatchPipeline} polls the circuit breaker on every batch produced from resumable, finishing,
 *     and error-draining stages, stopping hostile expanding fills on timeout or cancellation.</li>
 *     <li>A19: Parquet export never encodes nullable descending {@code ORDER BY} timestamp columns as Parquet
 *     {@code REQUIRED} ({@code maxDefLevel = 0}), preserving NULLs across direct {@code BATCH_COLUMNS} and view
 *     {@code CURSOR_BASED} exports while keeping table designated timestamps {@code REQUIRED}.</li>
 *     <li>A20: {@code GroupSpec.ofSampleBy()} resets {@code parquetEncodingConfig} on the computed {@code SAMPLE BY}
 *     bucket timestamp so it uses default {@code DELTA_BINARY_PACKED} instead of inheriting input overrides.</li>
 * </ul>
 */
public class BatchWave2BugfixesTest extends AbstractCairoTest {
    private static String exportRoot;

    @BeforeClass
    public static void setUpStatic() throws Exception {
        exportRoot = TestUtils.unchecked(() -> temp.newFolder("w2_export").getAbsolutePath());
        inputRoot = exportRoot;
        staticOverrides.setProperty(PropertyKey.CAIRO_SQL_COPY_ROOT, exportRoot);
        staticOverrides.setProperty(PropertyKey.CAIRO_SQL_COPY_EXPORT_ROOT, exportRoot);
        AbstractCairoTest.setUpStatic();
    }

    @Override
    @Before
    public void setUp() {
        super.setUp();
        node1.setProperty(PropertyKey.CAIRO_SQL_COPY_EXPORT_ROOT, exportRoot);
        final FilesFacade ff = configuration.getFilesFacade();
        try (Path path = new Path()) {
            path.of(exportRoot).$();
            if (ff.exists(path.$())) {
                ff.rmdir(path);
            }
        }
    }

    @Test
    public void testA14FillSymbolContainsNullValueUnkeyedAndKeyed() throws Exception {
        assertMemoryLeak(() -> {
            final QueryEngine prev = sqlExecutionContext.getQueryEngine();
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            try {
                execute("CREATE TABLE t_lin_nonull (ts TIMESTAMP, k SYMBOL, v DOUBLE, s SYMBOL) TIMESTAMP(ts) PARTITION BY DAY");
                execute("""
                        INSERT INTO t_lin_nonull VALUES
                            ('2025-01-01T00:00:00.000000Z', 'k1', 1.0, 'alpha'),
                            ('2025-01-01T02:00:00.000000Z', 'k1', 3.0, 'beta'),
                            ('2025-01-01T02:00:00.000000Z', 'k2', 5.0, 'gamma')
                        """);

                // Unkeyed FILL(LINEAR, NULL), FILL(NULL), and leading-gap FILL(PREV) via BatchFill.
                final String[] unkeyedQueries = {
                        "SELECT ts, avg(v) a, last(s) f FROM t_lin_nonull SAMPLE BY 1h FILL(LINEAR, NULL)",
                        "SELECT ts, avg(v) a, last(s) f FROM t_lin_nonull SAMPLE BY 1h FILL(NULL, NULL)",
                        "SELECT ts, avg(v) a, last(s) f FROM t_lin_nonull SAMPLE BY 1h FROM '2024-12-31T23:00:00Z' TO '2025-01-01T03:00:00Z' FILL(PREV, PREV)",
                        "SELECT ts, avg(v) a, last(s) f FROM t_lin_nonull SAMPLE BY 1h FILL(LINEAR, NULL) ALIGN TO FIRST OBSERVATION"
                };
                for (String sql : unkeyedQueries) {
                    assertSymbolContainsNull(engine, sqlExecutionContext, sql, 2, true);
                }

                // Downstream GROUP BY over FILL(LINEAR, NULL) must include the synthesized NULL group.
                assertBatchRows(
                        engine,
                        sqlExecutionContext,
                        "SELECT f, count() c FROM (SELECT ts, avg(v) a, last(s) f FROM t_lin_nonull SAMPLE BY 1h FILL(LINEAR, NULL)) GROUP BY f ORDER BY f",
                        """
                                f\tc
                                \t1
                                alpha\t1
                                gamma\t1
                                """
                );

                // Downstream GROUP BY over leading-gap FILL(PREV) must include the synthesized NULL group.
                assertBatchRows(
                        engine,
                        sqlExecutionContext,
                        "SELECT f, count() c FROM (SELECT ts, avg(v) a, last(s) f FROM t_lin_nonull SAMPLE BY 1h FROM '2024-12-31T23:00:00Z' TO '2025-01-01T03:00:00Z' FILL(PREV, PREV)) GROUP BY f ORDER BY f",
                        """
                                f\tc
                                \t1
                                alpha\t2
                                gamma\t1
                                """
                );

                // Keyed FILL(NULL) and FILL(PREV) on single-driver BatchRounds:
                // key column k (index 1) must keep containsNullValue() == false, while filled column f (index 3) reports true.
                final String[] keyedQueries = {
                        "SELECT ts, k, avg(v) a, last(s) f FROM t_lin_nonull SAMPLE BY 1h FILL(NULL, NULL)",
                        "SELECT ts, k, avg(v) a, last(s) f FROM t_lin_nonull SAMPLE BY 1h FILL(0, NULL)",
                        "SELECT ts, k, avg(v) a, last(s) f FROM t_lin_nonull SAMPLE BY 1h FILL(PREV, PREV)"
                };
                for (String sql : keyedQueries) {
                    assertSymbolContainsNull(engine, sqlExecutionContext, sql, 1, false);
                    assertSymbolContainsNull(engine, sqlExecutionContext, sql, 3, true);
                }

                // Parallel KeyedFill (RoundsInput) with 4 fiber workers must report identical containsNullValue() metadata.
                runOnWorkers(4, (parEngine, compiler, ctx) -> {
                    parEngine.execute("CREATE TABLE t_par_nonull (ts TIMESTAMP, k SYMBOL, v DOUBLE, s SYMBOL) TIMESTAMP(ts) PARTITION BY DAY", ctx);
                    parEngine.execute("""
                            INSERT INTO t_par_nonull VALUES
                                ('2025-01-01T00:00:00.000000Z', 'k1', 1.0, 'alpha'),
                                ('2025-01-01T02:00:00.000000Z', 'k1', 3.0, 'beta'),
                                ('2025-01-01T02:00:00.000000Z', 'k2', 5.0, 'gamma')
                            """, ctx);
                    for (String sql : new String[]{
                            "SELECT ts, avg(v) a, last(s) f FROM t_par_nonull SAMPLE BY 1h FILL(LINEAR, NULL)",
                            "SELECT ts, avg(v) a, last(s) f FROM t_par_nonull SAMPLE BY 1h FILL(NULL, NULL)"
                    }) {
                        assertSymbolContainsNull(parEngine, ctx, sql, 2, true);
                    }
                    for (String sql : new String[]{
                            "SELECT ts, k, avg(v) a, last(s) f FROM t_par_nonull SAMPLE BY 1h FILL(NULL, NULL)",
                            "SELECT ts, k, avg(v) a, last(s) f FROM t_par_nonull SAMPLE BY 1h FILL(PREV, PREV)"
                    }) {
                        assertSymbolContainsNull(parEngine, ctx, sql, 1, false);
                        assertSymbolContainsNull(parEngine, ctx, sql, 3, true);
                    }
                    assertBatchRows(
                            parEngine,
                            ctx,
                            "SELECT f, count() c FROM (SELECT ts, k, avg(v) a, last(s) f FROM t_par_nonull SAMPLE BY 1h FILL(NULL, NULL)) GROUP BY f ORDER BY f",
                            """
                                    f\tc
                                    \t3
                                    alpha\t1
                                    beta\t1
                                    gamma\t1
                                    """
                    );
                });
            } finally {
                sqlExecutionContext.setQueryEngine(prev);
            }
        });
    }

    @Test
    public void testA15ApproxPercentileWindowJoinBoundedMemoryAndCorrectness() throws Exception {
        assertMemoryLeak(() -> {
            final QueryEngine prev = sqlExecutionContext.getQueryEngine();
            final long prevLimit = configuration.getQueryMemoryLimitBytes();
            final boolean prevParallelGroupBy = sqlExecutionContext.isParallelGroupByEnabled();
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            try {
                sqlExecutionContext.setParallelGroupByEnabled(false);
                execute("CREATE TABLE m AS (SELECT x, dateadd('s', 3 * x::INT, '2024-01-01')::TIMESTAMP ts FROM long_sequence(2_000)) TIMESTAMP(ts) PARTITION BY DAY");
                execute("""
                        CREATE TABLE p AS (
                            SELECT (x * 7_919 % 1_000)::DOUBLE / (x % 13 + 1) d, x * 104_729 % 100_000 l,
                                's_' || (x % 11) s,
                                dateadd('s', x::INT, '2024-01-01')::TIMESTAMP ts
                            FROM long_sequence(6_000)
                        ) TIMESTAMP(ts) PARTITION BY DAY
                        """);
                drainWalQueue();

                final String aggregates = """
                        approx_percentile(p.d, 0.5) a1, approx_percentile(p.d, 0.9, 3) a3,
                        approx_percentile(p.d, ARRAY[0.25, 0.75]) am, approx_percentile(p.d, ARRAY[0.5], 4) amp,
                        approx_percentile(p.l, 0.5, 3) l3, approx_percentile(p.l, ARRAY[0.5]) lm, approx_percentile(p.l, ARRAY[0.5], 4) lmp
                        """;
                setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 0);
                execute("""
                        CREATE TABLE ref AS (
                            SELECT m.x, %s
                            FROM m CROSS JOIN p
                            WHERE p.ts >= dateadd('s', -20, m.ts) AND p.ts <= m.ts
                            GROUP BY m.x
                            ORDER BY m.x
                        )
                        """.formatted(aggregates));

                // Exact reproducer: 7 approx_percentile aggregates (incl. precision=4) over 2,000 master rows
                // must succeed within 512 KiB on QueryEngine.BATCH and match the reference table row for row.
                setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 512 * 1024L);
                final String windowJoinSql = """
                        SELECT m.x, %s
                        FROM m WINDOW JOIN p
                        RANGE BETWEEN 20 SECONDS PRECEDING AND CURRENT ROW
                        EXCLUDE PREVAILING
                        """.formatted(aggregates);
                assertSqlCursors("ref", windowJoinSql);

                // Reusing the compiled factory across two executions under the same 512 KiB limit must match identically.
                try (RecordCursorFactory factory = select(windowJoinSql)) {
                    final String first = drain(factory, sqlExecutionContext);
                    final String second = drain(factory, sqlExecutionContext);
                    TestUtils.assertEquals(first, second);
                }

                // Mixed fixed + growing aggregates (sum, count, approx_percentile, count_distinct, string_agg)
                // with INCLUDE PREVAILING and empty windows must match an equivalent plain-SQL reference
                // and independent Java checks under a 512 KiB limit.
                execute("CREATE TABLE m_small AS (SELECT x, dateadd('s', 10 * x::INT, '2024-01-01')::TIMESTAMP ts FROM long_sequence(200)) TIMESTAMP(ts) PARTITION BY DAY");
                execute("""
                        CREATE TABLE p_small AS (
                            SELECT (x * 13 % 50)::DOUBLE d, x % 7 l, 'v' || (x % 5) s,
                                dateadd('s', 3 * x::INT + 25, '2024-01-01')::TIMESTAMP ts
                            FROM long_sequence(700)
                        ) TIMESTAMP(ts) PARTITION BY DAY
                        """);
                final String mixedSql = """
                        SELECT m_small.x,
                            sum(p_small.d) sd,
                            approx_percentile(p_small.d, 0.5, 4) ap,
                            count() cnt,
                            count_distinct(p_small.l) cd,
                            string_agg(p_small.s, ',') sa
                        FROM m_small WINDOW JOIN p_small
                        RANGE BETWEEN 15 SECONDS PRECEDING AND CURRENT ROW
                        INCLUDE PREVAILING
                        """;
                final String mixedNonEmptyRefSql = """
                        SELECT x,
                            sum(d) sd,
                            approx_percentile(d, 0.5, 4) ap,
                            count() cnt,
                            count_distinct(l) cd,
                            string_agg(s, ',') sa
                        FROM (
                            SELECT m.x x, p.d d, p.l l, p.s s, p.ts pts
                            FROM m_small m CROSS JOIN p_small p
                            WHERE p.ts >= dateadd('s', (CASE WHEN 10 * m.x - 15 < 28 THEN 10 * m.x - 15 ELSE 3 * ((10 * m.x - 40) / 3) + 25 END)::INT, '2024-01-01'::TIMESTAMP)
                              AND p.ts <= m.ts
                            ORDER BY m.x, pts
                        )
                        GROUP BY x
                        ORDER BY x
                        """;
                setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 0);
                final String nonEmptyMixedRef = batchRows(mixedNonEmptyRefSql);
                final int mixedHeaderEnd = nonEmptyMixedRef.indexOf('\n') + 1;
                final String expectedMixed = nonEmptyMixedRef.substring(0, mixedHeaderEnd)
                        + "1\tnull\tnull\t0\t0\t\n2\tnull\tnull\t0\t0\t\n"
                        + nonEmptyMixedRef.substring(mixedHeaderEnd);
                setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 512 * 1024L);
                final String batchMixed = batchRows(mixedSql);
                TestUtils.assertEquals(expectedMixed, batchMixed);
                assertMixedWindowJoinExactColumns(batchMixed);

                // Negative value in approx_percentile must raise a query error cleanly without leaking memory.
                execute("CREATE TABLE p_neg (d DOUBLE, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
                execute("""
                        INSERT INTO p_neg VALUES
                            (1.0, '2024-01-01T00:00:03.000000Z'),
                            (-5.0, '2024-01-01T00:00:06.000000Z')
                        """);
                sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
                try (RecordCursorFactory factory = select("""
                        SELECT m.x, approx_percentile(p_neg.d, 0.5, 4) ap
                        FROM m WINDOW JOIN p_neg
                        RANGE BETWEEN 20 SECONDS PRECEDING AND CURRENT ROW
                        EXCLUDE PREVAILING
                        """);
                     RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                    while (cursor.hasNext()) {
                        // drain until negative value triggers error
                    }
                    Assert.fail("expected approx_percentile negative value error");
                } catch (CairoException e) {
                    TestUtils.assertContains(e.getFlyweightMessage(), "Negative values cannot be recorded");
                }

                // Paired WINDOW JOIN with FILTER (WHERE ...) and non-equi ON over precision-4 approx_percentile
                // must also stay within 512 KiB (processing one master row at a time) and match the plain-SQL
                // CROSS JOIN reference and independent Java checks.
                final String pairedFilterSql = """
                        SELECT m.x,
                            approx_percentile(p.d, 0.5) FILTER (WHERE p.l % 2 = 0) a1,
                            approx_percentile(p.d, 0.9, 3) FILTER (WHERE p.l % 2 = 0) a3,
                            approx_percentile(p.d, ARRAY[0.25, 0.75]) FILTER (WHERE p.l % 2 = 0) am,
                            approx_percentile(p.d, ARRAY[0.5], 4) FILTER (WHERE p.l % 2 = 0) amp,
                            approx_percentile(p.l, 0.5, 4) l4,
                            sum(p.d) FILTER (WHERE p.l % 2 = 0) sd
                        FROM m WINDOW JOIN p
                        RANGE BETWEEN 20 SECONDS PRECEDING AND CURRENT ROW
                        EXCLUDE PREVAILING
                        """;
                final String pairedFilterRefSql = """
                        SELECT m.x,
                            approx_percentile(p.d, 0.5) FILTER (WHERE p.l % 2 = 0) a1,
                            approx_percentile(p.d, 0.9, 3) FILTER (WHERE p.l % 2 = 0) a3,
                            approx_percentile(p.d, ARRAY[0.25, 0.75]) FILTER (WHERE p.l % 2 = 0) am,
                            approx_percentile(p.d, ARRAY[0.5], 4) FILTER (WHERE p.l % 2 = 0) amp,
                            approx_percentile(p.l, 0.5, 4) l4,
                            sum(p.d) FILTER (WHERE p.l % 2 = 0) sd
                        FROM m CROSS JOIN p
                        WHERE p.ts >= dateadd('s', -20, m.ts) AND p.ts <= m.ts
                        GROUP BY m.x
                        ORDER BY m.x
                        """;
                setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 0);
                final String pairedFilterRef = batchRows(pairedFilterRefSql);
                setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 512 * 1024L);
                final String pairedFilterBatch = batchRows(pairedFilterSql);
                assertPairedFilterMatches(pairedFilterRef, pairedFilterBatch);

                // Paired WINDOW JOIN with non-equi ON predicate referencing both sides under 512 KiB.
                final String pairedOnSql = """
                        SELECT m.x,
                            approx_percentile(p.d, 0.5, 4) ap4,
                            approx_percentile(p.d, ARRAY[0.25, 0.75], 4) apa4,
                            count() c
                        FROM m WINDOW JOIN p ON p.l >= m.x
                        RANGE BETWEEN 20 SECONDS PRECEDING AND CURRENT ROW
                        EXCLUDE PREVAILING
                        """;
                final String pairedOnRefSql = """
                        SELECT m.x,
                            approx_percentile(p.d, 0.5, 4) ap4,
                            approx_percentile(p.d, ARRAY[0.25, 0.75], 4) apa4,
                            count() c
                        FROM m CROSS JOIN p
                        WHERE p.ts >= dateadd('s', -20, m.ts) AND p.ts <= m.ts AND p.l >= m.x
                        GROUP BY m.x
                        ORDER BY m.x
                        """;
                setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 0);
                final String pairedOnRef = batchRows(pairedOnRefSql);
                setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 512 * 1024L);
                final String pairedOnBatch = batchRows(pairedOnSql);
                TestUtils.assertEquals(pairedOnRef, pairedOnBatch);
                assertPairedOnCounts(pairedOnBatch);

                // Query error on paired growing WINDOW JOIN must propagate cleanly without leaking memory.
                sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
                try (RecordCursorFactory factory = select("""
                        SELECT m.x, approx_percentile(p_neg.d, 0.5, 4) FILTER (WHERE p_neg.d <> 999.0) ap
                        FROM m WINDOW JOIN p_neg
                        RANGE BETWEEN 20 SECONDS PRECEDING AND CURRENT ROW
                        EXCLUDE PREVAILING
                        """);
                     RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                    while (cursor.hasNext()) {
                        // drain until negative value triggers error
                    }
                    Assert.fail("expected approx_percentile negative value error on paired growing join");
                } catch (CairoException e) {
                    TestUtils.assertContains(e.getFlyweightMessage(), "Negative values cannot be recorded");
                }
            } finally {
                sqlExecutionContext.setParallelGroupByEnabled(prevParallelGroupBy);
                setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, prevLimit);
                sqlExecutionContext.setQueryEngine(prev);
            }
        });
    }

    @Test(timeout = 30_000)
    public void testA15WideGrowingWindowJoinPollsCircuitBreaker() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE m_wide AS (SELECT x, dateadd('s', (9_936 + x)::INT, '2024-01-01')::TIMESTAMP ts FROM long_sequence(64)) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE p_wide AS (SELECT ((x * 37) % 1_000)::DOUBLE + 1.0 d, dateadd('s', x::INT, '2024-01-01')::TIMESTAMP ts FROM long_sequence(10_000)) TIMESTAMP(ts) PARTITION BY DAY");

            // Deterministic counting clock with throttle=1: each WindowDriver::next() Progress::NotDone yield
            // advances the clock by 1ms, tripping the 5ms timeout strictly inside the single 64-row left batch
            // before any output row is returned.
            final AtomicLong clockTime = new AtomicLong(0);
            final DefaultSqlExecutionCircuitBreakerConfiguration cbConfig = new DefaultSqlExecutionCircuitBreakerConfiguration() {
                @Override
                public int getCircuitBreakerThrottle() {
                    return 1;
                }

                @Override
                public @NotNull MillisecondClock getClock() {
                    return clockTime::incrementAndGet;
                }

                @Override
                public long getQueryTimeout() {
                    return 5;
                }
            };
            final String wideGrowingSql = """
                    SELECT m_wide.x, approx_percentile(p_wide.d, 0.5, 4) ap
                    FROM m_wide WINDOW JOIN p_wide
                    RANGE BETWEEN 10000 SECONDS PRECEDING AND CURRENT ROW
                    EXCLUDE PREVAILING
                    """;
            try (SqlExecutionContextImpl ctx = new SqlExecutionContextImpl(engine, 1)) {
                final NetworkSqlExecutionCircuitBreaker cb = new NetworkSqlExecutionCircuitBreaker(engine, cbConfig);
                ctx.with(AllowAllSecurityContext.INSTANCE, null, null, -1, cb);
                ctx.setQueryEngine(QueryEngine.BATCH);
                clockTime.set(0);
                cb.resetTimer();
                try (RecordCursorFactory factory = select(wideGrowingSql, ctx);
                     RecordCursor cursor = factory.getCursor(ctx)) {
                    Assert.assertFalse("expected mid-batch timeout before first row", cursor.hasNext());
                    Assert.fail("expected timeout while folding wide growing window");
                } catch (CairoException e) {
                    Assert.assertTrue("expected interruption: " + e.getFlyweightMessage(), e.isInterruption());
                }

                // Engine remains healthy after mid-window preemption.
                final AtomicBooleanCircuitBreaker okCb = new AtomicBooleanCircuitBreaker(engine);
                ctx.with(AllowAllSecurityContext.INSTANCE, null, null, -1, okCb);
                assertBatchRows(engine, ctx, "SELECT count() c FROM m_wide", "c\n64\n");
            }
        });
    }

    @Test
    public void testA16LatestOnPreservesRecordColumns() throws Exception {
        assertMemoryLeak(() -> {
            final QueryEngine prev = sqlExecutionContext.getQueryEngine();
            final boolean prevStreamGroupBy = sqlExecutionContext.isStreamGroupByEnabled();
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            try {
                execute("CREATE TABLE t (ts TIMESTAMP, v LONG) TIMESTAMP(ts) PARTITION BY DAY");
                execute("""
                        INSERT INTO t VALUES
                            ('2024-01-01T00:10', 1),
                            ('2024-01-01T01:10', 2),
                            ('2024-01-01T01:20', 3)
                        """);
                final String buckets = "(SELECT ts, c, pg_catalog.pg_database() r FROM (SELECT ts, count() c FROM t SAMPLE BY 1h))";
                final String reproSql = "SELECT ts, c, (r).oid o FROM (" + buckets + " LATEST ON ts PARTITION BY c)";
                final String expectedRepro = """
                        ts\tc\to
                        2024-01-01T00:00:00.000000Z\t1\t1
                        2024-01-01T01:00:00.000000Z\t2\t1
                        """;

                // Verify both streamGroupBy modes and factory reuse.
                for (boolean isStream : new boolean[]{true, false}) {
                    sqlExecutionContext.setStreamGroupByEnabled(isStream);
                    try (RecordCursorFactory factory = select(reproSql)) {
                        TestUtils.assertEquals(expectedRepro, drain(factory, sqlExecutionContext));
                        TestUtils.assertEquals(expectedRepro, drain(factory, sqlExecutionContext));
                    }
                }
                sqlExecutionContext.setStreamGroupByEnabled(prevStreamGroupBy);

                // Inspect the nested RECORD directly via RecordCursor to verify variable-width STRING fields
                // (datname = "qdb", datcollate = "en_US.UTF-8") in addition to fixed-width INT field oid = 1.
                try (RecordCursorFactory factory = select("SELECT ts, c, r FROM (" + buckets + " LATEST ON ts PARTITION BY c) ORDER BY c");
                     RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                    final Record rec = cursor.getRecord();
                    int rows = 0;
                    while (cursor.hasNext()) {
                        final Record nested = rec.getRecord(2);
                        Assert.assertNotNull("nested RECORD must be preserved", nested);
                        Assert.assertEquals(1, nested.getInt(0));
                        TestUtils.assertEquals("qdb", nested.getStrA(1));
                        TestUtils.assertEquals("en_US.UTF-8", nested.getStrA(4));
                        rows++;
                    }
                    Assert.assertEquals(2, rows);
                }

                // Multiple rows per partition with winner selection AND mixed NULL vs non-NULL RECORDs via non-equi LEFT JOIN.
                final String mixedNullRecordSql = """
                        SELECT ts, k, (r).oid o
                        FROM (
                            SELECT a.ts, a.k, b.r
                            FROM (
                                SELECT dateadd('m', x::INT, '2024-01-01')::TIMESTAMP ts, (x % 3) k, x
                                FROM long_sequence(9)
                            ) a
                            LEFT JOIN (
                                SELECT x, pg_catalog.pg_database() r
                                FROM long_sequence(9)
                                WHERE x % 2 = 1
                            ) b ON a.x >= b.x AND a.x <= b.x
                        ) LATEST ON ts PARTITION BY k
                        ORDER BY k
                        """;
                // Partition k=0 -> winner x=9 (odd -> non-null); k=1 -> winner x=7 (odd -> non-null); k=2 -> winner x=8 (even -> NULL).
                assertBatchRows(engine, sqlExecutionContext, mixedNullRecordSql, """
                        ts\tk\to
                        2024-01-01T00:09:00.000000Z\t0\t1
                        2024-01-01T00:07:00.000000Z\t1\t1
                        2024-01-01T00:08:00.000000Z\t2\tnull
                        """);

                // Parallel multi-driver LATEST ON with RECORD column across > 4,000 rows (exercises synchronized KeptRecords.append).
                runOnWorkers(4, (parEngine, compiler, ctx) -> {
                    parEngine.execute("CREATE TABLE big_t (ts TIMESTAMP, k INT) TIMESTAMP(ts) PARTITION BY DAY", ctx);
                    parEngine.execute("""
                            INSERT INTO big_t
                            SELECT dateadd('s', x::INT, '2024-01-01')::TIMESTAMP, (x % 5)::INT
                            FROM long_sequence(5_000)
                            """, ctx);
                    final String parSql = """
                            SELECT k, ts, (r).oid o
                            FROM (
                                SELECT ts, k, pg_catalog.pg_database() r FROM big_t
                            ) LATEST ON ts PARTITION BY k
                            ORDER BY k
                            """;
                    assertBatchRows(parEngine, ctx, parSql, """
                            k\tts\to
                            0\t2024-01-01T01:23:20.000000Z\t1
                            1\t2024-01-01T01:23:16.000000Z\t1
                            2\t2024-01-01T01:23:17.000000Z\t1
                            3\t2024-01-01T01:23:18.000000Z\t1
                            4\t2024-01-01T01:23:19.000000Z\t1
                            """);
                });
            } finally {
                sqlExecutionContext.setStreamGroupByEnabled(prevStreamGroupBy);
                sqlExecutionContext.setQueryEngine(prev);
            }
        });
    }

    @Test
    public void testA17SampleByFillLinearHandlesExplicitDescAndUnorderedInputs() throws Exception {
        assertMemoryLeak(() -> {
            final QueryEngine prev = sqlExecutionContext.getQueryEngine();
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            try {
                final String explicitDescMsg = "base query does not provide ASC order over designated TIMESTAMP column";
                for (String tsType : new String[]{"timestamp", "timestamp_ns"}) {
                    final long hour = "timestamp_ns".equals(tsType) ? 3_600_000_000_000L : 3_600_000_000L;

                    // 1. Explicit descending ORDER BY is rejected at compile time (keyed + non-keyed,
                    //    CALENDAR + FIRST OBSERVATION, micros + nanos).
                    final String keyedExplicitDesc = "SELECT ts, k, sum(v) s FROM (SELECT (x * " + hour + ")::" + tsType
                            + " ts, 'k' || (x % 2) k, x v FROM long_sequence(3) ORDER BY ts DESC) TIMESTAMP(ts) SAMPLE BY 1h FILL(LINEAR)";
                    final String unkeyedExplicitDesc = "SELECT ts, avg(v) a FROM (SELECT (x * " + hour + ")::" + tsType
                            + " ts, x::DOUBLE v FROM long_sequence(3) ORDER BY ts DESC) TIMESTAMP(ts) SAMPLE BY 1h FILL(LINEAR)";
                    for (String base : new String[]{keyedExplicitDesc, unkeyedExplicitDesc}) {
                        for (String align : new String[]{" ALIGN TO CALENDAR", " ALIGN TO FIRST OBSERVATION"}) {
                            assertExceptionNoLeakCheck(base + align, 0, explicitDescMsg);
                        }
                    }

                    // 2. Unordered TIMESTAMP(ts) clauses (descending, interior dip, and cross-batch dip)
                    //    are sorted by TimeOrder under BATCH and must match both the independently computed
                    //    hourly averages and the explicit ascending ORDER BY ts query.
                    final int tsColType = "timestamp_ns".equals(tsType) ? ColumnType.TIMESTAMP_NANO : ColumnType.TIMESTAMP_MICRO;
                    final String[] unorderedSources = {
                            "SELECT (" + (3 * hour) + " - x * " + hour + ")::" + tsType + " ts, x::DOUBLE v FROM long_sequence(3)",
                            "SELECT (CASE WHEN x = 101 THEN " + (2 * hour) + " ELSE (x / 20) * " + hour + " END)::" + tsType
                                    + " ts, x::DOUBLE v FROM long_sequence(200)",
                            "SELECT (CASE WHEN x = 1_026 THEN " + (5 * hour) + " ELSE (x / 50) * " + hour + " END)::" + tsType
                                    + " ts, x::DOUBLE v FROM long_sequence(1_100)",
                    };
                    final String[] unorderedExpected = {
                            expectedHourlyAvg(3, tsColType, x -> 3 - x),
                            expectedHourlyAvg(200, tsColType, x -> x == 101 ? 2 : x / 20),
                            expectedHourlyAvg(1_100, tsColType, x -> x == 1_026 ? 5 : x / 50),
                    };
                    for (int i = 0; i < unorderedSources.length; i++) {
                        final String src = unorderedSources[i];
                        final String actualSql = "SELECT ts, avg(v) a FROM (" + src + ") TIMESTAMP(ts) SAMPLE BY 1h FILL(LINEAR) ALIGN TO CALENDAR";
                        final String ascSql = "SELECT ts, avg(v) a FROM (" + src + " ORDER BY ts ASC) TIMESTAMP(ts) SAMPLE BY 1h FILL(LINEAR) ALIGN TO CALENDAR";
                        assertBatchRows(engine, sqlExecutionContext, actualSql, unorderedExpected[i]);
                        assertBatchRows(engine, sqlExecutionContext, ascSql, unorderedExpected[i]);
                    }

                    // 3. NULL timestamp after non-NULL timestamp is sorted first by TimeOrder and rejected cleanly.
                    final String nullAfterNonNull = "SELECT ts, avg(v) a FROM ("
                            + "SELECT (CASE WHEN x = 2 THEN NULL ELSE x * " + hour + " END)::" + tsType
                            + " ts, x::DOUBLE v FROM long_sequence(3)) TIMESTAMP(ts) SAMPLE BY 1h FILL(LINEAR) ALIGN TO CALENDAR";
                    try (RecordCursorFactory factory = select(nullAfterNonNull);
                         RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                        while (cursor.hasNext()) {
                            // drain until failure
                        }
                        Assert.fail("expected NULL designated timestamp failure for: " + nullAfterNonNull);
                    } catch (CairoException e) {
                        TestUtils.assertEquals("SAMPLE BY designated timestamp cannot be NULL", e.getFlyweightMessage());
                    }
                }

                // 4. Parallel multi-driver execution with tiny page frames sorts unordered TIMESTAMP(ts)
                //    inputs cleanly and matches the independently computed ascending averages.
                setProperty(PropertyKey.CAIRO_SQL_PAGE_FRAME_MIN_ROWS, 1);
                setProperty(PropertyKey.CAIRO_SQL_PAGE_FRAME_MAX_ROWS, 2);
                runOnWorkers(4, (parEngine, compiler, ctx) -> {
                    parEngine.execute("CREATE TABLE raw_desc AS (SELECT x FROM long_sequence(20))", ctx);
                    final String parDesc = """
                            SELECT ts, avg(v) a
                            FROM (
                                SELECT ((25 - x) * 3_600_000_000)::TIMESTAMP ts, x::DOUBLE v FROM raw_desc
                            ) TIMESTAMP(ts)
                            SAMPLE BY 1h FILL(LINEAR) ALIGN TO CALENDAR
                            """;
                    final String parAsc = """
                            SELECT ts, avg(v) a
                            FROM (
                                SELECT ((25 - x) * 3_600_000_000)::TIMESTAMP ts, x::DOUBLE v FROM raw_desc ORDER BY ts ASC
                            ) TIMESTAMP(ts)
                            SAMPLE BY 1h FILL(LINEAR) ALIGN TO CALENDAR
                            """;
                    final String expected = expectedHourlyAvg(20, ColumnType.TIMESTAMP_MICRO, x -> 25 - x);
                    assertBatchRows(parEngine, ctx, parDesc, expected);
                    assertBatchRows(parEngine, ctx, parAsc, expected);
                });

                // 5. Valid ascending timestamps (including out-of-order timestamps inside the SAME bucket) must succeed.
                assertBatchRows(
                        engine,
                        sqlExecutionContext,
                        """
                                SELECT ts, avg(v) a FROM (
                                    SELECT (CASE x WHEN 1 THEN 3_600_000_000 + 20_000_000 WHEN 2 THEN 3_600_000_000 + 10_000_000 ELSE 10_800_000_000 END)::TIMESTAMP ts,
                                        x::DOUBLE v
                                    FROM long_sequence(3)
                                ) TIMESTAMP(ts) SAMPLE BY 1h FILL(LINEAR) ALIGN TO CALENDAR
                                """,
                        """
                                ts\ta
                                1970-01-01T01:00:00.000000Z\t1.5
                                1970-01-01T02:00:00.000000Z\t2.25
                                1970-01-01T03:00:00.000000Z\t3.0
                                """
                );
            } finally {
                sqlExecutionContext.setQueryEngine(prev);
            }
        });
    }

    @Test(timeout = 30_000)
    public void testA18ExpandingFillPollsCircuitBreakerOnTimeoutAndCancel() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t (ts TIMESTAMP, k SYMBOL, x DOUBLE) TIMESTAMP(ts) PARTITION BY YEAR");
            execute("""
                    INSERT INTO t VALUES
                        ('2000-01-01T00:00:00.000000Z', 'a', 1.0),
                        ('2100-01-01T00:00:00.000000Z', 'a', 2.0)
                    """);
            execute("CREATE TABLE t1 (ts TIMESTAMP, x DOUBLE) TIMESTAMP(ts) PARTITION BY YEAR");
            execute("INSERT INTO t1 VALUES ('2000-01-01T00:00:00.000000Z', 1.0)");
            execute("CREATE TABLE t_lin_cb (ts TIMESTAMP, x DOUBLE) TIMESTAMP(ts) PARTITION BY DAY");
            execute("""
                    INSERT INTO t_lin_cb VALUES
                        ('2000-01-01T00:00:00.000000Z', 1.0),
                        ('2000-01-01T01:00:00.000000Z', 2.0)
                    """);

            final AtomicLong clockTime = new AtomicLong(0);
            final DefaultSqlExecutionCircuitBreakerConfiguration cbConfig = new DefaultSqlExecutionCircuitBreakerConfiguration() {
                @Override
                public @NotNull MillisecondClock getClock() {
                    return clockTime::get;
                }

                @Override
                public long getQueryTimeout() {
                    return 1;
                }
            };

            final String[] streamingQueries = {
                    "SELECT ts, avg(x) a FROM t SAMPLE BY 1s FILL(PREV)",
                    "SELECT ts, avg(x) a FROM t SAMPLE BY 1s FILL(0)",
                    "SELECT ts, avg(x) a FROM t SAMPLE BY 1s FILL(PREV) ALIGN TO FIRST OBSERVATION",
                    "SELECT ts, avg(x) a FROM t SAMPLE BY 1s FILL(0) ALIGN TO FIRST OBSERVATION",
                    "SELECT ts, k, avg(x) a FROM t SAMPLE BY 1s FILL(0) ALIGN TO FIRST OBSERVATION",
                    "SELECT ts, k, avg(x) a FROM t SAMPLE BY 1s FILL(PREV) ALIGN TO FIRST OBSERVATION",
                    "SELECT ts, avg(x) a, sum(x) s FROM t SAMPLE BY 1s FILL(LINEAR, 0)",
                    "SELECT ts, avg(x) a, sum(x) s FROM t1 SAMPLE BY 1s FROM '2000-01-01' TO '2100-01-01' FILL(LINEAR, 0)",
                    "SELECT ts, avg(x) a FROM t_lin_cb SAMPLE BY 1s FILL(LINEAR)"
            };

            try (SqlExecutionContextImpl ctx = new SqlExecutionContextImpl(engine, 1)) {
                final NetworkSqlExecutionCircuitBreaker cb = new NetworkSqlExecutionCircuitBreaker(engine, cbConfig);
                ctx.with(AllowAllSecurityContext.INSTANCE, null, null, -1, cb);
                ctx.setQueryEngine(QueryEngine.BATCH);

                for (String sql : streamingQueries) {
                    clockTime.set(0);
                    cb.resetTimer();
                    try (RecordCursorFactory factory = select(sql, ctx);
                         RecordCursor cursor = factory.getCursor(ctx)) {
                        for (int i = 0; i < 1_025; i++) {
                            Assert.assertTrue(sql, cursor.hasNext());
                        }
                        clockTime.set(100);
                        int gapRows = 0;
                        while (gapRows < 2_048 && cursor.hasNext()) {
                            gapRows++;
                        }
                        Assert.fail("expected timeout while emitting gap rows for: " + sql + " (emitted " + gapRows + ")");
                    } catch (CairoException e) {
                        Assert.assertTrue(sql + ": " + e.getFlyweightMessage(), e.isInterruption());
                    }
                }

                // Pure FILL(LINEAR) with huge timestamp gap must also trip on timeout.
                final String interpolateSql = "SELECT ts, avg(x) a FROM t SAMPLE BY 1s FILL(LINEAR)";
                clockTime.set(0);
                cb.resetTimer();
                try (RecordCursorFactory factory = select(interpolateSql, ctx);
                     RecordCursor cursor = factory.getCursor(ctx)) {
                    clockTime.set(100);
                    int gapRows = 0;
                    while (gapRows < 2_048 && cursor.hasNext()) {
                        gapRows++;
                    }
                    Assert.fail("expected timeout for: " + interpolateSql);
                } catch (CairoException e) {
                    Assert.assertTrue(interpolateSql + ": " + e.getFlyweightMessage(), e.isInterruption());
                }

                // Hostile filter dropping EVERY gap row (0 rows ever emitted to cursor):
                // resumableStages AND finishStage loops must both trip timeout rather than hanging.
                for (String hostileSql : new String[]{
                        "SELECT * FROM (SELECT ts, avg(x) a FROM t SAMPLE BY 1s FILL(PREV)) WHERE a = -999.0",
                        "SELECT * FROM (SELECT ts, avg(x) a FROM t1 SAMPLE BY 1s FROM '2000-01-01' TO '2100-01-01' FILL(0)) WHERE a = -999.0"
                }) {
                    clockTime.set(0);
                    cb.resetTimer();
                    try (RecordCursorFactory factory = select(hostileSql, ctx);
                         RecordCursor cursor = factory.getCursor(ctx)) {
                        clockTime.set(100);
                        cursor.hasNext();
                        Assert.fail("expected timeout on hostile filtered expanding fill: " + hostileSql);
                    } catch (CairoException e) {
                        Assert.assertTrue(hostileSql + ": " + e.getFlyweightMessage(), e.isInterruption());
                    }
                }

                // Explicit cancellation mid-expansion via AtomicBooleanCircuitBreaker, followed by a healthy query.
                final AtomicBooleanCircuitBreaker cancelCb = new AtomicBooleanCircuitBreaker(engine);
                ctx.with(AllowAllSecurityContext.INSTANCE, null, null, -1, cancelCb);
                cancelCb.reset();
                try (RecordCursorFactory factory = select("SELECT ts, avg(x) a FROM t SAMPLE BY 1s FILL(PREV)", ctx);
                     RecordCursor cursor = factory.getCursor(ctx)) {
                    for (int i = 0; i < 1_025; i++) {
                        Assert.assertTrue(cursor.hasNext());
                    }
                    cancelCb.cancel();
                    int gapRows = 0;
                    while (gapRows < 2_048 && cursor.hasNext()) {
                        gapRows++;
                    }
                    Assert.fail("expected cancellation while emitting gap rows");
                } catch (CairoException e) {
                    Assert.assertTrue(e.isInterruption());
                }

                // Confirm engine and context remain healthy after interruption.
                cancelCb.reset();
                assertBatchRows(engine, ctx, "SELECT count() c FROM t_lin_cb", "c\n2\n");
            }
        });
    }

    @Test
    public void testA19ParquetExportPreservesNullableOrderByTimestamp() throws Exception {
        assertMemoryLeak(() -> {
            final QueryEngine prev = sqlExecutionContext.getQueryEngine();
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            try {
                ParquetTestUtils.createRetypedTables(engine, sqlExecutionContext, "WAL");
                final FilesFacade ff = configuration.getFilesFacade();

                // Verify BatchRecordCursorFactory.hasTableScanTimestamp() across scan, filter, projection, sort, view, and sample by.
                try (RecordCursorFactory f = select("SELECT * FROM r")) {
                    Assert.assertTrue(f.hasTableScanTimestamp());
                }
                try (RecordCursorFactory f = select("SELECT * FROM r WHERE x > 0 ORDER BY ts DESC")) {
                    Assert.assertTrue(f.hasTableScanTimestamp());
                }
                try (RecordCursorFactory f = select("SELECT x + 1 y, ts AS t FROM r ORDER BY ts DESC LIMIT 3")) {
                    Assert.assertTrue(f.hasTableScanTimestamp());
                }
                try (RecordCursorFactory f = select("SELECT * FROM r ORDER BY other_ts DESC")) {
                    Assert.assertFalse(f.hasTableScanTimestamp());
                }
                try (RecordCursorFactory f = select("SELECT * FROM r TIMESTAMP(other_ts)")) {
                    Assert.assertFalse(f.hasTableScanTimestamp());
                }
                try (RecordCursorFactory f = select("SELECT ts, sum(x) sx FROM r SAMPLE BY 1d")) {
                    Assert.assertFalse(f.hasTableScanTimestamp());
                }

                // 1. Direct BATCH_COLUMNS export of ORDER BY other_ts DESC over both retyped (r) and native (nr) tables
                //    must write other_ts as OPTIONAL (maxDefLevel = 1) and preserve both NULLs.
                final String expectedDescRows = batchRows("SELECT * FROM nr ORDER BY other_ts DESC");
                for (String table : new String[]{"r", "nr"}) {
                    final String fileName = "a19_direct_" + table;
                    copyToParquet("COPY (SELECT * FROM " + table + " ORDER BY other_ts DESC) TO '" + fileName + "' WITH FORMAT PARQUET");
                    final String path = parquetPath(fileName);
                    ParquetTestUtils.assertColumnMaxDefLevel(path, ff, 3, 1);
                    assertBatchRows(
                            engine,
                            sqlExecutionContext,
                            "SELECT count() FROM read_parquet('" + path + "') WHERE other_ts IS NULL",
                            "count\n2\n"
                    );
                    assertBatchRows(
                            engine,
                            sqlExecutionContext,
                            "SELECT * FROM read_parquet('" + path + "')",
                            expectedDescRows
                    );
                }

                // 2. Replaced view path (StaleViewCheckFactory -> CURSOR_BASED):
                //    replacing vq with ORDER BY other_ts DESC must preserve both NULLs, while replacing vq with
                //    ORDER BY ts DESC must keep designated timestamp ts REQUIRED (maxDefLevel = 0).
                execute("CREATE OR REPLACE VIEW vq AS (SELECT * FROM r)");
                drainWalAndViewQueues();
                queueCopy("COPY (SELECT * FROM vq) TO 'a19_view_other_ts' WITH FORMAT PARQUET");
                execute("CREATE OR REPLACE VIEW vq AS (SELECT * FROM r ORDER BY other_ts DESC)");
                drainWalAndViewQueues();
                runExportJob();
                final String viewOtherTsPath = parquetPath("a19_view_other_ts");
                ParquetTestUtils.assertColumnMaxDefLevel(viewOtherTsPath, ff, 3, 1);
                assertBatchRows(
                        engine,
                        sqlExecutionContext,
                        "SELECT count() FROM read_parquet('" + viewOtherTsPath + "') WHERE other_ts IS NULL",
                        "count\n2\n"
                );
                assertBatchRows(
                        engine,
                        sqlExecutionContext,
                        "SELECT * FROM read_parquet('" + viewOtherTsPath + "')",
                        expectedDescRows
                );

                execute("CREATE OR REPLACE VIEW vq AS (SELECT * FROM r)");
                drainWalAndViewQueues();
                queueCopy("COPY (SELECT * FROM vq) TO 'a19_view_ts_desc' WITH FORMAT PARQUET");
                execute("CREATE OR REPLACE VIEW vq AS (SELECT * FROM r WHERE x > 0 ORDER BY ts DESC)");
                drainWalAndViewQueues();
                runExportJob();
                final String viewTsDescPath = parquetPath("a19_view_ts_desc");
                ParquetTestUtils.assertColumnMaxDefLevel(viewTsDescPath, ff, 4, 0);
                assertBatchRows(
                        engine,
                        sqlExecutionContext,
                        "SELECT * FROM read_parquet('" + viewTsDescPath + "')",
                        batchRows("SELECT * FROM nr WHERE x > 0 ORDER BY ts DESC")
                );

                // 3. Ascending non-null TIMESTAMP(other_ts) export still preserves designated timestamp metadata.
                copyToParquet("""
                        COPY (
                            SELECT * FROM (
                                SELECT x, other_ts, ts FROM r WHERE other_ts IS NOT NULL ORDER BY other_ts
                            ) TIMESTAMP(other_ts)
                        ) TO 'a19_asc_other_ts' WITH FORMAT PARQUET
                        """);
                try (RecordCursorFactory f = select("SELECT * FROM read_parquet('" + parquetPath("a19_asc_other_ts") + "')")) {
                    final RecordMetadata meta = f.getMetadata();
                    Assert.assertEquals("other_ts", meta.getColumnName(meta.getTimestampIndex()));
                }

                // 4. Ascending nullable ORDER BY other_ts ASC and ORDER BY other_ts LIMIT 3 (BOTH BATCH and LEGACY)
                //    must ALSO write other_ts as OPTIONAL (maxDefLevel = 1) and preserve NULLs.
                for (QueryEngine qe : new QueryEngine[]{QueryEngine.BATCH, QueryEngine.LEGACY}) {
                    sqlExecutionContext.setQueryEngine(qe);
                    final String tag = qe.name().toLowerCase();

                    final String ascFile = "a19_" + tag + "_other_ts_asc";
                    copyToParquet("COPY (SELECT * FROM nr ORDER BY other_ts ASC) TO '" + ascFile + "' WITH FORMAT PARQUET");
                    final String ascPath = parquetPath(ascFile);
                    ParquetTestUtils.assertColumnMaxDefLevel(ascPath, ff, 3, 1);
                    assertBatchRows(
                            engine,
                            sqlExecutionContext,
                            "SELECT count() FROM read_parquet('" + ascPath + "') WHERE other_ts IS NULL",
                            "count\n2\n"
                    );
                    try (RecordCursorFactory readBack = select("SELECT * FROM read_parquet('" + ascPath + "')")) {
                        Assert.assertEquals(-1, readBack.getMetadata().getTimestampIndex());
                    }

                    final String limitFile = "a19_" + tag + "_other_ts_limit";
                    copyToParquet("COPY (SELECT * FROM nr ORDER BY other_ts LIMIT 3) TO '" + limitFile + "' WITH FORMAT PARQUET");
                    final String limitPath = parquetPath(limitFile);
                    ParquetTestUtils.assertColumnMaxDefLevel(limitPath, ff, 3, 1);
                    assertBatchRows(
                            engine,
                            sqlExecutionContext,
                            "SELECT count() FROM read_parquet('" + limitPath + "') WHERE other_ts IS NULL",
                            "count\n2\n"
                    );
                }

                // 5. Table WITHOUT a designated timestamp sorted by a nullable timestamp column must stay OPTIONAL.
                sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
                execute("CREATE TABLE t_nots (ts TIMESTAMP, x INT)");
                execute("INSERT INTO t_nots VALUES (NULL, 1), ('2024-01-01T00:00:00.000000Z', 2), ('2024-01-02T00:00:00.000000Z', 3)");
                for (QueryEngine qe : new QueryEngine[]{QueryEngine.BATCH, QueryEngine.LEGACY}) {
                    sqlExecutionContext.setQueryEngine(qe);
                    final String noTsFile = "a19_" + qe.name().toLowerCase() + "_nots_asc";
                    copyToParquet("COPY (SELECT * FROM t_nots ORDER BY ts ASC) TO '" + noTsFile + "' WITH FORMAT PARQUET");
                    final String noTsPath = parquetPath(noTsFile);
                    ParquetTestUtils.assertColumnMaxDefLevel(noTsPath, ff, 0, 1);
                    assertBatchRows(
                            engine,
                            sqlExecutionContext,
                            "SELECT count() FROM read_parquet('" + noTsPath + "') WHERE ts IS NULL",
                            "count\n1\n"
                    );
                }

                // 6. SCAN_DIRECTION_OTHER must never mark a timestamp as Parquet REQUIRED, even when
                //    hasTableScanTimestamp() is true, while generate_series(..., $1) resolves its runtime direction.
                sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
                try (RecordCursorFactory baseFactory = select("SELECT * FROM nr");
                     RecordCursor baseCursor = baseFactory.getCursor(sqlExecutionContext);
                     HybridColumnMaterializer materializer = new HybridColumnMaterializer()) {
                    final RecordCursorFactory otherDirFactory = new RecordCursorFactory() {
                        @Override
                        public RecordMetadata getMetadata() {
                            return baseFactory.getMetadata();
                        }

                        @Override
                        public int getScanDirection() {
                            return SCAN_DIRECTION_OTHER;
                        }

                        @Override
                        public boolean hasNonNullTimestamp() {
                            return true;
                        }

                        @Override
                        public boolean hasTableScanTimestamp() {
                            return true;
                        }

                        @Override
                        public boolean recordCursorSupportsRandomAccess() {
                            return false;
                        }
                    };
                    materializer.setUp(otherDirFactory, baseCursor);
                    Assert.assertEquals(
                            "SCAN_DIRECTION_OTHER must drop Parquet designated timestamp",
                            -1,
                            materializer.getAdjustedMetadata().getTimestampIndex()
                    );
                }

                // ORDER BY other_ts ASC NULLS LAST moves NULLs out of default sort order, producing SCAN_DIRECTION_OTHER;
                // Parquet export must keep other_ts OPTIONAL with NULLs intact and no designated timestamp.
                final String nullsLastSql = "SELECT * FROM nr ORDER BY other_ts ASC NULLS LAST";
                try (RecordCursorFactory f = select(nullsLastSql)) {
                    Assert.assertEquals(RecordCursorFactory.SCAN_DIRECTION_OTHER, f.getScanDirection());
                }
                copyToParquet("COPY (" + nullsLastSql + ") TO 'a19_nulls_last' WITH FORMAT PARQUET");
                final String nullsLastPath = parquetPath("a19_nulls_last");
                ParquetTestUtils.assertColumnMaxDefLevel(nullsLastPath, ff, 3, 1);
                try (RecordCursorFactory readBack = select("SELECT * FROM read_parquet('" + nullsLastPath + "')")) {
                    Assert.assertEquals(-1, readBack.getMetadata().getTimestampIndex());
                }
                assertBatchRows(
                        engine,
                        sqlExecutionContext,
                        "SELECT count() FROM read_parquet('" + nullsLastPath + "') WHERE other_ts IS NULL",
                        "count\n2\n"
                );

                // generate_series(..., $1): plan-time SCAN_DIRECTION_OTHER; positive $1 designates ascending timestamp,
                // negative $1 exports descending without ascending timestamp designation.
                final String seriesSql = "SELECT * FROM generate_series('2024-01-01'::timestamp, '2024-01-03'::timestamp, $1)";
                for (QueryEngine qe : new QueryEngine[]{QueryEngine.BATCH, QueryEngine.LEGACY}) {
                    sqlExecutionContext.setQueryEngine(qe);
                    final String tag = qe.name().toLowerCase();
                    try {
                        bindVariableService.clear();
                        bindVariableService.setLong(0, 86_400_000_000L);
                        try (RecordCursorFactory f = select(seriesSql)) {
                            Assert.assertEquals(RecordCursorFactory.SCAN_DIRECTION_OTHER, f.getScanDirection());
                        }
                        copyToParquet("COPY (" + seriesSql + ") TO 'a19_series_pos_" + tag + "' WITH FORMAT PARQUET");
                        try (RecordCursorFactory readBack = select("SELECT * FROM read_parquet('" + parquetPath("a19_series_pos_" + tag) + "')")) {
                            Assert.assertEquals("generate_series", readBack.getMetadata().getColumnName(readBack.getMetadata().getTimestampIndex()));
                        }

                        bindVariableService.setLong(0, -86_400_000_000L);
                        copyToParquet("COPY (" + seriesSql + ") TO 'a19_series_neg_" + tag + "' WITH FORMAT PARQUET");
                        try (RecordCursorFactory readBack = select("SELECT * FROM read_parquet('" + parquetPath("a19_series_neg_" + tag) + "')")) {
                            Assert.assertEquals(-1, readBack.getMetadata().getTimestampIndex());
                        }
                    } finally {
                        bindVariableService.clear();
                    }
                }

                // 7. LEGACY & BATCH parity for wrapper factories (LIMIT, WHERE), TIMESTAMP_DECLARATION
                //    (WHERE other_ts IS NULL ORDER BY other_ts), SAMPLE BY over nullable ORDER BY, and
                //    explicit TIMESTAMP(ts) over non-designated tables.
                sqlExecutionContext.setQueryEngine(QueryEngine.LEGACY);
                copyToParquet("COPY (SELECT * FROM nr ORDER BY other_ts DESC) TO 'a19_legacy_other_ts' WITH FORMAT PARQUET");
                ParquetTestUtils.assertColumnMaxDefLevel(parquetPath("a19_legacy_other_ts"), ff, 3, 1);
                assertBatchRows(
                        engine,
                        sqlExecutionContext,
                        "SELECT count() FROM read_parquet('" + parquetPath("a19_legacy_other_ts") + "') WHERE other_ts IS NULL",
                        "count\n2\n"
                );
                copyToParquet("COPY (SELECT * FROM nr ORDER BY ts DESC) TO 'a19_legacy_ts_desc' WITH FORMAT PARQUET");
                ParquetTestUtils.assertColumnMaxDefLevel(parquetPath("a19_legacy_ts_desc"), ff, 4, 0);

                // Wrapper factories (LIMIT over ASC/DESC sort, WHERE over ASC sort) on LEGACY & BATCH must propagate
                // hasNonNullTimestamp() == false so other_ts stays OPTIONAL (maxDefLevel = 1) with NULLs intact.
                for (QueryEngine qe : new QueryEngine[]{QueryEngine.BATCH, QueryEngine.LEGACY}) {
                    sqlExecutionContext.setQueryEngine(qe);
                    final String tag = qe.name().toLowerCase();

                    final String[][] wrapperCases = {
                            {"SELECT * FROM (SELECT * FROM nr ORDER BY other_ts ASC) LIMIT 5", "a19_" + tag + "_wrap_lim_asc", "2"},
                            {"SELECT * FROM (SELECT * FROM nr ORDER BY other_ts DESC) LIMIT 5", "a19_" + tag + "_wrap_lim_desc5", "0"},
                            {"SELECT * FROM (SELECT * FROM nr ORDER BY other_ts DESC) LIMIT 10", "a19_" + tag + "_wrap_lim_desc", "2"},
                            {"SELECT * FROM (SELECT * FROM nr ORDER BY other_ts ASC) WHERE x > 0", "a19_" + tag + "_wrap_where_asc", "2"},
                            {"SELECT * FROM nr WHERE other_ts IS NULL ORDER BY other_ts", "a19_" + tag + "_ts_decl_null", "2"}
                    };
                    for (String[] wc : wrapperCases) {
                        try (RecordCursorFactory f = select(wc[0])) {
                            Assert.assertFalse(qe + ": " + wc[0], f.hasNonNullTimestamp());
                        }
                        copyToParquet("COPY (" + wc[0] + ") TO '" + wc[1] + "' WITH FORMAT PARQUET");
                        final String path = parquetPath(wc[1]);
                        ParquetTestUtils.assertColumnMaxDefLevel(path, ff, 3, 1);
                        assertBatchRows(
                                engine,
                                sqlExecutionContext,
                                "SELECT count() FROM read_parquet('" + path + "') WHERE other_ts IS NULL",
                                "count\n" + wc[2] + "\n"
                        );
                    }

                    // SAMPLE BY over nullable ORDER BY other_ts must preserve its NULL bucket (maxDefLevel = 1).
                    final String sampleNullableSql = "SELECT other_ts, count() c FROM (SELECT * FROM nr ORDER BY other_ts) SAMPLE BY 1d";
                    try (RecordCursorFactory f = select(sampleNullableSql)) {
                        Assert.assertFalse(qe + ": " + sampleNullableSql, f.hasNonNullTimestamp());
                    }
                    final String sampleFile = "a19_" + tag + "_sample_nullable";
                    copyToParquet("COPY (" + sampleNullableSql + ") TO '" + sampleFile + "' WITH FORMAT PARQUET");
                    final String samplePath = parquetPath(sampleFile);
                    ParquetTestUtils.assertColumnMaxDefLevel(samplePath, ff, 0, 1);
                    assertBatchRows(
                            engine,
                            sqlExecutionContext,
                            "SELECT count() FROM read_parquet('" + samplePath + "') WHERE other_ts IS NULL",
                            "count\n1\n"
                    );

                    // Explicit TIMESTAMP(ts) over a table without designated timestamp reports hasNonNullTimestamp() == true
                    // on both BATCH and LEGACY, and explicit TIMESTAMP(other_ts) over a projected ORDER BY also honors it.
                    try (RecordCursorFactory f = select("SELECT * FROM t_nots TIMESTAMP(ts)")) {
                        Assert.assertTrue(qe + ": explicit TIMESTAMP(ts) on t_nots", f.hasNonNullTimestamp());
                    }
                    try (RecordCursorFactory f = select("SELECT other_ts, x FROM (SELECT * FROM nr WHERE other_ts IS NOT NULL ORDER BY other_ts) TIMESTAMP(other_ts)")) {
                        Assert.assertTrue(qe + ": explicit TIMESTAMP(other_ts) over projected sort", f.hasNonNullTimestamp());
                    }
                }

                // Non-null table without designated timestamp exported with explicit TIMESTAMP(ts) designates ts in Parquet
                // identically on BOTH BATCH and LEGACY.
                sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
                execute("CREATE TABLE t_nots_nonull (ts TIMESTAMP, x INT)");
                execute("INSERT INTO t_nots_nonull VALUES ('2024-01-01T00:00:00.000000Z', 1), ('2024-01-02T00:00:00.000000Z', 2)");
                for (QueryEngine qe : new QueryEngine[]{QueryEngine.BATCH, QueryEngine.LEGACY}) {
                    sqlExecutionContext.setQueryEngine(qe);
                    final String file = "a19_" + qe.name().toLowerCase() + "_nots_explicit_ts";
                    copyToParquet("COPY (SELECT * FROM t_nots_nonull TIMESTAMP(ts)) TO '" + file + "' WITH FORMAT PARQUET");
                    final String path = parquetPath(file);
                    ParquetTestUtils.assertColumnMaxDefLevel(path, ff, 0, 0);
                    try (RecordCursorFactory readBack = select("SELECT * FROM read_parquet('" + path + "')")) {
                        Assert.assertEquals("ts", readBack.getMetadata().getColumnName(readBack.getMetadata().getTimestampIndex()));
                    }
                }
            } finally {
                bindVariableService.clear();
                sqlExecutionContext.setQueryEngine(prev);
            }
        });
    }

    @Test
    public void testA20SampleByBucketTimestampDropsInputParquetEncoding() throws Exception {
        assertMemoryLeak(() -> {
            final QueryEngine prev = sqlExecutionContext.getQueryEngine();
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            try {
                execute("CREATE TABLE kt (v INT PARQUET(RLE_DICTIONARY), w INT, ts TIMESTAMP PARQUET(RLE_DICTIONARY)) TIMESTAMP(ts) PARTITION BY DAY");
                execute("""
                        INSERT INTO kt VALUES
                            (1, 10, '2024-01-01T00:00:00.000000Z'),
                            (2, 20, '2024-01-01T05:00:00.000000Z'),
                            (1, 30, '2024-01-02T00:00:00.000000Z'),
                            (NULL, 40, '2024-01-02T07:00:00.000000Z'),
                            (2, 50, '2024-01-03T00:00:00.000000Z')
                        """);
                final FilesFacade ff = configuration.getFilesFacade();

                final String[][] sampleByCases = {
                        {"SELECT ts, v, count() c FROM kt SAMPLE BY 1d", "a20_sample_by_cal"},
                        {"SELECT ts, v, count() c FROM kt SAMPLE BY 1d ALIGN TO FIRST OBSERVATION", "a20_sample_by_first_obs"},
                        {"SELECT ts, v, count() c FROM kt SAMPLE BY 1d FILL(0)", "a20_sample_by_fill"}
                };
                for (String[] testCase : sampleByCases) {
                    final String sql = testCase[0];
                    final String fileName = testCase[1];
                    try (RecordCursorFactory factory = select(sql)) {
                        final RecordMetadata meta = factory.getMetadata();
                        Assert.assertEquals(sql + ": bucket ts must reset parquetEncodingConfig", 0, meta.getColumnMetadata(0).getParquetEncodingConfig());
                        Assert.assertNotEquals(sql + ": key v must keep PARQUET(RLE_DICTIONARY)", 0, meta.getColumnMetadata(1).getParquetEncodingConfig());
                    }
                    copyToParquet("COPY (" + sql + ") TO '" + fileName + "' WITH FORMAT PARQUET");
                    final String path = parquetPath(fileName);
                    ParquetTestUtils.assertColumnsUseEncoding(path, ff, ParquetEncoding.ENCODING_DELTA_BINARY_PACKED, 0);
                    ParquetTestUtils.assertColumnsDoNotUseDictionaryEncoding(path, ff, 0);
                    ParquetTestUtils.assertColumnsUseDictionaryEncoding(path, ff, 1);
                    try (RecordCursorFactory readBack = select("SELECT * FROM read_parquet('" + path + "')")) {
                        final RecordMetadata meta = readBack.getMetadata();
                        Assert.assertEquals(sql, "ts", meta.getColumnName(meta.getTimestampIndex()));
                    }
                }

                // Hidden-bucket SAMPLE BY branch in GroupSpec.ofSampleBy() (bucket timestamp omitted from SELECT list):
                // v must retain PARQUET(RLE_DICTIONARY), results must match exact filled counts, and Parquet export must succeed.
                final String hiddenBucketSql = "SELECT v, count() c FROM kt SAMPLE BY 1d FILL(0) ALIGN TO FIRST OBSERVATION";
                TestUtils.assertEquals(
                        """
                                v\tc
                                1\t0
                                1\t1
                                1\t1
                                2\t0
                                2\t1
                                2\t1
                                null\t0
                                null\t0
                                null\t1
                                """,
                        sortedLines(batchRows(hiddenBucketSql))
                );
                assertBatchRows(
                        engine,
                        sqlExecutionContext,
                        "SELECT ts, v, count() c FROM kt SAMPLE BY 1d FILL(0) ALIGN TO FIRST OBSERVATION ORDER BY ts, v NULLS FIRST",
                        """
                                ts\tv\tc
                                2024-01-01T00:00:00.000000Z\tnull\t0
                                2024-01-01T00:00:00.000000Z\t1\t1
                                2024-01-01T00:00:00.000000Z\t2\t1
                                2024-01-02T00:00:00.000000Z\tnull\t1
                                2024-01-02T00:00:00.000000Z\t1\t1
                                2024-01-02T00:00:00.000000Z\t2\t0
                                2024-01-03T00:00:00.000000Z\tnull\t0
                                2024-01-03T00:00:00.000000Z\t1\t0
                                2024-01-03T00:00:00.000000Z\t2\t1
                                """
                );
                try (RecordCursorFactory factory = select(hiddenBucketSql)) {
                    Assert.assertNotEquals(0, factory.getMetadata().getColumnMetadata(0).getParquetEncodingConfig());
                }
                copyToParquet("COPY (" + hiddenBucketSql + ") TO 'a20_hidden_bucket' WITH FORMAT PARQUET");
                ParquetTestUtils.assertColumnsUseDictionaryEncoding(parquetPath("a20_hidden_bucket"), ff, 0);

                // Plain GROUP BY passing ts through as a key (not SAMPLE BY) still keeps PARQUET(RLE_DICTIONARY).
                final String groupByTsSql = "SELECT ts, first(w) fw FROM kt";
                try (RecordCursorFactory factory = select(groupByTsSql)) {
                    Assert.assertNotEquals(0, factory.getMetadata().getColumnMetadata(0).getParquetEncodingConfig());
                }
                copyToParquet("COPY (" + groupByTsSql + ") TO 'a20_group_by_ts' WITH FORMAT PARQUET");
                ParquetTestUtils.assertColumnsUseDictionaryEncoding(parquetPath("a20_group_by_ts"), ff, 0);
            } finally {
                sqlExecutionContext.setQueryEngine(prev);
            }
        });
    }

    private static void copyToParquet(String copySql) throws Exception {
        queueCopy(copySql);
        runExportJob();
    }

    private static String parquetPath(String fileName) {
        return exportRoot + File.separator + fileName + ".parquet";
    }

    private static void queueCopy(String copySql) throws SqlException {
        try (RecordCursorFactory factory = select(copySql);
             RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
            Assert.assertTrue(cursor.hasNext());
            Assert.assertFalse(cursor.hasNext());
        }
    }

    private static void runExportJob() throws Exception {
        try (CopyExportRequestJob job = new CopyExportRequestJob(engine)) {
            Assert.assertTrue("queued export must be picked up", job.run());
        }
    }

    private static void assertBatchRows(CairoEngine engine, SqlExecutionContext ctx, String sql, String expected) throws SqlException {
        try (RecordCursorFactory factory = engine.select(sql, ctx)) {
            TestUtils.assertEquals(expected, drain(factory, ctx));
        }
    }

    private static void assertSymbolContainsNull(
            CairoEngine engine,
            SqlExecutionContext ctx,
            String sql,
            int columnIndex,
            boolean expected
    ) throws SqlException {
        try (RecordCursorFactory factory = engine.select(sql, ctx)) {
            for (int pass = 0; pass < 2; pass++) {
                try (RecordCursor cursor = factory.getCursor(ctx)) {
                    final SymbolTable borrowed = cursor.getSymbolTable(columnIndex);
                    Assert.assertNotNull(sql, borrowed);
                    final StaticSymbolTable borrowedStatic = borrowed.getStaticSymbolTable();
                    Assert.assertNotNull(sql, borrowedStatic);
                    Assert.assertEquals(sql + " (pass=" + pass + " borrowed col=" + columnIndex + ")", expected, borrowedStatic.containsNullValue());

                    final SymbolTable owned = cursor.newSymbolTable(columnIndex);
                    try {
                        Assert.assertNotNull(sql, owned);
                        final StaticSymbolTable ownedStatic = owned.getStaticSymbolTable();
                        Assert.assertNotNull(sql, ownedStatic);
                        Assert.assertEquals(sql + " (pass=" + pass + " owned col=" + columnIndex + ")", expected, ownedStatic.containsNullValue());
                    } finally {
                        Misc.freeIfCloseable(owned);
                    }
                    // Drain cursor to verify zero leaks and clean execution on reuse.
                    while (cursor.hasNext()) {
                        cursor.getRecord().getSymA(columnIndex);
                    }
                }
            }
        }
    }

    private static String drain(RecordCursorFactory factory, SqlExecutionContext ctx) throws SqlException {
        final StringSink sink = new StringSink();
        try (RecordCursor cursor = factory.getCursor(ctx)) {
            CursorPrinter.println(cursor, factory.getMetadata(), sink);
        }
        return sink.toString();
    }

    private static void runOnWorkers(int workers, WorkerTest test) throws Exception {
        final TestWorkerPool pool = new TestWorkerPool("batch-w2-" + workers, workers, Metrics.DISABLED, WorkerPoolMode.FIBER_HOST);
        TestUtils.execute(pool, (parEngine, compiler, ctx) -> {
            ctx.setQueryEngine(QueryEngine.BATCH);
            test.run(parEngine, compiler, ctx);
        }, configuration, LOG);
    }

    private static void assertMixedWindowJoinExactColumns(String output) {
        final String[] lines = output.split("\n");
        Assert.assertEquals("x\tsd\tap\tcnt\tcd\tsa", lines[0]);
        Assert.assertEquals(201, lines.length);
        final StringSink expectedSa = new StringSink();
        final StringSink expectedSd = new StringSink();
        for (int mx = 1; mx <= 200; mx++) {
            final int hi = 10 * mx;
            final int lo = hi - 15;
            final int winLo = lo < 28 ? lo : 3 * ((lo - 25) / 3) + 25;
            double sum = 0.0;
            int cnt = 0;
            int distinctMask = 0;
            expectedSa.clear();
            for (int px = 1; px <= 700; px++) {
                final int pts = 3 * px + 25;
                if (pts >= winLo && pts <= hi) {
                    sum += (px * 13) % 50;
                    cnt++;
                    distinctMask |= 1 << (px % 7);
                    if (expectedSa.length() > 0) {
                        expectedSa.put(',');
                    }
                    expectedSa.put('v').put(px % 5);
                }
            }
            final String[] cols = lines[mx].split("\t", -1);
            Assert.assertEquals("row " + mx, 6, cols.length);
            Assert.assertEquals("x at row " + mx, String.valueOf(mx), cols[0]);
            if (cnt == 0) {
                Assert.assertEquals("sd at row " + mx, "null", cols[1]);
                Assert.assertEquals("ap at row " + mx, "null", cols[2]);
            } else {
                expectedSd.clear();
                expectedSd.put(sum);
                Assert.assertEquals("sd at row " + mx, expectedSd.toString(), cols[1]);
            }
            Assert.assertEquals("cnt at row " + mx, String.valueOf(cnt), cols[3]);
            Assert.assertEquals("cd at row " + mx, String.valueOf(Integer.bitCount(distinctMask)), cols[4]);
            Assert.assertEquals("sa at row " + mx, expectedSa.toString(), cols[5]);
        }
    }

    private static void assertPairedFilterMatches(String expected, String actual) {
        final String[] expLines = expected.split("\n");
        final String[] actLines = actual.split("\n");
        Assert.assertEquals("row count", expLines.length, actLines.length);
        Assert.assertEquals("header", expLines[0], actLines[0]);
        Assert.assertEquals(2_001, actLines.length);
        for (int mx = 1; mx <= 2_000; mx++) {
            final String[] expCols = expLines[mx].split("\t", -1);
            final String[] actCols = actLines[mx].split("\t", -1);
            Assert.assertEquals("col count at row " + mx, 7, actCols.length);
            Assert.assertEquals("ref col count at row " + mx, 7, expCols.length);
            for (int c = 0; c < 6; c++) {
                Assert.assertEquals("col " + c + " at row " + mx, expCols[c], actCols[c]);
            }
            final int hi = 3 * mx;
            final int lo = Math.max(1, hi - 20);
            double javaSum = 0.0;
            int cnt = 0;
            for (int px = lo; px <= hi; px++) {
                final long pl = ((long) px * 104_729L) % 100_000L;
                if ((pl & 1L) == 0L) {
                    javaSum += (double) (((long) px * 7_919L) % 1_000L) / (px % 13 + 1);
                    cnt++;
                }
            }
            if (cnt == 0) {
                Assert.assertEquals("sd null at row " + mx, "null", actCols[6]);
            } else {
                final double refSd = Double.parseDouble(expCols[6]);
                final double actSd = Double.parseDouble(actCols[6]);
                Assert.assertEquals("sd vs ref at row " + mx, refSd, actSd, 1e-9);
                Assert.assertEquals("sd vs java at row " + mx, javaSum, actSd, 1e-9);
            }
        }
    }

    private static void assertPairedOnCounts(String output) {
        final String[] lines = output.split("\n");
        Assert.assertEquals("x\tap4\tapa4\tc", lines[0]);
        Assert.assertEquals(2_001, lines.length);
        for (int mx = 1; mx <= 2_000; mx++) {
            final int hi = 3 * mx;
            final int lo = Math.max(1, hi - 20);
            int expectedCount = 0;
            for (int px = lo; px <= hi; px++) {
                final long pl = ((long) px * 104_729L) % 100_000L;
                if (pl >= mx) {
                    expectedCount++;
                }
            }
            final String[] cols = lines[mx].split("\t", -1);
            Assert.assertEquals("row " + mx, 4, cols.length);
            Assert.assertEquals("x at row " + mx, String.valueOf(mx), cols[0]);
            Assert.assertEquals("c at row " + mx, String.valueOf(expectedCount), cols[3]);
        }
    }

    private static String expectedHourlyAvg(int count, int tsType, IntUnaryOperator hourForX) {
        int minH = Integer.MAX_VALUE;
        int maxH = Integer.MIN_VALUE;
        for (int x = 1; x <= count; x++) {
            final int h = hourForX.applyAsInt(x);
            if (h < minH) {
                minH = h;
            }
            if (h > maxH) {
                maxH = h;
            }
        }
        final int len = maxH - minH + 1;
        final double[] sums = new double[len];
        final int[] counts = new int[len];
        for (int x = 1; x <= count; x++) {
            final int idx = hourForX.applyAsInt(x) - minH;
            sums[idx] += x;
            counts[idx]++;
        }
        final TimestampDriver driver = ColumnType.getTimestampDriver(tsType);
        final long hourUnit = tsType == ColumnType.TIMESTAMP_NANO ? 3_600_000_000_000L : 3_600_000_000L;
        final StringSink sink = new StringSink();
        sink.put("ts\ta\n");
        for (int i = 0; i < len; i++) {
            Assert.assertTrue("unexpected empty bucket in test fixture", counts[i] > 0);
            driver.append(sink, (minH + i) * hourUnit);
            sink.put('\t').put(sums[i] / counts[i]).put('\n');
        }
        return sink.toString();
    }

    private static String sortedLines(String output) {
        final String[] lines = output.split("\n");
        if (lines.length <= 2) {
            return output;
        }
        Arrays.sort(lines, 1, lines.length);
        final StringSink sink = new StringSink();
        for (String line : lines) {
            sink.put(line).put('\n');
        }
        return sink.toString();
    }

    private String batchRows(String sql) throws SqlException {
        final QueryEngine prev = sqlExecutionContext.getQueryEngine();
        sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
        try (RecordCursorFactory factory = select(sql)) {
            return drain(factory, sqlExecutionContext);
        } finally {
            sqlExecutionContext.setQueryEngine(prev);
        }
    }

    @FunctionalInterface
    private interface WorkerTest {
        void run(CairoEngine engine, SqlCompiler compiler, SqlExecutionContext ctx) throws Exception;
    }
}
