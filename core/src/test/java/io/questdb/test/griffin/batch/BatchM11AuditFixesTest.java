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

package io.questdb.test.griffin.batch;

import io.questdb.Metrics;
import io.questdb.cairo.CursorPrinter;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.griffin.FunctionFactory;
import io.questdb.griffin.QueryEngine;
import io.questdb.griffin.SqlCompiler;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.engine.functions.groupby.ApproxCountDistinctSymbolGroupByDefaultFunctionFactory;
import io.questdb.griffin.engine.functions.groupby.ApproxCountDistinctSymbolGroupByFunctionFactory;
import io.questdb.mp.WorkerPoolMode;
import io.questdb.std.str.StringSink;
import io.questdb.test.AbstractCairoTest;
import io.questdb.test.mp.TestWorkerPool;
import io.questdb.test.tools.TestUtils;
import org.junit.Assert;
import org.junit.Test;

/**
 * End-to-end SQL regression tests for the Module M11 audit fixes covering FILL(PREV(col)) coalescing,
 * parallel dynamic/filtered SYMBOL aggregates, constant geomean(+Infinity), unfolded constant histogram
 * precision, SIMD bitwise/extreme/geomean kernels, and SampleByBuckets memory tracking.
 */
public class BatchM11AuditFixesTest extends AbstractCairoTest {

    @Test
    public void testApproxCountDistinctSymbolReadBound() {
        Assert.assertEquals(
                FunctionFactory.SymbolRead.KEY,
                new ApproxCountDistinctSymbolGroupByDefaultFunctionFactory().getSymbolReadBound(null)
        );
        Assert.assertEquals(
                FunctionFactory.SymbolRead.KEY,
                new ApproxCountDistinctSymbolGroupByFunctionFactory().getSymbolReadBound(null)
        );
    }

    @Test
    public void testApproxPercentileAndMedianWithUnfoldedConstantPrecision() throws Exception {
        assertMemoryLeak(() -> {
            execute("""
                    CREATE TABLE t AS (
                        SELECT
                            (x % 5)::INT k,
                            (x * 1.25)::DOUBLE d,
                            (x * 7)::LONG l
                        FROM long_sequence(500)
                    )
                    """);
            try (SqlCompiler compiler = engine.getSqlCompiler()) {
                for (String sql : new String[]{
                        "SELECT approx_percentile(d, 0.5, 1 + 2) FROM t",
                        "SELECT approx_percentile(l, 0.9, 2 + 1) FROM t",
                        "SELECT k, approx_percentile(d, 0.5, 1 + 2) p FROM t ORDER BY k",
                        "SELECT approx_median(d, 1 + 2) FROM t",
                        "SELECT k, approx_median(l, 4 - 1) m FROM t ORDER BY k",
                        "SELECT approx_percentile(d, ARRAY[0.25, 0.5, 0.75], 1 + 2) FROM t"
                }) {
                    assertBatchMatchesLegacy(compiler, sqlExecutionContext, sql);
                }
            }
        });
    }

    @Test
    public void testBitwiseShortExtremeAndGeomeanSimdParity() throws Exception {
        assertMemoryLeak(() -> {
            execute("""
                    CREATE TABLE t AS (
                        SELECT
                            (x % 4)::INT k,
                            ((x * 37) % 127)::BYTE b,
                            CASE
                                WHEN x = 1 THEN -32768::SHORT
                                WHEN x = 2 THEN 32767::SHORT
                                ELSE ((x * 193) % 30_000)::SHORT
                            END s,
                            CASE
                                WHEN x % 7 = 0 THEN NULL::INT
                                WHEN x % 7 = 1 THEN -1
                                WHEN x % 7 = 2 THEN -2_147_483_647
                                ELSE (x * 97)::INT
                            END i,
                            CASE
                                WHEN x % 7 = 0 THEN NULL::LONG
                                WHEN x % 7 = 1 THEN -1L
                                ELSE (x * 1_000_003L)
                            END l,
                            CASE
                                WHEN x % 11 = 0 THEN NULL::DOUBLE
                                ELSE 1.0 + (x % 17) * 0.25
                            END d
                        FROM long_sequence(600)
                    )
                    """);
            try (SqlCompiler compiler = engine.getSqlCompiler()) {
                for (String sql : new String[]{
                        "SELECT bit_and(b), bit_or(b), bit_xor(b), bit_and(s), bit_or(s), bit_xor(s), min(s), max(s) FROM t",
                        "SELECT bit_and(i), bit_or(i), bit_xor(i), bit_and(l), bit_or(l), bit_xor(l), geomean(d) FROM t",
                        "SELECT k, bit_and(b), bit_or(b), bit_xor(b), bit_and(s), bit_or(s), bit_xor(s), min(s), max(s), bit_and(i), bit_or(i), bit_xor(i), bit_and(l), bit_or(l), bit_xor(l), geomean(d) FROM t ORDER BY k",
                        "SELECT geomean(d) FROM (SELECT d FROM t LIMIT 1)",
                        "SELECT geomean(d) FROM (SELECT d FROM t LIMIT 7)",
                        "SELECT geomean(d) FROM (SELECT d FROM t LIMIT 17)"
                }) {
                    assertBatchMatchesLegacy(compiler, sqlExecutionContext, sql);
                }
            }
        });
    }

    @Test
    public void testFillPrevOfCoalescedColumns() throws Exception {
        final TestWorkerPool pool = new TestWorkerPool("m11-fill", 4, Metrics.DISABLED, WorkerPoolMode.FIBER_HOST);
        assertMemoryLeak(() -> TestUtils.execute(pool, (engine, compiler, context) -> {
            engine.execute("""
                    CREATE TABLE t (
                        ts TIMESTAMP,
                        k SYMBOL,
                        a LONG,
                        b LONG,
                        c LONG,
                        d LONG,
                        v VARCHAR,
                        s STRING
                    ) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL
                    """, context);
            engine.execute("""
                    INSERT INTO t VALUES
                        ('2024-01-01T00:00:00.000000Z', 'x', 10, 100, 1_000, 10_000, 'va0', 'sa0'),
                        ('2024-01-01T00:05:00.000000Z', 'y', 20, 200, 2_000, 20_000, 'vb0', 'sb0'),
                        ('2024-01-01T03:00:00.000000Z', 'x', 30, 300, 3_000, 30_000, 'va3', 'sa3'),
                        ('2024-01-01T03:05:00.000000Z', 'y', 40, 400, 4_000, 40_000, 'vb3', 'sb3'),
                        ('2024-01-01T06:00:00.000000Z', 'x', 50, 500, 5_000, 50_000, 'va6', 'sa6')
                    """, context);

            engine.getBatchTestHooks().setSmallDataShared(true);
            try {
                for (String sql : new String[]{
                        "SELECT ts, sum(a) a, sum(b) b, sum(c) c, sum(d) d FROM t SAMPLE BY 1h FILL(PREV, PREV(a), PREV(a), NULL)",
                        "SELECT ts, k, sum(a) a, sum(b) b, sum(c) c, sum(d) d FROM t SAMPLE BY 1h FILL(PREV, PREV(a), PREV(a), NULL) ORDER BY ts, k",
                        "SELECT ts, first(v) a, first(v) b, first(v) c, first(s) d FROM t SAMPLE BY 1h FILL(PREV, PREV(a), PREV(a), NULL)",
                        "SELECT ts, k, first(v) a, first(v) b, first(v) c, sum(d) d FROM t SAMPLE BY 1h FILL(PREV, PREV(a), PREV(a), NULL) ORDER BY ts, k"
                }) {
                    assertBatchMatchesLegacy(compiler, context, sql);
                }
            } finally {
                engine.getBatchTestHooks().setSmallDataShared(false);
            }
        }, configuration, LOG));
    }

    @Test
    public void testGeomeanConstantInfinityMatchesRuntime() throws Exception {
        assertMemoryLeak(() -> {
            execute("""
                    CREATE TABLE t AS (
                        SELECT
                            (x % 3)::INT k,
                            CASE
                                WHEN x % 3 = 0 THEN 1.0 / 0.0
                                WHEN x % 3 = 1 THEN -1.0 / 0.0
                                ELSE 4.0
                            END d
                        FROM long_sequence(30)
                    )
                    """);
            try (SqlCompiler compiler = engine.getSqlCompiler()) {
                for (String sql : new String[]{
                        "SELECT geomean(1.0 / 0.0) FROM t",
                        "SELECT geomean(-1.0 / 0.0) FROM t",
                        "SELECT k, geomean(1.0 / 0.0) g FROM t ORDER BY k",
                        "SELECT k, geomean(d) g FROM t ORDER BY k"
                }) {
                    assertBatchMatchesLegacy(compiler, sqlExecutionContext, sql);
                }
            }
        });
    }

    @Test
    public void testParallelDynamicAndFilteredSymbolAggregates() throws Exception {
        final TestWorkerPool pool = new TestWorkerPool("m11-sym", 4, Metrics.DISABLED, WorkerPoolMode.FIBER_HOST);
        assertMemoryLeak(() -> TestUtils.execute(pool, (engine, compiler, context) -> {
            engine.execute("""
                    CREATE TABLE t (
                        ts TIMESTAMP,
                        k INT,
                        id INT,
                        y SYMBOL CAPACITY 256,
                        v VARCHAR
                    ) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL
                    """, context);
            for (int day = 1; day <= 4; day++) {
                engine.execute("INSERT INTO t SELECT "
                        + "('2024-01-0" + day + "'::TIMESTAMP + x * 1_000L)::TIMESTAMP, "
                        + "(x % 7)::INT, "
                        + "((x + " + (day * 1_000) + "))::INT, "
                        + "CASE WHEN x % 13 = 0 THEN NULL WHEN x % 4 = 0 THEN 'top_y_' || (x % 7) ELSE 'sym_' || ((x + " + day + ") % 41) END, "
                        + "CASE WHEN x % 11 = 0 THEN NULL WHEN x % 4 = 0 THEN 'top_v_' || (x % 7) ELSE 'val_' || ((x + " + (day * 3) + ") % 53) END "
                        + "FROM long_sequence(1_500)", context);
            }

            engine.getBatchTestHooks().setSmallDataShared(true);
            try {
                for (String sql : new String[]{
                        // Static and cast-static SYMBOL with FILTER
                        "SELECT k, count_distinct(y) FILTER (WHERE id % 2 = 0) c FROM t ORDER BY k",
                        "SELECT k, count_distinct(y::SYMBOL) FILTER (WHERE id % 2 = 0) c FROM t ORDER BY k",
                        "SELECT k, approx_count_distinct(y) FILTER (WHERE id % 2 = 0) c FROM t ORDER BY k",
                        "SELECT k, approx_count_distinct(y::SYMBOL) FILTER (WHERE id % 2 = 0) c FROM t ORDER BY k",
                        "SELECT k, string_distinct_agg(y, ',') FILTER (WHERE id % 3 = 0) s FROM t ORDER BY k",
                        "SELECT k, string_distinct_agg(y::SYMBOL, ',') FILTER (WHERE id % 3 = 0) s FROM t ORDER BY k",
                        "SELECT k, mode(y) FILTER (WHERE id % 2 = 0) m FROM t ORDER BY k",
                        "SELECT k, mode(y::SYMBOL) FILTER (WHERE id % 2 = 0) m FROM t ORDER BY k",
                        // Dynamic SYMBOL (v::SYMBOL and computed concat::SYMBOL) with and without FILTER
                        "SELECT k, count_distinct(v::SYMBOL) c FROM t ORDER BY k",
                        "SELECT k, count_distinct(v::SYMBOL) FILTER (WHERE id % 2 = 0) c FROM t ORDER BY k",
                        "SELECT k, count_distinct(concat(v, '_s')::SYMBOL) FILTER (WHERE id % 3 = 0) c FROM t ORDER BY k",
                        "SELECT k, count_distinct(s) FILTER (WHERE id % 2 = 0) c FROM (SELECT k, id, v::SYMBOL s FROM t) ORDER BY k",
                        "SELECT k, approx_count_distinct(v::SYMBOL) c FROM t ORDER BY k",
                        "SELECT k, approx_count_distinct(v::SYMBOL, 12) c FROM t ORDER BY k",
                        "SELECT k, approx_count_distinct(v::SYMBOL) FILTER (WHERE id % 2 = 0) c FROM t ORDER BY k",
                        "SELECT k, approx_count_distinct(s) c FROM (SELECT k, v::SYMBOL s FROM t) ORDER BY k",
                        "SELECT k, string_distinct_agg(v::SYMBOL, ',') s FROM t ORDER BY k",
                        "SELECT k, string_distinct_agg(v::SYMBOL, ',') FILTER (WHERE id % 3 = 0) s FROM t ORDER BY k",
                        "SELECT k, string_distinct_agg(concat(v, '_x')::SYMBOL, ',') FILTER (WHERE id % 5 = 0) s FROM t ORDER BY k",
                        "SELECT k, mode(v::SYMBOL) m FROM t ORDER BY k",
                        "SELECT k, mode(v::SYMBOL) FILTER (WHERE id % 2 = 0) m FROM t ORDER BY k",
                        "SELECT k, mode(s) FILTER (WHERE id % 2 = 0) m FROM (SELECT k, id, v::SYMBOL s FROM t) ORDER BY k"
                }) {
                    assertBatchMatchesLegacy(compiler, context, sql);
                }

                // For tied computed SYMBOL values, mode() deterministically breaks ties by first row across parallel drivers.
                engine.execute("""
                        CREATE TABLE t_ties (
                            ts TIMESTAMP,
                            k INT,
                            v VARCHAR
                        ) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL
                        """, context);
                for (int day = 1; day <= 4; day++) {
                    engine.execute("INSERT INTO t_ties SELECT "
                            + "('2024-01-0" + day + "'::TIMESTAMP + x * 1_000L)::TIMESTAMP, "
                            + "(x % 3)::INT, "
                            + "CASE WHEN x % 2 = 0 THEN 'first_' || (x % 3) ELSE 'second_' || (x % 3) END "
                            + "FROM long_sequence(600)", context);
                }
                context.setQueryEngine(QueryEngine.BATCH);
                try (RecordCursorFactory factory = compiler.compile("SELECT k, mode(v::SYMBOL) m FROM t_ties ORDER BY k", context).getRecordCursorFactory()) {
                    final StringSink actual = new StringSink();
                    for (int pass = 0; pass < 3; pass++) {
                        actual.clear();
                        try (RecordCursor cursor = factory.getCursor(context)) {
                            CursorPrinter.println(cursor, factory.getMetadata(), actual);
                        }
                        TestUtils.assertEquals(
                                "k\tm\n0\tsecond_0\n1\tsecond_1\n2\tfirst_2\n",
                                actual
                        );
                    }
                } finally {
                    context.setQueryEngine(QueryEngine.LEGACY);
                }
            } finally {
                engine.getBatchTestHooks().setSmallDataShared(false);
            }
        }, configuration, LOG));
    }

    @Test
    public void testSampleByBucketsMemoryTrackingAndFactoryReuse() throws Exception {
        assertMemoryLeak(() -> {
            execute("""
                    CREATE TABLE t_sb (
                        ts TIMESTAMP,
                        k INT,
                        v LONG
                    ) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL
                    """);
            execute("""
                    INSERT INTO t_sb
                    SELECT ('2024-01-01'::TIMESTAMP + x * 60_000_000L)::TIMESTAMP, (x % 5)::INT, x
                    FROM long_sequence(2_000)
                    """);
            try (SqlCompiler compiler = engine.getSqlCompiler()) {
                for (String sql : new String[]{
                        "SELECT ts, sum(v) s FROM t_sb SAMPLE BY 1h ALIGN TO CALENDAR",
                        "SELECT ts, k, sum(v) s FROM t_sb SAMPLE BY 1h ALIGN TO FIRST OBSERVATION ORDER BY ts, k",
                        "SELECT ts, sum(v) s FROM t_sb SAMPLE BY 30m FILL(PREV) ALIGN TO CALENDAR"
                }) {
                    assertBatchMatchesLegacy(compiler, sqlExecutionContext, sql);
                }
            }
        });
    }

    private static void assertBatchMatchesLegacy(SqlCompiler compiler, SqlExecutionContext context, String sql) throws Exception {
        final QueryEngine prev = context.getQueryEngine();
        try {
            context.setQueryEngine(QueryEngine.LEGACY);
            final StringSink expected = new StringSink();
            TestUtils.printSql(compiler, context, sql, expected);

            context.setQueryEngine(QueryEngine.BATCH);
            final StringSink actual = new StringSink();
            try (RecordCursorFactory factory = compiler.compile(sql, context).getRecordCursorFactory()) {
                for (int pass = 0; pass < 2; pass++) {
                    actual.clear();
                    try (RecordCursor cursor = factory.getCursor(context)) {
                        CursorPrinter.println(cursor, factory.getMetadata(), actual);
                    }
                    TestUtils.assertEquals("pass=" + pass + " sql=" + sql, expected, actual);
                }
            }
        } finally {
            context.setQueryEngine(prev);
        }
    }
}
