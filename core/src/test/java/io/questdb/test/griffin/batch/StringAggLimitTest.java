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
import io.questdb.PropertyKey;
import io.questdb.cairo.CairoEngine;
import io.questdb.cairo.CairoException;
import io.questdb.cairo.CursorPrinter;
import io.questdb.cairo.sql.AtomicBooleanCircuitBreaker;
import io.questdb.cairo.sql.Record;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.cairo.sql.RecordMetadata;
import io.questdb.cairo.sql.SqlExecutionCircuitBreaker;
import io.questdb.griffin.QueryEngine;
import io.questdb.griffin.SqlCompiler;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.SqlExecutionContextImpl;
import io.questdb.mp.WorkerPoolMode;
import io.questdb.std.str.StringSink;
import io.questdb.test.AbstractCairoTest;
import io.questdb.test.griffin.CustomisableRunnable;
import io.questdb.test.mp.TestWorkerPool;
import io.questdb.test.tools.TestUtils;
import org.jetbrains.annotations.Nullable;
import org.junit.Assert;
import org.junit.Test;

import java.util.concurrent.atomic.AtomicInteger;

/**
 * The texts of all groups of a string_agg() have one limit. LEGACY reads the rows one after the other and is the reference
 * of the rows that fit, which the drivers of the batch engine have to agree on however they share them.
 */
public class StringAggLimitTest extends AbstractCairoTest {
    private static final int LIMIT = 1 << 20;
    private static final int ROWS = 200_000;

    @Test
    public void testAllGroupsShareTheLimit() throws Exception {
        run((engine, compiler, context) -> {
            for (String sql : new String[]{
                    // one group, 100, 10,000, and one for each row
                    "SELECT string_agg(s, ',') a FROM t WHERE x <= $1",
                    "SELECT k, string_agg(s, ',') a FROM t WHERE x <= $1",
                    "SELECT m, string_agg(s, ',') a FROM t WHERE x <= $1",
                    "SELECT x, string_agg(w, ',') a FROM t WHERE x <= $1",
                    "SELECT k, string_agg(CASE WHEN x % 3 > 0 THEN w END, ',') a FROM t WHERE x <= $1",
                    // each call counts for itself
                    "SELECT k, string_agg(v, ',') a, string_agg(s, ';') b FROM t WHERE x <= $1",
                    "SELECT k, string_agg(s, ',') a, string_agg(s, ';') b FROM t WHERE x <= $1",
                    // by time
                    "SELECT ts, string_agg(s, ',') a FROM t WHERE x <= $1 SAMPLE BY 1h",
                    "SELECT ts, string_agg(s, ',') a FROM t WHERE x <= $1 SAMPLE BY 7m",
                    "SELECT ts, k, string_agg(s, ',') a FROM t WHERE x <= $1 SAMPLE BY 1h",
                    // over joins
                    "SELECT t.k, string_agg(t.s, ',') a FROM t JOIN d ON t.k = d.k WHERE t.x <= $1",
                    "SELECT m.ts, string_agg(t.s, ',') a FROM (SELECT * FROM t WHERE x <= $1) m WINDOW JOIN t"
                            + " RANGE BETWEEN 1 second PRECEDING AND 1 second FOLLOWING",
            }) {
                final int fitting = fittingRows(compiler, context, sql);
                if (sql.startsWith("SELECT string_agg")) {
                    // 4 bytes of each text, and 2 of each delimiter
                    Assert.assertEquals((LIMIT + 2) / 6, fitting);
                }
                context.getBindVariableService().setLong(0, fitting + 1);
                final String failure = failure(compiler, context, sql, QueryEngine.LEGACY);
                Assert.assertNotNull(sql, failure);
                Assert.assertTrue(failure, failure.endsWith("string_agg() result exceeds max size of 1048576 bytes"));
                final QueryEngine previousEngine = context.getQueryEngine();
                context.setQueryEngine(QueryEngine.BATCH);
                try (RecordCursorFactory factory = compiler.compile(sql, context).getRecordCursorFactory()) {
                    // each execution counts from 0
                    for (int i = 0; i < 4; i++) {
                        context.getBindVariableService().setLong(0, fitting);
                        Assert.assertNull(sql, failure(factory, context));
                        context.getBindVariableService().setLong(0, fitting + 1);
                        Assert.assertEquals(sql, failure, failure(factory, context));
                    }
                } finally {
                    context.setQueryEngine(previousEngine);
                }
            }
        });
    }

    /**
     * Each grouping set has the texts of all rows.
     */
    @Test
    public void testGroupingSetsShareTheLimit() throws Exception {
        run((engine, compiler, context) -> {
            final String sql = "SELECT k, string_agg(s, ',') a FROM t WHERE x <= $1 GROUP BY GROUPING SETS ((k), ())";
            // twice 6 bytes for each row, but for the delimiters that 101 groups do not have
            final int fitting = (LIMIT + 2 * 101) / 12;
            try (SqlExecutionContextImpl alone = singleWorkerContext(engine, context)) {
                for (SqlExecutionContext ctx : new SqlExecutionContext[]{alone, context}) {
                    for (int i = 0; i < 4; i++) {
                        ctx.getBindVariableService().setLong(0, fitting);
                        Assert.assertNull(failure(compiler, ctx, sql, QueryEngine.BATCH));
                        ctx.getBindVariableService().setLong(0, fitting + 1);
                        Assert.assertEquals("[21] string_agg() result exceeds max size of 1048576 bytes", failure(compiler, ctx, sql, QueryEngine.BATCH));
                    }
                }
            }
        });
    }

    /**
     * Drivers read rows behind those that a LIMIT needs, whose texts do not count.
     */
    @Test
    public void testTextsBehindTheLimitDoNotCount() throws Exception {
        run((engine, compiler, context) -> {
            // an hour has 21,598 bytes, so 48 of the 56 groups fit and the 49th passes 1 MiB
            final String sql = "SELECT ts, string_agg(s, ',') a FROM t SAMPLE BY 1h";
            // LEGACY materializes all 56 hours before LIMIT 48, so compute the independent 48-hour result with WHERE
            final String expected48 = printSql(
                    compiler,
                    context,
                    "SELECT ts, string_agg(s, ',') a FROM t WHERE ts < '1970-01-03T00:00:00.000000Z' SAMPLE BY 1h",
                    QueryEngine.LEGACY
            );
            final String expectedFail = failure(
                    compiler,
                    context,
                    "SELECT ts, string_agg(s, ',') a FROM t WHERE ts < '1970-01-03T01:00:00.000000Z' SAMPLE BY 1h",
                    QueryEngine.LEGACY
            );
            Assert.assertEquals("[22] string_agg() result exceeds max size of 1048576 bytes", expectedFail);
            try (SqlExecutionContextImpl alone = singleWorkerContext(engine, context)) {
                for (SqlExecutionContext ctx : new SqlExecutionContext[]{alone, context}) {
                    for (int i = 0; i < 20; i++) {
                        Assert.assertNull(failure(compiler, ctx, sql + " LIMIT 1", QueryEngine.BATCH));
                        Assert.assertNull(failure(compiler, ctx, sql + " LIMIT 10", QueryEngine.BATCH));
                        Assert.assertNull(failure(compiler, ctx, sql + " LIMIT -1", QueryEngine.BATCH));
                        Assert.assertEquals(expected48, printSql(compiler, ctx, sql + " LIMIT 48", QueryEngine.BATCH));
                        Assert.assertEquals(expectedFail, failure(compiler, ctx, sql + " LIMIT 49", QueryEngine.BATCH));
                        Assert.assertEquals(expectedFail, failure(compiler, ctx, sql + " LIMIT 55", QueryEngine.BATCH));
                    }
                }
            }
        });
    }

    /**
     * string_agg() over VARCHAR has no buffer limit, matching LEGACY.
     */
    @Test
    public void testVarcharHasNoLimit() throws Exception {
        run((engine, compiler, context) -> {
            try (SqlExecutionContextImpl alone = singleWorkerContext(engine, context)) {
                for (String sql : new String[]{
                        "SELECT k, string_agg(v, ',') a, count() c FROM t ORDER BY k",
                        "SELECT ts, string_agg(v, ',') a FROM t SAMPLE BY 1h",
                }) {
                    Assert.assertNull(sql, failure(compiler, context, sql, QueryEngine.LEGACY));
                    for (SqlExecutionContext ctx : new SqlExecutionContext[]{alone, context}) {
                        Assert.assertNull(sql, failure(compiler, ctx, sql, QueryEngine.BATCH));
                    }
                }
            }
        });
    }

    /**
     * WINDOW JOIN checks the text limit in output order under a LIMIT and does not recount texts when a sibling
     * aggregate overflows and retries a batch.
     */
    @Test
    public void testWindowJoinTextLimit() throws Exception {
        run((engine, compiler, context) -> {
            final String wide = "SELECT m.ts, string_agg(t.s, ',') a FROM t m WINDOW JOIN t"
                    + " RANGE BETWEEN 100 seconds PRECEDING AND 100 seconds FOLLOWING";
            final String expected100 = printSql(compiler, context, wide + " LIMIT 100", QueryEngine.LEGACY);
            final String expectedFail = failure(compiler, context, wide + " LIMIT 900", QueryEngine.LEGACY);
            Assert.assertNotNull(expectedFail);
            Assert.assertTrue(expectedFail, expectedFail.endsWith("string_agg() result exceeds max size of 1048576 bytes"));

            engine.execute("""
                    CREATE TABLE wd AS (
                        SELECT ((x - 1) * 1_000_000)::TIMESTAMP ts, x, 'ab' s,
                               CASE WHEN x >= 500 THEN rpad('9', 76, '9') ELSE '1' END::DECIMAL(76, 0) d
                        FROM long_sequence(1_200)
                    ) TIMESTAMP(ts) PARTITION BY HOUR""", context);
            final String withDecimal = "SELECT m.ts, string_agg(wd.s, ',') a, sum(wd.d) sd FROM wd m WINDOW JOIN wd"
                    + " RANGE BETWEEN 100 seconds PRECEDING AND 100 seconds FOLLOWING";
            final String expectedDecimal100 = printSql(compiler, context, withDecimal + " LIMIT 100", QueryEngine.LEGACY);
            final String expectedDecimalFail = failure(compiler, context, withDecimal, QueryEngine.LEGACY);
            Assert.assertNotNull(expectedDecimalFail);
            Assert.assertTrue(expectedDecimalFail, expectedDecimalFail.contains("sum aggregation failed:"));

            try (SqlExecutionContextImpl alone = singleWorkerContext(engine, context)) {
                for (SqlExecutionContext ctx : new SqlExecutionContext[]{alone, context}) {
                    for (int i = 0; i < 6; i++) {
                        Assert.assertEquals(expected100, printSql(compiler, ctx, wide + " LIMIT 100", QueryEngine.BATCH));
                        Assert.assertEquals(expectedFail, failure(compiler, ctx, wide + " LIMIT 900", QueryEngine.BATCH));
                        Assert.assertEquals(expectedDecimal100, printSql(compiler, ctx, withDecimal + " LIMIT 100", QueryEngine.BATCH));
                        Assert.assertEquals(expectedDecimalFail, failure(compiler, ctx, withDecimal, QueryEngine.BATCH));
                    }
                }
            }
        });
    }

    /**
     * The internal text-limit step adds no line to EXPLAIN and no window note to EXPLAIN ANALYZE.
     */
    @Test
    public void testExplainHasNoExtraStepForTextLimit() throws Exception {
        run((engine, compiler, context) -> {
            final String[][] pairs = {
                    {
                            "SELECT ts, string_agg(s, ',') a FROM t SAMPLE BY 1h LIMIT 10",
                            "SELECT ts, string_agg(v, ',') a FROM t SAMPLE BY 1h LIMIT 10"
                    },
                    {
                            "SELECT m.ts, string_agg(t.s, ',') a FROM t m WINDOW JOIN t RANGE BETWEEN 100 seconds PRECEDING AND 100 seconds FOLLOWING LIMIT 10",
                            "SELECT m.ts, string_agg(t.v, ',') a FROM t m WINDOW JOIN t RANGE BETWEEN 100 seconds PRECEDING AND 100 seconds FOLLOWING LIMIT 10"
                    }
            };
            for (String[] pair : pairs) {
                final String limited = printSql(compiler, context, "EXPLAIN " + pair[0], QueryEngine.BATCH);
                final String unlimited = printSql(compiler, context, "EXPLAIN " + pair[1], QueryEngine.BATCH);
                Assert.assertEquals(limited + "\n---\n" + unlimited, unlimited.lines().count(), limited.lines().count());
                for (String line : limited.split("\n")) {
                    Assert.assertFalse(limited, line.matches(".*[ \u2500]Window +\\|.*"));
                }
                final String analyzed = printSql(compiler, context, "EXPLAIN ANALYZE " + pair[0], QueryEngine.BATCH);
                Assert.assertFalse(analyzed, analyzed.contains("computed partitions side by side"));
                Assert.assertFalse(analyzed, analyzed.contains("computed one part of its input at a time"));
            }
        });
    }

    /**
     * When an upstream stage fails on a later row, stages behind it drain complete buffered rows (kept window stream
     * batches and complete stream GROUP BY buckets) so a LIMIT they satisfy succeeds and an earlier error wins.
     */
    @Test
    public void testDrainsBufferedRowsBeforeUpstreamError() throws Exception {
        run((engine, compiler, context) -> {
            // A WHERE filter throws decimal division by zero on row 5,001 while WindowStream behind it holds kept batches.
            final String windowSql = "SELECT row_number() OVER () rn, x FROM t"
                    + " WHERE x <= 20_000 AND (1::DECIMAL(18, 0) / CASE WHEN x > 5_000 THEN 0::DECIMAL(18, 0) ELSE 1::DECIMAL(18, 0) END) > 0";
            final String expected2500 = printSql(
                    compiler,
                    context,
                    "SELECT row_number() OVER () rn, x FROM t WHERE x <= 2_500",
                    QueryEngine.LEGACY
            );
            final String expected5000 = printSql(
                    compiler,
                    context,
                    "SELECT row_number() OVER () rn, x FROM t WHERE x <= 5_000",
                    QueryEngine.LEGACY
            );
            final String expectedWindowFail = failure(compiler, context, windowSql + " LIMIT 5001", QueryEngine.LEGACY);
            Assert.assertNotNull(expectedWindowFail);
            Assert.assertTrue(expectedWindowFail, expectedWindowFail.contains("Division by zero"));

            // An upstream filter fails in hour 52, after hour 49 already passed string_agg()'s 1 MiB limit:
            // LIMIT 48 succeeds, and LIMIT 55 reports the earlier string_agg() error, not the later filter error.
            final String earlierLimitSql = "SELECT ts, string_agg(s, ',') a FROM t"
                    + " WHERE (1::DECIMAL(18, 0) / CASE WHEN x > 51 * 3600 THEN 0::DECIMAL(18, 0) ELSE 1::DECIMAL(18, 0) END) > 0"
                    + " SAMPLE BY 1h";
            final String expectedHour48 = printSql(
                    compiler,
                    context,
                    "SELECT ts, string_agg(s, ',') a FROM t WHERE ts < '1970-01-03T00:00:00.000000Z' SAMPLE BY 1h",
                    QueryEngine.LEGACY
            );
            final String expectedEarlierLimitFail = failure(
                    compiler,
                    context,
                    "SELECT ts, string_agg(s, ',') a FROM t WHERE ts < '1970-01-03T01:00:00.000000Z' SAMPLE BY 1h",
                    QueryEngine.LEGACY
            );
            Assert.assertNotNull(expectedEarlierLimitFail);
            Assert.assertTrue(expectedEarlierLimitFail, expectedEarlierLimitFail.endsWith("string_agg() result exceeds max size of 1048576 bytes"));

            // Complete buckets buffered in StreamGroupBy before an upstream filter failure satisfy LIMIT 5.
            final String groupSql = "SELECT ts, sum(x) sx FROM t"
                    + " WHERE (1::DECIMAL(18, 0) / CASE WHEN x > 10 * 3600 THEN 0::DECIMAL(18, 0) ELSE 1::DECIMAL(18, 0) END) > 0"
                    + " SAMPLE BY 1h";
            final String expectedGroup5 = printSql(
                    compiler,
                    context,
                    "SELECT ts, sum(x) sx FROM t WHERE x <= 5 * 3600 SAMPLE BY 1h",
                    QueryEngine.LEGACY
            );
            final String expectedGroupFail = failure(compiler, context, groupSql + " LIMIT 12", QueryEngine.LEGACY);
            Assert.assertNotNull(expectedGroupFail);
            Assert.assertTrue(expectedGroupFail, expectedGroupFail.contains("Division by zero"));

            // Single-partition table so multiple 2,048-row batches sit in one morsel in WindowStream before row 6,501 fails.
            engine.execute("""
                    CREATE TABLE wd_drain AS (
                        SELECT ((x - 1) * 1_000_000)::TIMESTAMP ts, x
                        FROM long_sequence(10_000)
                    ) TIMESTAMP(ts) PARTITION BY DAY""", context);
            final String singleMorselWindowSql = "SELECT row_number() OVER () rn, x FROM wd_drain"
                    + " WHERE (1::DECIMAL(18, 0) / CASE WHEN x > 6_500 THEN 0::DECIMAL(18, 0) ELSE 1::DECIMAL(18, 0) END) > 0";
            final String expectedSingleMorsel6500 = printSql(
                    compiler,
                    context,
                    "SELECT row_number() OVER () rn, x FROM wd_drain WHERE x <= 6_500",
                    QueryEngine.LEGACY
            );
            final String expectedSingleMorselFail = failure(compiler, context, singleMorselWindowSql + " LIMIT 6501", QueryEngine.LEGACY);
            Assert.assertNotNull(expectedSingleMorselFail);
            Assert.assertTrue(expectedSingleMorselFail, expectedSingleMorselFail.contains("Division by zero"));

            try (SqlExecutionContextImpl alone = singleWorkerContext(engine, context)) {
                for (SqlExecutionContext ctx : new SqlExecutionContext[]{alone, context}) {
                    for (int i = 0; i < 6; i++) {
                        Assert.assertEquals(expected2500, printSql(compiler, ctx, windowSql + " LIMIT 2500", QueryEngine.BATCH));
                        Assert.assertEquals(expected5000, printSql(compiler, ctx, windowSql + " LIMIT 5000", QueryEngine.BATCH));
                        Assert.assertEquals(expectedWindowFail, failure(compiler, ctx, windowSql + " LIMIT 5001", QueryEngine.BATCH));

                        Assert.assertEquals(expectedSingleMorsel6500, printSql(compiler, ctx, singleMorselWindowSql + " LIMIT 6500", QueryEngine.BATCH));
                        Assert.assertEquals(expectedSingleMorselFail, failure(compiler, ctx, singleMorselWindowSql + " LIMIT 6501", QueryEngine.BATCH));

                        Assert.assertEquals(expectedHour48, printSql(compiler, ctx, earlierLimitSql + " LIMIT 48", QueryEngine.BATCH));
                        Assert.assertEquals(expectedEarlierLimitFail, failure(compiler, ctx, earlierLimitSql + " LIMIT 55", QueryEngine.BATCH));

                        Assert.assertEquals(expectedGroup5, printSql(compiler, ctx, groupSql + " LIMIT 5", QueryEngine.BATCH));
                        Assert.assertEquals(expectedGroupFail, failure(compiler, ctx, groupSql + " LIMIT 12", QueryEngine.BATCH));
                    }
                }
            }
        });
    }

    /**
     * When a query error occurs inside a stream GROUP BY (array_agg element limit or DECIMAL256 256-bit overflow in a
     * later bucket), complete earlier buckets in the same morsel still go out before the error is raised.
     */
    @Test
    public void testStreamGroupByEmitsCompleteGroupsBeforeError() throws Exception {
        setProperty(PropertyKey.CAIRO_SQL_MAX_ARRAY_ELEMENT_COUNT, 10);
        run((engine, compiler, context) -> {
            // Buckets 0 and 1 have 6 rows each (3 per key k in {0, 1}), bucket 2 has 24 rows (12 per key > max 10),
            // bucket 3 has 6 rows, all within a single morsel.
            engine.execute("""
                    CREATE TABLE arr AS (
                        SELECT
                            CASE
                                WHEN x <= 6 THEN '2026-01-01T00:00:00.000000Z'::TIMESTAMP + x * 1_000_000
                                WHEN x <= 12 THEN '2026-01-01T01:00:00.000000Z'::TIMESTAMP + x * 1_000_000
                                WHEN x <= 36 THEN '2026-01-01T02:00:00.000000Z'::TIMESTAMP + x * 1_000_000
                                ELSE '2026-01-01T03:00:00.000000Z'::TIMESTAMP + x * 1_000_000
                            END ts,
                            x % 2 k,
                            x::DOUBLE v
                        FROM long_sequence(42)
                    ) TIMESTAMP(ts) PARTITION BY DAY""", context);

            // Buckets 0 and 1 each sum 1 value; bucket 2 sums 10 values of 10^76 - 1, overflowing 256 bits in finish().
            engine.execute("""
                    CREATE TABLE dec AS (
                        SELECT
                            CASE
                                WHEN x = 1 THEN '2026-01-01T00:00:00.000000Z'::TIMESTAMP
                                WHEN x = 2 THEN '2026-01-01T01:00:00.000000Z'::TIMESTAMP
                                WHEN x <= 12 THEN '2026-01-01T02:00:00.000000Z'::TIMESTAMP + x * 1_000_000
                                ELSE '2026-01-01T03:00:00.000000Z'::TIMESTAMP + x * 1_000_000
                            END ts,
                            CASE
                                WHEN x <= 2 THEN '1'
                                WHEN x <= 12 THEN rpad('9', 76, '9')
                                ELSE '1'
                            END::DECIMAL(76, 0) d
                        FROM long_sequence(14)
                    ) TIMESTAMP(ts) PARTITION BY DAY""", context);

            // Cross-morsel bucket merge: each hour partition fits <= 10 elements alone, while 2h bucket 02:00 merges
            // 6 + 6 = 12 > 10 across partitions 2 and 3.
            engine.execute("""
                    CREATE TABLE arr_edge AS (
                        SELECT
                            CASE
                                WHEN x <= 3 THEN '2026-01-01T00:00:00.000000Z'::TIMESTAMP + x * 1_000_000
                                WHEN x <= 6 THEN '2026-01-01T01:00:00.000000Z'::TIMESTAMP + x * 1_000_000
                                WHEN x <= 12 THEN '2026-01-01T02:00:00.000000Z'::TIMESTAMP + x * 1_000_000
                                WHEN x <= 18 THEN '2026-01-01T03:00:00.000000Z'::TIMESTAMP + x * 1_000_000
                                ELSE '2026-01-01T04:00:00.000000Z'::TIMESTAMP + x * 1_000_000
                            END ts,
                            x::DOUBLE v
                        FROM long_sequence(20)
                    ) TIMESTAMP(ts) PARTITION BY HOUR""", context);

            final String singleArr = "SELECT ts, array_agg(v) a FROM arr SAMPLE BY 1h";
            final String multiArr = "SELECT ts, k, array_agg(v) a FROM arr SAMPLE BY 1h";
            final String decSql = "SELECT ts, sum(d) s FROM dec SAMPLE BY 1h";
            final String edgeSql = "SELECT ts, array_agg(v) a FROM arr_edge SAMPLE BY 2h";

            // LEGACY materializes all 4 buckets before LIMIT, so compute the independent 2-bucket results with WHERE.
            final String firstTwo = " WHERE ts < '2026-01-01T02:00:00.000000Z'";
            final String expectedSingleArr2 = printSql(compiler, context, "SELECT ts, array_agg(v) a FROM arr" + firstTwo + " SAMPLE BY 1h", QueryEngine.LEGACY);
            final String expectedSingleArrFail = failure(compiler, context, singleArr + " LIMIT 3", QueryEngine.LEGACY);
            Assert.assertNotNull(expectedSingleArrFail);
            Assert.assertTrue(expectedSingleArrFail, expectedSingleArrFail.contains("maxArrayElementCount=10"));

            // BATCH returns the groups of a bucket in the order of their first rows, of which k = 1 has the first. The workers of
            // LEGACY return them in any order.
            final String expectedMultiArr4 = printSql(compiler, context, "SELECT ts, k, array_agg(v) a FROM arr" + firstTwo + " SAMPLE BY 1h ORDER BY ts, k DESC", QueryEngine.LEGACY);
            final String expectedMultiArrFail = failure(compiler, context, multiArr + " LIMIT 5", QueryEngine.LEGACY);
            Assert.assertNotNull(expectedMultiArrFail);
            Assert.assertTrue(expectedMultiArrFail, expectedMultiArrFail.contains("maxArrayElementCount=10"));

            final String expectedDec2 = printSql(compiler, context, "SELECT ts, sum(d) s FROM dec" + firstTwo + " SAMPLE BY 1h", QueryEngine.LEGACY);
            final String expectedDecFail = failure(compiler, context, decSql + " LIMIT 3", QueryEngine.LEGACY);
            Assert.assertNotNull(expectedDecFail);
            Assert.assertTrue(expectedDecFail, expectedDecFail.contains("sum aggregation failed:"));

            final String expectedEdge1 = printSql(compiler, context, "SELECT ts, array_agg(v) a FROM arr_edge" + firstTwo + " SAMPLE BY 2h", QueryEngine.LEGACY);
            final String expectedEdgeFail = failure(compiler, context, edgeSql + " LIMIT 2", QueryEngine.LEGACY);
            Assert.assertNotNull(expectedEdgeFail);
            Assert.assertTrue(expectedEdgeFail, expectedEdgeFail.contains("maxArrayElementCount=10"));

            engine.getBatchTestHooks().setSmallDataShared(true);
            try (SqlExecutionContextImpl alone = singleWorkerContext(engine, context)) {
                for (SqlExecutionContext ctx : new SqlExecutionContext[]{alone, context}) {
                    for (int i = 0; i < 4; i++) {
                        Assert.assertEquals(expectedSingleArr2, printSql(compiler, ctx, singleArr + " LIMIT 2", QueryEngine.BATCH));
                        Assert.assertEquals(expectedSingleArrFail, failure(compiler, ctx, singleArr + " LIMIT 3", QueryEngine.BATCH));

                        Assert.assertEquals(expectedMultiArr4, printSql(compiler, ctx, multiArr + " LIMIT 4", QueryEngine.BATCH));
                        Assert.assertEquals(expectedMultiArrFail, failure(compiler, ctx, multiArr + " LIMIT 5", QueryEngine.BATCH));

                        Assert.assertEquals(expectedDec2, printSql(compiler, ctx, decSql + " LIMIT 2", QueryEngine.BATCH));
                        Assert.assertEquals(expectedDecFail, failure(compiler, ctx, decSql + " LIMIT 3", QueryEngine.BATCH));

                        Assert.assertEquals(expectedEdge1, printSql(compiler, ctx, edgeSql + " LIMIT 1", QueryEngine.BATCH));
                        Assert.assertEquals(expectedEdgeFail, failure(compiler, ctx, edgeSql + " LIMIT 2", QueryEngine.BATCH));
                    }
                }
            } finally {
                engine.getBatchTestHooks().setSmallDataShared(false);
            }
        });
    }

    /**
     * When an upstream stage fails in morsel m > 0 after batch 0 opened a different bucket B2,
     * StreamGroupBy.drainBeforeError closes and emits the complete bucket B1 waiting from morsel m - 1,
     * while a failure inside the same bucket B1 fails without emitting B1.
     */
    @Test
    public void testStreamGroupByUpstreamRowErrorClosesWaitingMorselBucket() throws Exception {
        run((engine, compiler, context) -> {
            // Partition 0 (00:00): 10 rows in 2h bucket 00:00 (waits in StreamGrouping after morsel 0).
            // Partition 1 (02:00): 3,000 rows in 2h bucket 02:00 (2 batches: batch 0 opens bucket 02:00,
            // batch 1 fails in upstream WHERE filter at x = 2500).
            engine.execute("""
                    CREATE TABLE morsel_up_diff AS (
                        SELECT
                            CASE
                                WHEN x <= 10 THEN '2026-01-01T00:00:00.000000Z'::TIMESTAMP + x * 1_000_000
                                ELSE '2026-01-01T02:00:00.000000Z'::TIMESTAMP + (x - 10) * 1_000_000
                            END ts,
                            x
                        FROM long_sequence(3_010)
                    ) TIMESTAMP(ts) PARTITION BY HOUR""", context);

            // Same-bucket control: Partition 1 is at 01:00 (same 2h bucket 00:00 as Partition 0).
            engine.execute("""
                    CREATE TABLE morsel_up_same AS (
                        SELECT
                            CASE
                                WHEN x <= 10 THEN '2026-01-01T00:00:00.000000Z'::TIMESTAMP + x * 1_000_000
                                ELSE '2026-01-01T01:00:00.000000Z'::TIMESTAMP + (x - 10) * 1_000_000
                            END ts,
                            x
                        FROM long_sequence(3_010)
                    ) TIMESTAMP(ts) PARTITION BY HOUR""", context);

            final String diffSql = "SELECT ts, sum(x) sx FROM morsel_up_diff"
                    + " WHERE (1::DECIMAL(18, 0) / CASE WHEN x = 2_510 THEN 0::DECIMAL(18, 0) ELSE 1::DECIMAL(18, 0) END) > 0"
                    + " SAMPLE BY 2h";
            final String sameSql = "SELECT ts, sum(x) sx FROM morsel_up_same"
                    + " WHERE (1::DECIMAL(18, 0) / CASE WHEN x = 2_510 THEN 0::DECIMAL(18, 0) ELSE 1::DECIMAL(18, 0) END) > 0"
                    + " SAMPLE BY 2h";

            final String expectedBucket0 = printSql(
                    compiler,
                    context,
                    "SELECT ts, sum(x) sx FROM morsel_up_diff WHERE ts < '2026-01-01T02:00:00.000000Z' SAMPLE BY 2h",
                    QueryEngine.LEGACY
            );
            final String expectedFail = failure(compiler, context, diffSql + " LIMIT 2", QueryEngine.LEGACY);
            Assert.assertNotNull(expectedFail);
            Assert.assertTrue(expectedFail, expectedFail.contains("Division by zero"));

            engine.getBatchTestHooks().setSmallDataShared(true);
            try (SqlExecutionContextImpl alone = singleWorkerContext(engine, context)) {
                for (SqlExecutionContext ctx : new SqlExecutionContext[]{alone, context}) {
                    for (int i = 0; i < 6; i++) {
                        Assert.assertEquals(expectedBucket0, printSql(compiler, ctx, diffSql + " LIMIT 1", QueryEngine.BATCH));
                        Assert.assertEquals(expectedFail, failure(compiler, ctx, diffSql + " LIMIT 2", QueryEngine.BATCH));
                        Assert.assertEquals(expectedFail, failure(compiler, ctx, sameSql + " LIMIT 1", QueryEngine.BATCH));
                    }
                }
            } finally {
                engine.getBatchTestHooks().setSmallDataShared(false);
            }
        });
    }

    /**
     * When a CellError occurs in morsel m > 0's first bucket (either on row > 0 or on row 0 while
     * the bucket key is valid), StreamDriver closes and emits the earlier different bucket waiting
     * from morsel m - 1. A CellError in the same bucket still fails before emitting it.
     */
    @Test
    public void testStreamGroupByCellErrorInLaterMorselFirstBucketClosesWaitingBucket() throws Exception {
        run((engine, compiler, context) -> {
            engine.execute("""
                    CREATE TABLE morsel_cell_diff AS (
                        SELECT
                            CASE
                                WHEN x <= 10 THEN '2026-01-01T00:00:00.000000Z'::TIMESTAMP + x * 1_000_000
                                ELSE '2026-01-01T02:00:00.000000Z'::TIMESTAMP + (x - 10) * 1_000_000
                            END ts,
                            x
                        FROM long_sequence(20)
                    ) TIMESTAMP(ts) PARTITION BY HOUR""", context);

            engine.execute("""
                    CREATE TABLE morsel_cell_same AS (
                        SELECT
                            CASE
                                WHEN x <= 10 THEN '2026-01-01T00:00:00.000000Z'::TIMESTAMP + x * 1_000_000
                                ELSE '2026-01-01T01:00:00.000000Z'::TIMESTAMP + (x - 10) * 1_000_000
                            END ts,
                            x
                        FROM long_sequence(20)
                    ) TIMESTAMP(ts) PARTITION BY HOUR""", context);

            final String expectedBucket0 = printSql(
                    compiler,
                    context,
                    "SELECT ts, sum(1::DECIMAL(18, 0)) s FROM morsel_cell_diff WHERE ts < '2026-01-01T02:00:00.000000Z' SAMPLE BY 2h",
                    QueryEngine.LEGACY
            );
            // x = 12 is row 1 of morsel 1 (row > 0); x = 11 is row 0 of morsel 1 (bucket key valid, value fails).
            for (int failX : new int[]{12, 11}) {
                final String diffSql = "SELECT ts, sum(1::DECIMAL(18, 0) / CASE WHEN x = " + failX
                        + " THEN 0::DECIMAL(18, 0) ELSE 1::DECIMAL(18, 0) END) s FROM morsel_cell_diff SAMPLE BY 2h";
                final String sameSql = "SELECT ts, sum(1::DECIMAL(18, 0) / CASE WHEN x = " + failX
                        + " THEN 0::DECIMAL(18, 0) ELSE 1::DECIMAL(18, 0) END) s FROM morsel_cell_same SAMPLE BY 2h";
                final String expectedFail = failure(compiler, context, diffSql + " LIMIT 2", QueryEngine.LEGACY);
                Assert.assertNotNull(expectedFail);
                Assert.assertTrue(expectedFail, expectedFail.contains("Division by zero"));

                engine.getBatchTestHooks().setSmallDataShared(true);
                try (SqlExecutionContextImpl alone = singleWorkerContext(engine, context)) {
                    for (SqlExecutionContext ctx : new SqlExecutionContext[]{alone, context}) {
                        for (int i = 0; i < 6; i++) {
                            Assert.assertEquals("failX=" + failX, expectedBucket0, printSql(compiler, ctx, diffSql + " LIMIT 1", QueryEngine.BATCH));
                            Assert.assertEquals("failX=" + failX, expectedFail, failure(compiler, ctx, diffSql + " LIMIT 2", QueryEngine.BATCH));
                            Assert.assertEquals("failX=" + failX, expectedFail, failure(compiler, ctx, sameSql + " LIMIT 1", QueryEngine.BATCH));
                        }
                    }
                } finally {
                    engine.getBatchTestHooks().setSmallDataShared(false);
                }
            }
        });
    }

    /**
     * WINDOW JOIN with string_agg or array_agg beside a computed slave CellError in a later left row's
     * window emits valid earlier rows to satisfy LIMIT instead of dropping them in WindowDriver::begin.
     */
    @Test
    public void testWindowJoinSlaveCellErrorAndQueryErrorUnderLimit() throws Exception {
        setProperty(PropertyKey.CAIRO_SQL_MAX_ARRAY_ELEMENT_COUNT, 2);
        run((engine, compiler, context) -> {
            engine.execute("""
                    CREATE TABLE wj_left AS (
                        SELECT ((x - 1) * 100_000_000)::TIMESTAMP ts, x
                        FROM long_sequence(5)
                    ) TIMESTAMP(ts) PARTITION BY HOUR""", context);
            engine.execute("""
                    CREATE TABLE wj_right AS (
                        SELECT ts, x, s, d FROM (
                            SELECT 0::TIMESTAMP ts, 1 x, 'ab' s, 1::DECIMAL(18, 0) d
                            UNION ALL SELECT 1_000_000::TIMESTAMP, 2, 'cd', 1::DECIMAL(18, 0)
                            UNION ALL SELECT 100_000_000::TIMESTAMP, 3, 'ab', 1::DECIMAL(18, 0)
                            UNION ALL SELECT 101_000_000::TIMESTAMP, 4, 'cd', 1::DECIMAL(18, 0)
                            UNION ALL SELECT 200_000_000::TIMESTAMP, 5, 'ab', 1::DECIMAL(18, 0)
                            UNION ALL SELECT 201_000_000::TIMESTAMP, 6, 'cd', 1::DECIMAL(18, 0)
                            UNION ALL SELECT 300_000_000::TIMESTAMP, 7, '0123456789', 1::DECIMAL(18, 0)
                            UNION ALL SELECT 301_000_000::TIMESTAMP, 8, '0123456789', 1::DECIMAL(18, 0)
                            UNION ALL SELECT 302_000_000::TIMESTAMP, 9, '0123456789', 1::DECIMAL(18, 0)
                            UNION ALL SELECT 303_000_000::TIMESTAMP, 10, '0123456789', 1::DECIMAL(18, 0)
                            UNION ALL SELECT 304_000_000::TIMESTAMP, 11, 'boom', 0::DECIMAL(18, 0)
                            UNION ALL SELECT 400_000_000::TIMESTAMP, 12, 'ok', 1::DECIMAL(18, 0)
                        ) ORDER BY ts
                    ) TIMESTAMP(ts) PARTITION BY HOUR""", context);

            // Rows 0..2 produce 3x "ab,cd" (30 UTF-16 bytes <= 64). Row 3 exceeds 64 bytes (86 bytes) before row 11's CellError.
            setProperty(PropertyKey.CAIRO_SQL_STR_FUNCTION_BUFFER_MAX_SIZE, 64);
            try {
                final String strSql = "SELECT m.ts, string_agg(CASE WHEN r.x = 11 THEN (1::DECIMAL(18, 0) / r.d)::STRING ELSE r.s END, ',') a"
                        + " FROM wj_left m WINDOW JOIN wj_right r"
                        + " RANGE BETWEEN 0 SECONDS PRECEDING AND 20 SECONDS FOLLOWING";
                final String expectedStr3 = printSql(
                        compiler,
                        context,
                        "SELECT m.ts, string_agg(r.s, ',') a FROM (SELECT * FROM wj_left WHERE x <= 3) m WINDOW JOIN wj_right r"
                                + " RANGE BETWEEN 0 SECONDS PRECEDING AND 20 SECONDS FOLLOWING",
                        QueryEngine.LEGACY
                );
                final String expectedStrFail = failure(compiler, context, strSql + " LIMIT 4", QueryEngine.LEGACY);
                Assert.assertNotNull(expectedStrFail);
                Assert.assertTrue(expectedStrFail, expectedStrFail.endsWith("string_agg() result exceeds max size of 64 bytes"));

                // Also test right-side subquery form in BATCH (LEGACY rejects subqueries on the right side of WINDOW JOIN).
                final String strSubSql = "SELECT m.ts, string_agg(r.txt, ',') a FROM wj_left m WINDOW JOIN ("
                        + "SELECT ts, CASE WHEN x = 11 THEN (1::DECIMAL(18, 0) / d)::STRING ELSE s END txt FROM wj_right"
                        + ") r RANGE BETWEEN 0 SECONDS PRECEDING AND 20 SECONDS FOLLOWING";
                final String expectedStrSubFail = "[" + (strSubSql.indexOf("string_agg(r.txt") + "string_agg(".length())
                        + "] string_agg() result exceeds max size of 64 bytes";

                // ArrayAgg(max = 2): rows 0..2 have 2 elements each; row 3 has 4 valid rows before row 11's CellError.
                final String arrSql = "SELECT m.ts, array_agg(CASE WHEN r.x = 11 THEN (1::DECIMAL(18, 0) / r.d)::DOUBLE ELSE r.x::DOUBLE END) a"
                        + " FROM wj_left m WINDOW JOIN wj_right r"
                        + " RANGE BETWEEN 0 SECONDS PRECEDING AND 20 SECONDS FOLLOWING";
                final String expectedArr3 = printSql(
                        compiler,
                        context,
                        "SELECT m.ts, array_agg(r.x::DOUBLE) a FROM (SELECT * FROM wj_left WHERE x <= 3) m WINDOW JOIN wj_right r"
                                + " RANGE BETWEEN 0 SECONDS PRECEDING AND 20 SECONDS FOLLOWING",
                        QueryEngine.LEGACY
                );
                final String expectedArrFail = failure(compiler, context, arrSql + " LIMIT 4", QueryEngine.LEGACY);
                Assert.assertNotNull(expectedArrFail);
                Assert.assertTrue(expectedArrFail, expectedArrFail.contains("maxArrayElementCount=2"));

                try (SqlExecutionContextImpl alone = singleWorkerContext(engine, context)) {
                    for (SqlExecutionContext ctx : new SqlExecutionContext[]{alone, context}) {
                        for (int i = 0; i < 4; i++) {
                            Assert.assertEquals(expectedStr3, printSql(compiler, ctx, strSql + " LIMIT 3", QueryEngine.BATCH));
                            Assert.assertEquals(expectedStrFail, failure(compiler, ctx, strSql + " LIMIT 4", QueryEngine.BATCH));

                            Assert.assertEquals(expectedStr3, printSql(compiler, ctx, strSubSql + " LIMIT 3", QueryEngine.BATCH));
                            Assert.assertEquals(expectedStrSubFail, failure(compiler, ctx, strSubSql + " LIMIT 4", QueryEngine.BATCH));

                            Assert.assertEquals(expectedArr3, printSql(compiler, ctx, arrSql + " LIMIT 3", QueryEngine.BATCH));
                            Assert.assertEquals(expectedArrFail, failure(compiler, ctx, arrSql + " LIMIT 4", QueryEngine.BATCH));
                        }
                    }
                }
            } finally {
                setProperty(PropertyKey.CAIRO_SQL_STR_FUNCTION_BUFFER_MAX_SIZE, LIMIT);
            }
        });
    }

    /**
     * Tests multi-byte UTF-8 and surrogate-pair UTF-16 strings/delimiters, empty "" vs NULL,
     * delimiter-only overflow, and pre-checking max_bytes before copying a huge string under a tight
     * query memory limit so the max-size error wins over OOM.
     */
    @Test
    public void testStringAggEdgeValuesAndPrecheckedMemoryLimit() throws Exception {
        run((engine, compiler, context) -> {
            engine.execute("""
                    CREATE TABLE edges AS (
                        SELECT (x * 1_000_000)::TIMESTAMP ts, x, s, s::VARCHAR v FROM (
                            SELECT 1 x, 'éééé' s
                            UNION ALL SELECT 2, NULL::STRING
                            UNION ALL SELECT 3, ''
                            UNION ALL SELECT 4, NULL::STRING
                            UNION ALL SELECT 5, '日本語日本'
                            UNION ALL SELECT 6, '😀😀'
                            UNION ALL SELECT 7, 'a'
                        )
                    ) TIMESTAMP(ts) PARTITION BY HOUR""", context);

            // Rows 1..6 with ',' or '日' produce "éééé,,日本語日本,😀😀" = 16 UTF-16 code units = 32 UTF-16 bytes.
            // Row 7 adds delimiter + 'a' = 36 bytes > 32 (CAIRO_SQL_STR_FUNCTION_BUFFER_MAX_SIZE rounds to pow2).
            for (String delim : new String[]{",", "日"}) {
                final String fitStrSql = "SELECT string_agg(s, '" + delim + "') a FROM edges WHERE x <= 6";
                final String failStrSql = "SELECT string_agg(s, '" + delim + "') a FROM edges";
                final String vchSql = "SELECT string_agg(v, '" + delim + "') a FROM edges";
                setProperty(PropertyKey.CAIRO_SQL_STR_FUNCTION_BUFFER_MAX_SIZE, 32);
                try {
                    final String expectedFitStr = printSql(compiler, context, fitStrSql, QueryEngine.LEGACY);
                    final String expectedVch = printSql(compiler, context, vchSql, QueryEngine.LEGACY);
                    Assert.assertEquals(expectedFitStr, printSql(compiler, context, fitStrSql, QueryEngine.BATCH));
                    Assert.assertEquals(expectedVch, printSql(compiler, context, vchSql, QueryEngine.BATCH));

                    final String expectedFail = failure(compiler, context, failStrSql, QueryEngine.LEGACY);
                    Assert.assertEquals("[18] string_agg() result exceeds max size of 32 bytes", expectedFail);
                    Assert.assertEquals(expectedFail, failure(compiler, context, failStrSql, QueryEngine.BATCH));
                } finally {
                    setProperty(PropertyKey.CAIRO_SQL_STR_FUNCTION_BUFFER_MAX_SIZE, LIMIT);
                }
            }

            // Delimiter-only overflow: 9x "" = 8 delimiters = 16 UTF-16 bytes (fits 16); 10x "" = 18 bytes > 16.
            engine.execute("""
                    CREATE TABLE empties AS (
                        SELECT (x * 1_000_000)::TIMESTAMP ts, x, '' s FROM long_sequence(10)
                    ) TIMESTAMP(ts) PARTITION BY HOUR""", context);
            setProperty(PropertyKey.CAIRO_SQL_STR_FUNCTION_BUFFER_MAX_SIZE, 16);
            try {
                final String fitSql = "SELECT string_agg(s, ',') a FROM empties WHERE x <= 9";
                final String failSql = "SELECT string_agg(s, ',') a FROM empties";
                Assert.assertEquals(
                        printSql(compiler, context, fitSql, QueryEngine.LEGACY),
                        printSql(compiler, context, fitSql, QueryEngine.BATCH)
                );
                final String expectedDelimFail = failure(compiler, context, failSql, QueryEngine.LEGACY);
                Assert.assertEquals("[18] string_agg() result exceeds max size of 16 bytes", expectedDelimFail);
                Assert.assertEquals(expectedDelimFail, failure(compiler, context, failSql, QueryEngine.BATCH));
            } finally {
                setProperty(PropertyKey.CAIRO_SQL_STR_FUNCTION_BUFFER_MAX_SIZE, LIMIT);
            }

            // Huge string (256 KiB UTF-16) exceeding max_bytes = 64 under a 192 KiB query memory limit:
            // pre-check must report the max-size error rather than allocating/copying and hitting OOM.
            engine.execute("""
                    CREATE TABLE huge_s AS (
                        SELECT 0::TIMESTAMP ts, rpad('a', 131_072, 'a')::STRING s
                    ) TIMESTAMP(ts) PARTITION BY HOUR""", context);
            setProperty(PropertyKey.CAIRO_SQL_STR_FUNCTION_BUFFER_MAX_SIZE, 64);
            setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 192 * 1024);
            try (SqlExecutionContextImpl alone = singleWorkerContext(engine, context)) {
                for (String sql : new String[]{
                        "SELECT string_agg(s, ',') a FROM huge_s",
                        "SELECT ts, string_agg(s, ',') a FROM huge_s SAMPLE BY 1h",
                }) {
                    for (SqlExecutionContext ctx : new SqlExecutionContext[]{alone, context}) {
                        final QueryEngine previousEngine = ctx.getQueryEngine();
                        ctx.setQueryEngine(QueryEngine.BATCH);
                        try (RecordCursorFactory factory = compiler.compile(sql, ctx).getRecordCursorFactory();
                             RecordCursor cursor = factory.getCursor(ctx)) {
                            while (cursor.hasNext()) {
                                Assert.assertNotNull(cursor.getRecord());
                            }
                            Assert.fail("expected string_agg limit error for: " + sql);
                        } catch (CairoException e) {
                            Assert.assertFalse("OOM must not beat max-size pre-check: " + e.getFlyweightMessage(), e.isOutOfMemory());
                            TestUtils.assertContains(e.getFlyweightMessage(), "string_agg() result exceeds max size of 64 bytes");
                        } finally {
                            ctx.setQueryEngine(previousEngine);
                        }
                    }
                }
            } finally {
                setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 0);
                setProperty(PropertyKey.CAIRO_SQL_STR_FUNCTION_BUFFER_MAX_SIZE, LIMIT);
            }
        });
    }

    /**
     * Non-row errors (cancellation and OOM) hit while BatchPipeline or DriverPipeline is draining
     * buffered rows clean up drain/finish/pending state cleanly so the same factory can be reused.
     */
    @Test
    public void testNonRowErrorsMidDrainResetPipelineState() throws Exception {
        run((engine, compiler, context) -> {
            engine.execute("""
                    CREATE TABLE wd_nonrow AS (
                        SELECT ((x - 1) * 1_000_000)::TIMESTAMP ts, x
                        FROM long_sequence(10_000)
                    ) TIMESTAMP(ts) PARTITION BY DAY""", context);

            // 1. DriverPipeline path: WindowStream buffering rows 1..6,500 behind a failing WHERE filter.
            final String driverDrainSql = "SELECT row_number() OVER () rn, x FROM wd_nonrow"
                    + " WHERE (1::DECIMAL(18, 0) / CASE WHEN x > 6_500 THEN 0::DECIMAL(18, 0) ELSE 1::DECIMAL(18, 0) END) > 0";
            final String expectedDriver6500 = printSql(
                    compiler,
                    context,
                    "SELECT row_number() OVER () rn, x FROM wd_nonrow WHERE x <= 6_500",
                    QueryEngine.LEGACY
            );
            final String expectedDriverFail = failure(compiler, context, driverDrainSql + " LIMIT 6501", QueryEngine.LEGACY);
            Assert.assertNotNull(expectedDriverFail);
            Assert.assertTrue(expectedDriverFail, expectedDriverFail.contains("Division by zero"));

            // 2. Serial BatchPipeline path: inner LIMIT 10_000 forces outer Filter -> StreamGroupBy into serial
            // BatchPipeline, exercising BatchPipeline.failStage while drainingStage >= 0. Rows 1..6,500 produce
            // 6,499 complete 1s buckets (0s..6,498s) while bucket 6,499s remains open when row 6,501 fails in WHERE.
            final String serialDrainSql = "SELECT ts, sum(x) s FROM (SELECT ts, x FROM wd_nonrow LIMIT 10_000)"
                    + " WHERE (1::DECIMAL(18, 0) / CASE WHEN x > 6_500 THEN 0::DECIMAL(18, 0) ELSE 1::DECIMAL(18, 0) END) > 0"
                    + " SAMPLE BY 1s";
            final String expectedSerial6499 = printSql(
                    compiler,
                    context,
                    "SELECT ts, sum(x) s FROM wd_nonrow WHERE x <= 6_499 SAMPLE BY 1s",
                    QueryEngine.LEGACY
            );
            final String expectedSerialFail = failure(compiler, context, serialDrainSql + " LIMIT 6500", QueryEngine.LEGACY);
            Assert.assertNotNull(expectedSerialFail);
            Assert.assertTrue(expectedSerialFail, expectedSerialFail.contains("Division by zero"));

            try (SqlExecutionContextImpl alone = singleWorkerContext(engine, context)) {
                for (SqlExecutionContext ctx : new SqlExecutionContext[]{alone, context}) {
                    assertNonRowErrorsMidDrainResetFactories(
                            engine, compiler, ctx, driverDrainSql, 6500, 6501, expectedDriver6500, expectedDriverFail
                    );
                    assertNonRowErrorsMidDrainResetFactories(
                            engine, compiler, ctx, serialDrainSql, 6499, 6500, expectedSerial6499, expectedSerialFail
                    );
                }
            }
        });
    }

    private static void assertNonRowErrorsMidDrainResetFactories(
            CairoEngine engine,
            SqlCompiler compiler,
            SqlExecutionContext ctx,
            String drainSql,
            int fitLimit,
            int failLimit,
            String expectedFit,
            String expectedFail
    ) throws SqlException {
        final QueryEngine previousEngine = ctx.getQueryEngine();
        ctx.setQueryEngine(QueryEngine.BATCH);
        try (RecordCursorFactory factoryFit = compiler.compile(drainSql + " LIMIT " + fitLimit, ctx).getRecordCursorFactory();
             RecordCursorFactory factoryFail = compiler.compile(drainSql + " LIMIT " + failLimit, ctx).getRecordCursorFactory()) {
            // 1. Cancel mid-drain after reading rows (and at varying circuit-breaker check counts).
            final SqlExecutionCircuitBreaker previous = ctx.getCircuitBreaker();
            try {
                int cancelledRuns = 0;
                for (int rowsBeforeCancel : new int[]{1, 2048, 4096}) {
                    final AtomicBooleanCircuitBreaker breaker = new AtomicBooleanCircuitBreaker(engine);
                    ((SqlExecutionContextImpl) ctx).with(breaker);
                    try (RecordCursor cursor = factoryFail.getCursor(ctx)) {
                        int seen = 0;
                        while (cursor.hasNext()) {
                            Assert.assertNotNull(cursor.getRecord());
                            if (++seen == rowsBeforeCancel) {
                                breaker.cancel();
                            }
                        }
                        Assert.fail("expected cancellation");
                    } catch (CairoException e) {
                        Assert.assertTrue("expected interruption, got: " + e.getFlyweightMessage(), e.isInterruption());
                        cancelledRuns++;
                    }
                }
                // Also cancel from inside circuit breaker checks across check counts.
                for (int limitChecks = 1; limitChecks <= 64; limitChecks *= 2) {
                    final AtomicInteger left = new AtomicInteger(limitChecks);
                    final AtomicBooleanCircuitBreaker breaker = new AtomicBooleanCircuitBreaker(engine) {
                        @Override
                        public int getState(long millis, long fd) {
                            if (left.decrementAndGet() <= 0) {
                                cancel();
                            }
                            return super.getState(millis, fd);
                        }
                    };
                    ((SqlExecutionContextImpl) ctx).with(breaker);
                    try (RecordCursor cursor = factoryFit.getCursor(ctx)) {
                        while (cursor.hasNext()) {
                            Assert.assertNotNull(cursor.getRecord());
                        }
                    } catch (CairoException e) {
                        Assert.assertTrue("expected interruption, got: " + e.getFlyweightMessage(), e.isInterruption());
                        cancelledRuns++;
                    }
                }
                Assert.assertTrue(cancelledRuns >= 3);
            } finally {
                ((SqlExecutionContextImpl) ctx).with(previous);
            }

            // Immediately reuse both factories cleanly with no breaker tripped.
            Assert.assertEquals(expectedFit, printFactory(factoryFit, ctx));
            Assert.assertEquals(expectedFail, failure(factoryFail, ctx));

            // 2. OOM mid-drain sweep, then clean reuse on the same factories.
            int oomRuns = 0;
            int okRuns = 0;
            for (long memLimit = 1024; okRuns < 3 && memLimit <= 16 * 1024 * 1024; memLimit *= 2) {
                setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, memLimit);
                try {
                    try {
                        Assert.assertEquals(expectedFit, printFactory(factoryFit, ctx));
                        okRuns++;
                    } catch (CairoException e) {
                        Assert.assertTrue("expected OOM, got: " + e.getFlyweightMessage(), e.isOutOfMemory());
                        oomRuns++;
                    }

                    try (RecordCursor cursor = factoryFail.getCursor(ctx)) {
                        while (cursor.hasNext()) {
                            Assert.assertNotNull(cursor.getRecord());
                        }
                        Assert.fail("expected OOM or Division by zero");
                    } catch (CairoException e) {
                        if (e.isOutOfMemory()) {
                            oomRuns++;
                        } else {
                            Assert.assertEquals(expectedFail, "[" + e.getPosition() + "] " + e.getFlyweightMessage());
                        }
                    }
                } finally {
                    setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 0);
                }
            }
            Assert.assertTrue("expected at least one OOM during memory sweep", oomRuns > 0);
            Assert.assertTrue("expected successful runs after OOM sweep", okRuns > 0);

            Assert.assertEquals(expectedFit, printFactory(factoryFit, ctx));
            Assert.assertEquals(expectedFail, failure(factoryFail, ctx));
        } finally {
            ctx.setQueryEngine(previousEngine);
        }
    }

    /**
     * When a prepared input (SortedInput) calls Host.useOwner() to drop from 4 drivers to 1 after
     * filtering a large table down to 40 sorted rows, StreamGroupBy and StreamedWindow (TextLimit
     * and WindowStream) update openDriverCount and driverCount cleanly across repeated executions
     * and EXPLAIN ANALYZE.
     */
    @Test
    public void testPreparedInputUseOwnerWithStreamGroupByAndTextLimit() throws Exception {
        run((engine, compiler, context) -> {
            // 80,000 rows (> 4 * MIN_MORSEL_ROWS) without a designated timestamp so DriverSegment.beginOpen()
            // opens all drivers (rowBound() == 80_000), while WHERE x <= 40 yields 40 sorted rows (4 hours x 10),
            // causing SortedInput.prepare() to invoke Host.useOwner() with activeDriverCount > 1 and openDriverCount > 1.
            // Each hour's string_agg(s, ',') is 10 * 20 + 9 * 2 = 218 UTF-16 bytes; 2 hours = 436 <= 512, 3 hours = 654 > 512.
            engine.execute("""
                    CREATE TABLE small_u AS (
                        SELECT
                            CASE
                                WHEN x <= 40 THEN '2026-01-01T00:00:00.000000Z'::TIMESTAMP + ((40 - x) / 10) * 3_600_000_000 + ((40 - x) % 10) * 1_000_000
                                ELSE '2026-01-02T00:00:00.000000Z'::TIMESTAMP + x * 1_000_000
                            END ts,
                            x,
                            'abcdefghij' s
                        FROM long_sequence(80_000)
                    )""", context);

            setProperty(PropertyKey.CAIRO_SQL_STR_FUNCTION_BUFFER_MAX_SIZE, 512);
            try {
                final String sortedGroupSql = "SELECT ts, string_agg(s, ',') a FROM (SELECT ts, s FROM small_u WHERE x <= 40 ORDER BY ts) TIMESTAMP(ts) SAMPLE BY 1h";
                final String sortedWindowSql = "SELECT row_number() OVER () rn, ts, s FROM (SELECT ts, s FROM small_u WHERE x <= 40 ORDER BY ts)";

                // Verify SortedInput (Sort) actually sits ahead of StreamGroupBy and WindowStream.
                final String groupExplain = printSql(compiler, context, "EXPLAIN " + sortedGroupSql + " LIMIT 2", QueryEngine.BATCH);
                Assert.assertTrue(groupExplain, groupExplain.contains("Sort"));
                final String windowExplain = printSql(compiler, context, "EXPLAIN " + sortedWindowSql, QueryEngine.BATCH);
                Assert.assertTrue(windowExplain, windowExplain.contains("Sort"));

                final String expected2 = printSql(
                        compiler,
                        context,
                        "SELECT ts, string_agg(s, ',') a FROM (SELECT ts, s FROM small_u WHERE x <= 40 AND ts < '2026-01-01T02:00:00.000000Z' ORDER BY ts) TIMESTAMP(ts) SAMPLE BY 1h",
                        QueryEngine.LEGACY
                );
                final String expectedWindow = printSql(compiler, context, sortedWindowSql, QueryEngine.LEGACY);

                final String expectedFail = failure(compiler, context, sortedGroupSql, QueryEngine.LEGACY);
                Assert.assertNotNull(expectedFail);
                Assert.assertTrue(expectedFail, expectedFail.endsWith("string_agg() result exceeds max size of 512 bytes"));

                final QueryEngine previousEngine = context.getQueryEngine();
                context.setQueryEngine(QueryEngine.BATCH);
                try (RecordCursorFactory fitFactory = compiler.compile(sortedGroupSql + " LIMIT 2", context).getRecordCursorFactory();
                     RecordCursorFactory failFactory = compiler.compile(sortedGroupSql + " LIMIT 3", context).getRecordCursorFactory()) {
                    for (int i = 0; i < 4; i++) {
                        Assert.assertEquals(sortedGroupSql, expected2, printFactory(fitFactory, context));
                        Assert.assertEquals(sortedGroupSql, expectedFail, failure(failFactory, context));
                    }
                } finally {
                    context.setQueryEngine(previousEngine);
                }

                final String analyzed = printSql(compiler, context, "EXPLAIN ANALYZE " + sortedGroupSql + " LIMIT 2", QueryEngine.BATCH);
                Assert.assertFalse(analyzed, analyzed.contains("computed partitions side by side"));
                Assert.assertFalse(analyzed, analyzed.contains("computed one part of its input at a time"));

                // Also verify WindowStream after SortedInput.useOwner() across repeated executions and EXPLAIN ANALYZE.
                final QueryEngine previousEngine2 = context.getQueryEngine();
                context.setQueryEngine(QueryEngine.BATCH);
                try (RecordCursorFactory winFactory = compiler.compile(sortedWindowSql, context).getRecordCursorFactory()) {
                    for (int i = 0; i < 4; i++) {
                        Assert.assertEquals(expectedWindow, printFactory(winFactory, context));
                    }
                } finally {
                    context.setQueryEngine(previousEngine2);
                }
                final String analyzedWin = printSql(compiler, context, "EXPLAIN ANALYZE " + sortedWindowSql, QueryEngine.BATCH);
                Assert.assertFalse(analyzedWin, analyzedWin.contains("computed partitions side by side"));
                Assert.assertFalse(analyzedWin, analyzedWin.contains("computed one part of its input at a time"));
            } finally {
                setProperty(PropertyKey.CAIRO_SQL_STR_FUNCTION_BUFFER_MAX_SIZE, LIMIT);
            }
        });
    }

    /**
     * Verifies HashGroups grouping sets with GROUPING(...) interleaved between multiple string_agg calls,
     * and two string_agg calls in StreamGroupBy and WINDOW JOIN failing at the same row (leftmost error
     * position wins) vs different rows (earlier row's column wins).
     */
    @Test
    public void testMultipleStringAggColumnsAndInterleavedGroupingSets() throws Exception {
        run((engine, compiler, context) -> {
            // 1. Interleaved GROUPING(...) and multiple string_agg calls in GROUP BY GROUPING SETS.
            // w is 4 UTF-16 chars (8 bytes + 2 delimiter = 10/row), s is 2 chars (4 + 2 = 6/row).
            // With 2 grouping sets ((k), ()), each set has 100 and 1 groups -> 101 missing delimiters per call.
            final int fitting2 = (LIMIT + 2 * 101) / 20;
            final String secondOverflows = "SELECT k, grouping(k) g1, string_agg(s, ',') a, grouping(k) g2, string_agg(w, ';') b"
                    + " FROM t WHERE x <= $1 GROUP BY GROUPING SETS ((k), ())";
            final String firstOverflows = "SELECT k, string_agg(w, ',') a, grouping(k) g1, string_agg(s, ';') b"
                    + " FROM t WHERE x <= $1 GROUP BY GROUPING SETS ((k), ())";
            final int posSecond = secondOverflows.indexOf("string_agg(w") + "string_agg(".length();
            final int posFirst = firstOverflows.indexOf("string_agg(w") + "string_agg(".length();

            // 2. Two string_agg calls in StreamGroupBy: same row overflow (leftmost wins) vs different row overflow.
            final String streamSame = "SELECT ts, string_agg(s, ',') a, string_agg(s, ';') b FROM t SAMPLE BY 1h";
            final String streamDiff = "SELECT ts, string_agg(s, ',') a, string_agg(w, ';') b FROM t SAMPLE BY 1h";
            final String expectedStreamSameFail = failure(
                    compiler,
                    context,
                    "SELECT ts, string_agg(s, ',') a, string_agg(s, ';') b FROM t WHERE ts < '1970-01-03T01:00:00.000000Z' SAMPLE BY 1h",
                    QueryEngine.LEGACY
            );
            final String expectedStreamDiffFail = failure(
                    compiler,
                    context,
                    "SELECT ts, string_agg(s, ',') a, string_agg(w, ';') b FROM t WHERE ts < '1970-01-02T07:00:00.000000Z' SAMPLE BY 1h",
                    QueryEngine.LEGACY
            );
            Assert.assertEquals("[" + (streamSame.indexOf("string_agg(s, ',')") + "string_agg(".length()) + "] string_agg() result exceeds max size of 1048576 bytes", expectedStreamSameFail);
            Assert.assertEquals("[" + (streamDiff.indexOf("string_agg(w, ';')") + "string_agg(".length()) + "] string_agg() result exceeds max size of 1048576 bytes", expectedStreamDiffFail);

            // 3. Two string_agg calls in WINDOW JOIN: same row overflow (leftmost wins) vs different row overflow.
            final String wjSame = "SELECT m.ts, string_agg(t.s, ',') a, string_agg(t.s, ';') b FROM t m WINDOW JOIN t"
                    + " RANGE BETWEEN 100 seconds PRECEDING AND 100 seconds FOLLOWING";
            final String wjDiff = "SELECT m.ts, string_agg(t.s, ',') a, string_agg(t.w, ';') b FROM t m WINDOW JOIN t"
                    + " RANGE BETWEEN 100 seconds PRECEDING AND 100 seconds FOLLOWING";
            final String expectedWjSameFail = failure(compiler, context, wjSame + " LIMIT 900", QueryEngine.LEGACY);
            final String expectedWjDiffFail = failure(compiler, context, wjDiff + " LIMIT 900", QueryEngine.LEGACY);
            Assert.assertEquals("[" + (wjSame.indexOf("string_agg(t.s, ',')") + "string_agg(".length()) + "] string_agg() result exceeds max size of 1048576 bytes", expectedWjSameFail);
            Assert.assertEquals("[" + (wjDiff.indexOf("string_agg(t.w, ';')") + "string_agg(".length()) + "] string_agg() result exceeds max size of 1048576 bytes", expectedWjDiffFail);

            try (SqlExecutionContextImpl alone = singleWorkerContext(engine, context)) {
                for (SqlExecutionContext ctx : new SqlExecutionContext[]{alone, context}) {
                    ctx.getBindVariableService().setLong(0, fitting2);
                    Assert.assertNull(failure(compiler, ctx, secondOverflows, QueryEngine.BATCH));
                    Assert.assertNull(failure(compiler, ctx, firstOverflows, QueryEngine.BATCH));

                    ctx.getBindVariableService().setLong(0, fitting2 + 1);
                    Assert.assertEquals(
                            "[" + posSecond + "] string_agg() result exceeds max size of 1048576 bytes",
                            failure(compiler, ctx, secondOverflows, QueryEngine.BATCH)
                    );
                    Assert.assertEquals(
                            "[" + posFirst + "] string_agg() result exceeds max size of 1048576 bytes",
                            failure(compiler, ctx, firstOverflows, QueryEngine.BATCH)
                    );

                    Assert.assertEquals(expectedStreamSameFail, failure(compiler, ctx, streamSame + " LIMIT 49", QueryEngine.BATCH));
                    Assert.assertEquals(expectedStreamDiffFail, failure(compiler, ctx, streamDiff + " LIMIT 31", QueryEngine.BATCH));
                    Assert.assertEquals(expectedWjSameFail, failure(compiler, ctx, wjSame + " LIMIT 900", QueryEngine.BATCH));
                    Assert.assertEquals(expectedWjDiffFail, failure(compiler, ctx, wjDiff + " LIMIT 900", QueryEngine.BATCH));
                }
            }
        });
    }

    private static String printFactory(RecordCursorFactory factory, SqlExecutionContext context) throws SqlException {
        final StringSink sink = new StringSink();
        try (RecordCursor cursor = factory.getCursor(context)) {
            final RecordMetadata metadata = factory.getMetadata();
            CursorPrinter.println(metadata, sink);
            final Record record = cursor.getRecord();
            while (cursor.hasNext()) {
                TestUtils.println(record, metadata, sink);
            }
        }
        return sink.toString();
    }

    private static String printSql(SqlCompiler compiler, SqlExecutionContext context, String sql, QueryEngine engine) throws SqlException {
        final StringSink sink = new StringSink();
        final QueryEngine previousEngine = context.getQueryEngine();
        context.setQueryEngine(engine);
        try {
            TestUtils.printSql(compiler, context, sql, sink);
            return sink.toString();
        } finally {
            context.setQueryEngine(previousEngine);
        }
    }

    private static SqlExecutionContextImpl singleWorkerContext(CairoEngine engine, SqlExecutionContext context) {
        final SqlExecutionContextImpl alone = new SqlExecutionContextImpl(engine, 0);
        alone.with(context.getSecurityContext(), context.getBindVariableService(), null, -1, SqlExecutionCircuitBreaker.NOOP_CIRCUIT_BREAKER);
        return alone;
    }

    private static @Nullable String failure(SqlCompiler compiler, SqlExecutionContext context, String sql, QueryEngine engine) throws SqlException {
        final QueryEngine previousEngine = context.getQueryEngine();
        context.setQueryEngine(engine);
        try (RecordCursorFactory factory = compiler.compile(sql, context).getRecordCursorFactory()) {
            return failure(factory, context);
        } finally {
            context.setQueryEngine(previousEngine);
        }
    }

    /**
     * The message of the failure of an execution, or null.
     */
    private static @Nullable String failure(RecordCursorFactory factory, SqlExecutionContext context) throws SqlException {
        try (RecordCursor cursor = factory.getCursor(context)) {
            while (cursor.hasNext()) {
                Assert.assertNotNull(cursor.getRecord());
            }
            return null;
        } catch (CairoException e) {
            return "[" + e.getPosition() + "] " + e.getFlyweightMessage();
        }
    }

    /**
     * The most rows whose texts fit the limit in LEGACY.
     */
    private static int fittingRows(SqlCompiler compiler, SqlExecutionContext context, String sql) throws SqlException {
        context.setQueryEngine(QueryEngine.LEGACY);
        try (RecordCursorFactory factory = compiler.compile(sql, context).getRecordCursorFactory()) {
            int low = 0;
            int high = ROWS;
            while (high - low > 1) {
                final int rows = (low + high) / 2;
                context.getBindVariableService().setLong(0, rows);
                if (failure(factory, context) == null) {
                    low = rows;
                } else {
                    high = rows;
                }
            }
            Assert.assertTrue(sql, high < ROWS);
            return low;
        }
    }

    private static void run(CustomisableRunnable runnable) throws Exception {
        setProperty(PropertyKey.CAIRO_SQL_STR_FUNCTION_BUFFER_MAX_SIZE, LIMIT);
        assertMemoryLeak(() -> TestUtils.execute(new TestWorkerPool("texts", 4, Metrics.DISABLED, WorkerPoolMode.FIBER_HOST), (engine, compiler, context) -> {
            engine.execute("""
                    CREATE TABLE t AS (
                        SELECT ((x - 1) * 1_000_000)::TIMESTAMP ts, x, x % 100 k, x % 10_000 m, 'ab' s, 'ab'::VARCHAR v, 'abcd' w
                        FROM long_sequence(200_000)
                    ) TIMESTAMP(ts) PARTITION BY HOUR""", context);
            engine.execute("CREATE TABLE d AS (SELECT x - 1 k FROM long_sequence(100))", context);
            context.getBindVariableService().setLong(0, 1);
            runnable.run(engine, compiler, context);
        }, configuration, LOG));
    }
}
