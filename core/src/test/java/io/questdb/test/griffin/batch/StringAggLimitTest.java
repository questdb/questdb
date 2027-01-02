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
import io.questdb.cairo.MicrosTimestampDriver;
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
 * The texts of all groups of a string_agg() have one limit. The drivers of the batch engine enforce the exact
 * combined UTF-16 byte limit across groups, streaming buckets, grouping sets, and window joins.
 */
public class StringAggLimitTest extends AbstractCairoTest {
    private static final int LIMIT = 1 << 20;

    @Test
    public void testAllGroupsShareTheLimit() throws Exception {
        run((engine, compiler, context) -> {
            final Object[][] cases = {
                    // one group, 100, 10,000, and one for each row
                    {"SELECT string_agg(s, ',') a FROM t WHERE x <= $1", (LIMIT + 2) / 6, "string_agg(s"},
                    {"SELECT k, string_agg(s, ',') a FROM t WHERE x <= $1", (LIMIT + 2 * 100) / 6, "string_agg(s"},
                    {"SELECT m, string_agg(s, ',') a FROM t WHERE x <= $1", (LIMIT + 2 * 10_000) / 6, "string_agg(s"},
                    {"SELECT x, string_agg(w, ',') a FROM t WHERE x <= $1", LIMIT / 8, "string_agg(w"},
                    {"SELECT k, string_agg(CASE WHEN x % 3 > 0 THEN w END, ',') a FROM t WHERE x <= $1", 157_315, "string_agg(CASE"},
                    // each call counts for itself
                    {"SELECT k, string_agg(v, ',') a, string_agg(s, ';') b FROM t WHERE x <= $1", (LIMIT + 2 * 100) / 6, "string_agg(s"},
                    {"SELECT k, string_agg(s, ',') a, string_agg(s, ';') b FROM t WHERE x <= $1", (LIMIT + 2 * 100) / 6, "string_agg(s"},
                    // by time
                    {"SELECT ts, string_agg(s, ',') a FROM t WHERE x <= $1 SAMPLE BY 1h", 174_779, "string_agg(s"},
                    {"SELECT ts, string_agg(s, ',') a FROM t WHERE x <= $1 SAMPLE BY 7m", 174_901, "string_agg(s"},
                    {"SELECT ts, k, string_agg(s, ',') a FROM t WHERE x <= $1 SAMPLE BY 1h", 176_396, "string_agg(s"},
                    // over joins
                    {"SELECT t.k, string_agg(t.s, ',') a FROM t JOIN d ON t.k = d.k WHERE t.x <= $1", (LIMIT + 2 * 100) / 6, "string_agg(t.s"},
                    {"SELECT m.ts, string_agg(t.s, ',') a FROM (SELECT * FROM t WHERE x <= $1) m WINDOW JOIN t"
                            + " RANGE BETWEEN 1 second PRECEDING AND 1 second FOLLOWING", 65_536, "string_agg(t.s"},
            };
            for (Object[] c : cases) {
                final String sql = (String) c[0];
                final int fitting = (int) c[1];
                final String callPrefix = (String) c[2];
                final String expectedFail = stringAggLimitError(sql, callPrefix, LIMIT);
                final QueryEngine previousEngine = context.getQueryEngine();
                context.setQueryEngine(QueryEngine.BATCH);
                try (RecordCursorFactory factory = compiler.compile(sql, context).getRecordCursorFactory()) {
                    // each execution counts from 0
                    for (int i = 0; i < 4; i++) {
                        context.getBindVariableService().setLong(0, fitting);
                        Assert.assertNull(sql, failure(factory, context));
                        context.getBindVariableService().setLong(0, fitting + 1);
                        Assert.assertEquals(sql, expectedFail, failure(factory, context));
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
                        Assert.assertNull(failure(compiler, ctx, sql));
                        ctx.getBindVariableService().setLong(0, fitting + 1);
                        Assert.assertEquals("[21] string_agg() result exceeds max size of 1048576 bytes", failure(compiler, ctx, sql));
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
            final String expected48 = expectedHourlyAbAgg(48);
            final String expectedFail = stringAggLimitError(sql, "string_agg(s", LIMIT);
            Assert.assertEquals("[22] string_agg() result exceeds max size of 1048576 bytes", expectedFail);
            try (SqlExecutionContextImpl alone = singleWorkerContext(engine, context)) {
                for (SqlExecutionContext ctx : new SqlExecutionContext[]{alone, context}) {
                    for (int i = 0; i < 20; i++) {
                        Assert.assertNull(failure(compiler, ctx, sql + " LIMIT 1"));
                        Assert.assertNull(failure(compiler, ctx, sql + " LIMIT 10"));
                        Assert.assertNull(failure(compiler, ctx, sql + " LIMIT -1"));
                        Assert.assertEquals(expected48, printSql(compiler, ctx, sql + " LIMIT 48"));
                        Assert.assertEquals(expectedFail, failure(compiler, ctx, sql + " LIMIT 49"));
                        Assert.assertEquals(expectedFail, failure(compiler, ctx, sql + " LIMIT 55"));
                    }
                }
            }
        });
    }

    /**
     * string_agg() over VARCHAR has no buffer limit.
     */
    @Test
    public void testVarcharHasNoLimit() throws Exception {
        run((engine, compiler, context) -> {
            try (SqlExecutionContextImpl alone = singleWorkerContext(engine, context)) {
                final Object[][] queries = {
                        {"SELECT k, string_agg(v, ',') a, count() c FROM t ORDER BY k", 100},
                        {"SELECT ts, string_agg(v, ',') a FROM t SAMPLE BY 1h", 56},
                };
                for (Object[] q : queries) {
                    final String sql = (String) q[0];
                    final int expectedRows = (int) q[1];
                    for (SqlExecutionContext ctx : new SqlExecutionContext[]{alone, context}) {
                        final QueryEngine previousEngine = ctx.getQueryEngine();
                        ctx.setQueryEngine(QueryEngine.BATCH);
                        try (RecordCursorFactory factory = compiler.compile(sql, ctx).getRecordCursorFactory();
                             RecordCursor cursor = factory.getCursor(ctx)) {
                            int count = 0;
                            while (cursor.hasNext()) {
                                Assert.assertNotNull(cursor.getRecord());
                                count++;
                            }
                            Assert.assertEquals(sql, expectedRows, count);
                        } finally {
                            ctx.setQueryEngine(previousEngine);
                        }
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
            final String expected100 = expectedWindowJoinAb(100, false);
            final String expectedFail = stringAggLimitError(wide, "string_agg(t.s", LIMIT);

            engine.execute("""
                    CREATE TABLE wd AS (
                        SELECT ((x - 1) * 1_000_000)::TIMESTAMP ts, x, 'ab' s,
                               CASE WHEN x >= 500 THEN rpad('9', 76, '9') ELSE '1' END::DECIMAL(76, 0) d
                        FROM long_sequence(1_200)
                    ) TIMESTAMP(ts) PARTITION BY HOUR""", context);
            final String withDecimal = "SELECT m.ts, string_agg(wd.s, ',') a, sum(wd.d) sd FROM wd m WINDOW JOIN wd"
                    + " RANGE BETWEEN 100 seconds PRECEDING AND 100 seconds FOLLOWING";
            final String expectedDecimal100 = expectedWindowJoinAb(100, true);
            final String expectedDecimalFail = "[" + withDecimal.indexOf("sum(") + "] sum aggregation failed: Overflow in addition: result exceeds 256-bit capacity";

            try (SqlExecutionContextImpl alone = singleWorkerContext(engine, context)) {
                for (SqlExecutionContext ctx : new SqlExecutionContext[]{alone, context}) {
                    for (int i = 0; i < 6; i++) {
                        Assert.assertEquals(expected100, printSql(compiler, ctx, wide + " LIMIT 100"));
                        Assert.assertEquals(expectedFail, failure(compiler, ctx, wide + " LIMIT 900"));
                        Assert.assertEquals(expectedDecimal100, printSql(compiler, ctx, withDecimal + " LIMIT 100"));
                        Assert.assertEquals(expectedDecimalFail, failure(compiler, ctx, withDecimal));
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
                final String limited = printSql(compiler, context, "EXPLAIN " + pair[0]);
                final String unlimited = printSql(compiler, context, "EXPLAIN " + pair[1]);
                Assert.assertEquals(limited + "\n---\n" + unlimited, unlimited.lines().count(), limited.lines().count());
                for (String line : limited.split("\n")) {
                    Assert.assertFalse(limited, line.matches(".*[ \u2500]Window +\\|.*"));
                }
                final String analyzed = printSql(compiler, context, "EXPLAIN ANALYZE " + pair[0]);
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
            final String expected2500 = expectedRowNumbers(2_500);
            final String expected5000 = expectedRowNumbers(5_000);
            final String expectedWindowFail = divisionByZeroError(windowSql);

            // An upstream filter fails in hour 52, after hour 49 already passed string_agg()'s 1 MiB limit:
            // LIMIT 48 succeeds, and LIMIT 55 reports the earlier string_agg() error, not the later filter error.
            final String earlierLimitSql = "SELECT ts, string_agg(s, ',') a FROM t"
                    + " WHERE (1::DECIMAL(18, 0) / CASE WHEN x > 51 * 3600 THEN 0::DECIMAL(18, 0) ELSE 1::DECIMAL(18, 0) END) > 0"
                    + " SAMPLE BY 1h";
            final String expectedHour48 = expectedHourlyAbAgg(48);
            final String expectedEarlierLimitFail = stringAggLimitError(earlierLimitSql, "string_agg(s", LIMIT);

            // Complete buckets buffered in StreamGroupBy before an upstream filter failure satisfy LIMIT 5.
            final String groupSql = "SELECT ts, sum(x) sx FROM t"
                    + " WHERE (1::DECIMAL(18, 0) / CASE WHEN x > 10 * 3600 THEN 0::DECIMAL(18, 0) ELSE 1::DECIMAL(18, 0) END) > 0"
                    + " SAMPLE BY 1h";
            final StringSink group5Sink = new StringSink();
            group5Sink.put("ts\tsx\n");
            for (int h = 0; h < 5; h++) {
                MicrosTimestampDriver.INSTANCE.append(group5Sink, h * 3_600_000_000L);
                final long first = 3_600L * h + 1;
                final long last = 3_600L * (h + 1);
                group5Sink.put('\t').put(3_600L * (first + last) / 2).put('\n');
            }
            final String expectedGroup5 = group5Sink.toString();
            final String expectedGroupFail = divisionByZeroError(groupSql);

            // Single-partition table so multiple 2,048-row batches sit in one morsel in WindowStream before row 6,501 fails.
            engine.execute("""
                    CREATE TABLE wd_drain AS (
                        SELECT ((x - 1) * 1_000_000)::TIMESTAMP ts, x
                        FROM long_sequence(10_000)
                    ) TIMESTAMP(ts) PARTITION BY DAY""", context);
            final String singleMorselWindowSql = "SELECT row_number() OVER () rn, x FROM wd_drain"
                    + " WHERE (1::DECIMAL(18, 0) / CASE WHEN x > 6_500 THEN 0::DECIMAL(18, 0) ELSE 1::DECIMAL(18, 0) END) > 0";
            final String expectedSingleMorsel6500 = expectedRowNumbers(6_500);
            final String expectedSingleMorselFail = divisionByZeroError(singleMorselWindowSql);

            try (SqlExecutionContextImpl alone = singleWorkerContext(engine, context)) {
                for (SqlExecutionContext ctx : new SqlExecutionContext[]{alone, context}) {
                    for (int i = 0; i < 6; i++) {
                        Assert.assertEquals(expected2500, printSql(compiler, ctx, windowSql + " LIMIT 2500"));
                        Assert.assertEquals(expected5000, printSql(compiler, ctx, windowSql + " LIMIT 5000"));
                        Assert.assertEquals(expectedWindowFail, failure(compiler, ctx, windowSql + " LIMIT 5001"));

                        Assert.assertEquals(expectedSingleMorsel6500, printSql(compiler, ctx, singleMorselWindowSql + " LIMIT 6500"));
                        Assert.assertEquals(expectedSingleMorselFail, failure(compiler, ctx, singleMorselWindowSql + " LIMIT 6501"));

                        Assert.assertEquals(expectedHour48, printSql(compiler, ctx, earlierLimitSql + " LIMIT 48"));
                        Assert.assertEquals(expectedEarlierLimitFail, failure(compiler, ctx, earlierLimitSql + " LIMIT 55"));

                        Assert.assertEquals(expectedGroup5, printSql(compiler, ctx, groupSql + " LIMIT 5"));
                        Assert.assertEquals(expectedGroupFail, failure(compiler, ctx, groupSql + " LIMIT 12"));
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

            final String expectedSingleArr2 = """
                    ts\ta
                    2026-01-01T00:00:00.000000Z\t[1.0,2.0,3.0,4.0,5.0,6.0]
                    2026-01-01T01:00:00.000000Z\t[7.0,8.0,9.0,10.0,11.0,12.0]
                    """;
            final String expectedArrLimitFail = "[0] array_agg: array size exceeds configured maximum [maxArrayElementCount=10]";

            // BATCH returns the groups of a bucket in the order of their first rows, of which k = 1 has the first.
            final String expectedMultiArr4 = """
                    ts\tk\ta
                    2026-01-01T00:00:00.000000Z\t1\t[1.0,3.0,5.0]
                    2026-01-01T00:00:00.000000Z\t0\t[2.0,4.0,6.0]
                    2026-01-01T01:00:00.000000Z\t1\t[7.0,9.0,11.0]
                    2026-01-01T01:00:00.000000Z\t0\t[8.0,10.0,12.0]
                    """;

            final String expectedDec2 = """
                    ts\ts
                    2026-01-01T00:00:00.000000Z\t1
                    2026-01-01T01:00:00.000000Z\t1
                    """;
            final String expectedDecFail = "[" + decSql.indexOf("sum(") + "] sum aggregation failed: Overflow in addition: result exceeds 256-bit capacity";

            final String expectedEdge1 = """
                    ts\ta
                    2026-01-01T00:00:00.000000Z\t[1.0,2.0,3.0,4.0,5.0,6.0]
                    """;

            engine.getBatchTestHooks().setSmallDataShared(true);
            try (SqlExecutionContextImpl alone = singleWorkerContext(engine, context)) {
                for (SqlExecutionContext ctx : new SqlExecutionContext[]{alone, context}) {
                    for (int i = 0; i < 4; i++) {
                        Assert.assertEquals(expectedSingleArr2, printSql(compiler, ctx, singleArr + " LIMIT 2"));
                        Assert.assertEquals(expectedArrLimitFail, failure(compiler, ctx, singleArr + " LIMIT 3"));

                        Assert.assertEquals(expectedMultiArr4, printSql(compiler, ctx, multiArr + " LIMIT 4"));
                        Assert.assertEquals(expectedArrLimitFail, failure(compiler, ctx, multiArr + " LIMIT 5"));

                        Assert.assertEquals(expectedDec2, printSql(compiler, ctx, decSql + " LIMIT 2"));
                        Assert.assertEquals(expectedDecFail, failure(compiler, ctx, decSql + " LIMIT 3"));

                        Assert.assertEquals(expectedEdge1, printSql(compiler, ctx, edgeSql + " LIMIT 1"));
                        Assert.assertEquals(expectedArrLimitFail, failure(compiler, ctx, edgeSql + " LIMIT 2"));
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

            final String expectedBucket0 = "ts\tsx\n2026-01-01T00:00:00.000000Z\t55\n";
            final String expectedFail = divisionByZeroError(diffSql);

            engine.getBatchTestHooks().setSmallDataShared(true);
            try (SqlExecutionContextImpl alone = singleWorkerContext(engine, context)) {
                for (SqlExecutionContext ctx : new SqlExecutionContext[]{alone, context}) {
                    for (int i = 0; i < 6; i++) {
                        Assert.assertEquals(expectedBucket0, printSql(compiler, ctx, diffSql + " LIMIT 1"));
                        Assert.assertEquals(expectedFail, failure(compiler, ctx, diffSql + " LIMIT 2"));
                        Assert.assertEquals(expectedFail, failure(compiler, ctx, sameSql + " LIMIT 1"));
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

            final String expectedBucket0 = "ts\ts\n2026-01-01T00:00:00.000000Z\t10\n";
            // x = 12 is row 1 of morsel 1 (row > 0); x = 11 is row 0 of morsel 1 (bucket key valid, value fails).
            for (int failX : new int[]{12, 11}) {
                final String diffSql = "SELECT ts, sum(1::DECIMAL(18, 0) / CASE WHEN x = " + failX
                        + " THEN 0::DECIMAL(18, 0) ELSE 1::DECIMAL(18, 0) END) s FROM morsel_cell_diff SAMPLE BY 2h";
                final String sameSql = "SELECT ts, sum(1::DECIMAL(18, 0) / CASE WHEN x = " + failX
                        + " THEN 0::DECIMAL(18, 0) ELSE 1::DECIMAL(18, 0) END) s FROM morsel_cell_same SAMPLE BY 2h";
                final String expectedFail = divisionByZeroError(diffSql);

                engine.getBatchTestHooks().setSmallDataShared(true);
                try (SqlExecutionContextImpl alone = singleWorkerContext(engine, context)) {
                    for (SqlExecutionContext ctx : new SqlExecutionContext[]{alone, context}) {
                        for (int i = 0; i < 6; i++) {
                            Assert.assertEquals("failX=" + failX, expectedBucket0, printSql(compiler, ctx, diffSql + " LIMIT 1"));
                            Assert.assertEquals("failX=" + failX, expectedFail, failure(compiler, ctx, diffSql + " LIMIT 2"));
                            Assert.assertEquals("failX=" + failX, expectedFail, failure(compiler, ctx, sameSql + " LIMIT 1"));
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
                final String expectedStr3 = """
                        ts\ta
                        1970-01-01T00:00:00.000000Z\tab,cd
                        1970-01-01T00:01:40.000000Z\tab,cd
                        1970-01-01T00:03:20.000000Z\tab,cd
                        """;
                final String expectedStrFail = stringAggLimitError(strSql, "string_agg(CASE", 64);

                // Also test right-side subquery form in BATCH.
                final String strSubSql = "SELECT m.ts, string_agg(r.txt, ',') a FROM wj_left m WINDOW JOIN ("
                        + "SELECT ts, CASE WHEN x = 11 THEN (1::DECIMAL(18, 0) / d)::STRING ELSE s END txt FROM wj_right"
                        + ") r RANGE BETWEEN 0 SECONDS PRECEDING AND 20 SECONDS FOLLOWING";
                final String expectedStrSubFail = stringAggLimitError(strSubSql, "string_agg(r.txt", 64);

                // ArrayAgg(max = 2): rows 0..2 have 2 elements each; row 3 has 4 valid rows before row 11's CellError.
                final String arrSql = "SELECT m.ts, array_agg(CASE WHEN r.x = 11 THEN (1::DECIMAL(18, 0) / r.d)::DOUBLE ELSE r.x::DOUBLE END) a"
                        + " FROM wj_left m WINDOW JOIN wj_right r"
                        + " RANGE BETWEEN 0 SECONDS PRECEDING AND 20 SECONDS FOLLOWING";
                final String expectedArr3 = """
                        ts\ta
                        1970-01-01T00:00:00.000000Z\t[1.0,2.0]
                        1970-01-01T00:01:40.000000Z\t[3.0,4.0]
                        1970-01-01T00:03:20.000000Z\t[5.0,6.0]
                        """;
                final String expectedArrFail = "[0] array_agg: array size exceeds configured maximum [maxArrayElementCount=2]";

                try (SqlExecutionContextImpl alone = singleWorkerContext(engine, context)) {
                    for (SqlExecutionContext ctx : new SqlExecutionContext[]{alone, context}) {
                        for (int i = 0; i < 4; i++) {
                            Assert.assertEquals(expectedStr3, printSql(compiler, ctx, strSql + " LIMIT 3"));
                            Assert.assertEquals(expectedStrFail, failure(compiler, ctx, strSql + " LIMIT 4"));

                            Assert.assertEquals(expectedStr3, printSql(compiler, ctx, strSubSql + " LIMIT 3"));
                            Assert.assertEquals(expectedStrSubFail, failure(compiler, ctx, strSubSql + " LIMIT 4"));

                            Assert.assertEquals(expectedArr3, printSql(compiler, ctx, arrSql + " LIMIT 3"));
                            Assert.assertEquals(expectedArrFail, failure(compiler, ctx, arrSql + " LIMIT 4"));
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
                    final String expectedFitStr = "a\néééé" + delim + delim + "日本語日本" + delim + "😀😀\n";
                    // string_agg(VARCHAR, CHAR) takes the low byte of the CHAR delimiter (matching StringAggVarcharGroupByFunction.putAscii):
                    // for non-ASCII '日' (low byte 0xE5), UTF-8 decoding stops at the first invalid delimiter byte after "éééé".
                    final String expectedVch = ",".equals(delim)
                            ? "a\néééé,,日本語日本,😀😀,a\n"
                            : "a\néééé\n";
                    Assert.assertEquals(expectedFitStr, printSql(compiler, context, fitStrSql));
                    Assert.assertEquals(expectedVch, printSql(compiler, context, vchSql));

                    final String expectedFail = "[18] string_agg() result exceeds max size of 32 bytes";
                    Assert.assertEquals(expectedFail, failure(compiler, context, failStrSql));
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
                Assert.assertEquals("a\n,,,,,,,,\n", printSql(compiler, context, fitSql));
                Assert.assertEquals("[18] string_agg() result exceeds max size of 16 bytes", failure(compiler, context, failSql));
            } finally {
                setProperty(PropertyKey.CAIRO_SQL_STR_FUNCTION_BUFFER_MAX_SIZE, LIMIT);
            }

            // Huge string (256 KiB UTF-16) exceeding max_bytes = 64 under a tight query memory limit:
            // pre-check must report the max-size error rather than allocating/copying and hitting OOM.
            // Explicit IO needs ~266 KiB for the ReadMemory buffer of the 256 KiB row; 384 KiB still leaves
            // less than 256 KiB free so skipping the pre-check would still OOM.
            engine.execute("""
                    CREATE TABLE huge_s AS (
                        SELECT 0::TIMESTAMP ts, rpad('a', 131_072, 'a')::STRING s
                    ) TIMESTAMP(ts) PARTITION BY HOUR""", context);
            setProperty(PropertyKey.CAIRO_SQL_STR_FUNCTION_BUFFER_MAX_SIZE, 64);
            setProperty(
                    PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES,
                    configuration.getBatchReadMode().isExplicit() ? 384 * 1024 : 192 * 1024
            );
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
            final String expectedDriver6500 = expectedRowNumbers(6_500);
            final String expectedDriverFail = divisionByZeroError(driverDrainSql);

            // 2. Serial BatchPipeline path: inner LIMIT 10_000 forces outer Filter -> StreamGroupBy into serial
            // BatchPipeline, exercising BatchPipeline.failStage while drainingStage >= 0. Rows 1..6,500 produce
            // 6,499 complete 1s buckets (0s..6,498s) while bucket 6,499s remains open when row 6,501 fails in WHERE.
            final String serialDrainSql = "SELECT ts, sum(x) s FROM (SELECT ts, x FROM wd_nonrow LIMIT 10_000)"
                    + " WHERE (1::DECIMAL(18, 0) / CASE WHEN x > 6_500 THEN 0::DECIMAL(18, 0) ELSE 1::DECIMAL(18, 0) END) > 0"
                    + " SAMPLE BY 1s";
            final StringSink serial6499Sink = new StringSink();
            serial6499Sink.put("ts\ts\n");
            for (int x = 1; x <= 6_499; x++) {
                MicrosTimestampDriver.INSTANCE.append(serial6499Sink, (x - 1) * 1_000_000L);
                serial6499Sink.put('\t').put(x).put('\n');
            }
            final String expectedSerial6499 = serial6499Sink.toString();
            final String expectedSerialFail = divisionByZeroError(serialDrainSql);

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
                final String groupExplain = printSql(compiler, context, "EXPLAIN " + sortedGroupSql + " LIMIT 2");
                Assert.assertTrue(groupExplain, groupExplain.contains("Sort"));
                final String windowExplain = printSql(compiler, context, "EXPLAIN " + sortedWindowSql);
                Assert.assertTrue(windowExplain, windowExplain.contains("Sort"));

                final String ten = "abcdefghij" + ",abcdefghij".repeat(9);
                final String expected2 = "ts\ta\n"
                        + "2026-01-01T00:00:00.000000Z\t" + ten + "\n"
                        + "2026-01-01T01:00:00.000000Z\t" + ten + "\n";
                final StringSink windowSink = new StringSink();
                windowSink.put("rn\tts\ts\n");
                for (int rn = 1; rn <= 40; rn++) {
                    final int h = (rn - 1) / 10;
                    final int sec = (rn - 1) % 10;
                    windowSink.put(rn).put("\t2026-01-01T0").put(h).put(":00:0").put(sec).put(".000000Z\tabcdefghij\n");
                }
                final String expectedWindow = windowSink.toString();
                final String expectedFail = stringAggLimitError(sortedGroupSql, "string_agg(s", 512);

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

                final String analyzed = printSql(compiler, context, "EXPLAIN ANALYZE " + sortedGroupSql + " LIMIT 2");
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
                final String analyzedWin = printSql(compiler, context, "EXPLAIN ANALYZE " + sortedWindowSql);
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
            final String expectedStreamSameFail = stringAggLimitError(streamSame, "string_agg(s, ',')", LIMIT);
            final String expectedStreamDiffFail = stringAggLimitError(streamDiff, "string_agg(w, ';')", LIMIT);

            // 3. Two string_agg calls in WINDOW JOIN: same row overflow (leftmost wins) vs different row overflow.
            final String wjSame = "SELECT m.ts, string_agg(t.s, ',') a, string_agg(t.s, ';') b FROM t m WINDOW JOIN t"
                    + " RANGE BETWEEN 100 seconds PRECEDING AND 100 seconds FOLLOWING";
            final String wjDiff = "SELECT m.ts, string_agg(t.s, ',') a, string_agg(t.w, ';') b FROM t m WINDOW JOIN t"
                    + " RANGE BETWEEN 100 seconds PRECEDING AND 100 seconds FOLLOWING";
            final String expectedWjSameFail = stringAggLimitError(wjSame, "string_agg(t.s, ',')", LIMIT);
            final String expectedWjDiffFail = stringAggLimitError(wjDiff, "string_agg(t.w, ';')", LIMIT);

            try (SqlExecutionContextImpl alone = singleWorkerContext(engine, context)) {
                for (SqlExecutionContext ctx : new SqlExecutionContext[]{alone, context}) {
                    ctx.getBindVariableService().setLong(0, fitting2);
                    Assert.assertNull(failure(compiler, ctx, secondOverflows));
                    Assert.assertNull(failure(compiler, ctx, firstOverflows));

                    ctx.getBindVariableService().setLong(0, fitting2 + 1);
                    Assert.assertEquals(
                            "[" + posSecond + "] string_agg() result exceeds max size of 1048576 bytes",
                            failure(compiler, ctx, secondOverflows)
                    );
                    Assert.assertEquals(
                            "[" + posFirst + "] string_agg() result exceeds max size of 1048576 bytes",
                            failure(compiler, ctx, firstOverflows)
                    );

                    Assert.assertEquals(expectedStreamSameFail, failure(compiler, ctx, streamSame + " LIMIT 49"));
                    Assert.assertEquals(expectedStreamDiffFail, failure(compiler, ctx, streamDiff + " LIMIT 31"));
                    Assert.assertEquals(expectedWjSameFail, failure(compiler, ctx, wjSame + " LIMIT 900"));
                    Assert.assertEquals(expectedWjDiffFail, failure(compiler, ctx, wjDiff + " LIMIT 900"));
                }
            }
        });
    }

    private static String divisionByZeroError(String sql) {
        return "[" + (sql.indexOf(" / ") + 1) + "] '/' operation failed: Division by zero";
    }

    private static String expectedHourlyAbAgg(int hours) {
        final String hourAgg = "ab" + ",ab".repeat(3_599);
        final StringSink sink = new StringSink();
        sink.put("ts\ta\n");
        for (int h = 0; h < hours; h++) {
            MicrosTimestampDriver.INSTANCE.append(sink, h * 3_600_000_000L);
            sink.put('\t').put(hourAgg).put('\n');
        }
        return sink.toString();
    }

    private static String expectedRowNumbers(int rows) {
        final StringSink sink = new StringSink();
        sink.put("rn\tx\n");
        for (int x = 1; x <= rows; x++) {
            sink.put(x).put('\t').put(x).put('\n');
        }
        return sink.toString();
    }

    private static String expectedWindowJoinAb(int rows, boolean withDecimalSum) {
        final StringSink sink = new StringSink();
        sink.put(withDecimalSum ? "ts\ta\tsd\n" : "ts\ta\n");
        for (int i = 0; i < rows; i++) {
            MicrosTimestampDriver.INSTANCE.append(sink, i * 1_000_000L);
            sink.put("\tab").put(",ab".repeat(i + 100));
            if (withDecimalSum) {
                sink.put('\t').put(i + 101);
            }
            sink.put('\n');
        }
        return sink.toString();
    }

    private static String stringAggLimitError(String sql, String callPrefix, int maxBytes) {
        final int pos = sql.indexOf(callPrefix);
        Assert.assertTrue("missing " + callPrefix + " in " + sql, pos >= 0);
        return "[" + (pos + "string_agg(".length()) + "] string_agg() result exceeds max size of " + maxBytes + " bytes";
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

    private static String printSql(SqlCompiler compiler, SqlExecutionContext context, String sql) throws SqlException {
        final StringSink sink = new StringSink();
        final QueryEngine previousEngine = context.getQueryEngine();
        context.setQueryEngine(QueryEngine.BATCH);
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

    private static @Nullable String failure(SqlCompiler compiler, SqlExecutionContext context, String sql) throws SqlException {
        final QueryEngine previousEngine = context.getQueryEngine();
        context.setQueryEngine(QueryEngine.BATCH);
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
