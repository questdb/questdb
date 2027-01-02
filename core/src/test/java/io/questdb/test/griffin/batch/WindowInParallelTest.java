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
import io.questdb.cairo.CairoException;
import io.questdb.cairo.CursorPrinter;
import io.questdb.cairo.sql.AtomicBooleanCircuitBreaker;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.cairo.sql.SqlExecutionCircuitBreaker;
import io.questdb.griffin.QueryEngine;
import io.questdb.griffin.SqlCompiler;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.SqlExecutionContextImpl;
import io.questdb.griffin.batch.BatchTestHooks;
import io.questdb.mp.WorkerPoolMode;
import io.questdb.std.Chars;
import io.questdb.std.FlyweightMessageContainer;
import io.questdb.std.str.StringSink;
import io.questdb.test.AbstractCairoTest;
import io.questdb.test.mp.TestWorkerPool;
import io.questdb.test.tools.TestUtils;
import org.junit.Assert;
import org.junit.Test;

import java.util.concurrent.atomic.AtomicInteger;

/**
 * Windows whose rows several drivers keep and compute together. Parallel results match single-driver serial execution
 * and independently derived expected outputs on representative queries. No query adds up DOUBLEs whose sum depends on
 * the order of the additions.
 */
public class WindowInParallelTest extends AbstractCairoTest {
    private static final String KEPT = "Cached Window";
    private static final Query[] QUERIES = {
            // one partition of all rows, whose ranges the drivers share; a few; many small ones
            new Query(1, 0, "SELECT v, rank() OVER (ORDER BY b), dense_rank() OVER (ORDER BY b), count(*) OVER (ORDER BY b, v) FROM t"),
            new Query(1, 0, "SELECT v, percent_rank() OVER (ORDER BY a), cume_dist() OVER (ORDER BY a), ntile(7) OVER (ORDER BY a DESC, v) FROM t"),
            new Query(1, 0, "SELECT v, max(d) OVER (), min(v) OVER (), sum(v) OVER (), count(a) OVER () FROM t"),
            new Query(1, 0, "SELECT v, row_number() OVER (PARTITION BY b ORDER BY a, v DESC), lead(v) OVER (PARTITION BY b ORDER BY a, v DESC) FROM t"),
            new Query(1, 0, "SELECT v, row_number() OVER (PARTITION BY a ORDER BY v DESC), avg(b) OVER (PARTITION BY a) FROM t"),
            // the rows of both sides of the current one
            new Query(1, 0, "SELECT v, max(d) OVER w, min(v) OVER w, sum(v) OVER w, count(a) OVER w, first_value(v) OVER w, last_value(a) OVER w FROM t"
                    + " WINDOW w AS (PARTITION BY b ORDER BY ts ROWS BETWEEN 30 PRECEDING AND 20 FOLLOWING)"),
            new Query(1, 0, "SELECT v, max(d) OVER w, max(v) OVER w, min(v) OVER w, sum(v) OVER w FROM t"
                    + " WINDOW w AS (ORDER BY a, v ROWS BETWEEN 20_000 PRECEDING AND 3 PRECEDING)"),
            // keys of every kind, computed ones, NULL in each, and rows that carry texts and symbols
            new Query(1, 0, "SELECT *, rank() OVER (PARTITION BY s ORDER BY b) FROM t"),
            new Query(1, 0, "SELECT w, s, u, count(*) OVER (PARTITION BY w), max(v) OVER (PARTITION BY w ORDER BY d DESC, v) FROM t"),
            new Query(1, 0, "SELECT v, count(*) OVER (PARTITION BY u, s, b), row_number() OVER (PARTITION BY u, s, b ORDER BY w, v) FROM t"),
            new Query(1, 0, "SELECT v, sum(v + 1) OVER (PARTITION BY a % 10, w || 'x'), max(d * 2) OVER (PARTITION BY a % 10, w || 'x' ORDER BY v DESC) FROM t"),
            new Query(1, 0, "SELECT v, lead(s) OVER (PARTITION BY b ORDER BY ts), lag(s, 3) OVER (PARTITION BY b ORDER BY v DESC), lead(d, 2, 0.5) OVER (ORDER BY ts) FROM t"),
            // whole partitions, of which each driver keeps the sums of its rows: few, many, all with one row; keys of 12 bytes
            new Query(1, 0, "SELECT v, w, sum(v) OVER p, avg(a) OVER p, max(d) OVER p, min(v) OVER p, count(*) OVER p, count(d) OVER p, sum(v::DECIMAL(12, 2)) OVER p FROM t"
                    + " WINDOW p AS (PARTITION BY b)"),
            new Query(1, 0, "SELECT v, max(d) OVER p, sum(a) OVER p, count(w) OVER p FROM t WINDOW p AS (PARTITION BY s, v % 100 ORDER BY a DESC"
                    + " ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING)"),
            new Query(1, 0, "SELECT v, count(*) OVER (PARTITION BY a, b, s), sum(v) OVER (PARTITION BY a, b, s) FROM t"),
            new Query(1, 0, "SELECT v, max(a) OVER (PARTITION BY v), sum(d) OVER (PARTITION BY v) FROM t"),
            new Query(1, 0, "SELECT v, row_number() OVER (PARTITION BY s, v % 100 ORDER BY v DESC), sum(v) OVER (PARTITION BY s, v % 100) FROM t"),
            // a step for each PARTITION BY
            new Query(1, 0, "SELECT v, max(v) OVER (PARTITION BY a), max(v) OVER (PARTITION BY b), max(v) OVER (PARTITION BY s, b), max(v) OVER () FROM t"),
            // a filter and a projection below, one of each above
            new Query(1, 0, "SELECT x, r FROM (SELECT v + 1 x, rank() OVER (PARTITION BY b ORDER BY a) r FROM t WHERE v % 3 = 0) WHERE r % 5 = 1"),
            // a window over a window
            new Query(2, 0, "SELECT v, r, max(r) OVER (PARTITION BY s) FROM (SELECT v, s, row_number() OVER (PARTITION BY b ORDER BY a, v) r FROM t)"),
            // over the groups of keys that the window partitions by, over rows that each of them joins, and over other groups
            new Query(0, 1, "SELECT a, b, c, sum(c) OVER (PARTITION BY b, a), max(c) OVER (PARTITION BY a, c, b) FROM (SELECT a, b, count(*) c FROM t GROUP BY a, b) ORDER BY a, b"),
            new Query(0, 1, "SELECT g.b, g.c, r.k, sum(r.k) OVER (PARTITION BY g.b), rank() OVER (PARTITION BY g.b ORDER BY r.k DESC)"
                    + " FROM (SELECT b, count(*) c FROM t GROUP BY b) g JOIN r ON g.b = r.n ORDER BY g.b, r.k"),
            new Query(1, 0, "SELECT a, b, c, sum(c) OVER (PARTITION BY a), max(c) OVER (PARTITION BY b, a) FROM (SELECT a, b, sum(v) c FROM t GROUP BY a, b) ORDER BY a, b"),
            new Query(1, 0, "SELECT a, b, c, max(c) OVER (PARTITION BY b) FROM (SELECT a, b, sum(v) c FROM t GROUP BY a, b) ORDER BY a, b"),
            new Query(1, 0, "SELECT a, c, sum(c) OVER () FROM (SELECT a, count(*) c FROM t GROUP BY a) ORDER BY a"),
            // over the groups that each driver ends with, whose texts the projection above reads in the rows of the window
            new Query(0, 1, "SELECT a, b, x || c, sum(c) OVER (PARTITION BY b, a), max(c) OVER (PARTITION BY a, c, b)"
                    + " FROM (SELECT a, b, first(rpad(w, 200, 'x')) x, count(*) c FROM t GROUP BY a, b) ORDER BY a, b"),
            // over one driver, whose batches the others take
            new Query(1, 0, "SELECT v, rank() OVER (PARTITION BY b ORDER BY a) FROM (SELECT * FROM t LIMIT 5, 250_000)"),
            // below a sort, which keeps the batches of the window
            new Query(1, 0, "SELECT v, w, s, d, lag(v) OVER (PARTITION BY b ORDER BY a, v), max(d) OVER (PARTITION BY b ORDER BY a, v) FROM t ORDER BY v DESC"),
            new Query(1, 0, "SELECT v, w, s, d, lag(v) OVER (ORDER BY a, v), sum(v) OVER () FROM t ORDER BY v DESC"),
            // in the order of the table: streamable windows — including unordered sliding frames under aggregates —
            // run through StreamedWindow or adaptive Window rather than Cached Window
            new Query(0, 0, "SELECT sum(x), max(y), min(z) FROM (SELECT max(v) OVER (ORDER BY ts ROWS 99 PRECEDING) x,"
                    + " sum(v) OVER (PARTITION BY b ORDER BY ts RANGE '1' MINUTE PRECEDING) y, row_number() OVER (ORDER BY ts) z FROM t)"),
            new Query(0, 0, "SELECT b, max(x), count(x) FROM (SELECT b, first_value(d) IGNORE NULLS OVER (PARTITION BY b ORDER BY ts ROWS BETWEEN 9 PRECEDING AND 2 PRECEDING) x"
                    + " FROM t) GROUP BY b ORDER BY b"),
            new Query(0, 0, "SELECT max(x), sum(y) FROM (SELECT max(d) OVER w x, count(a) OVER w y FROM t WINDOW w AS (PARTITION BY b ORDER BY ts ROWS 10 PRECEDING))"),
            new Query(0, 0, "SELECT max(x), max(y) FROM (SELECT sum(v::DECIMAL(12, 2)) OVER w x, max(d) OVER w y FROM t WINDOW w AS (PARTITION BY b ORDER BY ts ROWS 4 PRECEDING))"),
            new Query(0, 0, "SELECT max(x), sum(y), count(z), max(f), max(n), max(l) FROM (SELECT max(d) OVER w x, count(a) OVER w y, avg(d) OVER w z, first_value(v) OVER w f,"
                    + " nth_value(v, 3) OVER w n, last_value(v) OVER (PARTITION BY b ORDER BY ts ROWS BETWEEN 5 PRECEDING AND 2 PRECEDING) l"
                    + " FROM t WINDOW w AS (PARTITION BY b ORDER BY ts ROWS 9 PRECEDING))"),
            new Query(0, 0, "SELECT sum(x), max(y) FROM (SELECT max(v) OVER (ORDER BY ts) x, lag(v) OVER (PARTITION BY b ORDER BY ts) y FROM t)"),
            new Query(0, 0, "SELECT v, max(v) OVER (ORDER BY ts ROWS 99 PRECEDING) FROM t"),
            new Query(0, 0, "SELECT max(x) FROM (SELECT max(v) OVER (ORDER BY ts ROWS 99 PRECEDING) x FROM t LIMIT 2_000)"),
            // below an aggregate, a join and a LIMIT
            new Query(1, 0, "SELECT b, sum(r) z, max(r) m FROM (SELECT b, row_number() OVER (PARTITION BY a ORDER BY v DESC) r FROM t) GROUP BY b ORDER BY b"),
            new Query(1, 0, "SELECT q.v, q.r, r.n FROM (SELECT v, a, row_number() OVER (PARTITION BY b ORDER BY v DESC) r FROM t) q JOIN r ON q.a = r.k ORDER BY q.v, r.n"),
            new Query(1, 0, "SELECT v, rank() OVER (PARTITION BY b ORDER BY a) FROM t LIMIT 7, 19"),
            new Query(1, 0, "SELECT v, rank() OVER (PARTITION BY b ORDER BY a) FROM t LIMIT -5"),
            // no row reaches it
            new Query(1, 0, "SELECT v, rank() OVER (PARTITION BY b ORDER BY a), sum(v) OVER () FROM t WHERE v < 0"),
    };
    // in the order of the table, for functions that need no later row: the drivers of the scan compute them
    private static final Stream[] STREAMS = {
            new Stream(false, "SELECT *, row_number() OVER p, rank() OVER p, dense_rank() OVER p, count(*) OVER p, count(d) OVER p, sum(v) OVER p, avg(d) OVER p,"
                    + " max(d) OVER p, lag(v) OVER p, lag(s, 3) OVER p, lag(a, 2) OVER p, first_value(d) IGNORE NULLS OVER p, sum(v::DECIMAL(12, 2)) OVER p FROM t"
                    + " WINDOW p AS (PARTITION BY b ORDER BY ts)"),
            // frames that slide
            new Stream(true, "SELECT v, avg(v) OVER p, max(d) OVER p, min(v) OVER p, first_value(s) OVER p, last_value(d) IGNORE NULLS OVER p FROM t"
                    + " WINDOW p AS (PARTITION BY v % 5_000, w ORDER BY ts ROWS 9 PRECEDING)"),
            new Stream(true, "SELECT v, w, sum(v) OVER p, count(a) OVER p, min(d) OVER p FROM t WINDOW p AS (PARTITION BY s, a ORDER BY ts RANGE '10' MINUTE PRECEDING)"),
            // partitions of one row
            new Stream(true, "SELECT v, row_number() OVER (PARTITION BY v ORDER BY ts), lag(v) OVER (PARTITION BY v ORDER BY ts) FROM t"),
            new Stream(true, "SELECT v, w, max(v) OVER (PARTITION BY w || v ORDER BY ts), lag(s) OVER (PARTITION BY w || v ORDER BY ts) FROM t"),
            // below and above other stages: few rows of a batch, more of them than one, those that a consumer does not need
            new Stream(false, "SELECT x, r + 1, w FROM (SELECT v + 1 x, w, d, sum(a) OVER (PARTITION BY u ORDER BY ts) r FROM t WHERE v % 7 = 0) WHERE d > 9 OR d IS NULL"),
            new Stream(false, "SELECT b, max(x), sum(y), count(z) FROM (SELECT b, row_number() OVER p x, max(v) OVER p y, lag(d, 2) OVER p z FROM t"
                    + " WINDOW p AS (PARTITION BY u ORDER BY ts)) GROUP BY b ORDER BY b"),
            new Stream(false, "SELECT v, w, lag(s) OVER (PARTITION BY a ORDER BY ts) FROM t ORDER BY v DESC"),
            new Stream(false, "SELECT q.v, q.r, r.n FROM (SELECT v, a, sum(v) OVER (PARTITION BY b ORDER BY ts) r FROM t) q JOIN r ON q.a = r.k ORDER BY q.v, r.n"),
            new Stream(false, "SELECT v, count(*) OVER (PARTITION BY a ORDER BY ts) FROM t LIMIT 100_000, 100_020"),
            // a window over a window
            new Stream(false, "SELECT v, r, sum(r) OVER (PARTITION BY s ORDER BY ts) FROM (SELECT ts, v, s, row_number() OVER (PARTITION BY a ORDER BY ts) r FROM t)")
    };
    private static final String WHOLE_PARTITIONS_NOTE = "finds each partition in one part of its input";

    @Test
    public void testCancellation() throws Exception {
        final String[] queries = {
                "SELECT v, rank() OVER (PARTITION BY b ORDER BY a), sum(v) OVER () FROM t",
                "SELECT max(x) FROM (SELECT sum(v) OVER (PARTITION BY a ORDER BY ts) x FROM t)",
                "SELECT v, sum(v) OVER (ORDER BY ts) FROM t ORDER BY v DESC"
        };
        assertOnWorkers((compiler, context) -> {
            final SqlExecutionCircuitBreaker previous = context.getCircuitBreaker();
            for (String sql : queries) {
                final AtomicBooleanCircuitBreaker breaker = new AtomicBooleanCircuitBreaker(context.getCairoEngine());
                ((SqlExecutionContextImpl) context).with(breaker);
                try {
                    withQueryEngine(QueryEngine.BATCH, context, () -> {
                        try (
                                RecordCursorFactory factory = compiler.compile(sql, context).getRecordCursorFactory();
                                RecordCursor cursor = factory.getCursor(context)
                        ) {
                            breaker.cancel();
                            assertFails("cancelled by user", cursor);
                        }
                    });
                } finally {
                    ((SqlExecutionContextImpl) context).with(previous);
                }
                assertRows(sql, compiler, context);
            }
            // Independent check on the running sum query (v descending from 200_000 to 1)
            final StringSink runningSumActual = new StringSink();
            withQueryEngine(QueryEngine.BATCH, context, () -> TestUtils.printSql(compiler, context, queries[2], runningSumActual));
            final StringSink runningSumExpected = new StringSink();
            runningSumExpected.put("v\tsum\n");
            for (long v = 200_000; v >= 1; v--) {
                runningSumExpected.put(v).put('\t').put((double) (v * (v + 1) / 2)).put('\n');
            }
            TestUtils.assertEquals(queries[2], runningSumExpected, runningSumActual);
        }, 200_000);
    }

    @Test
    public void testFailuresAreThoseOfLegacy() throws Exception {
        // a value of one row, that of a key, and a result
        final String[][] failing = {
                {"SELECT v, max((CASE WHEN v = 2_500 THEN v * 1_000 ELSE 1 END)::DECIMAL(6, 0)) OVER (PARTITION BY b ORDER BY a) FROM t",
                        "inconvertible value: 2500000 [LONG -> DECIMAL(6,0)]", "CASE"},
                {"SELECT v, max(v) OVER (PARTITION BY (CASE WHEN v = 2_500 THEN v * 1_000 ELSE b END)::DECIMAL(6, 0) ORDER BY a) FROM t",
                        "inconvertible value: 2500000 [LONG -> DECIMAL(6,0)]", "CASE"},
                {"SELECT v, sum((CASE WHEN v < 3 THEN '9' || rpad('', 75, '9') ELSE '1' END)::DECIMAL(76, 0)) OVER (ORDER BY v DESC) FROM t",
                        "sum aggregation failed: an overflow occurred", "::"},
                {"SELECT v, sum((CASE WHEN b = 1 THEN '9' || rpad('', 75, '9') ELSE '1' END)::DECIMAL(76, 0)) OVER (PARTITION BY b) FROM t",
                        "sum aggregation failed: an overflow occurred", "::"}
        };
        assertOnWorkers((compiler, context) -> assertFailures(failing, compiler, context), 5_000);
    }

    /**
     * The first row that fails is one of many morsels, whose partitions the drivers compute one after another or side by side.
     */
    @Test
    public void testFailuresOfStreamsAreThoseOfLegacy() throws Exception {
        final String[][] failing = {
                {"SELECT v, sum((CASE WHEN v > 250_000 THEN '9' || rpad('', 75, '9') ELSE '1' END)::DECIMAL(76, 0)) OVER (PARTITION BY a ORDER BY ts) FROM t",
                        "sum aggregation failed: an overflow occurred", "::"},
                {"SELECT v, max((CASE WHEN v = 200_000 THEN v * 1_000 ELSE 1 END)::DECIMAL(6, 0)) OVER (PARTITION BY b ORDER BY ts) FROM t",
                        "inconvertible value: 200000000 [LONG -> DECIMAL(6,0)]", "CASE"},
                {"SELECT v, count(*) OVER (PARTITION BY (CASE WHEN v = 200_000 THEN v * 1_000 ELSE b END)::DECIMAL(6, 0) ORDER BY ts) FROM t",
                        "inconvertible value: 200000000 [LONG -> DECIMAL(6,0)]", "CASE"},
                {"SELECT max(v), max(x) FROM (SELECT v, max((CASE WHEN v = 200_000 THEN v * 1_000 ELSE 1 END)::DECIMAL(6, 0)) OVER (ORDER BY ts) x FROM t)",
                        "inconvertible value: 200000000 [LONG -> DECIMAL(6,0)]", "CASE"}
        };
        assertOnWorkers((compiler, context) -> {
            for (boolean isSplit : new boolean[]{false, true}) {
                context.getCairoEngine().getBatchTestHooks().setStreamedWindowSplit(isSplit);
                assertFailures(failing, compiler, context);
            }
        }, 300_000);
    }

    @Test
    public void testFewRows() throws Exception {
        assertOnWorkers((compiler, context) -> {
            assertQueries(compiler, context);
            assertIndependentWindowSummary(3_000, compiler, context);
        }, 3_000);
    }

    @Test
    public void testNoRows() throws Exception {
        // the plans may differ, as those of joins depend on the number of rows
        assertOnWorkers((compiler, context) -> {
            for (Query query : QUERIES) {
                assertRows(query.sql, compiler, context);
            }
        }, 0);
    }

    @Test
    public void testPartitionsOfManyParts() throws Exception {
        // with NULL, seven values of b: the largest partitions and the window without a PARTITION BY are cut
        assertOnWorkers((compiler, context) -> {
            assertQueries(compiler, context);
            assertIndependentWindowSummary(300_000, compiler, context);
        }, 300_000);
    }

    @Test
    public void testRunsOutOfMemory() throws Exception {
        // sort-partitioned window (T120: <= MOST_SORTED_VALUES) uses less memory than hash-spread:
        // test OOM across collection, sort, and result stages on both paths
        final String sorted = "SELECT v, w, rank() OVER (PARTITION BY b ORDER BY a), sum(v) OVER () FROM t";
        final String hashed = "SELECT v, w, rank() OVER (PARTITION BY b ORDER BY a), sum(v) OVER (PARTITION BY b ORDER BY a DESC), sum(v) OVER () FROM t";
        assertOnWorkers((compiler, context) -> {
            assertRunsOutOfMemory(sorted, new long[]{1 << 20, 8 << 20, 14 << 20}, compiler, context);
            assertRunsOutOfMemory(hashed, new long[]{1 << 20, 12 << 20, 24 << 20}, compiler, context);
        }, 300_000);
    }

    @Test
    public void testStreamsOfFewPartitionsSideBySide() throws Exception {
        // the partitions go to several lanes after a few morsels, from the states that one lane had until then
        assertOnWorkers((compiler, context) -> {
            context.getCairoEngine().getBatchTestHooks().setStreamedWindowSplit(true);
            for (Stream stream : STREAMS) {
                assertStream(stream.sql, true, compiler, context);
            }
        }, 300_000);
    }

    @Test
    public void testStreamsOfManyPartitionsSideBySide() throws Exception {
        assertOnWorkers((compiler, context) -> {
            for (Stream stream : STREAMS) {
                assertStream(stream.sql, stream.isSplit, compiler, context);
            }
        }, 300_000);
    }

    @Test
    public void testStreamsOfOnePartition() throws Exception {
        // there is nothing to compute side by side
        assertOnWorkers((compiler, context) -> {
            context.getCairoEngine().getBatchTestHooks().setStreamedWindowSplit(true);
            final String sql = "SELECT v, sum(a) OVER (PARTITION BY v < 0 ORDER BY ts), lag(s) OVER (PARTITION BY v < 0 ORDER BY ts) FROM t";
            assertStream(sql, false, compiler, context);
            // Independently verify all 300_000 rows of the single-partition running sum and lag.
            final StringSink expected = new StringSink();
            expected.put("v\tsum\tlag\n");
            long runningA = 0;
            for (long x = 1; x <= 300_000; x++) {
                if (x % 11 != 0) {
                    runningA += (x * 7_919L) % 997L;
                }
                expected.put(x).put('\t').put((double) runningA).put('\t');
                // Column s (CASE over SYMBOL) has type STRING, so lag(s) binds to LagDoubleFunctionFactory.
                if (x > 1 && (x - 1) % 13 != 0) {
                    expected.put((double) ((x - 1) % 5));
                } else {
                    expected.put("null");
                }
                expected.put('\n');
            }
            final StringSink actual = new StringSink();
            withQueryEngine(QueryEngine.BATCH, context, () -> TestUtils.printSql(compiler, context, sql, actual));
            TestUtils.assertEquals(sql, expected, actual);
        }, 300_000);
    }

    @Test
    public void testStreamsAtEveryMemoryLimit() throws Exception {
        // the window is the top of the query, so rows before the limit are out when it ends the query
        final String[] queries = {
                "SELECT v, count(*) OVER (PARTITION BY w ORDER BY ts), sum(v) OVER (PARTITION BY w ORDER BY ts) FROM t",
                "SELECT v, w, sum(v) OVER (PARTITION BY v % 20_000 ORDER BY ts), lag(v) OVER (PARTITION BY v % 20_000 ORDER BY ts) FROM t",
                "SELECT v, sum(v) OVER (PARTITION BY v % 20_000 ORDER BY ts ROWS 9 PRECEDING) FROM t",
        };
        assertOnWorkers((compiler, context) -> {
            for (String isParquet : new String[]{"", "ALTER TABLE t CONVERT PARTITION TO PARQUET WHERE ts > 0"}) {
                if (!isParquet.isEmpty()) {
                    context.getCairoEngine().execute(isParquet, context);
                }
                for (String sql : queries) {
                    final long enough = assertRowsAtEveryLimit(sql, compiler, context);
                    LOG.info().$("enough memory [parquet=").$(!isParquet.isEmpty()).$(", bytes=").$(enough).$(", sql=").$(sql).I$();
                }
            }
        }, 300_000);
    }

    @Test
    public void testStreamsRunOutOfMemory() throws Exception {
        // too little for the batches, for the states of the partitions
        final String sql = "SELECT max(x) FROM (SELECT sum(v) OVER (PARTITION BY v ORDER BY ts) x FROM t)";
        assertOnWorkers((compiler, context) -> {
            assertRunsOutOfMemory(sql, new long[]{1 << 20, 8 << 20}, compiler, context);
            final StringSink actual = new StringSink();
            withQueryEngine(QueryEngine.BATCH, context, () -> TestUtils.printSql(compiler, context, sql, actual));
            TestUtils.assertEquals(sql, "max\n300000.0\n", actual);
        }, 300_000);
    }

    /**
     * Partitions that lttb cuts into ranges, which the drivers share, and whose points sdt follows in several rounds.
     */
    @Test
    public void testSubsampleOfLargePartitions() throws Exception {
        final int rows = 1_200_000;
        final String[] queries = {
                "SELECT ts, d FROM t SUBSAMPLE lttb(d, 500)",
                // whose triangles see each point
                "SELECT count(*), sum(v) FROM (SELECT ts, v, d FROM t SUBSAMPLE lttb(d, 200_000))",
                "SELECT count(*), sum(v) FROM (SELECT ts, v, d FROM t SUBSAMPLE sdt(d, 5.0))",
                "SELECT x, y, count(*), sum(v) FROM (SELECT v, lttb(ts, d, 500) OVER (ORDER BY ts) x, sdt(ts, d, 5.0) OVER (ORDER BY ts) y FROM t) ORDER BY x, y",
                "SELECT b, x, count(*), sum(v), max(r) FROM (SELECT b, v, sdt(ts, d, 5.0) IGNORE NULLS OVER (PARTITION BY b ORDER BY ts) x,"
                        + " row_number() OVER (PARTITION BY b ORDER BY ts) r FROM t) ORDER BY b, x"
        };
        assertOnWorkers((compiler, context) -> {
            for (String sql : queries) {
                assertRows(sql, compiler, context);
            }
            // Independent structural checks on LTTB output size and endpoints
            final StringSink lttb500 = new StringSink();
            withQueryEngine(QueryEngine.BATCH, context, () -> TestUtils.printSql(compiler, context, queries[0], lttb500));
            final String[] lttbLines = lttb500.toString().split("\n");
            Assert.assertEquals(501, lttbLines.length);
            Assert.assertEquals("ts\td", lttbLines[0]);
            Assert.assertEquals("2024-01-01T00:00:00.000000Z\t15.5", lttbLines[1]);
            Assert.assertTrue(lttbLines[500].endsWith("\t" + ((rows * 31L % 301L) / 2.0)));
            // the last call of all follows the rest of the points
            assertCancelledAtEveryCall("SELECT x, count(*) FROM (SELECT sdt(ts, d, 5.0) OVER (ORDER BY ts) x FROM t) ORDER BY x", rows / 65_536 + 2, compiler, context);
        }, rows);
    }

    /**
     * Cancels an execution of {@code sql}, which has one window, at the first call of the window's rounds, one at the
     * second, and so on, until one ends before its call: after at least {@code least} calls.
     */
    private static void assertCancelledAtEveryCall(String sql, int least, SqlCompiler compiler, SqlExecutionContext context) throws Exception {
        final StringSink expected = new StringSink();
        printSerial(sql, compiler, context, expected);
        final SqlExecutionCircuitBreaker previous = context.getCircuitBreaker();
        final AtomicBooleanCircuitBreaker breaker = new AtomicBooleanCircuitBreaker(context.getCairoEngine());
        final AtomicInteger callsLeft = new AtomicInteger();
        context.getCairoEngine().getBatchTestHooks().setMergeObserver((_, _, _) -> {
            if (callsLeft.decrementAndGet() == 0) {
                breaker.cancel();
            }
        });
        ((SqlExecutionContextImpl) context).with(breaker);
        try {
            withQueryEngine(QueryEngine.BATCH, context, () -> {
                try (RecordCursorFactory factory = compiler.compile(sql, context).getRecordCursorFactory()) {
                    int calls = 0;
                    do {
                        callsLeft.set(++calls);
                        breaker.reset();
                        try (RecordCursor cursor = factory.getCursor(context)) {
                            final StringSink rows = new StringSink();
                            CursorPrinter.println(cursor, factory.getMetadata(), rows);
                            TestUtils.assertEquals(expected, rows);
                            Assert.assertTrue("call " + calls, callsLeft.get() > 0);
                        } catch (CairoException e) {
                            Assert.assertTrue(e.getFlyweightMessage().toString(), e.isInterruption());
                        }
                    } while (callsLeft.get() <= 0);
                    Assert.assertTrue("calls=" + calls, calls > least);
                }
            });
        } finally {
            context.getCairoEngine().getBatchTestHooks().setMergeObserver(null);
            ((SqlExecutionContextImpl) context).with(previous);
        }
    }

    private static void assertFails(String message, RecordCursor cursor) {
        final CairoException failure = Assert.assertThrows(message, CairoException.class, () -> {
            while (cursor.hasNext()) {
                Assert.assertNotNull(cursor.getRecord());
            }
        });
        TestUtils.assertContains(failure.getFlyweightMessage(), message);
    }

    private static void assertFailures(String[][] failing, SqlCompiler compiler, SqlExecutionContext context) throws Exception {
        for (String[] testCase : failing) {
            final String sql = testCase[0];
            final String expectedMessage = testCase[1];
            final int expectedPosition = sql.indexOf(testCase[2]);
            Assert.assertTrue("missing token in " + sql, expectedPosition >= 0);

            withQueryEngine(QueryEngine.BATCH, context, () -> {
                final Throwable parallelFailure = Assert.assertThrows(sql, Throwable.class, () -> TestUtils.printSql(compiler, context, sql, new StringSink()));
                Assert.assertTrue(sql + ": " + parallelFailure, parallelFailure instanceof FlyweightMessageContainer);
                final FlyweightMessageContainer parallel = (FlyweightMessageContainer) parallelFailure;
                TestUtils.assertEquals(sql, expectedMessage, parallel.getFlyweightMessage());
                Assert.assertEquals(sql, expectedPosition, parallel.getPosition());
            });

            final Throwable serialFailure = Assert.assertThrows(sql, Throwable.class, () -> printSerial(sql, compiler, context, new StringSink()));
            Assert.assertTrue(sql + ": " + serialFailure, serialFailure instanceof FlyweightMessageContainer);
            final FlyweightMessageContainer serial = (FlyweightMessageContainer) serialFailure;
            TestUtils.assertEquals(sql, expectedMessage, serial.getFlyweightMessage());
            Assert.assertEquals(sql, expectedPosition, serial.getPosition());
        }
    }

    private static void assertIndependentWindowSummary(int rows, SqlCompiler compiler, SqlExecutionContext context) throws Exception {
        final long expectedSumV = (long) rows * (rows + 1) / 2;
        final long[] lastVByB = new long[7];
        long maxLagV = 0;
        for (long x = 1; x <= rows; x++) {
            final int b = x % 5 == 0 ? 1 : (int) (x % 7);
            if (lastVByB[b] > maxLagV) {
                maxLagV = lastVByB[b];
            }
            lastVByB[b] = x;
        }
        final String summarySql = "SELECT sum(x), max(y) FROM (SELECT max(v) OVER (ORDER BY ts) x, lag(v) OVER (PARTITION BY b ORDER BY ts) y FROM t)";
        final StringSink actual = new StringSink();
        withQueryEngine(QueryEngine.BATCH, context, () -> TestUtils.printSql(compiler, context, summarySql, actual));
        TestUtils.assertEquals(summarySql, "sum\tmax\n" + expectedSumV + '\t' + maxLagV + '\n', actual);

        double maxD = Double.NEGATIVE_INFINITY;
        for (long x = 1; x <= rows; x++) {
            if (x % 19 != 0) {
                final double d = (x * 31L % 301L) / 2.0;
                if (d > maxD) {
                    maxD = d;
                }
            }
        }
        final long countA = rows - rows / 11;
        final String overAllSql = "SELECT v, max(d) OVER (), min(v) OVER (), sum(v) OVER (), count(a) OVER () FROM t ORDER BY v LIMIT 3";
        final StringSink overAllActual = new StringSink();
        withQueryEngine(QueryEngine.BATCH, context, () -> TestUtils.printSql(compiler, context, overAllSql, overAllActual));
        final StringSink overAllExpected = new StringSink();
        overAllExpected.put("v\tmax\tmin\tsum\tcount\n");
        for (int v = 1; v <= 3; v++) {
            overAllExpected.put(v).put('\t').put(maxD).put("\t1\t").put((double) expectedSumV).put('\t').put(countA).put('\n');
        }
        TestUtils.assertEquals(overAllSql, overAllExpected, overAllActual);
    }

    private static void assertOnWorkers(Queries queries, int rows) throws Exception {
        assertMemoryLeak(() -> {
            final TestWorkerPool pool = new TestWorkerPool("window-in-parallel", 4, Metrics.DISABLED, WorkerPoolMode.FIBER_HOST);
            TestUtils.execute(pool, (engine, compiler, context) -> {
                // the drivers of a few rows show what those of many do
                engine.getBatchTestHooks().setSmallDataShared(true);
                engine.execute("CREATE TABLE t AS (SELECT timestamp_sequence('2024-01-01', 700_000) ts,"
                        + " CASE WHEN x % 11 = 0 THEN NULL ELSE (x * 7_919 % 997)::INT END a, CASE WHEN x % 5 = 0 THEN 1 ELSE (x % 7)::INT END b, x v,"
                        + " CASE WHEN x % 13 = 0 THEN NULL ELSE (x % 5)::SYMBOL END s, CASE WHEN x % 17 = 0 THEN NULL ELSE 'a longer text ' || (x % 401) END::VARCHAR w,"
                        + " CASE WHEN x % 19 = 0 THEN NULL ELSE (x * 31 % 301) / 2.0 END d, to_uuid(x % 101, 1) u"
                        + " FROM long_sequence(" + rows + ")) TIMESTAMP(ts) PARTITION BY DAY", context);
                engine.execute("CREATE TABLE r AS (SELECT x::INT k, (x % 9)::INT n FROM long_sequence(1_500))", context);
                queries.run(compiler, context);
            }, configuration, LOG);
        });
    }

    private static void assertPlan(Query query, SqlCompiler compiler, SqlExecutionContext context) throws Exception {
        final StringSink sink = new StringSink();
        withQueryEngine(QueryEngine.BATCH, context, () -> TestUtils.printSql(compiler, context, "EXPLAIN " + query.sql, sink));
        final String plan = sink.toString();
        final String message = query.sql + '\n' + plan;
        Assert.assertEquals(message, query.whole, plan.lines().filter(line -> line.endsWith(WHOLE_PARTITIONS_NOTE)).count());
        Assert.assertEquals(message, query.kept + query.whole, plan.lines().filter(line -> line.contains(KEPT)).count());
        Assert.assertEquals(message, query.kept + query.whole, plan.lines().filter(line -> line.matches(".*" + KEPT + " *\\| *\\| *4 \\|.*")).count());
    }

    private static void assertQueries(SqlCompiler compiler, SqlExecutionContext context) throws Exception {
        for (Query query : QUERIES) {
            assertPlan(query, compiler, context);
            assertRows(query.sql, compiler, context);
        }
    }

    /**
     * Checks that two executions of one parallel plan of {@code sql} match single-driver serial execution on BATCH.
     */
    private static void assertRows(String sql, SqlCompiler compiler, SqlExecutionContext context) throws Exception {
        final StringSink expected = new StringSink();
        printSerial(sql, compiler, context, expected);
        final StringSink rows = new StringSink();
        withQueryEngine(QueryEngine.BATCH, context, () -> {
            try (RecordCursorFactory factory = compiler.compile(sql, context).getRecordCursorFactory()) {
                for (int i = 0; i < 2; i++) {
                    try (RecordCursor cursor = factory.getCursor(context)) {
                        CursorPrinter.println(cursor, factory.getMetadata(), rows);
                        TestUtils.assertEquals(sql, expected, rows);
                    }
                }
            }
        });
    }

    private static void assertRunsOutOfMemory(String sql, long[] limits, SqlCompiler compiler, SqlExecutionContext context) throws Exception {
        withQueryEngine(QueryEngine.BATCH, context, () -> {
            for (long limit : limits) {
                setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, limit);
                try (
                        RecordCursorFactory factory = compiler.compile(sql, context).getRecordCursorFactory();
                        RecordCursor cursor = factory.getCursor(context)
                ) {
                    assertFails("query memory limit exceeded", cursor);
                } finally {
                    setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 0);
                }
            }
        });
        assertRows(sql, compiler, context);
    }

    /**
     * Runs {@code sql} at one memory limit after another: each run returns the serial baseline rows, or as many of them
     * as came before the limit ended it. Returns the least limit from which on all runs return all rows.
     */
    private static long assertRowsAtEveryLimit(String sql, SqlCompiler compiler, SqlExecutionContext context) throws Exception {
        final StringSink expected = new StringSink();
        printSerial(sql, compiler, context, expected);
        final StringSink rows = new StringSink();
        final long[] enough = new long[1];
        withQueryEngine(QueryEngine.BATCH, context, () -> {
            try (RecordCursorFactory factory = compiler.compile(sql, context).getRecordCursorFactory()) {
                for (long limit = 1 << 20; limit < 256 << 20; limit += limit / 4) {
                    setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, limit);
                    rows.clear();
                    CursorPrinter.println(factory.getMetadata(), rows);
                    boolean isEnough = false;
                    try (RecordCursor cursor = factory.getCursor(context)) {
                        while (cursor.hasNext()) {
                            CursorPrinter.println(cursor.getRecord(), factory.getMetadata(), rows);
                        }
                        isEnough = true;
                    } catch (CairoException e) {
                        TestUtils.assertContains(e.getFlyweightMessage(), "query memory limit exceeded");
                    }
                    final String message = sql + " with " + limit + " bytes, all rows: " + isEnough;
                    Assert.assertTrue(message, isEnough ? Chars.equals(expected, rows) : Chars.startsWith(expected, rows));
                    enough[0] = !isEnough ? 0 : enough[0] == 0 ? limit : enough[0];
                }
            } finally {
                setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 0);
            }
        });
        Assert.assertTrue(sql, enough[0] > 0);
        return enough[0];
    }

    private static void assertStream(String sql, boolean isSplit, SqlCompiler compiler, SqlExecutionContext context) throws Exception {
        assertRows(sql, compiler, context);
        final StringSink sink = new StringSink();
        withQueryEngine(QueryEngine.BATCH, context, () -> TestUtils.printSql(compiler, context, "EXPLAIN ANALYZE " + sql, sink));
        TestUtils.assertContains(sink, isSplit ? "computed partitions side by side" : "computed one part of its input at a time");
    }

    /**
     * Runs {@code sql} on a single-driver serial BATCH context with parallel window hooks disabled.
     */
    private static void printSerial(String sql, SqlCompiler compiler, SqlExecutionContext context, StringSink sink) throws Exception {
        final BatchTestHooks hooks = context.getCairoEngine().getBatchTestHooks();
        final boolean prevShared = hooks.isSmallDataShared();
        final boolean prevSplit = hooks.isStreamedWindowSplit();
        hooks.setSmallDataShared(false);
        hooks.setStreamedWindowSplit(false);
        try (SqlExecutionContextImpl serial = new SqlExecutionContextImpl(context.getCairoEngine(), 0)) {
            serial.with(context.getSecurityContext(), context.getBindVariableService(), null, -1, SqlExecutionCircuitBreaker.NOOP_CIRCUIT_BREAKER);
            serial.setQueryEngine(QueryEngine.BATCH);
            TestUtils.printSql(compiler, serial, sql, sink);
        } finally {
            hooks.setSmallDataShared(prevShared);
            hooks.setStreamedWindowSplit(prevSplit);
        }
    }

    @FunctionalInterface
    private interface Queries {
        void run(SqlCompiler compiler, SqlExecutionContext context) throws Exception;
    }

    /**
     * {@code kept}: the windows of its plan that keep their rows. {@code whole}: those that compute whole partitions in the
     * drivers of their input.
     */
    private record Query(int kept, int whole, String sql) {
    }

    /**
     * {@code isSplit}: whether the drivers compute different partitions side by side.
     */
    private record Stream(boolean isSplit, String sql) {
    }
}
