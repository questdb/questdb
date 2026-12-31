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
import io.questdb.cairo.MicrosTimestampDriver;
import io.questdb.cairo.TableReader;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.cutlass.qwp.codec.QwpEgressColumnDef;
import io.questdb.cutlass.qwp.codec.QwpEgressConnSymbolDict;
import io.questdb.cutlass.qwp.codec.QwpResultBatchBuffer;
import io.questdb.griffin.QueryEngine;
import io.questdb.griffin.SqlCompiler;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.batch.ResultBatch;
import io.questdb.griffin.engine.functions.test.TestLatchedCounterFunctionFactory;
import io.questdb.mp.WorkerPoolMode;
import io.questdb.std.MemoryTracker;
import io.questdb.std.MemoryTrackerWorkload;
import io.questdb.std.Numbers;
import io.questdb.std.ObjList;
import io.questdb.std.datetime.microtime.MicrosFormatUtils;
import io.questdb.std.str.StringSink;
import io.questdb.test.AbstractCairoTest;
import io.questdb.test.mp.TestWorkerPool;
import io.questdb.test.tools.TestUtils;
import org.junit.Assert;
import org.junit.Test;

import java.time.DayOfWeek;
import java.time.Instant;
import java.time.LocalDate;
import java.time.ZoneId;
import java.time.temporal.TemporalAdjusters;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;

/**
 * Deterministic tests covering M2 correctness, optimizer, QWP, and
 * execution-pool improvements (Items 1-15).
 */
public class BatchM2OptimiserAndExecutionTest extends AbstractCairoTest {

    @Test
    public void testBatchExecutionPoolConcurrentCursorsAndReuse() throws Exception {
        assertMemoryLeak(() -> {
            execute("""
                    CREATE TABLE pool_t AS (
                        SELECT x, ('s' || (x % 8))::SYMBOL sym,
                               ('2024-01-01'::TIMESTAMP + x * 1_000_000L)::TIMESTAMP ts
                        FROM long_sequence(2_000)
                    ) TIMESTAMP(ts) PARTITION BY DAY""");
            final String sql = "SELECT sym, count() c, sum(x) s FROM pool_t GROUP BY sym ORDER BY sym";
            final long[] counts = new long[8];
            final long[] sums = new long[8];
            for (long x = 1; x <= 2_000; x++) {
                int bucket = (int) (x % 8);
                counts[bucket]++;
                sums[bucket] += x;
            }
            final StringSink expSink = new StringSink();
            expSink.put("sym\tc\ts\n");
            for (int i = 0; i < 8; i++) {
                expSink.put('s').put(i).put('\t').put(counts[i]).put('\t').put(sums[i]).put('\n');
            }
            final String expected = expSink.toString();

            final QueryEngine prev = sqlExecutionContext.getQueryEngine();
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            try (RecordCursorFactory factory = select(sql)) {
                final int concurrent = 8;
                final ObjList<RecordCursor> cursors = new ObjList<>(concurrent);
                final StringSink sink = new StringSink();
                try {
                    for (int round = 0; round < 2; round++) {
                        cursors.clear();
                        for (int i = 0; i < concurrent; i++) {
                            cursors.add(factory.getCursor(sqlExecutionContext));
                        }
                        for (int i = 0; i < concurrent; i++) {
                            sink.clear();
                            CursorPrinter.println(cursors.getQuick(i), factory.getMetadata(), sink);
                            TestUtils.assertEquals("round=" + round + " cursor=" + i, expected, sink);
                        }
                        for (int i = 0; i < concurrent; i++) {
                            cursors.getQuick(i).close();
                        }
                        cursors.clear();
                    }
                } finally {
                    for (int i = 0, n = cursors.size(); i < n; i++) {
                        cursors.getQuick(i).close();
                    }
                }
            } finally {
                sqlExecutionContext.setQueryEngine(prev);
            }
        });
    }

    @Test
    public void testDesignatedTimestampEndpointsMultiAggregate() throws Exception {
        assertMemoryLeak(() -> {
            execute("""
                    CREATE TABLE ts_ep (
                        ts TIMESTAMP,
                        v LONG
                    ) TIMESTAMP(ts) PARTITION BY DAY""");

            final String[] queries = {
                    "SELECT max(ts), min(ts) FROM ts_ep",
                    "SELECT max(ts), count() FROM ts_ep",
                    "SELECT min(ts), max(ts), first(ts), last(ts), count() FROM ts_ep",
                    "SELECT max(ts), min(ts) FROM ts_ep WHERE ts BETWEEN '2024-01-01T12:00:00Z' AND '2024-01-03T12:00:00Z'",
                    "SELECT max(ts), min(ts), count() FROM ts_ep WHERE ts > '2024-01-02T00:00:00Z'"
            };

            // 1. Empty table
            assertBatchResult(queries[0], "max\tmin\n\t\n");
            assertBatchResult(queries[1], "max\tcount\n\t0\n");
            assertBatchResult(queries[2], "min\tmax\tfirst\tlast\tcount\n\t\t\t\t0\n");
            assertBatchResult(queries[3], "max\tmin\n\t\n");
            assertBatchResult(queries[4], "max\tmin\tcount\n\t\t0\n");

            // 2. Single row
            execute("INSERT INTO ts_ep VALUES ('2024-01-01T00:00:00.000000Z', 1)");
            assertBatchResult(queries[0], "max\tmin\n2024-01-01T00:00:00.000000Z\t2024-01-01T00:00:00.000000Z\n");
            assertBatchResult(queries[1], "max\tcount\n2024-01-01T00:00:00.000000Z\t1\n");
            assertBatchResult(
                    queries[2],
                    "min\tmax\tfirst\tlast\tcount\n2024-01-01T00:00:00.000000Z\t2024-01-01T00:00:00.000000Z\t2024-01-01T00:00:00.000000Z\t2024-01-01T00:00:00.000000Z\t1\n"
            );
            assertBatchResult(queries[3], "max\tmin\n\t\n");
            assertBatchResult(queries[4], "max\tmin\tcount\n\t\t0\n");

            // 3. Multi-partition mixed native + Parquet
            execute("""
                    INSERT INTO ts_ep
                    SELECT ('2024-01-01T01:00:00Z'::TIMESTAMP + x * 600_000_000L)::TIMESTAMP, x
                    FROM long_sequence(600)""");
            execute("ALTER TABLE ts_ep CONVERT PARTITION TO PARQUET LIST '2024-01-01', '2024-01-02'");
            assertBatchResult(queries[0], "max\tmin\n2024-01-05T05:00:00.000000Z\t2024-01-01T00:00:00.000000Z\n");
            assertBatchResult(queries[1], "max\tcount\n2024-01-05T05:00:00.000000Z\t601\n");
            assertBatchResult(
                    queries[2],
                    "min\tmax\tfirst\tlast\tcount\n2024-01-01T00:00:00.000000Z\t2024-01-05T05:00:00.000000Z\t2024-01-01T00:00:00.000000Z\t2024-01-05T05:00:00.000000Z\t601\n"
            );
            assertBatchResult(queries[3], "max\tmin\n2024-01-03T12:00:00.000000Z\t2024-01-01T12:00:00.000000Z\n");
            assertBatchResult(queries[4], "max\tmin\tcount\n2024-01-05T05:00:00.000000Z\t2024-01-02T00:10:00.000000Z\t462\n");

            // 4. Prepared factory reuse across INSERT + toTop()
            final QueryEngine prev = sqlExecutionContext.getQueryEngine();
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            try (RecordCursorFactory f = select("SELECT max(ts), min(ts), count() FROM ts_ep")) {
                final String expected1 = "max\tmin\tcount\n2024-01-05T05:00:00.000000Z\t2024-01-01T00:00:00.000000Z\t601\n";
                final StringSink sink = new StringSink();
                try (RecordCursor c = f.getCursor(sqlExecutionContext)) {
                    CursorPrinter.println(c, f.getMetadata(), sink);
                    TestUtils.assertEquals(expected1, sink);
                    sink.clear();
                    c.toTop();
                    CursorPrinter.println(c, f.getMetadata(), sink);
                    TestUtils.assertEquals(expected1, sink);
                }
                execute("INSERT INTO ts_ep VALUES ('2024-01-10T00:00:00.000000Z', 999)");
                final String expected2 = "max\tmin\tcount\n2024-01-10T00:00:00.000000Z\t2024-01-01T00:00:00.000000Z\t602\n";
                try (RecordCursor c = f.getCursor(sqlExecutionContext)) {
                    sink.clear();
                    CursorPrinter.println(c, f.getMetadata(), sink);
                    TestUtils.assertEquals(expected2, sink);
                }
            } finally {
                sqlExecutionContext.setQueryEngine(prev);
            }
        });
    }

    @Test
    public void testH1HintedLeadingBuildSideUnderStreamGroupByAndDistinct() throws Exception {
        assertMemoryLeak(() -> {
            execute("""
                    CREATE TABLE t2 AS (
                        SELECT ('s' || (x % 3))::SYMBOL s, x y,
                               ('2024-01-01'::TIMESTAMP + x * 1_000_000L)::TIMESTAMP ts
                        FROM long_sequence(6)
                    ) TIMESTAMP(ts) PARTITION BY DAY""");
            execute("""
                    CREATE TABLE t5 AS (
                        SELECT ('s' || (x % 3))::SYMBOL s, x y,
                               ('2024-01-01'::TIMESTAMP + x * 1_000_000L)::TIMESTAMP ts
                        FROM long_sequence(40)
                    ) TIMESTAMP(ts) PARTITION BY DAY""");

            final long baseTs = MicrosFormatUtils.parseTimestamp("2024-01-01T00:00:00.000000Z");
            final StringSink expQ1 = new StringSink();
            expQ1.put("ts\n");
            final StringSink expDistinct = new StringSink();
            expDistinct.put("ts\ty\n");
            final StringSink expGrouped = new StringSink();
            expGrouped.put("ts\tc\n");
            for (int ax = 1; ax <= 6; ax++) {
                final long ts = baseTs + ax * 1_000_000L;
                MicrosTimestampDriver.INSTANCE.append(expQ1, ts);
                expQ1.put('\n');
                int matchCount = 0;
                for (int bx = 1; bx <= 40; bx++) {
                    if (bx % 3 == ax % 3) {
                        MicrosTimestampDriver.INSTANCE.append(expDistinct, ts);
                        expDistinct.put('\t').put(bx).put('\n');
                        matchCount++;
                    }
                }
                MicrosTimestampDriver.INSTANCE.append(expGrouped, ts);
                expGrouped.put('\t').put(matchCount).put('\n');
            }

            // Exact H1 reproducer (no ORDER BY): must compile and return exact timestamp set
            final String q1 = "SELECT /*+ leading(a b) */ a.ts FROM t2 a JOIN t5 b ON a.s = b.s GROUP BY a.ts";
            assertBatchResult("SELECT ts FROM (" + q1 + ") ORDER BY ts", expQ1.toString());
            Assert.assertEquals(7, runBatch(q1).split("\n").length);
            assertBatchResult(
                    "SELECT /*+ leading(a b) */ DISTINCT a.ts, b.y FROM t2 a JOIN t5 b ON a.s = b.s ORDER BY a.ts, b.y",
                    expDistinct.toString()
            );
            assertBatchResult(
                    "SELECT ts, c FROM (SELECT /*+ leading(a b) */ a.ts, count() c FROM t2 a JOIN t5 b ON a.s = b.s GROUP BY a.ts) ORDER BY ts",
                    expGrouped.toString()
            );
        });
    }

    @Test
    public void testH5KeyFilterAboveKeyedFillPreservesEmptyBucketsAndLegacyUntouched() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE u3 (ts TIMESTAMP, b LONG, s SYMBOL) TIMESTAMP(ts) PARTITION BY DAY");
            execute("""
                    INSERT INTO u3 VALUES
                    ('2024-01-01T00:00:00.000000Z', 10, 'B'),
                    ('2024-01-01T00:10:00.000000Z', 20, 'A'),
                    ('2024-01-01T00:20:00.000000Z', 30, 'A'),
                    ('2024-01-01T01:00:00.000000Z', 40, 'B')""");

            // Independent oracle: full 7 buckets (00:00 .. 01:00 every 10m) for key 'A'
            for (String fill : new String[]{"FILL(0)", "FILL(NULL)", "FILL(PREV)", "FILL(LINEAR)"}) {
                final String q = "SELECT count() FROM (SELECT ts, sum(b) b, s FROM u3 SAMPLE BY 10m " + fill + ") WHERE s = 'A'";
                final String oracle = runBatch(
                        "SELECT count() FROM (SELECT ts, sum(b) b, s FROM u3 SAMPLE BY 10m " + fill + ") WHERE s || '' = 'A'"
                );
                TestUtils.assertEquals("BATCH must preserve all 7 buckets for " + fill, oracle, runBatch(q));
                TestUtils.assertEquals("BATCH bucket count must be 7 for " + fill, "count\n7\n", runBatch(q));
            }

            // With explicit timestamp FROM and TO fixing the range, filter pushes below FILL and returns all 7 buckets
            final String boundedTs = "SELECT count() FROM (SELECT ts, sum(b) b, s FROM u3 SAMPLE BY 10m FROM '2024-01-01T00:00:00Z'::TIMESTAMP TO '2024-01-01T01:10:00Z'::TIMESTAMP FILL(0)) WHERE s = 'A'";
            TestUtils.assertEquals("count\n7\n", runBatch(boundedTs));

            // H1: string TO '-9223372036854775808' parses to LONG_NULL at runtime and must NOT push filter below FILL
            final String minLongTo = "SELECT count() FROM (SELECT ts, sum(b) b, s FROM u3 SAMPLE BY 10m FROM '2024-01-01T00:00:00Z' TO '-9223372036854775808' FILL(0)) WHERE s = 'A'";
            final String minLongOracle = runBatch(
                    "SELECT count() FROM (SELECT ts, sum(b) b, s FROM u3 SAMPLE BY 10m FROM '2024-01-01T00:00:00Z' TO '-9223372036854775808' FILL(0)) WHERE s || '' = 'A'"
            );
            TestUtils.assertEquals("string TO min-long must preserve buckets", minLongOracle, runBatch(minLongTo));

            // H1: zoned FILL (DST or positive offset) must NOT push filter below FILL
            execute("CREATE TABLE u3_tz (ts TIMESTAMP, b LONG, s SYMBOL) TIMESTAMP(ts) PARTITION BY DAY");
            execute("""
                    INSERT INTO u3_tz VALUES
                    ('2024-03-09T04:00:00.000000Z', 10, 'B'),
                    ('2024-03-10T12:00:00.000000Z', 20, 'A'),
                    ('2024-03-12T12:00:00.000000Z', 40, 'B')""");
            for (String tz : new String[]{"America/New_York", "+02:00"}) {
                final String tzSql = "SELECT ts, b, s FROM (SELECT ts, sum(b) b, s FROM u3_tz SAMPLE BY 1d "
                        + "FROM '2024-03-09T00:00:00Z'::TIMESTAMP TO '2024-03-13T00:00:00Z'::TIMESTAMP "
                        + "FILL(0) ALIGN TO CALENDAR TIME ZONE '" + tz + "') WHERE s = 'A' ORDER BY ts";
                final String tzOracle = runBatch(
                        "SELECT ts, b, s FROM (SELECT ts, sum(b) b, s FROM u3_tz SAMPLE BY 1d "
                                + "FROM '2024-03-09T00:00:00Z'::TIMESTAMP TO '2024-03-13T00:00:00Z'::TIMESTAMP "
                                + "FILL(0) ALIGN TO CALENDAR TIME ZONE '" + tz + "') WHERE s || '' = 'A' ORDER BY ts"
                );
                final String tzActual = runBatch(tzSql);
                TestUtils.assertEquals("zoned FILL must preserve buckets for " + tz, tzOracle, tzActual);
                TestUtils.assertContains(tzActual, "\t20\tA\n");
                Assert.assertTrue("zoned FILL must include empty buckets for " + tz, tzActual.split("\n").length >= 5);
            }
        });
    }

    @Test
    public void testIntervalScanExactSizeSingleDriverLeadAndJoinBuildSide() throws Exception {
        assertMemoryLeak(() -> {
            final TestWorkerPool workerPool = new TestWorkerPool("m2-iv", 4, Metrics.DISABLED, WorkerPoolMode.FIBER_HOST);
            TestUtils.execute(workerPool, (e, compiler, ctx) -> {
                e.execute("""
                        CREATE TABLE iv_a AS (
                            SELECT x, (x % 50)::INT k,
                                   ('2024-01-01'::TIMESTAMP + (x - 1) * 60_000_000L)::TIMESTAMP ts
                            FROM long_sequence(10_000)
                        ) TIMESTAMP(ts) PARTITION BY DAY""", ctx);
                e.execute("""
                        CREATE TABLE iv_b AS (
                            SELECT x, (x % 50)::INT k,
                                   ('2024-01-01'::TIMESTAMP + (x - 1) * 60_000_000L)::TIMESTAMP ts
                            FROM long_sequence(10_000)
                        ) TIMESTAMP(ts) PARTITION BY DAY""", ctx);

                final StringSink expSlice = new StringSink();
                expSlice.put("x\tk\n");
                for (int x = 3181; x <= 3192; x++) {
                    expSlice.put(x).put('\t').put(x % 50).put('\n');
                }
                final long multiPartCount = 6481L - 721L + 1L;
                final long multiPartSum = (721L + 6481L) * multiPartCount / 2L;

                // 1-row point lookup
                assertBatchResult(
                        compiler,
                        ctx,
                        "SELECT x, k, ts FROM iv_a WHERE ts = '2024-01-03T05:00:00.000000Z'",
                        "x\tk\tts\n3181\t31\t2024-01-03T05:00:00.000000Z\n"
                );
                // 12-row interval slice
                assertBatchResult(
                        compiler,
                        ctx,
                        "SELECT x, k FROM iv_a WHERE ts BETWEEN '2024-01-03T05:00:00Z' AND '2024-01-03T05:11:00Z'",
                        expSlice.toString()
                );
                // Empty interval
                assertBatchResult(
                        compiler,
                        ctx,
                        "SELECT count() FROM iv_a WHERE ts BETWEEN '2025-01-01T00:00:00Z' AND '2025-01-02T00:00:00Z'",
                        "count\n0\n"
                );
                // Multi-partition interval spanning partial first/last + full middle partitions
                assertBatchResult(
                        compiler,
                        ctx,
                        "SELECT count(), sum(x) FROM iv_a WHERE ts BETWEEN '2024-01-01T12:00:00Z' AND '2024-01-05T12:00:00Z'",
                        "count\tsum\n" + multiPartCount + "\t" + multiPartSum + "\n"
                );
                // Interval on both sides of join: small side (100 rows) vs large side (5,000 rows)
                assertBatchResult(
                        compiler,
                        ctx,
                        """
                                SELECT count(), sum(a.x + b.x)
                                FROM iv_a a JOIN iv_b b ON a.k = b.k
                                WHERE a.ts BETWEEN '2024-01-02T00:00:00Z' AND '2024-01-02T01:39:00Z'
                                  AND b.ts BETWEEN '2024-01-01T00:00:00Z' AND '2024-01-04T11:19:00Z'""",
                        expectedIvJoinCountSum(1441, 1540, 1, 5000)
                );
                // parallel(1) with interval build side
                assertBatchResult(
                        compiler,
                        ctx,
                        """
                                SELECT /*+ parallel(1) */ count(), sum(a.x + b.x)
                                FROM iv_a a JOIN iv_b b ON a.k = b.k
                                WHERE a.ts BETWEEN '2024-01-01T00:00:00Z' AND '2024-01-04T00:00:00Z'
                                  AND b.ts BETWEEN '2024-01-02T00:00:00Z' AND '2024-01-02T00:30:00Z'""",
                        expectedIvJoinCountSum(1, 4321, 1441, 1471)
                );
            }, configuration, LOG);
        });
    }

    @Test
    public void testLatestOnRareSymbolFilterAndMissingSymbolEarlyExit() throws Exception {
        assertMemoryLeak(() -> {
            execute("""
                    CREATE TABLE sym_t AS (
                        SELECT CASE WHEN x % 50 = 0 THEN NULL ELSE ('s' || (x % 20)) END::SYMBOL sym,
                               x v,
                               ('2024-01-01'::TIMESTAMP + x * 1_000_000L)::TIMESTAMP ts
                        FROM long_sequence(2_000)
                    ) TIMESTAMP(ts) PARTITION BY DAY""");

            // LATEST ON with rare symbol filter
            assertBatchResult(
                    "SELECT sym, v, ts FROM sym_t WHERE sym = 's7' LATEST ON ts PARTITION BY sym",
                    "sym\tv\tts\ns7\t1987\t2024-01-01T00:33:07.000000Z\n"
            );
            assertBatchResult(
                    "SELECT sym, v, ts FROM sym_t WHERE sym IN ('s7', 's13') LATEST ON ts PARTITION BY sym ORDER BY sym",
                    """
                            sym\tv\tts
                            s13\t1993\t2024-01-01T00:33:13.000000Z
                            s7\t1987\t2024-01-01T00:33:07.000000Z
                            """
            );
            assertBatchResult(
                    "SELECT sym, v, ts FROM sym_t WHERE sym = 'nosuch' LATEST ON ts PARTITION BY sym",
                    "sym\tv\tts\n"
            );

            // Missing symbol short-circuit, IS NULL, !=, and bind-variable re-check
            assertBatchResult("SELECT count() FROM sym_t WHERE sym = 'nosuch'", "count\n0\n");
            assertBatchResult("SELECT count() FROM sym_t WHERE sym IN ('no1', 'no2')", "count\n0\n");
            assertBatchResult("SELECT count() FROM sym_t WHERE sym != 'nosuch'", "count\n2000\n");
            assertBatchResult("SELECT count() FROM sym_t WHERE sym IS NULL", "count\n40\n");

            // Bind variable re-evaluation across missing -> present -> missing, and after INSERT adds symbol
            final QueryEngine prev = sqlExecutionContext.getQueryEngine();
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            try (RecordCursorFactory f = select("SELECT count() FROM sym_t WHERE sym = $1")) {
                final StringSink sink = new StringSink();
                bindVariableService.clear();
                bindVariableService.setStr(0, "nosuch");
                try (RecordCursor c = f.getCursor(sqlExecutionContext)) {
                    CursorPrinter.println(c, f.getMetadata(), sink);
                    TestUtils.assertEquals("count\n0\n", sink);
                }
                bindVariableService.setStr(0, "s7");
                try (RecordCursor c = f.getCursor(sqlExecutionContext)) {
                    sink.clear();
                    CursorPrinter.println(c, f.getMetadata(), sink);
                    TestUtils.assertEquals("count\n100\n", sink);
                }
                execute("INSERT INTO sym_t VALUES ('nosuch', 9999, '2024-01-05T00:00:00.000000Z')");
                bindVariableService.setStr(0, "nosuch");
                try (RecordCursor c = f.getCursor(sqlExecutionContext)) {
                    sink.clear();
                    CursorPrinter.println(c, f.getMetadata(), sink);
                    TestUtils.assertEquals("count\n1\n", sink);
                }
            } finally {
                sqlExecutionContext.setQueryEngine(prev);
            }
        });
    }

    @Test
    public void testQwpSymbolBulkAppendAndSelectedGather() throws Exception {
        assertMemoryLeak(() -> {
            execute("""
                    CREATE TABLE qwp_sym AS (
                        SELECT x,
                               CASE WHEN x % 17 = 0 THEN NULL ELSE ('sym_' || (x % 13)) END::SYMBOL s1,
                               ('tag_' || (x % 7))::SYMBOL s2,
                               (x * 1.5)::DOUBLE d,
                               ('2024-01-01'::TIMESTAMP + x * 1_000_000L)::TIMESTAMP ts
                        FROM long_sequence(500)
                    ) TIMESTAMP(ts) PARTITION BY DAY""");

            final String[] queries = {
                    "SELECT x, s1, s2, d, ts FROM qwp_sym",
                    "SELECT x, s1, s2, d, ts FROM qwp_sym WHERE x % 3 = 0",
                    "SELECT x, s1, s2, d, ts FROM qwp_sym ORDER BY ts DESC"
            };
            final QueryEngine prev = sqlExecutionContext.getQueryEngine();
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            try {
                for (String sql : queries) {
                    try (RecordCursorFactory factory = select(sql);
                         RecordCursor cursor = factory.getCursor(sqlExecutionContext);
                         QwpEgressConnSymbolDict connDict = new QwpEgressConnSymbolDict();
                         QwpResultBatchBuffer buf = new QwpResultBatchBuffer()) {
                        final ObjList<QwpEgressColumnDef> cols = new ObjList<>();
                        for (int i = 0, n = factory.getMetadata().getColumnCount(); i < n; i++) {
                            final QwpEgressColumnDef def = new QwpEgressColumnDef();
                            def.of(factory.getMetadata().getColumnName(i), factory.getMetadata().getColumnType(i));
                            cols.add(def);
                        }
                        final ResultBatch batch = ResultBatch.of(cursor);
                        Assert.assertNotNull(batch);
                        int totalRows = 0;
                        while (batch.poll() == ResultBatch.Status.READY) {
                            final int remaining = batch.remaining();
                            if (remaining == 0) {
                                continue;
                            }
                            buf.beginBatch(cols, cursor, connDict);
                            final int appended = buf.appendBatch(batch, remaining, Integer.MAX_VALUE);
                            Assert.assertEquals(remaining, appended);
                            totalRows += appended;
                        }
                        final int expectedRows = sql.contains("x % 3 = 0") ? 166 : 500;
                        Assert.assertEquals(sql, expectedRows, totalRows);
                        Assert.assertTrue("connection dict must contain symbols", connDict.size() >= 19);
                    }
                }
            } finally {
                sqlExecutionContext.setQueryEngine(prev);
            }
        });
    }

    @Test
    public void testRankedWindowTopNUnpartitionedAndPartitioned() throws Exception {
        assertMemoryLeak(() -> {
            execute("""
                    CREATE TABLE win_t AS (
                        SELECT CASE WHEN x % 19 = 0 THEN NULL ELSE ('s' || (x % 7)) END::SYMBOL sym,
                               (x * 37 % 101)::DOUBLE price,
                               x id,
                               ('2024-01-01'::TIMESTAMP + (x / 2) * 1_000_000L)::TIMESTAMP ts
                        FROM long_sequence(500)
                    ) TIMESTAMP(ts) PARTITION BY DAY""");

            // Unpartitioned Top-K rewrite
            final List<long[]> winRows = new ArrayList<>(500);
            for (long x = 1; x <= 500; x++) {
                winRows.add(new long[]{x, (x * 37) % 101});
            }
            winRows.sort(Comparator.comparingLong((long[] r) -> r[1]).reversed().thenComparingLong(r -> r[0]));

            final StringSink expTop5 = new StringSink();
            expTop5.put("sym\tprice\tid\trn\n");
            for (int i = 0; i < 5; i++) {
                final long id = winRows.get(i)[0];
                final double price = winRows.get(i)[1];
                if (id % 19 != 0) {
                    expTop5.put('s').put(id % 7);
                }
                expTop5.put('\t').put(price).put('\t').put(id).put('\t').put(i + 1).put('\n');
            }
            final String top5 = "SELECT sym, price, id, rn FROM (SELECT sym, price, id, row_number() OVER (ORDER BY price DESC, id ASC) rn FROM win_t) WHERE rn <= 5 ORDER BY rn";
            TestUtils.assertContains(explainBatch(top5), "Top K");
            assertBatchResult(top5, expTop5.toString());

            assertBatchResult(
                    "SELECT id, rn FROM (SELECT id, row_number() OVER (ORDER BY price DESC, id ASC) rn FROM win_t) WHERE rn < 4 ORDER BY rn",
                    expectedWinIdRn(winRows, 1, 3, false)
            );
            assertBatchResult(
                    "SELECT id, rn FROM (SELECT id, row_number() OVER (ORDER BY price DESC, id ASC) rn FROM win_t) WHERE rn = 1",
                    expectedWinIdRn(winRows, 1, 1, false)
            );
            assertBatchResult(
                    "SELECT id, rn FROM (SELECT id, row_number() OVER (ORDER BY price DESC, id ASC) rn FROM win_t) WHERE rn = 3",
                    expectedWinIdRn(winRows, 3, 3, false)
            );
            assertBatchResult(
                    "SELECT id, rn FROM (SELECT id, row_number() OVER (ORDER BY price DESC, id ASC) rn FROM win_t) WHERE rn BETWEEN 2 AND 5 ORDER BY rn",
                    expectedWinIdRn(winRows, 2, 5, false)
            );
            assertBatchResult(
                    "SELECT id, rn FROM (SELECT id, row_number() OVER (ORDER BY price DESC, id ASC) rn FROM win_t) WHERE rn <= 10 AND id % 2 = 0 ORDER BY rn",
                    expectedWinIdRn(winRows, 1, 10, true)
            );

            // Partitioned Top-1 over designated timestamp DESC -> Latest By
            execute("""
                    CREATE TABLE win_uniq AS (
                        SELECT CASE WHEN x % 17 = 0 THEN NULL ELSE ('s' || (x % 7)) END::SYMBOL sym,
                               x id,
                               ('2024-01-01'::TIMESTAMP + x * 1_000_000L)::TIMESTAMP ts
                        FROM long_sequence(300)
                    ) TIMESTAMP(ts) PARTITION BY DAY""");
            final long winBaseTs = MicrosFormatUtils.parseTimestamp("2024-01-01T00:00:00.000000Z");
            long latestNull = -1;
            final long[] latestBySym = new long[7];
            for (long x = 1; x <= 300; x++) {
                if (x % 17 == 0) {
                    latestNull = x;
                } else {
                    latestBySym[(int) (x % 7)] = x;
                }
            }
            final StringSink expPart1 = new StringSink();
            expPart1.put("sym\tid\tts\trn\n");
            expPart1.put('\t').put(latestNull).put('\t');
            MicrosTimestampDriver.INSTANCE.append(expPart1, winBaseTs + latestNull * 1_000_000L);
            expPart1.put("\t1\n");
            final StringSink expPart1Filtered = new StringSink();
            expPart1Filtered.put("sym\tid\trn\n");
            if (latestNull > 100) {
                expPart1Filtered.put('\t').put(latestNull).put("\t1\n");
            }
            for (int r = 0; r < 7; r++) {
                final long id = latestBySym[r];
                expPart1.put('s').put(r).put('\t').put(id).put('\t');
                MicrosTimestampDriver.INSTANCE.append(expPart1, winBaseTs + id * 1_000_000L);
                expPart1.put("\t1\n");
                if (id > 100) {
                    expPart1Filtered.put('s').put(r).put('\t').put(id).put("\t1\n");
                }
            }
            final String part1 = "SELECT sym, id, ts, rn FROM (SELECT sym, id, ts, row_number() OVER (PARTITION BY sym ORDER BY ts DESC) rn FROM win_uniq) WHERE rn = 1 ORDER BY sym";
            TestUtils.assertContains(explainBatch(part1), "Latest By");
            assertBatchResult(part1, expPart1.toString());
            assertBatchResult(
                    "SELECT sym, id, rn FROM (SELECT sym, id, ts, row_number() OVER (PARTITION BY sym ORDER BY ts DESC) rn FROM win_uniq) WHERE rn <= 1 AND id > 100 ORDER BY sym",
                    expPart1Filtered.toString()
            );

            // Empty table
            execute("CREATE TABLE win_empty (sym SYMBOL, price DOUBLE, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            assertBatchResult(
                    "SELECT sym, rn FROM (SELECT sym, row_number() OVER (ORDER BY price DESC) rn FROM win_empty) WHERE rn <= 5",
                    "sym\trn\n"
            );
            assertBatchResult(
                    "SELECT sym, rn FROM (SELECT sym, row_number() OVER (PARTITION BY sym ORDER BY ts DESC) rn FROM win_empty) WHERE rn = 1",
                    "sym\trn\n"
            );
        });
    }

    @Test
    public void testSampleByTimezoneOrderPreservationAndOverJoins() throws Exception {
        assertMemoryLeak(() -> {
            // Spans spring-forward and fall-back DST in US, Europe, Brazil (midnight DST), Lord Howe, Kathmandu
            execute("""
                    CREATE TABLE dst_t AS (
                        SELECT x::DOUBLE v,
                               ('2024-03-01T00:00:00Z'::TIMESTAMP + x * 1_800_000_000L)::TIMESTAMP ts
                        FROM long_sequence(12_000)
                    ) TIMESTAMP(ts) PARTITION BY MONTH""");

            final long dstBaseTs = MicrosFormatUtils.parseTimestamp("2024-03-01T00:00:00.000000Z");
            final String[] zones = {
                    "UTC",
                    "+05:30",
                    "America/New_York",
                    "Europe/London",
                    "America/Sao_Paulo",
                    "Australia/Lord_Howe",
                    "Asia/Kathmandu"
            };
            final String[] units = {"1d", "7d", "1w", "1M"};
            for (String zone : zones) {
                final ZoneId zoneId = ZoneId.of(zone);
                for (String unit : units) {
                    final String sql = "SELECT ts, count() c, sum(v) s FROM dst_t SAMPLE BY " + unit + " ALIGN TO CALENDAR TIME ZONE '" + zone + "'";
                    final String plan = explainBatch(sql);
                    TestUtils.assertContains(plan, "Group By");
                    Assert.assertFalse("expected streaming SAMPLE BY without Sort for " + unit + " " + zone + ":\n" + plan, plan.contains("Sort"));
                    assertBatchResult(sql, expectedZonedSampleBy(dstBaseTs, 12_000, zoneId, unit));
                }
            }

            // Calendar SAMPLE BY directly over ASOF JOIN, LT JOIN, and INNER hash join
            execute("""
                    CREATE TABLE j_left AS (
                        SELECT ('s' || (x % 4))::SYMBOL sym, x v,
                               ('2024-01-01'::TIMESTAMP + x * 60_000_000L)::TIMESTAMP ts
                        FROM long_sequence(500)
                    ) TIMESTAMP(ts) PARTITION BY DAY""");
            execute("""
                    CREATE TABLE j_right AS (
                        SELECT ('s' || (x % 4))::SYMBOL sym, (x * 2) w,
                               ('2024-01-01'::TIMESTAMP + x * 120_000_000L)::TIMESTAMP ts
                        FROM long_sequence(250)
                    ) TIMESTAMP(ts) PARTITION BY DAY""");

            final long[] wBySym = new long[4];
            for (long x = 1; x <= 250; x++) {
                wBySym[(int) (x % 4)] += x * 2L;
            }
            long h0Sum = 0;
            long h1Sum = 0;
            for (long x = 1; x <= 59; x++) {
                h0Sum += x + wBySym[(int) (x % 4)];
            }
            for (long x = 60; x <= 119; x++) {
                h1Sum += x + wBySym[(int) (x % 4)];
            }
            final String expectedAsofLt = """
                    ts\tcount\tsum
                    2024-01-01T00:00:00.000000Z\t59\t1770
                    2024-01-01T01:00:00.000000Z\t60\t5370
                    """;
            final String expectedInnerJoin = "ts\tcount\tsum\n"
                    + "2024-01-01T00:00:00.000000Z\t59\t" + h0Sum + "\n"
                    + "2024-01-01T01:00:00.000000Z\t60\t" + h1Sum + "\n";

            final String[][] joinCases = {
                    {"SELECT a.ts, count(), sum(a.v) FROM j_left a ASOF JOIN j_right b ON (sym) SAMPLE BY 1h LIMIT 2", expectedAsofLt},
                    {"SELECT a.ts, count(), sum(a.v) FROM j_left a LT JOIN j_right b ON (sym) SAMPLE BY 1h LIMIT 2", expectedAsofLt},
                    {"SELECT a.ts, count(), sum(a.v + b.w) FROM j_left a JOIN (SELECT sym, sum(w) w FROM j_right GROUP BY sym) b ON a.sym = b.sym SAMPLE BY 1h LIMIT 2", expectedInnerJoin}
            };
            for (String[] joinCase : joinCases) {
                final String plan = explainBatch(joinCase[0]);
                Assert.assertFalse("expected streaming SAMPLE BY over join without Sort:\n" + plan, plan.contains("Sort"));
                assertBatchResult(joinCase[0], joinCase[1]);
            }
        });
    }

    @Test
    public void testSharedEqualHashBuildsAndMaterializeCteHint() throws Exception {
        assertMemoryLeak(() -> {
            execute("""
                    CREATE TABLE part_t AS (
                        SELECT x::INT p_partkey,
                               CASE WHEN x % 5 = 0 THEN 'Brand#23' ELSE 'Brand#11' END::VARCHAR p_brand,
                               CASE WHEN x % 2 = 0 THEN 'MED BOX' ELSE 'LG CASE' END::VARCHAR p_container
                        FROM long_sequence(200)
                    )""");
            execute("""
                    CREATE TABLE li_t AS (
                        SELECT (1 + (x % 200))::INT l_partkey,
                               (1 + (x % 50))::DOUBLE l_quantity,
                               (x * 1.25)::DOUBLE l_price
                        FROM long_sequence(1_000)
                    )""");

            // Compute Q17 reference directly from li_t and part_t definitions
            final double[] qtySum = new double[201];
            final int[] qtyCnt = new int[201];
            for (int x = 1; x <= 1_000; x++) {
                final int pk = 1 + (x % 200);
                qtySum[pk] += 1 + (x % 50);
                qtyCnt[pk]++;
            }
            double q17PriceSum = 0.0;
            int q17Matches = 0;
            for (int x = 1; x <= 1_000; x++) {
                final int pk = 1 + (x % 200);
                if (pk % 5 == 0 && pk % 2 == 0) {
                    final double avgQty = qtySum[pk] / qtyCnt[pk];
                    if ((1 + (x % 50)) < 0.2 * avgQty) {
                        q17PriceSum += x * 1.25;
                        q17Matches++;
                    }
                }
            }
            final String expectedQ17 = q17Matches == 0
                    ? "avg_yearly\nnull\n"
                    : "avg_yearly\n" + (q17PriceSum / 7.0) + "\n";

            // Equal filtered hash builds share filtered part_t
            final String q17Shape = """
                    SELECT sum(l_price) / 7.0 AS avg_yearly
                    FROM li_t, part_t
                    WHERE p_partkey = l_partkey AND p_brand = 'Brand#23' AND p_container = 'MED BOX'
                      AND l_quantity < (SELECT 0.2 * avg(l_quantity) FROM li_t WHERE l_partkey = p_partkey)""";
            final String q17Plan = explainBatch(q17Shape);
            TestUtils.assertContains(q17Plan, "Shared Result #1");
            TestUtils.assertContains(q17Plan, "Shared Read #1");
            Assert.assertEquals("part_t must be scanned only once\n" + q17Plan, 1, q17Plan.split("\\| part_t \\|", -1).length - 1);
            assertBatchResult(q17Shape, expectedQ17);

            // Compute materialized CTE self-join count directly from li_t and part_t definitions
            final long[] cntA = new long[201];
            final long[] cntB = new long[201];
            for (int x = 1; x <= 1_000; x++) {
                final int pk = 1 + (x % 200);
                if (pk % 5 == 0) {
                    final double price = x * 1.25;
                    if (price > 10.0) {
                        cntA[pk]++;
                    }
                    if (price < 500.0) {
                        cntB[pk]++;
                    }
                }
            }
            long expectedMatCount = 0;
            for (int pk = 1; pk <= 200; pk++) {
                expectedMatCount += cntA[pk] * cntB[pk];
            }
            final String expectedMat = "count\n" + expectedMatCount + "\n";
            // Verify unshared NOT MATERIALIZED baseline on BATCH matches too
            assertBatchResult(
                    "WITH c AS NOT MATERIALIZED (SELECT l.l_partkey k, l.l_price p FROM li_t l JOIN part_t t ON l.l_partkey = t.p_partkey WHERE t.p_brand = 'Brand#23') SELECT count() FROM c a JOIN c b ON a.k = b.k WHERE a.p > 10 AND b.p < 500",
                    expectedMat
            );

            // All 4 materialize CTE syntaxes
            final String[] materializeQueries = {
                    "WITH /*+ materialize */ c AS (SELECT l.l_partkey k, l.l_price p FROM li_t l JOIN part_t t ON l.l_partkey = t.p_partkey WHERE t.p_brand = 'Brand#23') SELECT count() FROM c a JOIN c b ON a.k = b.k WHERE a.p > 10 AND b.p < 500",
                    "WITH c AS MATERIALIZED (SELECT l.l_partkey k, l.l_price p FROM li_t l JOIN part_t t ON l.l_partkey = t.p_partkey WHERE t.p_brand = 'Brand#23') SELECT count() FROM c a JOIN c b ON a.k = b.k WHERE a.p > 10 AND b.p < 500",
                    "WITH c AS (SELECT /*+ materialize */ l.l_partkey k, l.l_price p FROM li_t l JOIN part_t t ON l.l_partkey = t.p_partkey WHERE t.p_brand = 'Brand#23') SELECT count() FROM c a JOIN c b ON a.k = b.k WHERE a.p > 10 AND b.p < 500",
                    "WITH c AS (SELECT l.l_partkey k, l.l_price p FROM li_t l JOIN part_t t ON l.l_partkey = t.p_partkey WHERE t.p_brand = 'Brand#23') SELECT /*+ materialize(c) */ count() FROM c a JOIN c b ON a.k = b.k WHERE a.p > 10 AND b.p < 500"
            };
            for (String q : materializeQueries) {
                final String plan = explainBatch(q);
                TestUtils.assertContains(plan, "Shared Result #1");
                TestUtils.assertContains(plan, "Shared Read #1");
                assertBatchResult(q, expectedMat);
            }

            // 6-level nested materialized CTE stays linear instead of 2^6 - 1 joins
            final String nested = """
                    WITH
                      c1 AS MATERIALIZED (SELECT l.l_partkey k, count() n FROM li_t l JOIN part_t t ON l.l_partkey = t.p_partkey WHERE t.p_partkey <= 10 GROUP BY l.l_partkey),
                      c2 AS MATERIALIZED (SELECT a.k, a.n + b.n n FROM c1 a JOIN c1 b ON a.k = b.k),
                      c3 AS MATERIALIZED (SELECT a.k, a.n + b.n n FROM c2 a JOIN c2 b ON a.k = b.k),
                      c4 AS MATERIALIZED (SELECT a.k, a.n + b.n n FROM c3 a JOIN c3 b ON a.k = b.k),
                      c5 AS MATERIALIZED (SELECT a.k, a.n + b.n n FROM c4 a JOIN c4 b ON a.k = b.k),
                      c6 AS MATERIALIZED (SELECT a.k, a.n + b.n n FROM c5 a JOIN c5 b ON a.k = b.k)
                    SELECT sum(n) FROM c6""";
            final String nestedPlan = explainBatch(nested);
            TestUtils.assertContains(nestedPlan, "Shared Read #");
            Assert.assertTrue("nested materialized CTE should have <= 12 Hash Joins:\n" + nestedPlan,
                    nestedPlan.split("Hash Join", -1).length - 1 <= 12);
            TestUtils.assertEquals("sum\n1600\n", runBatch(nested));
        });
    }

    @Test
    public void testSymbolInSubqueryParallelSemiJoinAndNullSemantics() throws Exception {
        assertMemoryLeak(() -> {
            execute("""
                    CREATE TABLE s_fact AS (
                        SELECT CASE WHEN x % 15 = 0 THEN NULL ELSE ('k' || (x % 30)) END::SYMBOL sym,
                               x v,
                               ('2024-01-01'::TIMESTAMP + x * 1_000_000L)::TIMESTAMP ts
                        FROM long_sequence(1_000)
                    ) TIMESTAMP(ts) PARTITION BY DAY""");
            execute("""
                    CREATE TABLE s_dim AS (
                        SELECT CASE WHEN x % 7 = 0 THEN NULL ELSE ('k' || (x % 12)) END::SYMBOL sym,
                               CASE WHEN x % 7 = 0 THEN NULL ELSE ('k' || (x % 12)) END::VARCHAR vc,
                               CASE WHEN x % 7 = 0 THEN NULL ELSE ('k' || (x % 12)) END::STRING st
                        FROM long_sequence(200)
                    )""");

            // Independent reference following QuestDB two-valued NULL equality semantics
            final Set<String> dimNotNull = new HashSet<>();
            boolean dimHasNull = false;
            for (int x = 1; x <= 200; x++) {
                if (x % 7 == 0) {
                    dimHasNull = true;
                } else {
                    dimNotNull.add("k" + (x % 12));
                }
            }
            long inNotNullCnt = 0, inNotNullSum = 0;
            long inAllCnt = 0, inAllSum = 0;
            long notInNotNullCnt = 0, notInNotNullSum = 0;
            long notInAllCnt = 0, notInAllSum = 0;
            for (long x = 1; x <= 1_000; x++) {
                final String sym = (x % 15 == 0) ? null : ("k" + (x % 30));
                final boolean matchesNotNull = sym != null && dimNotNull.contains(sym);
                final boolean matchesAll = (sym == null && dimHasNull) || matchesNotNull;
                if (matchesNotNull) {
                    inNotNullCnt++;
                    inNotNullSum += x;
                } else {
                    notInNotNullCnt++;
                    notInNotNullSum += x;
                }
                if (matchesAll) {
                    inAllCnt++;
                    inAllSum += x;
                } else {
                    notInAllCnt++;
                    notInAllSum += x;
                }
            }
            final String expInNotNull = "count\tsum\n" + inNotNullCnt + "\t" + inNotNullSum + "\n";
            final String expInAll = "count\tsum\n" + inAllCnt + "\t" + inAllSum + "\n";
            final String expNotInNotNull = "count\tsum\n" + notInNotNullCnt + "\t" + notInNotNullSum + "\n";
            final String expNotInAll = "count\tsum\n" + notInAllCnt + "\t" + notInAllSum + "\n";

            final String symIn = "SELECT count(), sum(v) FROM s_fact WHERE sym IN (SELECT sym FROM s_dim WHERE sym IS NOT NULL)";
            TestUtils.assertContains(explainBatch(symIn), "Hash Semi Join");
            assertBatchResult(symIn, expInNotNull);

            // Duplicates, NULLs, VARCHAR, STRING, empty subquery, NOT IN with & without NULLs, and multi-column / nested subqueries
            assertBatchResult("SELECT count(), sum(v) FROM s_fact WHERE sym IN (SELECT sym FROM s_dim)", expInAll);
            assertBatchResult("SELECT count(), sum(v) FROM s_fact WHERE sym IN (SELECT vc FROM s_dim)", expInAll);
            assertBatchResult("SELECT count(), sum(v) FROM s_fact WHERE sym IN (SELECT st FROM s_dim)", expInAll);
            assertBatchResult("SELECT count(), sum(v) FROM s_fact WHERE sym IN (SELECT sym FROM s_dim WHERE sym = 'missing')", "count\tsum\n0\tnull\n");
            assertBatchResult("SELECT count(), sum(v) FROM s_fact WHERE sym NOT IN (SELECT sym FROM s_dim WHERE sym IS NOT NULL)", expNotInNotNull);
            assertBatchResult("SELECT count(), sum(v) FROM s_fact WHERE sym NOT IN (SELECT sym FROM s_dim)", expNotInAll);
            assertBatchResult("SELECT count(), sum(v) FROM s_fact WHERE sym NOT IN (SELECT vc FROM s_dim WHERE vc IS NOT NULL)", expNotInNotNull);
            assertBatchResult("SELECT count(), sum(v) FROM s_fact WHERE sym IN (SELECT sym, vc, sym FROM s_dim WHERE sym IS NOT NULL)", expInNotNull);
            assertBatchResult("SELECT count(), sum(v) FROM s_fact WHERE sym IN (SELECT sym FROM s_dim WHERE sym IN (SELECT sym FROM s_dim WHERE sym IS NOT NULL))", expInNotNull);
            // Nested VARCHAR IN (SELECT ...) inside SYMBOL IN (SELECT ...)
            assertBatchResult(
                    "SELECT count(), sum(v) FROM s_fact WHERE sym IN (SELECT sym FROM s_dim WHERE vc IN (SELECT vc FROM s_dim WHERE vc IS NOT NULL))",
                    expInNotNull
            );
        });
    }

    @Test
    public void testTransitiveRangeAndInPropagationAcrossEquiJoins() throws Exception {
        assertMemoryLeak(() -> {
            execute("""
                    CREATE TABLE tr_a AS (
                        SELECT x::INT k, x::LONG lk,
                               ('2024-01-01'::TIMESTAMP + (x - 1) * 3_600_000_000L)::TIMESTAMP ts
                        FROM long_sequence(500)
                    ) TIMESTAMP(ts) PARTITION BY DAY""");
            execute("""
                    CREATE TABLE tr_b AS (
                        SELECT x::INT k, x::LONG lk,
                               ('2024-01-01'::TIMESTAMP + (x - 1) * 3_600_000_000L)::TIMESTAMP ts
                        FROM long_sequence(500)
                    ) TIMESTAMP(ts) PARTITION BY DAY""");

            // Range and dual-bound propagation onto joined designated timestamp (enables interval scan on BOTH tables)
            final String dualBound = """
                    SELECT count(), sum(a.k)
                    FROM tr_a a JOIN tr_b b ON a.ts = b.ts
                    WHERE a.ts >= '2024-01-10T00:00:00Z' AND a.ts < '2024-01-12T00:00:00Z'""";
            final String dualPlan = explainBatch(dualBound);
            Assert.assertEquals("expected interval scan on both tr_a and tr_b:\n" + dualPlan,
                    2, dualPlan.split("Interval Scan", -1).length - 1);
            assertBatchResult(dualBound, "count\tsum\n48\t11544\n");

            final String betweenSql = "SELECT count() FROM tr_a a JOIN tr_b b ON a.ts = b.ts WHERE a.ts BETWEEN '2024-01-05T00:00:00Z' AND '2024-01-07T00:00:00Z'";
            Assert.assertEquals(2, explainBatch(betweenSql).split("Interval Scan", -1).length - 1);
            assertBatchResult(betweenSql, "count\n49\n");

            final String inSql = "SELECT count() FROM tr_a a JOIN tr_b b ON a.k = b.k WHERE a.k IN (10, 20, 30, 40)";
            assertBatchResult(inSql, "count\n4\n");

            // Outer join safety: RIGHT / FULL / LEFT-with-right-filter / != / NULL / cross-type
            assertBatchResult("SELECT count() FROM tr_a a LEFT JOIN tr_b b ON a.k = b.k WHERE a.k >= 100 AND a.k <= 200", "count\n101\n");
            assertBatchResult("SELECT count() FROM tr_a a RIGHT JOIN tr_b b ON a.k = b.k WHERE a.k >= 100 AND a.k <= 200", "count\n101\n");
            assertBatchResult("SELECT count() FROM tr_a a FULL JOIN tr_b b ON a.k = b.k WHERE a.k >= 100 AND a.k <= 200", "count\n101\n");
            assertBatchResult("SELECT count() FROM tr_a a LEFT JOIN tr_b b ON a.k = b.k WHERE b.k >= 100", "count\n401\n");
            assertBatchResult("SELECT count() FROM tr_a a JOIN tr_b b ON a.k = b.k WHERE a.k != 10", "count\n499\n");
            assertBatchResult("SELECT count() FROM tr_a a JOIN tr_b b ON a.k = b.k WHERE a.k IN (10, NULL)", "count\n1\n");
            assertBatchResult("SELECT count() FROM tr_a a JOIN tr_b b ON a.k::LONG = b.lk WHERE a.k > 400", "count\n100\n");
        });
    }

    @Test
    public void testWindowJoinDecompositionBatchOnlyAndLegacyUntouched() throws Exception {
        assertMemoryLeak(() -> {
            execute("""
                    CREATE TABLE wj_a AS (
                        SELECT ('s' || (x % 4))::SYMBOL sym, (x * 1.5)::DOUBLE m,
                               ('2024-01-01'::TIMESTAMP + x * 1_000_000L)::TIMESTAMP ts
                        FROM long_sequence(200)
                    ) TIMESTAMP(ts) PARTITION BY DAY""");
            execute("""
                    CREATE TABLE wj_b AS (
                        SELECT ('s' || (x % 4))::SYMBOL sym, (x * 0.5)::DOUBLE x,
                               ('2024-01-01'::TIMESTAMP + x * 500_000L)::TIMESTAMP ts
                        FROM long_sequence(400)
                    ) TIMESTAMP(ts) PARTITION BY DAY""");

            final String sql = """
                    SELECT a.ts, a.sym,
                           sum(b.x * a.m) s1,
                           max(b.x * a.m) mx
                    FROM wj_a a
                    WINDOW JOIN wj_b b ON a.sym = b.sym
                    RANGE BETWEEN 5 SECONDS PRECEDING AND CURRENT ROW""";

            final long baseTs = MicrosFormatUtils.parseTimestamp("2024-01-01T00:00:00.000000Z");
            final StringSink expected = new StringSink();
            expected.put("ts\tsym\ts1\tmx\n");
            for (int ax = 1; ax <= 200; ax++) {
                final long aTs = baseTs + ax * 1_000_000L;
                final int aSym = ax % 4;
                final double aM = ax * 1.5;
                final long loTs = aTs - 5_000_000L;
                double sumProd = 0.0;
                double maxProd = Double.NEGATIVE_INFINITY;
                boolean hasAtLo = false;
                int prevailingBy = -1;
                for (int by = 1; by <= 400; by++) {
                    final long bTs = baseTs + by * 500_000L;
                    if (by % 4 == aSym) {
                        if (bTs < loTs) {
                            prevailingBy = by;
                        } else if (bTs <= aTs) {
                            if (bTs == loTs) {
                                hasAtLo = true;
                            }
                            final double prod = (by * 0.5) * aM;
                            sumProd += prod;
                            if (prod > maxProd) {
                                maxProd = prod;
                            }
                        }
                    }
                }
                if (!hasAtLo && prevailingBy > 0) {
                    final double prod = (prevailingBy * 0.5) * aM;
                    sumProd += prod;
                    if (prod > maxProd) {
                        maxProd = prod;
                    }
                }
                MicrosTimestampDriver.INSTANCE.append(expected, aTs);
                expected.put('\t').put('s').put(aSym).put('\t').put(sumProd).put('\t').put(maxProd).put('\n');
            }

            TestUtils.assertContains(explainBatch(sql), "Window Join");
            assertBatchResult(sql, expected.toString());
        });
    }

    @Test
    public void testBatchFilterSmallDemandDirectSymbolEqAndSlicedFallback() throws Exception {
        assertMemoryLeak(() -> {
            execute("""
                    CREATE TABLE bf_t AS (
                        SELECT x,
                               CASE WHEN x % 5 < 3 THEN 'hit' ELSE 'other' END::SYMBOL sym,
                               ('2024-01-01'::TIMESTAMP + x * 1_000_000L)::TIMESTAMP ts
                        FROM long_sequence(5_000)
                    ) TIMESTAMP(ts) PARTITION BY DAY""");

            final long baseTs = MicrosFormatUtils.parseTimestamp("2024-01-01T00:00:00.000000Z");
            final String expectedFwd = expectedBfHitRows(baseTs, true, true, Integer.MAX_VALUE);
            final String expectedBwd = expectedBfHitRows(baseTs, false, true, Integer.MAX_VALUE);
            final String expectedBwdNoTs = expectedBfHitRows(baseTs, false, false, Integer.MAX_VALUE);
            long gt100Count = 0;
            long gt100Sum = 0;
            for (long x = 101; x <= 5_000; x++) {
                if (x % 5 < 3) {
                    gt100Count++;
                    gt100Sum += x;
                }
            }

            // C2: direct symbol-eq path over >2,048 rows (both forward and backward, full scan and small LIMIT demand)
            assertBatchResult("SELECT x, sym, ts FROM bf_t WHERE sym = 'hit'", expectedFwd);
            assertBatchResult("SELECT x, sym, ts FROM bf_t WHERE sym = 'hit' ORDER BY ts DESC", expectedBwd);
            assertBatchResult("SELECT x, sym, ts FROM bf_t WHERE sym = 'hit' ORDER BY ts DESC LIMIT 1", expectedBfHitRows(baseTs, false, true, 1));
            assertBatchResult("SELECT x, sym, ts FROM bf_t WHERE sym = 'hit' ORDER BY ts DESC LIMIT 7", expectedBfHitRows(baseTs, false, true, 7));
            assertBatchResult("SELECT x, sym, ts FROM bf_t WHERE sym = 'hit' ORDER BY ts DESC LIMIT 2_500", expectedBfHitRows(baseTs, false, true, 2_500));
            assertBatchResult("SELECT count(), sum(x) FROM bf_t WHERE sym = 'hit' AND x > 100", "count\tsum\n" + gt100Count + "\t" + gt100Sum + "\n");

            // C2 + C3: row-by-row RecordCursor (demand = 1) over >2,048 rows on BOTH direct symbol-eq and sliced fallback
            final QueryEngine prev = sqlExecutionContext.getQueryEngine();
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            try {
                try (RecordCursorFactory f = select("SELECT x, sym, ts FROM bf_t WHERE sym = 'hit' ORDER BY ts DESC");
                     RecordCursor c = f.getCursor(sqlExecutionContext)) {
                    final StringSink sink = new StringSink();
                    CursorPrinter.println(c, f.getMetadata(), sink);
                    TestUtils.assertEquals(expectedBwd, sink);
                    // Re-read via toTop()
                    sink.clear();
                    c.toTop();
                    CursorPrinter.println(c, f.getMetadata(), sink);
                    TestUtils.assertEquals(expectedBwd, sink);
                }

                // Bind variable = 'hit' then NULL (NULL falls back to sliced predicate.select over >2,048 rows)
                execute("INSERT INTO bf_t VALUES (99999, NULL, '2024-01-05T00:00:00.000000Z')");
                try (RecordCursorFactory f = select("SELECT x, sym FROM bf_t WHERE sym = $1 ORDER BY ts DESC")) {
                    final StringSink sink = new StringSink();
                    bindVariableService.clear();
                    bindVariableService.setStr(0, "hit");
                    try (RecordCursor c = f.getCursor(sqlExecutionContext)) {
                        CursorPrinter.println(c, f.getMetadata(), sink);
                        TestUtils.assertEquals(expectedBwdNoTs, sink);
                    }
                    bindVariableService.setStr(0, null);
                    try (RecordCursor c = f.getCursor(sqlExecutionContext)) {
                        sink.clear();
                        CursorPrinter.println(c, f.getMetadata(), sink);
                        TestUtils.assertEquals("x\tsym\n99999\t\n", sink);
                    }
                }

                // M4 + #8944 n-ary AND seam: parallel(1) serial BatchPipeline early-exit on absent symbol (including 3+ AND conjuncts)
                final StringSink absentSink = new StringSink();
                printSql("SELECT /*+ parallel(1) */ count() FROM bf_t WHERE sym = 'never_present'", absentSink);
                TestUtils.assertEquals("count\n0\n", absentSink);
                absentSink.clear();
                printSql("SELECT /*+ parallel(1) */ count() FROM bf_t WHERE x > 0 AND x < 10_000 AND sym = 'never_present'", absentSink);
                TestUtils.assertEquals("count\n0\n", absentSink);
            } finally {
                sqlExecutionContext.setQueryEngine(prev);
            }
        });
    }

    @Test
    public void testCteMaterializationTemporalJoinsNotMaterializedAndHints() throws Exception {
        assertMemoryLeak(() -> {
            execute("""
                    CREATE TABLE cte_ts AS (
                        SELECT ('s' || (x % 5))::SYMBOL sym,
                               x v,
                               ('2024-01-01'::TIMESTAMP + x * 1_000_000L)::TIMESTAMP ts
                        FROM long_sequence(200)
                    ) TIMESTAMP(ts) PARTITION BY DAY""");

            final long baseTs = MicrosFormatUtils.parseTimestamp("2024-01-01T00:00:00.000000Z");
            final long[] sumVBySym = new long[5];
            for (long x = 1; x <= 200; x++) {
                sumVBySym[(int) (x % 5)] += x;
            }

            // C8: shared ProjectPlan producer feeding count(*)
            assertBatchResult("""
                    WITH c AS MATERIALIZED (SELECT sym, v FROM cte_ts WHERE v > 10)
                    SELECT count() FROM c UNION ALL SELECT count() FROM c""", "count\n190\n190\n");
            assertBatchResult("""
                    WITH c AS MATERIALIZED (SELECT sym, v FROM cte_ts WHERE v > 10)
                    SELECT a.c1, b.c2 FROM (SELECT count() c1 FROM c) a CROSS JOIN (SELECT count() c2 FROM c) b""", "c1\tc2\n190\t190\n");

            // C9: MATERIALIZED CTE feeding temporal joins, WindowPlan, SampleByPlan, FillPlan, LatestByPlan
            final String[] matQueries = {
                    "WITH c AS MATERIALIZED (SELECT ts, sym, v FROM cte_ts WHERE v > 0) SELECT a.ts, a.sym, a.v, b.v bv FROM c a ASOF JOIN c b ON (sym)",
                    "WITH c AS MATERIALIZED (SELECT ts, sym, v FROM cte_ts WHERE v > 0) SELECT a.ts, a.sym, a.v, b.v bv FROM c a LT JOIN c b ON (sym)",
                    "WITH c AS MATERIALIZED (SELECT ts, sym, v FROM cte_ts WHERE v > 0) SELECT count() FROM c a SPLICE JOIN c b ON (sym)",
                    "WITH c AS MATERIALIZED (SELECT ts, sym, v FROM cte_ts WHERE v > 0) SELECT a.ts, count(b.v) cnt FROM c a WINDOW JOIN cte_ts b ON a.sym = b.sym RANGE BETWEEN 5 SECONDS PRECEDING AND CURRENT ROW",
                    "WITH c AS MATERIALIZED (SELECT ts, sym, v FROM cte_ts WHERE v > 0) SELECT a.ts, a.cnt, d.s FROM (SELECT x.ts, x.sym, count(b.v) cnt FROM c x WINDOW JOIN cte_ts b ON x.sym = b.sym RANGE BETWEEN 5 SECONDS PRECEDING AND CURRENT ROW) a JOIN (SELECT sym, sum(v) s FROM c GROUP BY sym) d ON a.sym = d.sym ORDER BY a.ts",
                    "WITH c AS MATERIALIZED (SELECT ts, sym, v FROM cte_ts WHERE v > 0) SELECT a.ts, a.s, b.v FROM (SELECT ts, sym, sum(v) OVER (PARTITION BY sym ORDER BY ts) s FROM c) a JOIN c b ON a.sym = b.sym AND a.ts = b.ts ORDER BY a.ts",
                    "WITH c AS MATERIALIZED (SELECT ts, sym, v FROM cte_ts WHERE v > 0) SELECT a.ts, a.s FROM (SELECT ts, sym, sum(v) OVER (PARTITION BY sym ORDER BY ts RANGE BETWEEN 5 SECONDS PRECEDING AND CURRENT ROW) s FROM c) a JOIN c b ON a.sym = b.sym AND a.ts = b.ts ORDER BY a.ts",
                    "WITH c AS MATERIALIZED (SELECT ts, sym, v FROM cte_ts WHERE v > 0) SELECT a.ts, a.c1, b.c2 FROM (SELECT ts, count() c1 FROM c SAMPLE BY 1m) a JOIN (SELECT ts, count() c2 FROM c SAMPLE BY 1m) b ON a.ts = b.ts ORDER BY a.ts",
                    "WITH c AS MATERIALIZED (SELECT ts, sym, v FROM cte_ts WHERE v > 0) SELECT a.ts, a.c1 FROM (SELECT ts, count() c1 FROM c SAMPLE BY 1m FILL(0)) a JOIN (SELECT sym, sum(v) s FROM c GROUP BY sym) b ON a.c1 > 0 ORDER BY a.ts, b.sym",
                    "WITH c AS MATERIALIZED (SELECT ts, sym, v FROM cte_ts WHERE v > 0) SELECT a.sym, a.v, b.s FROM (SELECT ts, sym, v FROM c LATEST ON ts PARTITION BY sym) a JOIN (SELECT sym, sum(v) s FROM c GROUP BY sym) b ON a.sym = b.sym ORDER BY a.sym",
                    // R2-H1: WindowPlan.readsDesignatedTimestamp() (time-decay EMA/VWEMA and RANGE CURRENT ROW without ORDER BY)
                    "WITH c AS MATERIALIZED (SELECT ts, sym, v FROM cte_ts WHERE v > 0) SELECT b.v, a.ts, a.e FROM c b JOIN (SELECT ts, sym, avg(v, 'second', 10) OVER (PARTITION BY sym ORDER BY v) e FROM c) a ON a.sym = b.sym AND a.ts = b.ts ORDER BY a.ts",
                    "WITH c AS MATERIALIZED (SELECT ts, sym, v FROM cte_ts WHERE v > 0) SELECT b.v, a.ts, a.e FROM c b JOIN (SELECT ts, sym, avg(v, 'second', 10, v) OVER (PARTITION BY sym ORDER BY v) e FROM c) a ON a.sym = b.sym AND a.ts = b.ts ORDER BY a.ts",
                    "WITH c AS MATERIALIZED (SELECT ts, sym, v FROM cte_ts WHERE v > 0) SELECT b.v, a.ts, a.s FROM c b JOIN (SELECT ts, sym, sum(v) OVER (RANGE BETWEEN CURRENT ROW AND CURRENT ROW) s FROM c) a ON a.sym = b.sym AND a.ts = b.ts ORDER BY a.ts",
                    // R2-H2: explicit TIMESTAMP(ts) on a relational join keeps designated timestamp on leading input
                    "WITH c AS MATERIALIZED (SELECT ts, sym, v FROM cte_ts WHERE v > 0) SELECT j.ts, j.v, j.s FROM ((SELECT a.ts, a.v, b.s FROM c a JOIN (SELECT sym, sum(v) s FROM c GROUP BY sym) b ON a.sym = b.sym) TIMESTAMP(ts)) j ORDER BY j.ts",
                    "WITH c AS MATERIALIZED (SELECT ts, sym, v FROM cte_ts WHERE v > 0) SELECT r.s, j.ts, j.v FROM (SELECT sym, sum(v) s FROM c GROUP BY sym) r JOIN ((SELECT a.ts, a.sym, a.v FROM c a JOIN cte_ts b ON a.v = b.v) TIMESTAMP(ts)) j ON r.sym = j.sym ORDER BY j.ts",
                    "WITH c AS MATERIALIZED (SELECT ts, sym, v FROM cte_ts WHERE v > 0) SELECT r.s, j.ts, j.v FROM (SELECT sym, sum(v) s FROM c GROUP BY sym) r JOIN ((SELECT * FROM c a JOIN (SELECT v bv FROM cte_ts) b ON a.v = b.bv) TIMESTAMP(ts)) j ON r.sym = j.sym ORDER BY j.ts"
            };
            for (String q : matQueries) {
                final String inlined = q.replace("AS MATERIALIZED", "AS NOT MATERIALIZED");
                TestUtils.assertEquals(q, runBatch(inlined), runBatch(q));
            }
            // Explicit independent assertions on representative temporal-join & latest-on queries
            final StringSink expAsof = new StringSink();
            expAsof.put("ts\tsym\tv\tbv\n");
            final StringSink expLt = new StringSink();
            expLt.put("ts\tsym\tv\tbv\n");
            for (long x = 1; x <= 200; x++) {
                final long ts = baseTs + x * 1_000_000L;
                MicrosTimestampDriver.INSTANCE.append(expAsof, ts);
                expAsof.put('\t').put('s').put(x % 5).put('\t').put(x).put('\t').put(x).put('\n');
                MicrosTimestampDriver.INSTANCE.append(expLt, ts);
                expLt.put('\t').put('s').put(x % 5).put('\t').put(x).put('\t');
                if (x <= 5) {
                    expLt.put("null");
                } else {
                    expLt.put(x - 5);
                }
                expLt.put('\n');
            }
            assertBatchResult(matQueries[0], expAsof.toString());
            assertBatchResult(matQueries[1], expLt.toString());
            assertBatchResult(matQueries[2], "count\n200\n");
            assertBatchResult(matQueries[9], """
                    sym\tv\ts
                    s0\t200\t4100
                    s1\t196\t3940
                    s2\t197\t3980
                    s3\t198\t4020
                    s4\t199\t4060
                    """);

            // R2-H2: verify explicit TIMESTAMP(ts) relational join over MATERIALIZED CTE (with and without projection)
            // preserves designated timestamp metadata
            final String[] explicitTsJoinCtes = {
                    "WITH c AS MATERIALIZED (SELECT ts, sym, v FROM cte_ts WHERE v > 0) SELECT a.ts, a.v, a.s FROM (SELECT a.ts, a.v, b.s FROM c a JOIN (SELECT sym, sum(v) s FROM c GROUP BY sym) b ON a.sym = b.sym) a TIMESTAMP(ts)",
                    "WITH c AS MATERIALIZED (SELECT ts, sym, v FROM cte_ts WHERE v > 0) SELECT * FROM (SELECT * FROM c a JOIN (SELECT sym s2, sum(v) s FROM c GROUP BY sym) b ON a.sym = b.s2) a TIMESTAMP(ts)"
            };
            for (String explicitTsJoinCte : explicitTsJoinCtes) {
                final QueryEngine prevEngine = sqlExecutionContext.getQueryEngine();
                sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
                try (RecordCursorFactory factory = select(explicitTsJoinCte)) {
                    Assert.assertTrue("explicit TIMESTAMP(ts) join over MATERIALIZED CTE must keep timestampIndex: " + explicitTsJoinCte,
                            factory.getMetadata().getTimestampIndex() >= 0);
                } finally {
                    sqlExecutionContext.setQueryEngine(prevEngine);
                }
                TestUtils.assertEquals(
                        explicitTsJoinCte,
                        runBatch(explicitTsJoinCte.replace("AS MATERIALIZED", "AS NOT MATERIALIZED")),
                        runBatch(explicitTsJoinCte)
                );
            }
            final StringSink expExplicitTsJoin = new StringSink();
            expExplicitTsJoin.put("ts\tv\ts\n");
            for (long x = 1; x <= 200; x++) {
                MicrosTimestampDriver.INSTANCE.append(expExplicitTsJoin, baseTs + x * 1_000_000L);
                expExplicitTsJoin.put('\t').put(x).put('\t').put(sumVBySym[(int) (x % 5)]).put('\n');
            }
            assertBatchResult(explicitTsJoinCtes[0], expExplicitTsJoin.toString());

            // H4: AS NOT MATERIALIZED opts out of automatic SubplanSharing
            final String autoShared = "WITH c AS (SELECT sym, sum(v) s FROM cte_ts GROUP BY sym) SELECT a.sym, a.s, b.s FROM c a JOIN c b ON a.sym = b.sym ORDER BY a.sym";
            TestUtils.assertContains(explainBatch(autoShared), "Shared Read #1");

            final String notMat = "WITH c AS NOT MATERIALIZED (SELECT sym, sum(v) s FROM cte_ts GROUP BY sym) SELECT a.sym, a.s, b.s FROM c a JOIN c b ON a.sym = b.sym ORDER BY a.sym";
            final String notMatPlan = explainBatch(notMat);
            Assert.assertFalse("AS NOT MATERIALIZED must opt out of sharing:\n" + notMatPlan, notMatPlan.contains("Shared Read"));
            final String expectedSymSums = """
                    sym\ts\ts1
                    s0\t4100\t4100
                    s1\t3940\t3940
                    s2\t3980\t3980
                    s3\t4020\t4020
                    s4\t4060\t4060
                    """;
            assertBatchResult(autoShared, expectedSymSums);
            assertBatchResult(notMat, expectedSymSums);

            // H4: syntax error positions for AS NOT <other>
            assertSqlException("WITH c AS NOT foo (SELECT 1) SELECT * FROM c", 14, "'materialized' expected");
            assertSqlException("WITH c AS NOT (SELECT 1) SELECT * FROM c", 14, "'materialized' expected");
            assertSqlException("WITH c AS NOT", 13, "'materialized' expected");

            // M5: hint arguments vs hint names, multiple hint blocks, and quoted CTE names with spaces
            // Use distinct outer aggregates (sum vs max) so SubplanSharing only shares if the CTE itself is materialized.
            final String argOnly = "WITH /*+ other(materialize) */ c AS (SELECT sym, v FROM cte_ts WHERE v > 10) SELECT sum(v) s FROM c UNION ALL SELECT max(v) s FROM c";
            Assert.assertFalse(
                    "argument named materialize inside another hint must not materialize CTE",
                    explainBatch(argOnly).contains("Shared Read")
            );
            final String multiBlock = "WITH /*+ other(foo) */ /*+ materialize */ c AS (SELECT sym, v FROM cte_ts WHERE v > 10) SELECT sum(v) s FROM c UNION ALL SELECT max(v) s FROM c";
            TestUtils.assertContains(explainBatch(multiBlock), "Shared Read #1");
            assertBatchResult(multiBlock, "s\n20045\n200\n");

            final String quotedHint = "WITH \"my cte\" AS (SELECT sym, v FROM cte_ts WHERE v > 10) SELECT /*+ materialize(\"my cte\") */ sum(v) s FROM \"my cte\" UNION ALL SELECT max(v) s FROM \"my cte\"";
            TestUtils.assertContains(explainBatch(quotedHint), "Shared Read #1");
            assertBatchResult(quotedHint, "s\n20045\n200\n");

            // M6: ProjectionMerge must not collapse nested projection across a MATERIALIZED CTE
            final String nestedProj = "WITH c AS MATERIALIZED (SELECT sym, v FROM cte_ts) SELECT a.sym, count() FROM (SELECT sym, v FROM c) a JOIN (SELECT sym, v FROM c) b ON a.sym = b.sym GROUP BY a.sym ORDER BY a.sym";
            TestUtils.assertContains(explainBatch(nestedProj), "Shared Read #1");
            assertBatchResult(nestedProj, """
                    sym\tcount
                    s0\t1600
                    s1\t1600
                    s2\t1600
                    s3\t1600
                    s4\t1600
                    """);

            // #8935 HAVING + M2 MATERIALIZED CTE seam
            final String havingMat = "WITH c AS MATERIALIZED (SELECT sym, sum(v) s FROM cte_ts GROUP BY sym HAVING sum(v) > 3500) SELECT a.sym, a.s, b.s bs FROM c a JOIN c b ON a.sym = b.sym ORDER BY a.sym";
            TestUtils.assertContains(explainBatch(havingMat), "Shared Read #1");
            assertBatchResult(havingMat, """
                    sym\ts\tbs
                    s0\t4100\t4100
                    s1\t3940\t3940
                    s2\t3980\t3980
                    s3\t4020\t4020
                    s4\t4060\t4060
                    """);
        });
    }

    @Test
    public void testJoinSidesSymmetryWithSmallSlaveAndFilteredMaster() throws Exception {
        assertMemoryLeak(() -> {
            execute("""
                    CREATE TABLE js_big AS (
                        SELECT x::INT k, x v,
                               ('2024-01-01'::TIMESTAMP + x * 1_000_000L)::TIMESTAMP ts
                        FROM long_sequence(5_000)
                    ) TIMESTAMP(ts) PARTITION BY DAY""");
            execute("""
                    CREATE TABLE js_small AS (
                        SELECT (x * 10)::INT k, x w,
                               ('2024-01-01'::TIMESTAMP + x * 1_000_000L)::TIMESTAMP ts
                        FROM long_sequence(100)
                    ) TIMESTAMP(ts) PARTITION BY DAY""");

            // M2: filtered master (unknown runtime size) joined with small slave (<= 1,024 rows) under parallel & parallel(1)
            final String expected = "count\tsum\n33\t18513\n";
            assertBatchResult("SELECT count(), sum(a.v + b.w) FROM js_big a JOIN js_small b ON a.k = b.k WHERE a.v % 3 = 0", expected);
            assertBatchResult("SELECT /*+ parallel(1) */ count(), sum(a.v + b.w) FROM js_big a JOIN js_small b ON a.k = b.k WHERE a.v % 3 = 0", expected);
            assertBatchResult("SELECT /*+ leading(b a) */ count(), sum(a.v + b.w) FROM js_big a JOIN js_small b ON a.k = b.k WHERE a.v % 3 = 0", expected);
        });
    }

    @Test
    public void testQwpConstantBulkAppendAfterNullAndMultiSymbolBudget() throws Exception {
        assertMemoryLeak(() -> {
            // C4: prior batch with NULL rows followed by constant-column batch for DOUBLE/FLOAT/INT/LONG/SYMBOL
            execute("CREATE TABLE qwp_null_seed (d DOUBLE, f FLOAT, i INT, l LONG, s SYMBOL)");
            execute("INSERT INTO qwp_null_seed VALUES (NULL, NULL, NULL, NULL, NULL)");

            final QueryEngine prev = sqlExecutionContext.getQueryEngine();
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            try {
                try (RecordCursorFactory nullFactory = select("SELECT d, f, i, l, s FROM qwp_null_seed");
                     RecordCursor nullCursor = nullFactory.getCursor(sqlExecutionContext);
                     RecordCursorFactory constFactory = select("SELECT 1.5::DOUBLE d, 2.5::FLOAT f, 42::INT i, 99::LONG l, 'const_sym'::SYMBOL s FROM long_sequence(128)");
                     RecordCursor constCursor = constFactory.getCursor(sqlExecutionContext);
                     QwpEgressConnSymbolDict connDict = new QwpEgressConnSymbolDict();
                     QwpResultBatchBuffer buf = new QwpResultBatchBuffer()) {
                    final ObjList<QwpEgressColumnDef> cols = new ObjList<>();
                    for (int i = 0, n = nullFactory.getMetadata().getColumnCount(); i < n; i++) {
                        final QwpEgressColumnDef def = new QwpEgressColumnDef();
                        def.of(nullFactory.getMetadata().getColumnName(i), nullFactory.getMetadata().getColumnType(i));
                        cols.add(def);
                    }
                    buf.beginBatch(cols, nullCursor, connDict);
                    final ResultBatch b1 = ResultBatch.of(nullCursor);
                    Assert.assertNotNull(b1);
                    while (b1.poll() == ResultBatch.Status.READY) {
                        if (b1.remaining() > 0) {
                            Assert.assertEquals(1, buf.appendBatch(b1, b1.remaining(), Integer.MAX_VALUE));
                        }
                    }
                    Assert.assertEquals(1, buf.getRowCount());

                    // Append 128 constant rows into the SAME buffer while nullCount == 1 on every column!
                    final ResultBatch b2 = ResultBatch.of(constCursor);
                    Assert.assertNotNull(b2);
                    int constAppended = 0;
                    while (b2.poll() == ResultBatch.Status.READY) {
                        final int rem = b2.remaining();
                        if (rem > 0) {
                            constAppended += buf.appendBatch(b2, rem, Integer.MAX_VALUE);
                        }
                    }
                    Assert.assertEquals(128, constAppended);
                    Assert.assertEquals(129, buf.getRowCount());
                }

                // C5 + H3: multi-symbol bulk append under tight dictBudget (forces chunked flushes with uncached keys)
                execute("""
                        CREATE TABLE qwp_multi_sym AS (
                            SELECT x,
                                   CASE WHEN x % 23 = 0 THEN NULL ELSE ('a_' || (x % 40)) END::SYMBOL s1,
                                   CASE WHEN x % 29 = 0 THEN NULL ELSE ('b_' || (x % 35)) END::SYMBOL s2,
                                   ('2024-01-01'::TIMESTAMP + x * 1_000_000L)::TIMESTAMP ts
                            FROM long_sequence(300)
                        ) TIMESTAMP(ts) PARTITION BY DAY""");
                for (String sql : new String[]{
                        "SELECT x, s1, s2, ts FROM qwp_multi_sym",
                        "SELECT x, s1, s2, ts FROM qwp_multi_sym ORDER BY ts DESC"
                }) {
                    try (RecordCursorFactory factory = select(sql);
                         RecordCursor cursor = factory.getCursor(sqlExecutionContext);
                         QwpEgressConnSymbolDict connDict = new QwpEgressConnSymbolDict();
                         QwpResultBatchBuffer buf = new QwpResultBatchBuffer()) {
                        final ObjList<QwpEgressColumnDef> cols = new ObjList<>();
                        for (int i = 0, n = factory.getMetadata().getColumnCount(); i < n; i++) {
                            final QwpEgressColumnDef def = new QwpEgressColumnDef();
                            def.of(factory.getMetadata().getColumnName(i), factory.getMetadata().getColumnType(i));
                            cols.add(def);
                        }
                        final ResultBatch batch = ResultBatch.of(cursor);
                        Assert.assertNotNull(batch);
                        int totalRows = 0;
                        while (batch.poll() == ResultBatch.Status.READY) {
                            while (batch.remaining() > 0) {
                                buf.beginBatch(cols, cursor, connDict);
                                final int appended = buf.appendBatch(batch, batch.remaining(), 4);
                                Assert.assertTrue("must make progress under tight dict budget", appended > 0);
                                Assert.assertEquals("buffer row count must match appended", appended, buf.getRowCount());
                                totalRows += appended;
                            }
                        }
                        Assert.assertEquals(sql, 300, totalRows);
                    }
                }
            } finally {
                sqlExecutionContext.setQueryEngine(prev);
            }
        });
    }

    @Test
    public void testRankedWindowTopNOuterTimestampAndNullsSpecGuard() throws Exception {
        assertMemoryLeak(() -> {
            execute("""
                    CREATE TABLE win_ts AS (
                        SELECT ('s' || (x % 5))::SYMBOL sym,
                               (x * 37 % 101)::DOUBLE price,
                               x id,
                               ('2024-01-01'::TIMESTAMP + x * 60_000_000L)::TIMESTAMP ts
                        FROM long_sequence(300)
                    ) TIMESTAMP(ts) PARTITION BY DAY""");

            final long baseTs = MicrosFormatUtils.parseTimestamp("2024-01-01T00:00:00.000000Z");
            final List<long[]> ranked = new ArrayList<>(300);
            for (long x = 1; x <= 300; x++) {
                ranked.add(new long[]{x, (x * 37) % 101});
            }
            ranked.sort(Comparator.comparingLong((long[] r) -> r[1]).reversed().thenComparingLong(r -> r[0]));
            final int[] rnOfId = new int[301];
            for (int i = 0; i < ranked.size(); i++) {
                rnOfId[(int) ranked.get(i)[0]] = i + 1;
            }

            // C6: outer SELECT ts must not trip PlanVerifier OUTPUT_TIMESTAMP
            final StringSink expTop5ByRn = new StringSink();
            expTop5ByRn.put("ts\tid\trn\n");
            for (int i = 0; i < 5; i++) {
                final long id = ranked.get(i)[0];
                MicrosTimestampDriver.INSTANCE.append(expTop5ByRn, baseTs + id * 60_000_000L);
                expTop5ByRn.put('\t').put(id).put('\t').put(i + 1).put('\n');
            }
            final String outerTs = "SELECT ts, id, rn FROM (SELECT ts, id, row_number() OVER (ORDER BY price DESC, id ASC) rn FROM win_ts) WHERE rn <= 5";
            TestUtils.assertContains(explainBatch(outerTs), "Top K");
            assertBatchResult("SELECT ts, id, rn FROM (" + outerTs + ") ORDER BY rn", expTop5ByRn.toString());
            // Verify direct execution succeeds without ORDER BY wrapper too
            Assert.assertEquals(6, runBatch(outerTs).split("\n").length);

            // C6: outer DISTINCT, LIMIT, and relational JOIN over outer SELECT ts
            final StringSink expTop5ById = new StringSink();
            expTop5ById.put("ts\tid\n");
            final StringSink expTop5JoinSym = new StringSink();
            expTop5JoinSym.put("ts\tid\tsym\n");
            final StringSink expTop5Star = new StringSink();
            expTop5Star.put("ts\tid\tprice\trn\tbid\tbsym\n");
            for (int id = 1; id <= 300; id++) {
                if (rnOfId[id] <= 5) {
                    final long ts = baseTs + id * 60_000_000L;
                    final double price = (id * 37) % 101;
                    MicrosTimestampDriver.INSTANCE.append(expTop5ById, ts);
                    expTop5ById.put('\t').put(id).put('\n');
                    MicrosTimestampDriver.INSTANCE.append(expTop5JoinSym, ts);
                    expTop5JoinSym.put('\t').put(id).put("\ts").put(id % 5).put('\n');
                    MicrosTimestampDriver.INSTANCE.append(expTop5Star, ts);
                    expTop5Star.put('\t').put(id).put('\t').put(price).put('\t').put(rnOfId[id]).put('\t').put(id).put("\ts").put(id % 5).put('\n');
                }
            }
            assertBatchResult(
                    "SELECT DISTINCT ts, id FROM (SELECT ts, id, row_number() OVER (ORDER BY price DESC, id ASC) rn FROM win_ts) WHERE rn <= 5 ORDER BY id",
                    expTop5ById.toString()
            );
            assertBatchResult(
                    "SELECT a.ts, a.id, b.sym FROM (SELECT ts, id, row_number() OVER (ORDER BY price DESC, id ASC) rn FROM win_ts) a JOIN win_ts b ON a.id = b.id WHERE a.rn <= 5 ORDER BY a.id",
                    expTop5JoinSym.toString()
            );

            // C6: downstream consumers requiring designated timestamp order must stay valid
            final TreeMap<Long, Long> hourlyCounts = new TreeMap<>();
            for (int id = 1; id <= 300; id++) {
                if (rnOfId[id] <= 50) {
                    final long ts = baseTs + id * 60_000_000L;
                    final long hourBucket = Math.floorDiv(ts, 3_600_000_000L) * 3_600_000_000L;
                    hourlyCounts.merge(hourBucket, 1L, Long::sum);
                }
            }
            final StringSink expHourly = new StringSink();
            expHourly.put("ts\tcount\n");
            for (Map.Entry<Long, Long> entry : hourlyCounts.entrySet()) {
                MicrosTimestampDriver.INSTANCE.append(expHourly, entry.getKey());
                expHourly.put('\t').put(entry.getValue()).put('\n');
            }
            assertBatchResult(
                    "SELECT ts, count() FROM (SELECT ts, id, row_number() OVER (ORDER BY price DESC, id ASC) rn FROM win_ts) WHERE rn <= 50 SAMPLE BY 1h",
                    expHourly.toString()
            );

            final StringSink expAsof10 = new StringSink();
            expAsof10.put("ts\tid\tbid\n");
            final StringSink expEma10 = new StringSink();
            expEma10.put("ts\tid\te\n");
            final StringSink expVwema10 = new StringSink();
            expVwema10.put("ts\tid\te\n");
            final StringSink expRange10 = new StringSink();
            expRange10.put("ts\tid\ts\n");
            boolean hasPrev = false;
            long prevTs = 0;
            double prevEma = 0.0;
            double prevNum = 0.0;
            double prevDen = 0.0;
            for (int id = 1; id <= 300; id++) {
                if (rnOfId[id] <= 10) {
                    final long ts = baseTs + id * 60_000_000L;
                    final double price = (id * 37) % 101;
                    MicrosTimestampDriver.INSTANCE.append(expAsof10, ts);
                    expAsof10.put('\t').put(id).put('\t').put(id).put('\n');

                    final double ema;
                    final double vwema;
                    if (!hasPrev) {
                        ema = price;
                        prevNum = price * price;
                        prevDen = price;
                        vwema = prevNum / prevDen;
                        hasPrev = true;
                    } else {
                        final long dt = ts - prevTs;
                        final double alpha = dt <= 0 ? 1.0 : 1.0 - StrictMath.exp(-(double) dt / 10_000_000.0);
                        ema = alpha * price + (1.0 - alpha) * prevEma;
                        prevNum = alpha * price * price + (1.0 - alpha) * prevNum;
                        prevDen = alpha * price + (1.0 - alpha) * prevDen;
                        vwema = prevNum / prevDen;
                    }
                    prevTs = ts;
                    prevEma = ema;

                    MicrosTimestampDriver.INSTANCE.append(expEma10, ts);
                    expEma10.put('\t').put(id).put('\t').put(ema).put('\n');
                    MicrosTimestampDriver.INSTANCE.append(expVwema10, ts);
                    expVwema10.put('\t').put(id).put('\t').put(vwema).put('\n');
                    MicrosTimestampDriver.INSTANCE.append(expRange10, ts);
                    expRange10.put('\t').put(id).put('\t').put(price).put('\n');
                }
            }
            assertBatchResult(
                    "SELECT a.ts, a.id, b.id bid FROM (SELECT ts, id, row_number() OVER (ORDER BY price DESC, id ASC) rn FROM win_ts) a ASOF JOIN win_ts b WHERE a.rn <= 10",
                    expAsof10.toString()
            );

            // R2-H1: WindowPlan.readsDesignatedTimestamp() (time-decay EMA/VWEMA and RANGE CURRENT ROW without ORDER BY)
            // above unpartitioned row_number() must preserve designated timestamp order (skipping Top-K pushdown).
            final String[][] tsReadingWindowCases = {
                    {"SELECT ts, id, avg(price, 'second', 10) OVER (ORDER BY id) e FROM (SELECT ts, id, price, row_number() OVER (ORDER BY price DESC, id ASC) rn FROM win_ts) WHERE rn <= 10", expEma10.toString()},
                    {"SELECT ts, id, avg(price, 'second', 10, price) OVER (ORDER BY id) e FROM (SELECT ts, id, price, row_number() OVER (ORDER BY price DESC, id ASC) rn FROM win_ts) WHERE rn <= 10", expVwema10.toString()},
                    {"SELECT ts, id, sum(price) OVER (RANGE BETWEEN CURRENT ROW AND CURRENT ROW) s FROM (SELECT ts, id, price, row_number() OVER (ORDER BY price DESC, id ASC) rn FROM win_ts) WHERE rn <= 10", expRange10.toString()}
            };
            for (String[] c : tsReadingWindowCases) {
                Assert.assertFalse("WindowTopN must skip Top-K when outer window reads designated timestamp: " + c[0],
                        explainBatch(c[0]).contains("Top K"));
                assertBatchResult(c[0], c[1]);
            }

            // R2-H2: explicit TIMESTAMP(ts) on a relational join over unpartitioned row_number() (with and without
            // projection) must preserve designated timestamp
            final String[][] explicitTsJoinTopNCases = {
                    {"SELECT ts, id, sym FROM (SELECT a.ts, a.id, b.sym FROM (SELECT ts, id, price, row_number() OVER (ORDER BY price DESC, id ASC) rn FROM win_ts) a JOIN win_ts b ON a.id = b.id WHERE a.rn <= 5) TIMESTAMP(ts)", expTop5JoinSym.toString()},
                    {"SELECT * FROM (SELECT * FROM (SELECT ts, id, price, row_number() OVER (ORDER BY price DESC, id ASC) rn FROM win_ts) a JOIN (SELECT id bid, sym bsym FROM win_ts) b ON a.id = b.bid WHERE a.rn <= 5) TIMESTAMP(ts)", expTop5Star.toString()}
            };
            for (String[] c : explicitTsJoinTopNCases) {
                final String explicitTsJoinTopN = c[0];
                final QueryEngine prevTopNEngine = sqlExecutionContext.getQueryEngine();
                sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
                try (RecordCursorFactory factory = select(explicitTsJoinTopN)) {
                    Assert.assertTrue("explicit TIMESTAMP(ts) join over WindowTopN must keep timestampIndex: " + explicitTsJoinTopN,
                            factory.getMetadata().getTimestampIndex() >= 0);
                } finally {
                    sqlExecutionContext.setQueryEngine(prevTopNEngine);
                }
                Assert.assertFalse("WindowTopN must skip Top-K under explicit TIMESTAMP(ts) join: " + explicitTsJoinTopN,
                        explainBatch(explicitTsJoinTopN).contains("Top K"));
                assertBatchResult(explicitTsJoinTopN, c[1]);
            }

            // C7: second row_number() with IGNORE NULLS must NOT be rewritten by WindowTopN
            final StringSink expUnpartIgnore = new StringSink();
            expUnpartIgnore.put("id\trn1\trn2\n");
            for (int i = 0; i < 5; i++) {
                expUnpartIgnore.put(ranked.get(i)[0]).put('\t').put(i + 1).put('\t').put(i + 1).put('\n');
            }
            final String unpartIgnore = "SELECT id, rn1, rn2 FROM (SELECT id, row_number() OVER (ORDER BY price DESC, id ASC) rn1, row_number() IGNORE NULLS OVER (ORDER BY price DESC, id ASC) rn2 FROM win_ts) WHERE rn1 <= 5 ORDER BY rn1";
            Assert.assertFalse("WindowTopN must skip second row_number() with IGNORE NULLS",
                    explainBatch(unpartIgnore).contains("Top K"));
            assertBatchResult(unpartIgnore, expUnpartIgnore.toString());

            final String partIgnore = "SELECT sym, id, rn1, rn2 FROM (SELECT sym, id, ts, row_number() OVER (PARTITION BY sym ORDER BY ts DESC) rn1, row_number() IGNORE NULLS OVER (PARTITION BY sym ORDER BY ts DESC) rn2 FROM win_ts) WHERE rn1 = 1 ORDER BY sym";
            Assert.assertFalse("WindowTopN must skip partitioned second row_number() with IGNORE NULLS",
                    explainBatch(partIgnore).contains("Latest By"));
            assertBatchResult(partIgnore, """
                    sym\tid\trn1\trn2
                    s0\t300\t1\t1
                    s1\t296\t1\t1
                    s2\t297\t1\t1
                    s3\t298\t1\t1
                    s4\t299\t1\t1
                    """);
        });
    }

    @Test
    public void testTimestampEndpointsCompositePartitionFallibleProjectionAndMemoryTracker() throws Exception {
        setProperty(PropertyKey.CAIRO_O3_PARTITION_MERGE_APPEND_ENABLED, "true");
        setProperty(PropertyKey.CAIRO_O3_PARTITION_SPLIT_MIN_SIZE, 256);
        try {
            assertMemoryLeak(() -> {
                // C1: composite native partition must not read raw offsets 0 / (partRows-1)<<3
                execute("CREATE TABLE comp_ep (ts TIMESTAMP, v LONG) TIMESTAMP(ts) PARTITION BY 15 MINUTES WAL");
                execute("INSERT INTO comp_ep SELECT timestamp_sequence('2024-01-01T00:15', 1_000_000L), x FROM long_sequence(900)");
                drainWalQueue();
                execute("INSERT INTO comp_ep VALUES ('2024-01-01T00:45:00', 0)");
                drainWalQueue();
                execute("INSERT INTO comp_ep VALUES ('2024-01-01T00:15:00.5', -1), ('2024-01-01T00:29:59.5', -2)");
                drainWalQueue();
                try (TableReader reader = getReader("comp_ep")) {
                    Assert.assertTrue("fixture left partition 0 plain", reader.getTxFile().isPartitionComposite(0));
                }
                assertBatchResult(
                        "SELECT min(ts), max(ts), count() FROM comp_ep",
                        "min\tmax\tcount\n2024-01-01T00:15:00.000000Z\t2024-01-01T00:45:00.000000Z\t903\n"
                );
                assertBatchResult(
                        "SELECT min(ts), max(ts), first(ts), last(ts), count() FROM comp_ep WHERE ts IN '2024-01-01T00:15;15m'",
                        "min\tmax\tfirst\tlast\tcount\n2024-01-01T00:15:00.000000Z\t2024-01-01T00:29:59.500000Z\t2024-01-01T00:15:00.000000Z\t2024-01-01T00:29:59.500000Z\t902\n"
                );

                // H2: computed and observed projections beneath max(ts) must NOT be bypassed by TimestampEndpoints
                execute("CREATE TABLE obs_ep (ts TIMESTAMP, v LONG) TIMESTAMP(ts) PARTITION BY DAY");
                execute("INSERT INTO obs_ep VALUES ('2024-01-01T00:00:00Z', 1), ('2024-01-01T00:01:00Z', 2), ('2024-01-01T00:02:00Z', 3)");
                // Shifted timestamp declared as designated timestamp must reflect the computed +1s shift
                assertBatchResult(
                        "SELECT min(ts), max(ts) FROM ((SELECT (ts + 1_000_000L)::TIMESTAMP ts FROM obs_ep) TIMESTAMP(ts))",
                        "min\tmax\n2024-01-01T00:00:01.000000Z\t2024-01-01T00:02:01.000000Z\n"
                );
                // Observed projection must execute on every row rather than being skipped by TimestampEndpoints
                TestLatchedCounterFunctionFactory.reset(null);
                final String obsSql = "SELECT max(ts) FROM ((SELECT CASE WHEN test_latched_counter() THEN ts ELSE ts END ts FROM obs_ep) TIMESTAMP(ts))";
                final String obsOut = runBatch(obsSql);
                TestUtils.assertEquals("max\n2024-01-01T00:02:00.000000Z\n", obsOut);
                Assert.assertEquals("observed projection beneath max(ts) must run on every row",
                        3L, TestLatchedCounterFunctionFactory.getCount());

                // M3 + R2-H3: Parquet interval endpoint slicing accounts BOTH colIds and RowGroupBuffers to MemoryTracker
                execute("""
                        CREATE TABLE pq_ep_mt AS (
                            SELECT x, ('2024-01-01'::TIMESTAMP + x * 60_000_000L)::TIMESTAMP ts
                            FROM long_sequence(2_000)
                        ) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL""");
                execute("ALTER TABLE pq_ep_mt CONVERT PARTITION TO PARQUET WHERE ts >= '2024-01-01'");
                final String pqSliceSql = "SELECT min(ts), max(ts), count() FROM pq_ep_mt WHERE ts BETWEEN '2024-01-01T06:00:00Z' AND '2024-01-02T06:00:00Z'";
                final String pqSliceExpected = "min\tmax\tcount\n2024-01-01T06:00:00.000000Z\t2024-01-02T06:00:00.000000Z\t1441\n";
                try (MemoryTracker tracker = engine.getMemoryTrackerProvider().acquire(
                        sqlExecutionContext.getSecurityContext(), 101, MemoryTrackerWorkload.QUERY
                )) {
                    sqlExecutionContext.setMemoryTracker(tracker);
                    try {
                        TestUtils.assertEquals(pqSliceExpected, runBatch(pqSliceSql));
                    } finally {
                        sqlExecutionContext.setMemoryTracker(null);
                    }
                    Assert.assertEquals("ParquetSliceScratch must release tracked bytes", 0L, tracker.getUsed());
                }

                // R2-H3: under a 64-byte limit (> 8-byte colIds and > 24-byte result), a native endpoint query
                // succeeds while Parquet slice decoding MUST charge RowGroupBuffers and throw OOM cleanly.
                setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 64);
                try {
                    final String nativeEpExpected = "min\tmax\tcount\n2024-01-01T00:00:00.000000Z\t2024-01-01T00:02:00.000000Z\t3\n";
                    try (MemoryTracker nativeTracker = engine.getMemoryTrackerProvider().acquire(
                            sqlExecutionContext.getSecurityContext(), 102, MemoryTrackerWorkload.QUERY
                    )) {
                        sqlExecutionContext.setMemoryTracker(nativeTracker);
                        try {
                            TestUtils.assertEquals(nativeEpExpected, runBatch("SELECT min(ts), max(ts), count() FROM obs_ep"));
                        } finally {
                            sqlExecutionContext.setMemoryTracker(null);
                        }
                        Assert.assertEquals(0L, nativeTracker.getUsed());
                    }

                    try (MemoryTracker tightTracker = engine.getMemoryTrackerProvider().acquire(
                            sqlExecutionContext.getSecurityContext(), 103, MemoryTrackerWorkload.QUERY
                    )) {
                        sqlExecutionContext.setMemoryTracker(tightTracker);
                        try {
                            runBatch(pqSliceSql);
                            Assert.fail("expected CairoException OOM under 64-byte MemoryTracker limit");
                        } catch (CairoException expected) {
                            Assert.assertTrue("expected out-of-memory error, got: " + expected.getMessage(),
                                    expected.isOutOfMemory());
                        } finally {
                            sqlExecutionContext.setMemoryTracker(null);
                        }
                        Assert.assertEquals("failed ParquetSliceScratch must leave zero tracked bytes", 0L, tightTracker.getUsed());
                    }
                } finally {
                    setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 0);
                }

                // Verify clean recovery on the same query after OOM
                try (MemoryTracker recoveryTracker = engine.getMemoryTrackerProvider().acquire(
                        sqlExecutionContext.getSecurityContext(), 104, MemoryTrackerWorkload.QUERY
                )) {
                    sqlExecutionContext.setMemoryTracker(recoveryTracker);
                    try {
                        TestUtils.assertEquals(pqSliceExpected, runBatch(pqSliceSql));
                    } finally {
                        sqlExecutionContext.setMemoryTracker(null);
                    }
                    Assert.assertEquals(0L, recoveryTracker.getUsed());
                }
            });
        } finally {
            setProperty(PropertyKey.CAIRO_O3_PARTITION_MERGE_APPEND_ENABLED, "false");
        }
    }

    @Test
    public void testNestedWindowTopNRefreshesTimestampsWithinPass() throws Exception {
        assertMemoryLeak(() -> {
            execute("""
                    CREATE TABLE nested_topn AS (
                        SELECT ('k' || (x % 4))::SYMBOL k,
                               ((x * 37) % 101)::LONG v,
                               ('2024-01-01'::TIMESTAMP + x * 1_000_000L)::TIMESTAMP ts
                        FROM long_sequence(80)
                    ) TIMESTAMP(ts) PARTITION BY DAY""");
            execute("""
                    CREATE TABLE nested_topn_unsorted AS (
                        SELECT ('k' || (x % 4))::SYMBOL k,
                               ((x * 37) % 101)::LONG v,
                               ('2024-01-01'::TIMESTAMP + ((81 - x) * 1_000_000L))::TIMESTAMP ts
                        FROM long_sequence(80)
                    )""");

            final long baseTs = MicrosFormatUtils.parseTimestamp("2024-01-01T00:00:00.000000Z");
            // Each row: [ts, v, kIdx]
            final List<long[]> sortedRows = new ArrayList<>(80);
            final List<long[]> unsortedRows = new ArrayList<>(80);
            for (long x = 1; x <= 80; x++) {
                final long v = (x * 37) % 101;
                final long kIdx = x % 4;
                sortedRows.add(new long[]{baseTs + x * 1_000_000L, v, kIdx});
                unsortedRows.add(new long[]{baseTs + (81 - x) * 1_000_000L, v, kIdx});
            }

            final List<long[]> top20ByVDesc = new ArrayList<>(sortedRows);
            top20ByVDesc.sort(Comparator.comparingLong((long[] r) -> r[1]).reversed()
                    .thenComparing(Comparator.comparingLong((long[] r) -> r[0]).reversed()));
            final List<long[]> top20Slice = new ArrayList<>(top20ByVDesc.subList(0, 20));

            final List<long[]> q1Rows = new ArrayList<>(top20Slice);
            q1Rows.sort(Comparator.comparingLong((long[] r) -> r[1]).thenComparingLong(r -> r[0]));

            final List<long[]> q2Rows = new ArrayList<>(top20Slice);
            q2Rows.sort(Comparator.comparingLong(r -> r[0]));

            final List<long[]> unsortedTop20Ts = new ArrayList<>(unsortedRows);
            unsortedTop20Ts.sort(Comparator.comparingLong(r -> r[0]));
            final List<long[]> q3Rows = new ArrayList<>(unsortedTop20Ts.subList(0, 20));
            q3Rows.sort(Comparator.comparingLong((long[] r) -> r[1]).reversed().thenComparingLong(r -> r[0]));

            final long[][] latestByK = new long[4][];
            for (long[] r : sortedRows) {
                latestByK[(int) r[2]] = r;
            }
            final List<long[]> q4Rows = new ArrayList<>(4);
            for (int k = 0; k < 4; k++) {
                q4Rows.add(latestByK[k]);
            }
            q4Rows.sort(Comparator.comparingLong((long[] r) -> r[1]).reversed().thenComparingLong(r -> r[0]));

            final StringSink expQ4 = new StringSink();
            expQ4.put("k\tts\tv\trn2\n");
            for (int i = 0; i < 2; i++) {
                final long[] r = q4Rows.get(i);
                expQ4.put('k').put(r[2]).put('\t');
                MicrosTimestampDriver.INSTANCE.append(expQ4, r[0]);
                expQ4.put('\t').put(r[1]).put('\t').put(i + 1).put('\n');
            }

            final StringSink expQ5 = new StringSink();
            expQ5.put("ts\tv\te\n");
            double ema = 0.0;
            long prevTs = 0;
            for (int i = 0; i < 5; i++) {
                final long[] r = q2Rows.get(i);
                final double v = r[1];
                if (i == 0) {
                    ema = v;
                } else {
                    final long dt = r[0] - prevTs;
                    final double alpha = dt <= 0 ? 1.0 : 1.0 - StrictMath.exp(-(double) dt / 10_000_000.0);
                    ema = alpha * v + (1.0 - alpha) * ema;
                }
                prevTs = r[0];
                MicrosTimestampDriver.INSTANCE.append(expQ5, r[0]);
                expQ5.put('\t').put(r[1]).put('\t').put(Numbers.roundHalfUpPosScale(ema, 6)).put('\n');
            }

            final String expQ2 = expectedTsVRn(q2Rows, 5);

            // Inner unpartitioned Top-N sorts by v DESC (clearing designated ts); outer Top-N sorts by v ASC.
            assertBatchResult("""
                    SELECT ts, v, rn2 FROM (
                        SELECT ts, v, row_number() OVER (ORDER BY v ASC, ts ASC) rn2 FROM (
                            SELECT ts, v, row_number() OVER (ORDER BY v DESC, ts DESC) rn1 FROM nested_topn
                        ) WHERE rn1 <= 20
                    ) WHERE rn2 <= 5 ORDER BY rn2""", expectedTsVRn(q1Rows, 5));
            // Inner unpartitioned Top-N clears designated ts; outer Top-N re-orders by ts ASC.
            assertBatchResult("""
                    SELECT ts, v, rn2 FROM (
                        SELECT ts, v, row_number() OVER (ORDER BY ts ASC) rn2 FROM (
                            SELECT ts, v, row_number() OVER (ORDER BY v DESC, ts DESC) rn1 FROM nested_topn
                        ) WHERE rn1 <= 20
                    ) WHERE rn2 <= 5 ORDER BY rn2""", expQ2);
            // Unsorted table: inner Top-N orders by ts ASC (designating ts); outer Top-N orders by v DESC.
            assertBatchResult("""
                    SELECT ts, v, rn2 FROM (
                        SELECT ts, v, row_number() OVER (ORDER BY v DESC, ts ASC) rn2 FROM (
                            SELECT ts, v, row_number() OVER (ORDER BY ts ASC) rn1 FROM nested_topn_unsorted
                        ) WHERE rn1 <= 20
                    ) WHERE rn2 <= 5 ORDER BY rn2""", expectedTsVRn(q3Rows, 5));
            // Inner partitioned LATEST BY (rn1 = 1) wrapped in outer unpartitioned Top-N.
            assertBatchResult("""
                    SELECT k, ts, v, rn2 FROM (
                        SELECT k, ts, v, row_number() OVER (ORDER BY v DESC, ts ASC) rn2 FROM (
                            SELECT k, ts, v, row_number() OVER (PARTITION BY k ORDER BY ts DESC) rn1 FROM nested_topn
                        ) WHERE rn1 = 1
                    ) WHERE rn2 <= 2 ORDER BY rn2""", expQ4.toString());
            // Outer consumer requires designated timestamp (time-decay EMA): inner non-ts Top-N must not break ts order.
            assertBatchResult("""
                    SELECT ts, v, round(e, 6) e FROM (
                        SELECT ts, v, avg(v::DOUBLE, 'second', 10) OVER (ORDER BY ts) e FROM (
                            SELECT ts, v, row_number() OVER (ORDER BY ts ASC) rn2 FROM (
                                SELECT ts, v, row_number() OVER (ORDER BY v DESC, ts DESC) rn1 FROM nested_topn
                            ) WHERE rn1 <= 20
                        ) WHERE rn2 <= 5
                    ) ORDER BY ts""", expQ5.toString());

            // Without outer ORDER BY: inner Top-N clears ts, outer Top-N sorts by ts ASC and re-establishes ts at index 0.
            final String reorderedTsSql = """
                    SELECT ts, v, rn2 FROM (
                        SELECT ts, v, row_number() OVER (ORDER BY ts ASC) rn2 FROM (
                            SELECT ts, v, row_number() OVER (ORDER BY v DESC, ts DESC) rn1 FROM nested_topn
                        ) WHERE rn1 <= 20
                    ) WHERE rn2 <= 5""";
            assertBatchResult(reorderedTsSql, expQ2);
            final QueryEngine prev = sqlExecutionContext.getQueryEngine();
            try {
                sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
                try (RecordCursorFactory f = select(reorderedTsSql)) {
                    Assert.assertEquals(0, f.getMetadata().getTimestampIndex());
                }
            } finally {
                sqlExecutionContext.setQueryEngine(prev);
            }
        });
    }

    @Test
    public void testOrderPlanningDerivesTimestampsBottomUpOnSortRemoval() throws Exception {
        assertMemoryLeak(() -> {
            // Unsorted table (no designated timestamp) with out-of-order timestamps.
            execute("""
                    CREATE TABLE unsorted_ema AS (
                        SELECT (x % 3)::INT k,
                               ((x * 13) % 29)::DOUBLE v,
                               ('2024-01-01'::TIMESTAMP + ((41 - x) * 1_000_000L))::TIMESTAMP ts
                        FROM long_sequence(40)
                    )""");

            final long baseTs = MicrosFormatUtils.parseTimestamp("2024-01-01T00:00:00.000000Z");
            final StringSink expEma = new StringSink();
            expEma.put("ts\tk\te\n");
            for (int k = 0; k < 3; k++) {
                boolean hasPrev = false;
                long prevTs = 0;
                double ema = 0.0;
                // ts ASC corresponds to x = 40 down to 1
                for (int x = 40; x >= 1; x--) {
                    if (x % 3 != k) {
                        continue;
                    }
                    final long ts = baseTs + (41L - x) * 1_000_000L;
                    final double v = (x * 13) % 29;
                    if (!hasPrev) {
                        ema = v;
                        hasPrev = true;
                    } else {
                        final long dt = ts - prevTs;
                        final double alpha = dt <= 0 ? 1.0 : 1.0 - StrictMath.exp(-(double) dt / 10_000_000.0);
                        ema = alpha * v + (1.0 - alpha) * ema;
                    }
                    prevTs = ts;
                    MicrosTimestampDriver.INSTANCE.append(expEma, ts);
                    expEma.put('\t').put(k).put('\t').put(Numbers.roundHalfUpPosScale(ema, 6)).put('\n');
                }
            }

            // Scenario A: inner ORDER BY ts is dropped under outer ORDER BY ts, so the intermediate FilterPlan's
            // designated timestamp must clear to -1 before OrderPlanning inspects the middle SortPlan; otherwise
            // the middle SortPlan would also be dropped and time-decay EMA would read unsorted rows.
            final String emaSql = """
                    SELECT ts, k, round(e, 6) e FROM (
                        SELECT ts, k, avg(v, 'second', 10) OVER (PARTITION BY k ORDER BY k) e FROM (
                            SELECT ts, k, v FROM (
                                SELECT ts, k, v FROM unsorted_ema ORDER BY ts
                            ) WHERE v >= 0 ORDER BY ts
                        )
                    ) ORDER BY k, ts""";
            assertBatchResult(emaSql, expEma.toString());
            final String emaPlan = explainBatch(emaSql);
            TestUtils.assertContains(emaPlan, "Sort");

            // Scenario B: single-row input (keyless AggregatePlan) with nested ORDER BY ts over FilterPlan.
            // Dropping the inner sort clears FilterPlan's designated timestamp, so the outer single-row sort
            // must stay to preserve the designated timestamp on the output.
            final String singleRowSql = """
                    SELECT ts, c FROM (
                        SELECT ts, c FROM (
                            SELECT max(ts) ts, count() c FROM unsorted_ema ORDER BY ts
                        ) WHERE c > 0
                    ) ORDER BY ts""";
            assertBatchResult(singleRowSql, "ts\tc\n2024-01-01T00:00:40.000000Z\t40\n");
            final QueryEngine prev = sqlExecutionContext.getQueryEngine();
            try {
                sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
                try (RecordCursorFactory f = select(singleRowSql)) {
                    Assert.assertEquals(0, f.getMetadata().getTimestampIndex());
                }
            } finally {
                sqlExecutionContext.setQueryEngine(prev);
            }
        });
    }

    @Test
    public void testSuppressedTimestampPreservedAcrossOrderPlanningAndProjectionMerge() throws Exception {
        assertMemoryLeak(() -> {
            execute("""
                    CREATE TABLE supp_ts AS (
                        SELECT x v,
                               ('2024-01-01'::TIMESTAMP + x * 1_000_000L)::TIMESTAMP ts
                        FROM long_sequence(20)
                    ) TIMESTAMP(ts) PARTITION BY DAY""");

            final long baseTs = MicrosFormatUtils.parseTimestamp("2024-01-01T00:00:00.000000Z");
            final StringSink expLimit10 = new StringSink();
            expLimit10.put("t2\tw\n");
            for (long x = 1; x <= 10; x++) {
                MicrosTimestampDriver.INSTANCE.append(expLimit10, baseTs + x * 1_000_000L);
                expLimit10.put('\t').put(x + 1).put('\n');
            }
            final StringSink expTsPlus2 = new StringSink();
            expTsPlus2.put("t2\tw\n");
            final StringSink expT2V1 = new StringSink();
            expT2V1.put("t2\tv1\n");
            final StringSink expSampled = new StringSink();
            expSampled.put("t2\tcount\n");
            for (long x = 1; x <= 20; x++) {
                final long ts = baseTs + x * 1_000_000L;
                MicrosTimestampDriver.INSTANCE.append(expTsPlus2, ts);
                expTsPlus2.put('\t');
                MicrosTimestampDriver.INSTANCE.append(expTsPlus2, ts + 2);
                expTsPlus2.put('\n');
                MicrosTimestampDriver.INSTANCE.append(expT2V1, ts);
                expT2V1.put('\t').put(x).put('\n');
                MicrosTimestampDriver.INSTANCE.append(expSampled, ts);
                expSampled.put("\t1\n");
            }

            final String[][] suppressedCases = {
                    // ProjectionMerge.absorbColumnProject(ProjectPlan) across LIMIT (OrderBinder hidden sort-key suppression)
                    {"SELECT t2, v1 + 1 w FROM (SELECT v AS v1, v AS v2, ts AS t2 FROM supp_ts ORDER BY ts LIMIT 10)", expLimit10.toString()},
                    // ProjectionMerge.mergeComputingProject (translating copy suppression on s.ts AS t2)
                    {"SELECT t2, x + 1 w FROM (SELECT ts + 1 AS x, s.ts AS t2 FROM supp_ts s)", expTsPlus2.toString()},
                    // ProjectionMerge.mergeNestedProjections (OrderBinder hidden sort-key suppression)
                    {"SELECT t2, v1 FROM (SELECT v AS v1, v AS v2, ts AS t2 FROM supp_ts ORDER BY ts)", expT2V1.toString()},
                    // OrderPlanning hidden sort-key prefix collapse when single-row sort is dropped
                    {"SELECT v AS v1, v AS v2, ts AS t2 FROM (SELECT ts, v FROM supp_ts LIMIT 1) ORDER BY ts", "v1\tv2\tt2\n1\t1\t2024-01-01T00:00:01.000000Z\n"}
            };

            final QueryEngine prev = sqlExecutionContext.getQueryEngine();
            try {
                for (String[] c : suppressedCases) {
                    final String sql = c[0];
                    assertBatchResult(sql, c[1]);
                    sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
                    final int batchTsIdx;
                    try (RecordCursorFactory f = select(sql)) {
                        batchTsIdx = f.getMetadata().getTimestampIndex();
                    }
                    Assert.assertEquals("suppressed timestamp must remain -1 in BATCH for: " + sql, -1, batchTsIdx);
                }

                // An intervening ORDER BY t2 newly designates t2 on the outer projection; mergeNestedProjections
                // must not wipe out that designated timestamp when absorbing the suppressed inner projection.
                final String reorderedBySuppressedSql =
                        "SELECT t2, v1 FROM (SELECT v AS v1, v AS v2, ts AS t2 FROM supp_ts ORDER BY ts) ORDER BY t2";
                assertBatchResult(reorderedBySuppressedSql, expT2V1.toString());
                sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
                try (RecordCursorFactory f = select(reorderedBySuppressedSql)) {
                    Assert.assertEquals(0, f.getMetadata().getTimestampIndex());
                }

                final String sampleByReorderedSql =
                        "SELECT t2, count() FROM (" + reorderedBySuppressedSql + ") SAMPLE BY 1s";
                assertBatchResult(sampleByReorderedSql, expSampled.toString());
                sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
                try (RecordCursorFactory f = select(sampleByReorderedSql)) {
                    Assert.assertEquals(0, f.getMetadata().getTimestampIndex());
                }
            } finally {
                sqlExecutionContext.setQueryEngine(prev);
            }
        });
    }

    private static void assertBatchResult(
            SqlCompiler compiler,
            SqlExecutionContext ctx,
            String sql,
            String expected
    ) throws Exception {
        final StringSink actual = new StringSink();
        final QueryEngine prev = ctx.getQueryEngine();
        try {
            ctx.setQueryEngine(QueryEngine.BATCH);
            try (RecordCursorFactory f = compiler.compile(sql, ctx).getRecordCursorFactory();
                 RecordCursor c = f.getCursor(ctx)) {
                CursorPrinter.println(c, f.getMetadata(), actual);
                TestUtils.assertEquals(sql, expected, actual);
                actual.clear();
                c.toTop();
                CursorPrinter.println(c, f.getMetadata(), actual);
                TestUtils.assertEquals(sql + " (toTop)", expected, actual);
            }
        } finally {
            ctx.setQueryEngine(prev);
        }
    }

    private static String expectedBfHitRows(long baseTs, boolean forward, boolean includeTs, int limit) {
        final StringSink sink = new StringSink();
        sink.put(includeTs ? "x\tsym\tts\n" : "x\tsym\n");
        int emitted = 0;
        if (forward) {
            for (int x = 1; x <= 5_000 && emitted < limit; x++) {
                if (x % 5 < 3) {
                    sink.put(x).put("\thit");
                    if (includeTs) {
                        sink.put('\t');
                        MicrosTimestampDriver.INSTANCE.append(sink, baseTs + x * 1_000_000L);
                    }
                    sink.put('\n');
                    emitted++;
                }
            }
        } else {
            for (int x = 5_000; x >= 1 && emitted < limit; x--) {
                if (x % 5 < 3) {
                    sink.put(x).put("\thit");
                    if (includeTs) {
                        sink.put('\t');
                        MicrosTimestampDriver.INSTANCE.append(sink, baseTs + x * 1_000_000L);
                    }
                    sink.put('\n');
                    emitted++;
                }
            }
        }
        return sink.toString();
    }

    private static String expectedIvJoinCountSum(int aLo, int aHi, int bLo, int bHi) {
        final long[] aCnt = new long[50];
        final long[] aSum = new long[50];
        for (int x = aLo; x <= aHi; x++) {
            final int k = x % 50;
            aCnt[k]++;
            aSum[k] += x;
        }
        final long[] bCnt = new long[50];
        final long[] bSum = new long[50];
        for (int x = bLo; x <= bHi; x++) {
            final int k = x % 50;
            bCnt[k]++;
            bSum[k] += x;
        }
        long count = 0;
        long sum = 0;
        for (int k = 0; k < 50; k++) {
            count += aCnt[k] * bCnt[k];
            sum += aSum[k] * bCnt[k] + bSum[k] * aCnt[k];
        }
        return "count\tsum\n" + count + "\t" + sum + "\n";
    }

    private static String expectedTsVRn(List<long[]> rows, int limit) {
        final StringSink sink = new StringSink();
        sink.put("ts\tv\trn2\n");
        for (int i = 0; i < limit; i++) {
            final long[] r = rows.get(i);
            MicrosTimestampDriver.INSTANCE.append(sink, r[0]);
            sink.put('\t').put(r[1]).put('\t').put(i + 1).put('\n');
        }
        return sink.toString();
    }

    private static String expectedWinIdRn(List<long[]> sortedRows, int rnLo, int rnHi, boolean evenIdOnly) {
        final StringSink sink = new StringSink();
        sink.put("id\trn\n");
        for (int rn = rnLo; rn <= rnHi; rn++) {
            final long id = sortedRows.get(rn - 1)[0];
            if (!evenIdOnly || (id % 2 == 0)) {
                sink.put(id).put('\t').put(rn).put('\n');
            }
        }
        return sink.toString();
    }

    private static String expectedZonedSampleBy(long baseTs, int rows, ZoneId zoneId, String unit) {
        final TreeMap<Long, long[]> buckets = new TreeMap<>();
        for (long x = 1; x <= rows; x++) {
            final long utcMicros = baseTs + x * 1_800_000_000L;
            final long epochSec = Math.floorDiv(utcMicros, 1_000_000L);
            final long nanos = Math.floorMod(utcMicros, 1_000_000L) * 1_000L;
            final LocalDate localDate = Instant.ofEpochSecond(epochSec, nanos).atZone(zoneId).toLocalDate();
            final LocalDate bucketDate = switch (unit) {
                case "1d" -> localDate;
                case "7d" -> LocalDate.ofEpochDay(Math.floorDiv(localDate.toEpochDay(), 7L) * 7L);
                case "1w" -> localDate.with(TemporalAdjusters.previousOrSame(DayOfWeek.MONDAY));
                case "1M" -> localDate.withDayOfMonth(1);
                default -> throw new IllegalArgumentException(unit);
            };
            final long bucketMicros = bucketDate.atStartOfDay(zoneId).toInstant().getEpochSecond() * 1_000_000L;
            final long[] agg = buckets.computeIfAbsent(bucketMicros, _ -> new long[2]);
            agg[0]++;
            agg[1] += x;
        }
        final StringSink sink = new StringSink();
        sink.put("ts\tc\ts\n");
        for (Map.Entry<Long, long[]> entry : buckets.entrySet()) {
            MicrosTimestampDriver.INSTANCE.append(sink, entry.getKey());
            sink.put('\t').put(entry.getValue()[0]).put('\t').put((double) entry.getValue()[1]).put('\n');
        }
        return sink.toString();
    }

    private void assertBatchResult(String sql, String expected) throws Exception {
        TestUtils.assertEquals(sql, expected, runBatch(sql));
    }

    private void assertSqlException(String sql, int expectedPosition, String expectedMessage) {
        final QueryEngine prev = sqlExecutionContext.getQueryEngine();
        sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
        try {
            printSql(sql);
            Assert.fail("expected SqlException for: " + sql);
        } catch (SqlException expected) {
            Assert.assertEquals(sql + ": " + expected.getFlyweightMessage(), expectedPosition, expected.getPosition());
            TestUtils.assertContains(expected.getFlyweightMessage(), expectedMessage);
        } finally {
            sqlExecutionContext.setQueryEngine(prev);
        }
    }

    private String explainBatch(String sql) throws Exception {
        final QueryEngine prev = sqlExecutionContext.getQueryEngine();
        sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
        try {
            final StringSink sink = new StringSink();
            printSql("EXPLAIN " + sql, sink);
            return sink.toString();
        } finally {
            sqlExecutionContext.setQueryEngine(prev);
        }
    }

    private String runBatch(String sql) throws Exception {
        final QueryEngine prev = sqlExecutionContext.getQueryEngine();
        sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
        try {
            final StringSink sink = new StringSink();
            printSql(sql, sink);
            return sink.toString();
        } finally {
            sqlExecutionContext.setQueryEngine(prev);
        }
    }
}
