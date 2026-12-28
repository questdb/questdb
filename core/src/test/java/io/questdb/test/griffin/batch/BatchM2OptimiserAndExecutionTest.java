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
import io.questdb.std.ObjList;
import io.questdb.std.str.StringSink;
import io.questdb.test.AbstractCairoTest;
import io.questdb.test.mp.TestWorkerPool;
import io.questdb.test.tools.TestUtils;
import org.junit.Assert;
import org.junit.Test;

/**
 * Deterministic tests covering M2 correctness, LEGACY parity, optimizer, QWP, and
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
            final String expected = runSql(QueryEngine.LEGACY, sql);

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
            for (String q : queries) {
                assertBatchMatchesLegacy(q);
            }

            // 2. Single row
            execute("INSERT INTO ts_ep VALUES ('2024-01-01T00:00:00.000000Z', 1)");
            for (String q : queries) {
                assertBatchMatchesLegacy(q);
            }

            // 3. Multi-partition mixed native + Parquet
            execute("""
                    INSERT INTO ts_ep
                    SELECT ('2024-01-01T01:00:00Z'::TIMESTAMP + x * 600_000_000L)::TIMESTAMP, x
                    FROM long_sequence(600)""");
            execute("ALTER TABLE ts_ep CONVERT PARTITION TO PARQUET LIST '2024-01-01', '2024-01-02'");
            for (String q : queries) {
                assertBatchMatchesLegacy(q);
            }

            // 4. Prepared factory reuse across INSERT + toTop()
            final QueryEngine prev = sqlExecutionContext.getQueryEngine();
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            try (RecordCursorFactory f = select("SELECT max(ts), min(ts), count() FROM ts_ep")) {
                final String expected1 = runSql(QueryEngine.LEGACY, "SELECT max(ts), min(ts), count() FROM ts_ep");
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
                final String expected2 = runSql(QueryEngine.LEGACY, "SELECT max(ts), min(ts), count() FROM ts_ep");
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

            // Exact H1 reproducer (no ORDER BY): must compile and return exact same timestamp set as LEGACY
            final String q1 = "SELECT /*+ leading(a b) */ a.ts FROM t2 a JOIN t5 b ON a.s = b.s GROUP BY a.ts";
            assertBatchMatchesLegacy("SELECT ts FROM (" + q1 + ") ORDER BY ts");
            Assert.assertEquals(7, runSql(QueryEngine.BATCH, q1).split("\n").length);
            assertBatchMatchesLegacy("SELECT /*+ leading(a b) */ DISTINCT a.ts, b.y FROM t2 a JOIN t5 b ON a.s = b.s ORDER BY a.ts, b.y");
            assertBatchMatchesLegacy("SELECT ts, c FROM (SELECT /*+ leading(a b) */ a.ts, count() c FROM t2 a JOIN t5 b ON a.s = b.s GROUP BY a.ts) ORDER BY ts");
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
                final String oracle = runSql(
                        QueryEngine.BATCH,
                        "SELECT count() FROM (SELECT ts, sum(b) b, s FROM u3 SAMPLE BY 10m " + fill + ") WHERE s || '' = 'A'"
                );
                TestUtils.assertEquals("BATCH must preserve all 7 buckets for " + fill, oracle, runSql(QueryEngine.BATCH, q));
                TestUtils.assertEquals("BATCH bucket count must be 7 for " + fill, "count\n7\n", runSql(QueryEngine.BATCH, q));
            }

            // LEGACY remains untouched (questdb#8973)
            TestUtils.assertEquals(
                    "count\n2\n",
                    runSql(QueryEngine.LEGACY, "SELECT count() FROM (SELECT ts, sum(b) b, s FROM u3 SAMPLE BY 10m FILL(0)) WHERE s = 'A'")
            );

            // With explicit timestamp FROM and TO fixing the range, filter pushes below FILL and returns all 7 buckets
            final String boundedTs = "SELECT count() FROM (SELECT ts, sum(b) b, s FROM u3 SAMPLE BY 10m FROM '2024-01-01T00:00:00Z'::TIMESTAMP TO '2024-01-01T01:10:00Z'::TIMESTAMP FILL(0)) WHERE s = 'A'";
            TestUtils.assertEquals("count\n7\n", runSql(QueryEngine.BATCH, boundedTs));

            // H1: string TO '-9223372036854775808' parses to LONG_NULL at runtime and must NOT push filter below FILL
            final String minLongTo = "SELECT count() FROM (SELECT ts, sum(b) b, s FROM u3 SAMPLE BY 10m FROM '2024-01-01T00:00:00Z' TO '-9223372036854775808' FILL(0)) WHERE s = 'A'";
            final String minLongOracle = runSql(
                    QueryEngine.BATCH,
                    "SELECT count() FROM (SELECT ts, sum(b) b, s FROM u3 SAMPLE BY 10m FROM '2024-01-01T00:00:00Z' TO '-9223372036854775808' FILL(0)) WHERE s || '' = 'A'"
            );
            TestUtils.assertEquals("string TO min-long must preserve buckets", minLongOracle, runSql(QueryEngine.BATCH, minLongTo));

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
                final String tzOracle = runSql(
                        QueryEngine.BATCH,
                        "SELECT ts, b, s FROM (SELECT ts, sum(b) b, s FROM u3_tz SAMPLE BY 1d "
                                + "FROM '2024-03-09T00:00:00Z'::TIMESTAMP TO '2024-03-13T00:00:00Z'::TIMESTAMP "
                                + "FILL(0) ALIGN TO CALENDAR TIME ZONE '" + tz + "') WHERE s || '' = 'A' ORDER BY ts"
                );
                TestUtils.assertEquals("zoned FILL must preserve buckets for " + tz, tzOracle, runSql(QueryEngine.BATCH, tzSql));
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

                final String[] queries = {
                        // 1-row point lookup
                        "SELECT x, k, ts FROM iv_a WHERE ts = '2024-01-03T05:00:00.000000Z'",
                        // 12-row interval slice
                        "SELECT x, k FROM iv_a WHERE ts BETWEEN '2024-01-03T05:00:00Z' AND '2024-01-03T05:11:00Z'",
                        // Empty interval
                        "SELECT count() FROM iv_a WHERE ts BETWEEN '2025-01-01T00:00:00Z' AND '2025-01-02T00:00:00Z'",
                        // Multi-partition interval spanning partial first/last + full middle partitions
                        "SELECT count(), sum(x) FROM iv_a WHERE ts BETWEEN '2024-01-01T12:00:00Z' AND '2024-01-05T12:00:00Z'",
                        // Interval on both sides of join: small side (100 rows) vs large side (5,000 rows)
                        """
                        SELECT count(), sum(a.x + b.x)
                        FROM iv_a a JOIN iv_b b ON a.k = b.k
                        WHERE a.ts BETWEEN '2024-01-02T00:00:00Z' AND '2024-01-02T01:39:00Z'
                          AND b.ts BETWEEN '2024-01-01T00:00:00Z' AND '2024-01-04T11:19:00Z'""",
                        // parallel(1) with interval build side
                        """
                        SELECT /*+ parallel(1) */ count(), sum(a.x + b.x)
                        FROM iv_a a JOIN iv_b b ON a.k = b.k
                        WHERE a.ts BETWEEN '2024-01-01T00:00:00Z' AND '2024-01-04T00:00:00Z'
                          AND b.ts BETWEEN '2024-01-02T00:00:00Z' AND '2024-01-02T00:30:00Z'"""
                };
                for (String q : queries) {
                    assertBatchMatchesLegacy(compiler, ctx, q);
                }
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
            assertBatchMatchesLegacy("SELECT sym, v, ts FROM sym_t WHERE sym = 's7' LATEST ON ts PARTITION BY sym");
            assertBatchMatchesLegacy("SELECT sym, v, ts FROM sym_t WHERE sym IN ('s7', 's13') LATEST ON ts PARTITION BY sym ORDER BY sym");
            assertBatchMatchesLegacy("SELECT sym, v, ts FROM sym_t WHERE sym = 'nosuch' LATEST ON ts PARTITION BY sym");

            // Missing symbol short-circuit, IS NULL, !=, and bind-variable re-check
            assertBatchMatchesLegacy("SELECT count() FROM sym_t WHERE sym = 'nosuch'");
            assertBatchMatchesLegacy("SELECT count() FROM sym_t WHERE sym IN ('no1', 'no2')");
            assertBatchMatchesLegacy("SELECT count() FROM sym_t WHERE sym != 'nosuch'");
            assertBatchMatchesLegacy("SELECT count() FROM sym_t WHERE sym IS NULL");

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
                    TestUtils.assertEquals(runSql(QueryEngine.LEGACY, "SELECT count() FROM sym_t WHERE sym = 's7'"), sink);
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
            final String top5 = "SELECT sym, price, id, rn FROM (SELECT sym, price, id, row_number() OVER (ORDER BY price DESC, id ASC) rn FROM win_t) WHERE rn <= 5 ORDER BY rn";
            TestUtils.assertContains(explain(QueryEngine.BATCH, top5), "Top K");
            assertBatchMatchesLegacy(top5);

            assertBatchMatchesLegacy("SELECT id, rn FROM (SELECT id, row_number() OVER (ORDER BY price DESC, id ASC) rn FROM win_t) WHERE rn < 4 ORDER BY rn");
            assertBatchMatchesLegacy("SELECT id, rn FROM (SELECT id, row_number() OVER (ORDER BY price DESC, id ASC) rn FROM win_t) WHERE rn = 1");
            assertBatchMatchesLegacy("SELECT id, rn FROM (SELECT id, row_number() OVER (ORDER BY price DESC, id ASC) rn FROM win_t) WHERE rn = 3");
            assertBatchMatchesLegacy("SELECT id, rn FROM (SELECT id, row_number() OVER (ORDER BY price DESC, id ASC) rn FROM win_t) WHERE rn BETWEEN 2 AND 5 ORDER BY rn");
            assertBatchMatchesLegacy("SELECT id, rn FROM (SELECT id, row_number() OVER (ORDER BY price DESC, id ASC) rn FROM win_t) WHERE rn <= 10 AND id % 2 = 0 ORDER BY rn");

            // Partitioned Top-1 over designated timestamp DESC -> Latest By
            execute("""
                    CREATE TABLE win_uniq AS (
                        SELECT CASE WHEN x % 17 = 0 THEN NULL ELSE ('s' || (x % 7)) END::SYMBOL sym,
                               x id,
                               ('2024-01-01'::TIMESTAMP + x * 1_000_000L)::TIMESTAMP ts
                        FROM long_sequence(300)
                    ) TIMESTAMP(ts) PARTITION BY DAY""");
            final String part1 = "SELECT sym, id, ts, rn FROM (SELECT sym, id, ts, row_number() OVER (PARTITION BY sym ORDER BY ts DESC) rn FROM win_uniq) WHERE rn = 1 ORDER BY sym";
            TestUtils.assertContains(explain(QueryEngine.BATCH, part1), "Latest By");
            assertBatchMatchesLegacy(part1);
            assertBatchMatchesLegacy("SELECT sym, id, rn FROM (SELECT sym, id, ts, row_number() OVER (PARTITION BY sym ORDER BY ts DESC) rn FROM win_uniq) WHERE rn <= 1 AND id > 100 ORDER BY sym");

            // Empty table
            execute("CREATE TABLE win_empty (sym SYMBOL, price DOUBLE, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            assertBatchMatchesLegacy("SELECT sym, rn FROM (SELECT sym, row_number() OVER (ORDER BY price DESC) rn FROM win_empty) WHERE rn <= 5");
            assertBatchMatchesLegacy("SELECT sym, rn FROM (SELECT sym, row_number() OVER (PARTITION BY sym ORDER BY ts DESC) rn FROM win_empty) WHERE rn = 1");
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
                for (String unit : units) {
                    final String sql = "SELECT ts, count() c, sum(v) s FROM dst_t SAMPLE BY " + unit + " ALIGN TO CALENDAR TIME ZONE '" + zone + "'";
                    final String plan = explain(QueryEngine.BATCH, sql);
                    TestUtils.assertContains(plan, "Group By");
                    Assert.assertFalse("expected streaming SAMPLE BY without Sort for " + unit + " " + zone + ":\n" + plan, plan.contains("Sort"));
                    assertBatchMatchesLegacy(sql);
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

            for (String joinSql : new String[]{
                    "SELECT a.ts, count(), sum(a.v) FROM j_left a ASOF JOIN j_right b ON (sym) SAMPLE BY 1h LIMIT 2",
                    "SELECT a.ts, count(), sum(a.v) FROM j_left a LT JOIN j_right b ON (sym) SAMPLE BY 1h LIMIT 2",
                    "SELECT a.ts, count(), sum(a.v + b.w) FROM j_left a JOIN (SELECT sym, sum(w) w FROM j_right GROUP BY sym) b ON a.sym = b.sym SAMPLE BY 1h LIMIT 2"
            }) {
                final String plan = explain(QueryEngine.BATCH, joinSql);
                Assert.assertFalse("expected streaming SAMPLE BY over join without Sort:\n" + plan, plan.contains("Sort"));
                assertBatchMatchesLegacy(joinSql);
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

            // Equal filtered hash builds share filtered part_t
            final String q17Shape = """
                    SELECT sum(l_price) / 7.0 AS avg_yearly
                    FROM li_t, part_t
                    WHERE p_partkey = l_partkey AND p_brand = 'Brand#23' AND p_container = 'MED BOX'
                      AND l_quantity < (SELECT 0.2 * avg(l_quantity) FROM li_t WHERE l_partkey = p_partkey)""";
            final String q17Plan = explain(QueryEngine.BATCH, q17Shape);
            TestUtils.assertContains(q17Plan, "Shared Result #1");
            TestUtils.assertContains(q17Plan, "Shared Read #1");
            Assert.assertEquals("part_t must be scanned only once\n" + q17Plan, 1, q17Plan.split("\\| part_t \\|", -1).length - 1);
            assertBatchMatchesLegacy(q17Shape);

            // All 4 materialize CTE syntaxes
            final String[] materializeQueries = {
                    "WITH /*+ materialize */ c AS (SELECT l.l_partkey k, l.l_price p FROM li_t l JOIN part_t t ON l.l_partkey = t.p_partkey WHERE t.p_brand = 'Brand#23') SELECT count() FROM c a JOIN c b ON a.k = b.k WHERE a.p > 10 AND b.p < 500",
                    "WITH c AS MATERIALIZED (SELECT l.l_partkey k, l.l_price p FROM li_t l JOIN part_t t ON l.l_partkey = t.p_partkey WHERE t.p_brand = 'Brand#23') SELECT count() FROM c a JOIN c b ON a.k = b.k WHERE a.p > 10 AND b.p < 500",
                    "WITH c AS (SELECT /*+ materialize */ l.l_partkey k, l.l_price p FROM li_t l JOIN part_t t ON l.l_partkey = t.p_partkey WHERE t.p_brand = 'Brand#23') SELECT count() FROM c a JOIN c b ON a.k = b.k WHERE a.p > 10 AND b.p < 500",
                    "WITH c AS (SELECT l.l_partkey k, l.l_price p FROM li_t l JOIN part_t t ON l.l_partkey = t.p_partkey WHERE t.p_brand = 'Brand#23') SELECT /*+ materialize(c) */ count() FROM c a JOIN c b ON a.k = b.k WHERE a.p > 10 AND b.p < 500"
            };
            final String expectedMat = runSql(
                    QueryEngine.LEGACY,
                    "WITH c AS (SELECT l.l_partkey k, l.l_price p FROM li_t l JOIN part_t t ON l.l_partkey = t.p_partkey WHERE t.p_brand = 'Brand#23') SELECT count() FROM c a JOIN c b ON a.k = b.k WHERE a.p > 10 AND b.p < 500"
            );
            for (String q : materializeQueries) {
                final String plan = explain(QueryEngine.BATCH, q);
                TestUtils.assertContains(plan, "Shared Result #1");
                TestUtils.assertContains(plan, "Shared Read #1");
                TestUtils.assertEquals(q, expectedMat, runSql(QueryEngine.BATCH, q));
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
            final String nestedPlan = explain(QueryEngine.BATCH, nested);
            TestUtils.assertContains(nestedPlan, "Shared Read #");
            Assert.assertTrue("nested materialized CTE should have <= 12 Hash Joins:\n" + nestedPlan,
                    nestedPlan.split("Hash Join", -1).length - 1 <= 12);
            TestUtils.assertEquals("sum\n1600\n", runSql(QueryEngine.BATCH, nested));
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

            final String symIn = "SELECT count(), sum(v) FROM s_fact WHERE sym IN (SELECT sym FROM s_dim WHERE sym IS NOT NULL)";
            TestUtils.assertContains(explain(QueryEngine.BATCH, symIn), "Hash Semi Join");
            assertBatchMatchesLegacy(symIn);

            // Duplicates, NULLs, VARCHAR, STRING, empty subquery, NOT IN with & without NULLs, and multi-column / nested subqueries
            for (String q : new String[]{
                    "SELECT count(), sum(v) FROM s_fact WHERE sym IN (SELECT sym FROM s_dim)",
                    "SELECT count(), sum(v) FROM s_fact WHERE sym IN (SELECT vc FROM s_dim)",
                    "SELECT count(), sum(v) FROM s_fact WHERE sym IN (SELECT st FROM s_dim)",
                    "SELECT count(), sum(v) FROM s_fact WHERE sym IN (SELECT sym FROM s_dim WHERE sym = 'missing')",
                    "SELECT count(), sum(v) FROM s_fact WHERE sym NOT IN (SELECT sym FROM s_dim WHERE sym IS NOT NULL)",
                    "SELECT count(), sum(v) FROM s_fact WHERE sym NOT IN (SELECT sym FROM s_dim)",
                    "SELECT count(), sum(v) FROM s_fact WHERE sym NOT IN (SELECT vc FROM s_dim WHERE vc IS NOT NULL)",
                    "SELECT count(), sum(v) FROM s_fact WHERE sym IN (SELECT sym, vc, sym FROM s_dim WHERE sym IS NOT NULL)",
                    "SELECT count(), sum(v) FROM s_fact WHERE sym IN (SELECT sym FROM s_dim WHERE sym IN (SELECT sym FROM s_dim WHERE sym IS NOT NULL))"
            }) {
                assertBatchMatchesLegacy(q);
            }
            // Nested VARCHAR IN (SELECT ...) inside SYMBOL IN (SELECT ...) in BATCH mode (LEGACY only supports SYMBOL IN subquery)
            TestUtils.assertEquals(
                    runSql(QueryEngine.LEGACY, symIn),
                    runSql(QueryEngine.BATCH, "SELECT count(), sum(v) FROM s_fact WHERE sym IN (SELECT sym FROM s_dim WHERE vc IN (SELECT vc FROM s_dim WHERE vc IS NOT NULL))")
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
            final String dualPlan = explain(QueryEngine.BATCH, dualBound);
            Assert.assertEquals("expected interval scan on both tr_a and tr_b:\n" + dualPlan,
                    2, dualPlan.split("Interval Scan", -1).length - 1);
            assertBatchMatchesLegacy(dualBound);

            final String betweenSql = "SELECT count() FROM tr_a a JOIN tr_b b ON a.ts = b.ts WHERE a.ts BETWEEN '2024-01-05T00:00:00Z' AND '2024-01-07T00:00:00Z'";
            Assert.assertEquals(2, explain(QueryEngine.BATCH, betweenSql).split("Interval Scan", -1).length - 1);
            assertBatchMatchesLegacy(betweenSql);

            final String inSql = "SELECT count() FROM tr_a a JOIN tr_b b ON a.k = b.k WHERE a.k IN (10, 20, 30, 40)";
            assertBatchMatchesLegacy(inSql);

            // Outer join safety: RIGHT / FULL / LEFT-with-right-filter / != / NULL / cross-type must match LEGACY
            for (String q : new String[]{
                    "SELECT count() FROM tr_a a LEFT JOIN tr_b b ON a.k = b.k WHERE a.k >= 100 AND a.k <= 200",
                    "SELECT count() FROM tr_a a RIGHT JOIN tr_b b ON a.k = b.k WHERE a.k >= 100 AND a.k <= 200",
                    "SELECT count() FROM tr_a a FULL JOIN tr_b b ON a.k = b.k WHERE a.k >= 100 AND a.k <= 200",
                    "SELECT count() FROM tr_a a LEFT JOIN tr_b b ON a.k = b.k WHERE b.k >= 100",
                    "SELECT count() FROM tr_a a JOIN tr_b b ON a.k = b.k WHERE a.k != 10",
                    "SELECT count() FROM tr_a a JOIN tr_b b ON a.k = b.k WHERE a.k IN (10, NULL)",
                    "SELECT count() FROM tr_a a JOIN tr_b b ON a.k::LONG = b.lk WHERE a.k > 400"
            }) {
                assertBatchMatchesLegacy(q);
            }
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

            assertBatchMatchesLegacy(sql);
            // LEGACY plan must not apply BATCH-only WindowJoinDecomposition
            final String legacyPlan = explain(QueryEngine.LEGACY, sql);
            Assert.assertFalse("LEGACY plan must not decompose window join:\n" + legacyPlan,
                    legacyPlan.contains("__wj_"));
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

            // C2: direct symbol-eq path over >2,048 rows (both forward and backward, full scan and small LIMIT demand)
            assertBatchMatchesLegacy("SELECT x, sym, ts FROM bf_t WHERE sym = 'hit'");
            assertBatchMatchesLegacy("SELECT x, sym, ts FROM bf_t WHERE sym = 'hit' ORDER BY ts DESC");
            assertBatchMatchesLegacy("SELECT x, sym, ts FROM bf_t WHERE sym = 'hit' ORDER BY ts DESC LIMIT 1");
            assertBatchMatchesLegacy("SELECT x, sym, ts FROM bf_t WHERE sym = 'hit' ORDER BY ts DESC LIMIT 7");
            assertBatchMatchesLegacy("SELECT x, sym, ts FROM bf_t WHERE sym = 'hit' ORDER BY ts DESC LIMIT 2_500");
            assertBatchMatchesLegacy("SELECT count(), sum(x) FROM bf_t WHERE sym = 'hit' AND x > 100");

            // C2 + C3: row-by-row RecordCursor (demand = 1) over >2,048 rows on BOTH direct symbol-eq and sliced fallback
            final QueryEngine prev = sqlExecutionContext.getQueryEngine();
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            try {
                final String expectedBwd = runSql(QueryEngine.LEGACY, "SELECT x, sym, ts FROM bf_t WHERE sym = 'hit' ORDER BY ts DESC");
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
                        TestUtils.assertEquals(
                                runSql(QueryEngine.LEGACY, "SELECT x, sym FROM bf_t WHERE sym = 'hit' ORDER BY ts DESC"),
                                sink
                        );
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

            // C8: shared ProjectPlan producer feeding count(*)
            assertBatchMatchesLegacy("""
                    WITH c AS MATERIALIZED (SELECT sym, v FROM cte_ts WHERE v > 10)
                    SELECT count() FROM c UNION ALL SELECT count() FROM c""");
            assertBatchMatchesLegacy("""
                    WITH c AS MATERIALIZED (SELECT sym, v FROM cte_ts WHERE v > 10)
                    SELECT a.c1, b.c2 FROM (SELECT count() c1 FROM c) a CROSS JOIN (SELECT count() c2 FROM c) b""");

            // C9: MATERIALIZED CTE feeding temporal joins, WindowPlan, SampleByPlan, FillPlan, LatestByPlan
            for (String q : new String[]{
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
            }) {
                final String legacy = q.replace("AS MATERIALIZED", "AS");
                TestUtils.assertEquals(q, runSql(QueryEngine.LEGACY, legacy), runSql(QueryEngine.BATCH, q));
            }

            // R2-H2: verify explicit TIMESTAMP(ts) relational join over MATERIALIZED CTE (with and without projection)
            // preserves designated timestamp metadata
            for (String explicitTsJoinCte : new String[]{
                    "WITH c AS MATERIALIZED (SELECT ts, sym, v FROM cte_ts WHERE v > 0) SELECT a.ts, a.v, a.s FROM (SELECT a.ts, a.v, b.s FROM c a JOIN (SELECT sym, sum(v) s FROM c GROUP BY sym) b ON a.sym = b.sym) a TIMESTAMP(ts)",
                    "WITH c AS MATERIALIZED (SELECT ts, sym, v FROM cte_ts WHERE v > 0) SELECT * FROM (SELECT * FROM c a JOIN (SELECT sym s2, sum(v) s FROM c GROUP BY sym) b ON a.sym = b.s2) a TIMESTAMP(ts)"
            }) {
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
                        runSql(QueryEngine.LEGACY, explicitTsJoinCte.replace("AS MATERIALIZED", "AS")),
                        runSql(QueryEngine.BATCH, explicitTsJoinCte)
                );
            }

            // H4: AS NOT MATERIALIZED opts out of automatic SubplanSharing
            final String autoShared = "WITH c AS (SELECT sym, sum(v) s FROM cte_ts GROUP BY sym) SELECT a.sym, a.s, b.s FROM c a JOIN c b ON a.sym = b.sym ORDER BY a.sym";
            TestUtils.assertContains(explain(QueryEngine.BATCH, autoShared), "Shared Read #1");

            final String notMat = "WITH c AS NOT MATERIALIZED (SELECT sym, sum(v) s FROM cte_ts GROUP BY sym) SELECT a.sym, a.s, b.s FROM c a JOIN c b ON a.sym = b.sym ORDER BY a.sym";
            final String notMatPlan = explain(QueryEngine.BATCH, notMat);
            Assert.assertFalse("AS NOT MATERIALIZED must opt out of sharing:\n" + notMatPlan, notMatPlan.contains("Shared Read"));
            TestUtils.assertEquals(runSql(QueryEngine.LEGACY, autoShared), runSql(QueryEngine.BATCH, notMat));

            // H4: syntax error positions for AS NOT <other>
            assertSqlException("WITH c AS NOT foo (SELECT 1) SELECT * FROM c", 14, "'materialized' expected");
            assertSqlException("WITH c AS NOT (SELECT 1) SELECT * FROM c", 14, "'materialized' expected");
            assertSqlException("WITH c AS NOT", 13, "'materialized' expected");

            // M5: hint arguments vs hint names, multiple hint blocks, and quoted CTE names with spaces
            // Use distinct outer aggregates (sum vs max) so SubplanSharing only shares if the CTE itself is materialized.
            final String argOnly = "WITH /*+ other(materialize) */ c AS (SELECT sym, v FROM cte_ts WHERE v > 10) SELECT sum(v) s FROM c UNION ALL SELECT max(v) s FROM c";
            Assert.assertFalse(
                    "argument named materialize inside another hint must not materialize CTE",
                    explain(QueryEngine.BATCH, argOnly).contains("Shared Read")
            );
            final String multiBlock = "WITH /*+ other(foo) */ /*+ materialize */ c AS (SELECT sym, v FROM cte_ts WHERE v > 10) SELECT sum(v) s FROM c UNION ALL SELECT max(v) s FROM c";
            TestUtils.assertContains(explain(QueryEngine.BATCH, multiBlock), "Shared Read #1");
            TestUtils.assertEquals(
                    runSql(QueryEngine.LEGACY, "WITH c AS (SELECT sym, v FROM cte_ts WHERE v > 10) SELECT sum(v) s FROM c UNION ALL SELECT max(v) s FROM c"),
                    runSql(QueryEngine.BATCH, multiBlock)
            );

            final String quotedHint = "WITH \"my cte\" AS (SELECT sym, v FROM cte_ts WHERE v > 10) SELECT /*+ materialize(\"my cte\") */ sum(v) s FROM \"my cte\" UNION ALL SELECT max(v) s FROM \"my cte\"";
            TestUtils.assertContains(explain(QueryEngine.BATCH, quotedHint), "Shared Read #1");
            TestUtils.assertEquals(
                    runSql(QueryEngine.LEGACY, "WITH \"my cte\" AS (SELECT sym, v FROM cte_ts WHERE v > 10) SELECT sum(v) s FROM \"my cte\" UNION ALL SELECT max(v) s FROM \"my cte\""),
                    runSql(QueryEngine.BATCH, quotedHint)
            );

            // M6: ProjectionMerge must not collapse nested projection across a MATERIALIZED CTE
            final String nestedProj = "WITH c AS MATERIALIZED (SELECT sym, v FROM cte_ts) SELECT a.sym, count() FROM (SELECT sym, v FROM c) a JOIN (SELECT sym, v FROM c) b ON a.sym = b.sym GROUP BY a.sym ORDER BY a.sym";
            TestUtils.assertContains(explain(QueryEngine.BATCH, nestedProj), "Shared Read #1");
            TestUtils.assertEquals(
                    runSql(QueryEngine.LEGACY, nestedProj.replace("AS MATERIALIZED", "AS")),
                    runSql(QueryEngine.BATCH, nestedProj)
            );

            // #8935 HAVING + M2 MATERIALIZED CTE seam
            final String havingMat = "WITH c AS MATERIALIZED (SELECT sym, sum(v) s FROM cte_ts GROUP BY sym HAVING sum(v) > 3500) SELECT a.sym, a.s, b.s bs FROM c a JOIN c b ON a.sym = b.sym ORDER BY a.sym";
            TestUtils.assertContains(explain(QueryEngine.BATCH, havingMat), "Shared Read #1");
            TestUtils.assertEquals(
                    runSql(QueryEngine.LEGACY, havingMat.replace("AS MATERIALIZED", "AS")),
                    runSql(QueryEngine.BATCH, havingMat)
            );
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
            assertBatchMatchesLegacy("SELECT count(), sum(a.v + b.w) FROM js_big a JOIN js_small b ON a.k = b.k WHERE a.v % 3 = 0");
            assertBatchMatchesLegacy("SELECT /*+ parallel(1) */ count(), sum(a.v + b.w) FROM js_big a JOIN js_small b ON a.k = b.k WHERE a.v % 3 = 0");
            assertBatchMatchesLegacy("SELECT /*+ leading(b a) */ count(), sum(a.v + b.w) FROM js_big a JOIN js_small b ON a.k = b.k WHERE a.v % 3 = 0");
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

            // C6: outer SELECT ts must not trip PlanVerifier OUTPUT_TIMESTAMP
            final String outerTs = "SELECT ts, id, rn FROM (SELECT ts, id, row_number() OVER (ORDER BY price DESC, id ASC) rn FROM win_ts) WHERE rn <= 5";
            TestUtils.assertContains(explain(QueryEngine.BATCH, outerTs), "Top K");
            assertBatchMatchesLegacy("SELECT ts, id, rn FROM (" + outerTs + ") ORDER BY rn");
            // Verify direct execution succeeds without ORDER BY wrapper too
            Assert.assertEquals(6, runSql(QueryEngine.BATCH, outerTs).split("\n").length);

            // C6: outer DISTINCT, LIMIT, and relational JOIN over outer SELECT ts
            assertBatchMatchesLegacy("SELECT DISTINCT ts, id FROM (SELECT ts, id, row_number() OVER (ORDER BY price DESC, id ASC) rn FROM win_ts) WHERE rn <= 5 ORDER BY id");
            assertBatchMatchesLegacy("SELECT a.ts, a.id, b.sym FROM (SELECT ts, id, row_number() OVER (ORDER BY price DESC, id ASC) rn FROM win_ts) a JOIN win_ts b ON a.id = b.id WHERE a.rn <= 5 ORDER BY a.id");

            // C6: downstream consumers requiring designated timestamp order must stay valid and match LEGACY
            assertBatchMatchesLegacy("SELECT ts, count() FROM (SELECT ts, id, row_number() OVER (ORDER BY price DESC, id ASC) rn FROM win_ts) WHERE rn <= 50 SAMPLE BY 1h");
            assertBatchMatchesLegacy("SELECT a.ts, a.id, b.id bid FROM (SELECT ts, id, row_number() OVER (ORDER BY price DESC, id ASC) rn FROM win_ts) a ASOF JOIN win_ts b WHERE a.rn <= 10");

            // R2-H1: WindowPlan.readsDesignatedTimestamp() (time-decay EMA/VWEMA and RANGE CURRENT ROW without ORDER BY)
            // above unpartitioned row_number() must preserve designated timestamp order (skipping Top-K pushdown).
            for (String q : new String[]{
                    "SELECT ts, id, avg(price, 'second', 10) OVER (ORDER BY id) e FROM (SELECT ts, id, price, row_number() OVER (ORDER BY price DESC, id ASC) rn FROM win_ts) WHERE rn <= 10",
                    "SELECT ts, id, avg(price, 'second', 10, price) OVER (ORDER BY id) e FROM (SELECT ts, id, price, row_number() OVER (ORDER BY price DESC, id ASC) rn FROM win_ts) WHERE rn <= 10",
                    "SELECT ts, id, sum(price) OVER (RANGE BETWEEN CURRENT ROW AND CURRENT ROW) s FROM (SELECT ts, id, price, row_number() OVER (ORDER BY price DESC, id ASC) rn FROM win_ts) WHERE rn <= 10"
            }) {
                Assert.assertFalse("WindowTopN must skip Top-K when outer window reads designated timestamp: " + q,
                        explain(QueryEngine.BATCH, q).contains("Top K"));
                assertBatchMatchesLegacy(q);
            }

            // R2-H2: explicit TIMESTAMP(ts) on a relational join over unpartitioned row_number() (with and without
            // projection) must preserve designated timestamp
            for (String explicitTsJoinTopN : new String[]{
                    "SELECT ts, id, sym FROM (SELECT a.ts, a.id, b.sym FROM (SELECT ts, id, price, row_number() OVER (ORDER BY price DESC, id ASC) rn FROM win_ts) a JOIN win_ts b ON a.id = b.id WHERE a.rn <= 5) TIMESTAMP(ts)",
                    "SELECT * FROM (SELECT * FROM (SELECT ts, id, price, row_number() OVER (ORDER BY price DESC, id ASC) rn FROM win_ts) a JOIN (SELECT id bid, sym bsym FROM win_ts) b ON a.id = b.bid WHERE a.rn <= 5) TIMESTAMP(ts)"
            }) {
                final QueryEngine prevTopNEngine = sqlExecutionContext.getQueryEngine();
                sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
                try (RecordCursorFactory factory = select(explicitTsJoinTopN)) {
                    Assert.assertTrue("explicit TIMESTAMP(ts) join over WindowTopN must keep timestampIndex: " + explicitTsJoinTopN,
                            factory.getMetadata().getTimestampIndex() >= 0);
                } finally {
                    sqlExecutionContext.setQueryEngine(prevTopNEngine);
                }
                Assert.assertFalse("WindowTopN must skip Top-K under explicit TIMESTAMP(ts) join: " + explicitTsJoinTopN,
                        explain(QueryEngine.BATCH, explicitTsJoinTopN).contains("Top K"));
                assertBatchMatchesLegacy(explicitTsJoinTopN);
            }

            // C7: second row_number() with IGNORE NULLS must NOT be rewritten by WindowTopN
            final String unpartIgnore = "SELECT id, rn1, rn2 FROM (SELECT id, row_number() OVER (ORDER BY price DESC, id ASC) rn1, row_number() IGNORE NULLS OVER (ORDER BY price DESC, id ASC) rn2 FROM win_ts) WHERE rn1 <= 5 ORDER BY rn1";
            Assert.assertFalse("WindowTopN must skip second row_number() with IGNORE NULLS",
                    explain(QueryEngine.BATCH, unpartIgnore).contains("Top K"));
            assertBatchMatchesLegacy(unpartIgnore);

            final String partIgnore = "SELECT sym, id, rn1, rn2 FROM (SELECT sym, id, ts, row_number() OVER (PARTITION BY sym ORDER BY ts DESC) rn1, row_number() IGNORE NULLS OVER (PARTITION BY sym ORDER BY ts DESC) rn2 FROM win_ts) WHERE rn1 = 1 ORDER BY sym";
            Assert.assertFalse("WindowTopN must skip partitioned second row_number() with IGNORE NULLS",
                    explain(QueryEngine.BATCH, partIgnore).contains("Latest By"));
            assertBatchMatchesLegacy(partIgnore);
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
                assertBatchMatchesLegacy("SELECT min(ts), max(ts), count() FROM comp_ep");
                assertBatchMatchesLegacy("SELECT min(ts), max(ts), first(ts), last(ts), count() FROM comp_ep WHERE ts IN '2024-01-01T00:15;15m'");

                // H2: computed and observed projections beneath max(ts) must NOT be bypassed by TimestampEndpoints
                execute("CREATE TABLE obs_ep (ts TIMESTAMP, v LONG) TIMESTAMP(ts) PARTITION BY DAY");
                execute("INSERT INTO obs_ep VALUES ('2024-01-01T00:00:00Z', 1), ('2024-01-01T00:01:00Z', 2), ('2024-01-01T00:02:00Z', 3)");
                // Shifted timestamp declared as designated timestamp must reflect the computed +1s shift
                assertBatchMatchesLegacy("SELECT min(ts), max(ts) FROM ((SELECT (ts + 1_000_000L)::TIMESTAMP ts FROM obs_ep) TIMESTAMP(ts))");
                // Observed projection must execute on every row rather than being skipped by TimestampEndpoints
                TestLatchedCounterFunctionFactory.reset(null);
                final String obsSql = "SELECT max(ts) FROM ((SELECT CASE WHEN test_latched_counter() THEN ts ELSE ts END ts FROM obs_ep) TIMESTAMP(ts))";
                final String obsOut = runSql(QueryEngine.BATCH, obsSql);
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
                final String pqSliceExpected = runSql(QueryEngine.LEGACY, pqSliceSql);
                try (MemoryTracker tracker = engine.getMemoryTrackerProvider().acquire(
                        sqlExecutionContext.getSecurityContext(), 101, MemoryTrackerWorkload.QUERY
                )) {
                    sqlExecutionContext.setMemoryTracker(tracker);
                    try {
                        TestUtils.assertEquals(pqSliceExpected, runSql(QueryEngine.BATCH, pqSliceSql));
                    } finally {
                        sqlExecutionContext.setMemoryTracker(null);
                    }
                    Assert.assertEquals("ParquetSliceScratch must release tracked bytes", 0L, tracker.getUsed());
                }

                // R2-H3: under a 64-byte limit (> 8-byte colIds and > 24-byte result), a native endpoint query
                // succeeds while Parquet slice decoding MUST charge RowGroupBuffers and throw OOM cleanly.
                setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 64);
                try {
                    final String nativeEpExpected = runSql(QueryEngine.LEGACY, "SELECT min(ts), max(ts), count() FROM obs_ep");
                    try (MemoryTracker nativeTracker = engine.getMemoryTrackerProvider().acquire(
                            sqlExecutionContext.getSecurityContext(), 102, MemoryTrackerWorkload.QUERY
                    )) {
                        sqlExecutionContext.setMemoryTracker(nativeTracker);
                        try {
                            TestUtils.assertEquals(nativeEpExpected, runSql(QueryEngine.BATCH, "SELECT min(ts), max(ts), count() FROM obs_ep"));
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
                            runSql(QueryEngine.BATCH, pqSliceSql);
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
                        TestUtils.assertEquals(pqSliceExpected, runSql(QueryEngine.BATCH, pqSliceSql));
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

            final String[] queries = {
                    // Inner unpartitioned Top-N sorts by v DESC (clearing designated ts); outer Top-N sorts by v ASC.
                    """
                            SELECT ts, v, rn2 FROM (
                                SELECT ts, v, row_number() OVER (ORDER BY v ASC, ts ASC) rn2 FROM (
                                    SELECT ts, v, row_number() OVER (ORDER BY v DESC, ts DESC) rn1 FROM nested_topn
                                ) WHERE rn1 <= 20
                            ) WHERE rn2 <= 5 ORDER BY rn2""",
                    // Inner unpartitioned Top-N clears designated ts; outer Top-N re-orders by ts ASC.
                    """
                            SELECT ts, v, rn2 FROM (
                                SELECT ts, v, row_number() OVER (ORDER BY ts ASC) rn2 FROM (
                                    SELECT ts, v, row_number() OVER (ORDER BY v DESC, ts DESC) rn1 FROM nested_topn
                                ) WHERE rn1 <= 20
                            ) WHERE rn2 <= 5 ORDER BY rn2""",
                    // Unsorted table: inner Top-N orders by ts ASC (designating ts); outer Top-N orders by v DESC.
                    """
                            SELECT ts, v, rn2 FROM (
                                SELECT ts, v, row_number() OVER (ORDER BY v DESC, ts ASC) rn2 FROM (
                                    SELECT ts, v, row_number() OVER (ORDER BY ts ASC) rn1 FROM nested_topn_unsorted
                                ) WHERE rn1 <= 20
                            ) WHERE rn2 <= 5 ORDER BY rn2""",
                    // Inner partitioned LATEST BY (rn1 = 1) wrapped in outer unpartitioned Top-N.
                    """
                            SELECT k, ts, v, rn2 FROM (
                                SELECT k, ts, v, row_number() OVER (ORDER BY v DESC, ts ASC) rn2 FROM (
                                    SELECT k, ts, v, row_number() OVER (PARTITION BY k ORDER BY ts DESC) rn1 FROM nested_topn
                                ) WHERE rn1 = 1
                            ) WHERE rn2 <= 2 ORDER BY rn2""",
                    // Outer consumer requires designated timestamp (time-decay EMA): inner non-ts Top-N must not break ts order.
                    """
                            SELECT ts, v, round(e, 6) e FROM (
                                SELECT ts, v, avg(v::DOUBLE, 'second', 10) OVER (ORDER BY ts) e FROM (
                                    SELECT ts, v, row_number() OVER (ORDER BY ts ASC) rn2 FROM (
                                        SELECT ts, v, row_number() OVER (ORDER BY v DESC, ts DESC) rn1 FROM nested_topn
                                    ) WHERE rn1 <= 20
                                ) WHERE rn2 <= 5
                            ) ORDER BY ts"""
            };

            for (String sql : queries) {
                assertBatchMatchesLegacy(sql);
            }

            // Without outer ORDER BY: inner Top-N clears ts, outer Top-N sorts by ts ASC and re-establishes ts at index 0.
            final String reorderedTsSql = """
                    SELECT ts, v, rn2 FROM (
                        SELECT ts, v, row_number() OVER (ORDER BY ts ASC) rn2 FROM (
                            SELECT ts, v, row_number() OVER (ORDER BY v DESC, ts DESC) rn1 FROM nested_topn
                        ) WHERE rn1 <= 20
                    ) WHERE rn2 <= 5""";
            assertBatchMatchesLegacy(reorderedTsSql);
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
            assertBatchMatchesLegacy(emaSql);
            final String emaPlan = explain(QueryEngine.BATCH, emaSql);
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
            assertBatchMatchesLegacy(singleRowSql);
            final QueryEngine prev = sqlExecutionContext.getQueryEngine();
            try {
                sqlExecutionContext.setQueryEngine(QueryEngine.LEGACY);
                final int legacyTsIdx;
                try (RecordCursorFactory f = select(singleRowSql)) {
                    legacyTsIdx = f.getMetadata().getTimestampIndex();
                }
                sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
                final int batchTsIdx;
                try (RecordCursorFactory f = select(singleRowSql)) {
                    batchTsIdx = f.getMetadata().getTimestampIndex();
                }
                Assert.assertEquals(0, legacyTsIdx);
                Assert.assertEquals(legacyTsIdx, batchTsIdx);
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

            final String[] suppressedQueries = {
                    // ProjectionMerge.absorbColumnProject(ProjectPlan) across LIMIT (OrderBinder hidden sort-key suppression)
                    "SELECT t2, v1 + 1 w FROM (SELECT v AS v1, v AS v2, ts AS t2 FROM supp_ts ORDER BY ts LIMIT 10)",
                    // ProjectionMerge.mergeComputingProject (translating copy suppression on s.ts AS t2)
                    "SELECT t2, x + 1 w FROM (SELECT ts + 1 AS x, s.ts AS t2 FROM supp_ts s)",
                    // ProjectionMerge.mergeNestedProjections (OrderBinder hidden sort-key suppression)
                    "SELECT t2, v1 FROM (SELECT v AS v1, v AS v2, ts AS t2 FROM supp_ts ORDER BY ts)",
                    // OrderPlanning hidden sort-key prefix collapse when single-row sort is dropped
                    "SELECT v AS v1, v AS v2, ts AS t2 FROM (SELECT ts, v FROM supp_ts LIMIT 1) ORDER BY ts"
            };

            final QueryEngine prev = sqlExecutionContext.getQueryEngine();
            try {
                for (String sql : suppressedQueries) {
                    assertBatchMatchesLegacy(sql);
                    sqlExecutionContext.setQueryEngine(QueryEngine.LEGACY);
                    final int legacyTsIdx;
                    try (RecordCursorFactory f = select(sql)) {
                        legacyTsIdx = f.getMetadata().getTimestampIndex();
                    }
                    sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
                    final int batchTsIdx;
                    try (RecordCursorFactory f = select(sql)) {
                        batchTsIdx = f.getMetadata().getTimestampIndex();
                    }
                    Assert.assertEquals("suppressed timestamp must remain -1 in LEGACY for: " + sql, -1, legacyTsIdx);
                    Assert.assertEquals("suppressed timestamp must remain -1 in BATCH for: " + sql, -1, batchTsIdx);
                }

                // An intervening ORDER BY t2 newly designates t2 on the outer projection; mergeNestedProjections
                // must not wipe out that designated timestamp when absorbing the suppressed inner projection.
                final String reorderedBySuppressedSql =
                        "SELECT t2, v1 FROM (SELECT v AS v1, v AS v2, ts AS t2 FROM supp_ts ORDER BY ts) ORDER BY t2";
                assertBatchMatchesLegacy(reorderedBySuppressedSql);
                sqlExecutionContext.setQueryEngine(QueryEngine.LEGACY);
                try (RecordCursorFactory f = select(reorderedBySuppressedSql)) {
                    Assert.assertEquals(0, f.getMetadata().getTimestampIndex());
                }
                sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
                try (RecordCursorFactory f = select(reorderedBySuppressedSql)) {
                    Assert.assertEquals(0, f.getMetadata().getTimestampIndex());
                }

                final String sampleByReorderedSql =
                        "SELECT t2, count() FROM (" + reorderedBySuppressedSql + ") SAMPLE BY 1s";
                assertBatchMatchesLegacy(sampleByReorderedSql);
                sqlExecutionContext.setQueryEngine(QueryEngine.LEGACY);
                try (RecordCursorFactory f = select(sampleByReorderedSql)) {
                    Assert.assertEquals(0, f.getMetadata().getTimestampIndex());
                }
                sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
                try (RecordCursorFactory f = select(sampleByReorderedSql)) {
                    Assert.assertEquals(0, f.getMetadata().getTimestampIndex());
                }
            } finally {
                sqlExecutionContext.setQueryEngine(prev);
            }
        });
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

    private void assertBatchMatchesLegacy(String sql) throws Exception {
        final String expected = runSql(QueryEngine.LEGACY, sql);
        final String actual = runSql(QueryEngine.BATCH, sql);
        TestUtils.assertEquals(sql, expected, actual);
    }

    private static void assertBatchMatchesLegacy(SqlCompiler compiler, SqlExecutionContext ctx, String sql) throws Exception {
        final StringSink expected = new StringSink();
        final StringSink actual = new StringSink();
        final QueryEngine prev = ctx.getQueryEngine();
        try {
            ctx.setQueryEngine(QueryEngine.LEGACY);
            try (RecordCursorFactory f = compiler.compile(sql, ctx).getRecordCursorFactory();
                 RecordCursor c = f.getCursor(ctx)) {
                CursorPrinter.println(c, f.getMetadata(), expected);
            }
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

    private String explain(QueryEngine engineMode, String sql) throws Exception {
        final QueryEngine prev = sqlExecutionContext.getQueryEngine();
        sqlExecutionContext.setQueryEngine(engineMode);
        try {
            final StringSink sink = new StringSink();
            printSql("EXPLAIN " + sql, sink);
            return sink.toString();
        } finally {
            sqlExecutionContext.setQueryEngine(prev);
        }
    }

    private String runSql(QueryEngine engineMode, String sql) throws Exception {
        final QueryEngine prev = sqlExecutionContext.getQueryEngine();
        sqlExecutionContext.setQueryEngine(engineMode);
        try {
            final StringSink sink = new StringSink();
            printSql(sql, sink);
            return sink.toString();
        } finally {
            sqlExecutionContext.setQueryEngine(prev);
        }
    }
}
