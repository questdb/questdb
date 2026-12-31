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
import io.questdb.cairo.CairoException;
import io.questdb.cairo.CursorPrinter;
import io.questdb.cairo.sql.BindVariableService;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.griffin.QueryEngine;
import io.questdb.griffin.SqlCompiler;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.mp.WorkerPoolMode;
import io.questdb.std.Files;
import io.questdb.std.FilesFacade;
import io.questdb.std.str.LPSZ;
import io.questdb.std.str.StringSink;
import io.questdb.std.str.Utf8s;
import io.questdb.test.AbstractCairoTest;
import io.questdb.test.mp.TestWorkerPool;
import io.questdb.test.std.TestFilesFacadeImpl;
import io.questdb.test.tools.TestUtils;
import org.junit.Assert;
import org.junit.Test;

import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;

/**
 * Deterministic tests for Gap 2: negative {@code LIMIT -N} backward tail scan on Batch
 * posting and covering indexes, including all LIMIT forms, scan directions, bind-variable
 * positive/negative transitions, columnTop/Parquet/O3/adaptive fallback, deferred errors,
 * and trailing-partition-only open verification.
 */
public class BatchPostingIndexTailLimitTest extends AbstractCairoTest {

    @Test
    public void testTailLimitAllFormsAndIndexKinds() throws Exception {
        final TestWorkerPool pool = new TestWorkerPool("posting-tail-limit", 4, Metrics.DISABLED, WorkerPoolMode.FIBER_HOST);
        assertMemoryLeak(() -> TestUtils.execute(pool, (db, compiler, ctx) -> {
            ctx.setQueryEngine(QueryEngine.LEGACY);
            db.execute("""
                    CREATE TABLE t_plain (
                        sym SYMBOL,
                        val INT,
                        vc VARCHAR,
                        ts TIMESTAMP
                    ) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL""", ctx);
            db.execute("""
                    CREATE TABLE t_cov (
                        sym SYMBOL INDEX TYPE POSTING INCLUDE (val, vc, ts),
                        val INT,
                        vc VARCHAR,
                        ts TIMESTAMP
                    ) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL""", ctx);
            db.execute("""
                    CREATE TABLE t_noncov (
                        sym SYMBOL INDEX TYPE POSTING,
                        val INT,
                        vc VARCHAR,
                        ts TIMESTAMP
                    ) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL""", ctx);
            db.execute("""
                    CREATE TABLE t_bmp (
                        sym SYMBOL INDEX,
                        val INT,
                        vc VARCHAR,
                        ts TIMESTAMP
                    ) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL""", ctx);

            for (int day = 1; day <= 6; day++) {
                final String dayStr = String.format("2024-01-%02d", day);
                final String select = "SELECT "
                        + "CASE WHEN x % 17 = 0 THEN NULL ELSE ('k' || (x % 8))::SYMBOL END sym, "
                        + "((" + day + " * 10_000) + x)::INT val, "
                        + "('vc_' || " + day + " || '_' || x)::VARCHAR vc, "
                        + "timestamp_sequence('" + dayStr + "', 30_000_000L) ts "
                        + "FROM long_sequence(2_000)";
                for (String tbl : new String[]{"t_plain", "t_cov", "t_noncov", "t_bmp"}) {
                    db.execute("INSERT INTO " + tbl + " " + select, ctx);
                }
            }

            final String[] queries = {
                    "SELECT sym, val, vc, ts FROM TBL WHERE sym = 'k1' LIMIT -1",
                    "SELECT sym, val, vc, ts FROM TBL WHERE sym = 'k1' LIMIT -10",
                    "SELECT sym, val, vc, ts FROM TBL WHERE sym = 'k1' LIMIT -20, -10",
                    "SELECT sym, val, vc, ts FROM TBL WHERE sym = 'k1' LIMIT -10_000",
                    "SELECT sym, val, vc, ts FROM TBL WHERE sym = 'k1' LIMIT 5, -10",
                    "SELECT sym, val, vc, ts FROM TBL WHERE sym = 'k1' LIMIT -10, -10",
                    "SELECT sym, val, vc, ts FROM TBL WHERE sym = 'k1' LIMIT 0",
                    "SELECT sym, val, vc, ts FROM TBL WHERE sym = 'absent' LIMIT -10",
                    "SELECT sym, val, vc, ts FROM TBL WHERE sym IS NULL LIMIT -12",
                    "SELECT sym, val, vc, ts FROM TBL WHERE sym IN ('k1', 'k3') LIMIT -15",
                    "SELECT sym, val, vc, ts FROM TBL WHERE sym IN ('k2', NULL) LIMIT -25, -5",
                    "SELECT sym, val, vc, ts FROM TBL WHERE sym != 'k1' LIMIT -10",
                    "SELECT sym, val, vc, ts FROM TBL WHERE sym NOT IN ('k1', 'k2') LIMIT -10",
                    "SELECT sym, val, vc, ts FROM TBL WHERE sym LIKE 'k1%' LIMIT -10",
                    "SELECT sym, val, vc, ts FROM TBL WHERE sym ILIKE 'K2%' LIMIT -10",
                    "SELECT sym, val, vc, ts FROM TBL WHERE sym ~ '^k[13]$' LIMIT -10",
                    "SELECT sym, val, vc, ts FROM TBL WHERE sym NOT LIKE 'k0%' LIMIT -10",
                    "SELECT sym, val, vc, ts FROM TBL WHERE sym = 'k1' ORDER BY ts DESC LIMIT -10",
                    "SELECT sym, val, vc, ts FROM TBL WHERE sym IN ('k1', 'k4') ORDER BY ts DESC LIMIT -20, -5",
                    "SELECT sym, val, vc, ts FROM TBL WHERE sym = 'k1' AND val % 5 = 0 LIMIT -15",
                    "SELECT sym, val, vc, ts FROM TBL WHERE sym IN ('k1', 'k3') AND ts >= '2024-01-02T03:00:00.000000Z' AND ts < '2024-01-05T12:00:00.000000Z' LIMIT -12"
            };
            for (String template : queries) {
                for (String tbl : new String[]{"t_cov", "t_noncov", "t_bmp"}) {
                    assertMatchesLegacy(compiler, ctx, template.replace("TBL", tbl), template.replace("TBL", "t_plain"));
                }
            }
        }, configuration, LOG));
    }

    @Test
    public void testTailLimitBindVariablePositiveNegativeTransition() throws Exception {
        final TestWorkerPool pool = new TestWorkerPool("posting-tail-bind", 4, Metrics.DISABLED, WorkerPoolMode.FIBER_HOST);
        assertMemoryLeak(() -> TestUtils.execute(pool, (db, compiler, ctx) -> {
            ctx.setQueryEngine(QueryEngine.LEGACY);
            db.execute("CREATE TABLE t_plain (sym SYMBOL, val LONG, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL", ctx);
            db.execute("CREATE TABLE t_cov (sym SYMBOL INDEX TYPE POSTING INCLUDE (val, ts), val LONG, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL", ctx);
            db.execute("CREATE TABLE t_noncov (sym SYMBOL INDEX TYPE POSTING, val LONG, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL", ctx);

            for (int day = 1; day <= 4; day++) {
                final String dayStr = String.format("2024-02-%02d", day);
                final String select = "SELECT ('k' || (x % 5))::SYMBOL, (" + (day * 10_000L) + " + x)::LONG, timestamp_sequence('" + dayStr + "', 30_000_000L) FROM long_sequence(1_000)";
                for (String tbl : new String[]{"t_plain", "t_cov", "t_noncov"}) {
                    db.execute("INSERT INTO " + tbl + " " + select, ctx);
                }
            }

            final BindVariableService bvs = ctx.getBindVariableService();
            final long[] singleLimits = {10, -10, 0, -25, 5, -1, -100_000, 15, -3};
            final long[][] pairLimits = {
                    {-20, -10},
                    {5, -5},
                    {10, 20},
                    {-5, -5},
                    {0, 10},
                    {-50, -30},
                    {-5, -20}
            };

            for (String tbl : new String[]{"t_cov", "t_noncov"}) {
                final String singleBatchSql = "SELECT sym, val, ts FROM " + tbl + " WHERE sym = 'k1' LIMIT $1";
                final String singleLegacySql = "SELECT sym, val, ts FROM t_plain WHERE sym = 'k1' LIMIT $1";
                ctx.setQueryEngine(QueryEngine.BATCH);
                bvs.clear();
                bvs.setLong(0, 10);
                try (RecordCursorFactory batchFactory = compiler.compile(singleBatchSql, ctx).getRecordCursorFactory()) {
                    for (long lim : singleLimits) {
                        bvs.setLong(0, lim);
                        final StringSink expected = new StringSink();
                        ctx.setQueryEngine(QueryEngine.LEGACY);
                        TestUtils.printSql(compiler, ctx, singleLegacySql, expected);

                        ctx.setQueryEngine(QueryEngine.BATCH);
                        for (int run = 0; run < 2; run++) {
                            try (RecordCursor cursor = batchFactory.getCursor(ctx)) {
                                TestUtils.assertCursor(expected, cursor, batchFactory.getMetadata(), true, new StringSink());
                            }
                        }
                    }
                }

                final String pairBatchSql = "SELECT sym, val, ts FROM " + tbl + " WHERE sym IN ('k1', 'k2') LIMIT $1, $2";
                final String pairLegacySql = "SELECT sym, val, ts FROM t_plain WHERE sym IN ('k1', 'k2') LIMIT $1, $2";
                ctx.setQueryEngine(QueryEngine.BATCH);
                bvs.clear();
                bvs.setLong(0, 0);
                bvs.setLong(1, 10);
                try (RecordCursorFactory pairFactory = compiler.compile(pairBatchSql, ctx).getRecordCursorFactory()) {
                    for (long[] pair : pairLimits) {
                        bvs.setLong(0, pair[0]);
                        bvs.setLong(1, pair[1]);
                        final StringSink expected = new StringSink();
                        ctx.setQueryEngine(QueryEngine.LEGACY);
                        TestUtils.printSql(compiler, ctx, pairLegacySql, expected);

                        ctx.setQueryEngine(QueryEngine.BATCH);
                        for (int run = 0; run < 2; run++) {
                            try (RecordCursor cursor = pairFactory.getCursor(ctx)) {
                                TestUtils.assertCursor(expected, cursor, pairFactory.getMetadata(), true, new StringSink());
                            }
                        }
                    }
                }
            }
        }, configuration, LOG));
    }

    @Test
    public void testTailLimitColumnTopNullParquetCompositeAdaptiveAndDeferredError() throws Exception {
        final TestWorkerPool pool = new TestWorkerPool("posting-tail-edges", 4, Metrics.DISABLED, WorkerPoolMode.FIBER_HOST);
        assertMemoryLeak(() -> TestUtils.execute(pool, (db, compiler, ctx) -> {
            ctx.setQueryEngine(QueryEngine.LEGACY);
            // 1. ColumnTop + NULL + mixed Native/Parquet + O3 composite native
            db.execute("CREATE TABLE t_edge_plain (id LONG, denom DECIMAL(4, 0), ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL", ctx);
            db.execute("CREATE TABLE t_edge_cov (id LONG, denom DECIMAL(4, 0), ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL", ctx);
            db.execute("CREATE TABLE t_edge_noncov (id LONG, denom DECIMAL(4, 0), ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL", ctx);
            for (String tbl : new String[]{"t_edge_plain", "t_edge_cov", "t_edge_noncov"}) {
                // Early partition rows have denom = 0 (would throw divide-by-zero if not skipped by tail limit)
                db.execute("INSERT INTO " + tbl + " SELECT x, 0::DECIMAL(4, 0), timestamp_sequence('2024-03-01', 60_000_000L) FROM long_sequence(500)", ctx);
                db.execute("ALTER TABLE " + tbl + " ADD COLUMN sym SYMBOL", ctx);
            }
            db.execute("ALTER TABLE t_edge_cov ALTER COLUMN sym ADD INDEX TYPE POSTING INCLUDE (id, denom, ts)", ctx);
            db.execute("ALTER TABLE t_edge_noncov ALTER COLUMN sym ADD INDEX TYPE POSTING", ctx);
            for (String tbl : new String[]{"t_edge_plain", "t_edge_cov", "t_edge_noncov"}) {
                // O3 insert into day 1 after columnTop
                db.execute("INSERT INTO " + tbl + " " + """
                        SELECT (1_000 + x)::LONG, 0::DECIMAL(4, 0),
                               timestamp_sequence('2024-03-01T14:00:00.000000Z', 30_000_000L),
                               CASE WHEN x % 8 = 0 THEN NULL ELSE ('z' || (x % 4))::SYMBOL END
                        FROM long_sequence(400)""", ctx);
                // Day 2 O3 composite native
                db.execute("INSERT INTO " + tbl + " " + """
                        SELECT (2_000 + x)::LONG, 0::DECIMAL(4, 0),
                               timestamp_sequence('2024-03-02T12:00:00.000000Z', 30_000_000L),
                               CASE WHEN x % 7 = 0 THEN NULL ELSE ('z' || (x % 4))::SYMBOL END
                        FROM long_sequence(500)""", ctx);
                db.execute("INSERT INTO " + tbl + " " + """
                        SELECT (3_000 + x)::LONG, 0::DECIMAL(4, 0),
                               timestamp_sequence('2024-03-02T01:00:00.000000Z', 30_000_000L),
                               CASE WHEN x % 9 = 0 THEN NULL ELSE ('z' || (x % 4))::SYMBOL END
                        FROM long_sequence(400)""", ctx);
                // Day 3 tail rows have positive denom > 0
                db.execute("INSERT INTO " + tbl + " " + """
                        SELECT (4_000 + x)::LONG, ((x % 5) + 1)::DECIMAL(4, 0),
                               timestamp_sequence('2024-03-03T00:00:00.000000Z', 30_000_000L),
                               CASE WHEN x % 6 = 0 THEN NULL ELSE ('z' || (x % 4))::SYMBOL END
                        FROM long_sequence(600)""", ctx);
            }
            db.execute("ALTER TABLE t_edge_cov CONVERT PARTITION TO PARQUET LIST '2024-03-01'", ctx);
            db.execute("ALTER TABLE t_edge_noncov CONVERT PARTITION TO PARQUET LIST '2024-03-01'", ctx);

            final String[] edgeQueries = {
                    "SELECT sym, id, ts FROM TBL WHERE sym IS NULL LIMIT -10",
                    "SELECT sym, id, ts FROM TBL WHERE sym IS NULL ORDER BY ts DESC LIMIT -10",
                    "SELECT sym, id, ts FROM TBL WHERE sym = 'z1' LIMIT -15",
                    "SELECT sym, id, ts FROM TBL WHERE sym = 'z1' ORDER BY ts DESC LIMIT -15",
                    "SELECT sym, id, ts FROM TBL WHERE sym IN ('z1', NULL) LIMIT -20",
                    // Deferred row error: early partitions have denom = 0, tail rows have denom > 0; must succeed!
                    "SELECT sym, 10::DECIMAL(4, 0) / denom q, id, ts FROM TBL WHERE sym = 'z1' LIMIT -10"
            };
            for (String template : edgeQueries) {
                for (String tbl : new String[]{"t_edge_cov", "t_edge_noncov"}) {
                    assertMatchesLegacy(compiler, ctx, template.replace("TBL", tbl), template.replace("TBL", "t_edge_plain"));
                }
            }

            // Error inside the actual tail rows (denom = 0 on day 1 under ORDER BY ts DESC LIMIT -5) must raise CairoException
            ctx.setQueryEngine(QueryEngine.BATCH);
            try (RecordCursorFactory failFactory = compiler.compile(
                    "SELECT sym, 10::DECIMAL(4, 0) / denom q, ts FROM t_edge_cov WHERE sym = 'z1' ORDER BY ts DESC LIMIT -5", ctx).getRecordCursorFactory()) {
                Assert.assertThrows(CairoException.class, () -> {
                    try (RecordCursor cursor = failFactory.getCursor(ctx)) {
                        CursorPrinter.println(cursor, failFactory.getMetadata(), new StringSink());
                    }
                });
            }

            // 2. High-fanout LIKE '%' adaptive fallback under LIMIT -10
            ctx.setQueryEngine(QueryEngine.LEGACY);
            db.execute("CREATE TABLE t_fan_plain (sym SYMBOL, val INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL", ctx);
            db.execute("CREATE TABLE t_fan_cov (sym SYMBOL INDEX TYPE POSTING INCLUDE (val, ts), val INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL", ctx);
            for (String tbl : new String[]{"t_fan_plain", "t_fan_cov"}) {
                db.execute("INSERT INTO " + tbl + " " + """
                        SELECT ('f' || (x % 250))::SYMBOL, x::INT, timestamp_sequence('2024-04-01', 20_000_000L)
                        FROM long_sequence(10_000)""", ctx);
            }
            assertMatchesLegacy(
                    compiler,
                    ctx,
                    "SELECT sym, val, ts FROM t_fan_cov WHERE sym LIKE '%' LIMIT -10",
                    "SELECT sym, val, ts FROM t_fan_plain WHERE sym LIKE '%' LIMIT -10"
            );
        }, configuration, LOG));
    }

    @Test
    public void testTailLimitOpensOnlyTrailingPartitions() throws Exception {
        final Set<String> openedPartitions = ConcurrentHashMap.newKeySet();
        final FilesFacade trackingFf = new TestFilesFacadeImpl() {
            @Override
            public long openRO(LPSZ name) {
                recordPartitionDir(name, openedPartitions);
                return super.openRO(name);
            }
        };
        assertMemoryLeak(trackingFf, () -> {
            execute("CREATE TABLE t_tail30_plain (sym SYMBOL, val INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL");
            execute("CREATE TABLE t_tail30_cov (sym SYMBOL INDEX TYPE POSTING INCLUDE (val, ts), val INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL");
            execute("CREATE TABLE t_tail30_noncov (sym SYMBOL INDEX TYPE POSTING, val INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL");

            for (int day = 1; day <= 30; day++) {
                final String dayStr = String.format("2024-05-%02d", day);
                final String select = "SELECT ('k' || (x % 5))::SYMBOL, (" + (day * 1_000) + " + x)::INT, timestamp_sequence('" + dayStr + "', 60_000_000L) FROM long_sequence(500)";
                for (String tbl : new String[]{"t_tail30_plain", "t_tail30_cov", "t_tail30_noncov"}) {
                    execute("INSERT INTO " + tbl + " " + select);
                }
            }

            try (SqlCompiler compiler = engine.getSqlCompiler()) {
                final String[] templates = {
                        "SELECT sym, val, ts FROM TBL WHERE sym = 'k1' LIMIT -5",
                        "SELECT sym, val, ts FROM TBL WHERE sym IN ('k1', 'k3') LIMIT -5",
                        "SELECT sym, val, ts FROM TBL WHERE sym LIKE 'k1%' LIMIT -5"
                };
                for (String template : templates) {
                    for (String tbl : new String[]{"t_tail30_cov", "t_tail30_noncov"}) {
                        final String batchSql = template.replace("TBL", tbl);
                        final String legacySql = template.replace("TBL", "t_tail30_plain");

                        final StringSink expected = new StringSink();
                        withQueryEngine(QueryEngine.LEGACY, () -> TestUtils.printSql(compiler, sqlExecutionContext, legacySql, expected));

                        engine.releaseInactive();
                        openedPartitions.clear();
                        final StringSink actual = new StringSink();
                        withQueryEngine(QueryEngine.BATCH, () -> TestUtils.printSql(compiler, sqlExecutionContext, batchSql, actual));

                        TestUtils.assertEquals(batchSql, expected, actual);
                        Assert.assertTrue(
                                "expected trailing-only partition opens (<= 3 of 30) for " + batchSql + ", opened=" + openedPartitions,
                                openedPartitions.size() <= 3
                        );
                    }
                }
            }
        });
    }

    private static void assertMatchesLegacy(SqlCompiler compiler, SqlExecutionContext ctx, String batchSql, String legacySql) throws SqlException {
        final QueryEngine previous = ctx.getQueryEngine();
        try {
            ctx.setQueryEngine(QueryEngine.LEGACY);
            final StringSink expected = new StringSink();
            TestUtils.printSql(compiler, ctx, legacySql, expected);

            ctx.setQueryEngine(QueryEngine.BATCH);
            try (RecordCursorFactory factory = compiler.compile(batchSql, ctx).getRecordCursorFactory()) {
                for (int run = 0; run < 2; run++) {
                    try (RecordCursor cursor = factory.getCursor(ctx)) {
                        TestUtils.assertCursor(expected, cursor, factory.getMetadata(), true, new StringSink());
                    }
                }
            }
        } finally {
            ctx.setQueryEngine(previous);
        }
    }

    private static void recordPartitionDir(LPSZ name, Set<String> openedPartitions) {
        if (!Utf8s.containsAscii(name, "t_tail30_cov") && !Utf8s.containsAscii(name, "t_tail30_noncov")) {
            return;
        }
        final String path = name.toString();
        final int idx = path.indexOf("2024-05-");
        if (idx >= 0) {
            final int sep = path.indexOf(Files.SEPARATOR, idx);
            if (sep > idx) {
                openedPartitions.add(path.substring(idx, sep));
            }
        }
    }
}
