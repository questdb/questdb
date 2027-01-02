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

import java.util.concurrent.atomic.AtomicInteger;

/**
 * Deterministic tests for Gap 3: zero base {@code .d}/{@code .i} file opens and zero
 * aux page-fault dereferences on Batch covering index scans, plus safe lazy
 * {@code ensureNativeColumnAddresses()} materialization on warm readers and all fallback paths.
 */
public class BatchCoveringZeroAuxFaultTest extends AbstractCairoTest {

    @Test
    public void testAbsentColumnPartitionOnCoveringIndexAndBitmapAdaptiveParallel() throws Exception {
        final TestWorkerPool pool = new TestWorkerPool("absent-col-bitmap-par", 4, Metrics.DISABLED, WorkerPoolMode.FIBER_HOST);
        assertMemoryLeak(() -> TestUtils.execute(pool, (db, compiler, ctx) -> {
            ctx.setQueryEngine(QueryEngine.LEGACY);

            // Part A: partition 0 completely lacks the posting-indexed symbol column (IndexFwdNullReader / IndexBwdNullReader)
            db.execute("""
                    CREATE TABLE t_abs_plain (
                        val DOUBLE,
                        vc VARCHAR,
                        ts TIMESTAMP
                    ) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL""", ctx);
            db.execute("""
                    CREATE TABLE t_abs_cov (
                        val DOUBLE,
                        vc VARCHAR,
                        ts TIMESTAMP
                    ) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL""", ctx);

            for (String tbl : new String[]{"t_abs_plain", "t_abs_cov"}) {
                db.execute("INSERT INTO " + tbl + " " + """
                        SELECT
                            x::DOUBLE,
                            CASE WHEN x % 11 = 0 THEN NULL ELSE ('abs_p0_' || x)::VARCHAR END,
                            timestamp_sequence('2024-01-01', 30_000_000L)
                        FROM long_sequence(600)""", ctx);
                db.execute("ALTER TABLE " + tbl + " ADD COLUMN sym SYMBOL", ctx);
            }
            db.execute("ALTER TABLE t_abs_cov ALTER COLUMN sym ADD INDEX TYPE POSTING INCLUDE (val, vc, ts)", ctx);

            // Insert only into partitions 1 and 2 so partition 0 has sym 100% absent (columnTop == fileRowCount)
            for (String tbl : new String[]{"t_abs_plain", "t_abs_cov"}) {
                db.execute("INSERT INTO " + tbl + " " + """
                        SELECT
                            (1_000 + x)::DOUBLE,
                            ('p1_' || x)::VARCHAR,
                            timestamp_sequence('2024-01-02', 30_000_000L),
                            CASE WHEN x % 9 = 0 THEN NULL ELSE ('k' || (x % 4))::SYMBOL END
                        FROM long_sequence(700)""", ctx);
                db.execute("INSERT INTO " + tbl + " " + """
                        SELECT
                            (2_000 + x)::DOUBLE,
                            ('p2_' || x)::VARCHAR,
                            timestamp_sequence('2024-01-03', 30_000_000L),
                            CASE WHEN x % 7 = 0 THEN NULL ELSE ('k' || (x % 4))::SYMBOL END
                        FROM long_sequence(500)""", ctx);
            }

            final String[] absentQueries = {
                    "SELECT sym, val, vc, ts FROM TBL WHERE sym IS NULL",
                    "SELECT sym, val, vc, ts FROM TBL WHERE sym IS NULL ORDER BY ts DESC",
                    "SELECT sym, val, vc, ts FROM TBL WHERE sym IS NULL LIMIT -10",
                    "SELECT sym, val, vc, ts FROM TBL WHERE sym IN (NULL, 'k1')",
                    "SELECT sym, val, vc, ts FROM TBL WHERE sym IN (NULL, 'k1') ORDER BY ts DESC",
                    "SELECT sym, val, vc, ts FROM TBL WHERE sym != 'k1'",
                    "SELECT sym, val, vc, ts FROM TBL WHERE sym !~ '^k1$'",
                    "SELECT sym, val, vc, ts FROM TBL ORDER BY sym, ts",
                    "SELECT sym, val, vc, ts FROM TBL ORDER BY sym DESC, ts DESC",
                    "SELECT sym, val, vc, ts FROM TBL WHERE sym IN (NULL, 'k0', 'k2') ORDER BY sym, ts",
                    "SELECT /*+ no_covering */ sym, val, vc, ts FROM TBL WHERE sym IN ('k0', 'k1', 'k2') ORDER BY sym, ts"
            };
            for (String template : absentQueries) {
                assertMatchesLegacy(compiler, ctx, template.replace("TBL", "t_abs_cov"), template.replace("TBL", "t_abs_plain"));
            }

            // Part B: Bitmap-indexed table adaptive selectivity sampling and parallel multi-driver key-ordered scan
            db.execute("CREATE TABLE t_bmp_plain (sym SYMBOL, val INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL", ctx);
            db.execute("CREATE TABLE t_bmp_idx (sym SYMBOL INDEX, val INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL", ctx);
            for (int day = 1; day <= 4; day++) {
                final String dayStr = String.format("2024-02-%02d", day);
                final String select = "SELECT "
                        + "CASE WHEN x % 100 = 0 THEN 'rare'::SYMBOL "
                        + "WHEN x % 100 <= 70 THEN 'hot'::SYMBOL "
                        + "ELSE ('m' || (x % 6))::SYMBOL END sym, "
                        + "((" + day + " * 10_000) + x)::INT val, "
                        + "timestamp_sequence('" + dayStr + "', 30_000_000L) ts "
                        + "FROM long_sequence(2_000)";
                for (String tbl : new String[]{"t_bmp_plain", "t_bmp_idx"}) {
                    db.execute("INSERT INTO " + tbl + " " + select, ctx);
                }
            }

            ctx.setQueryEngine(QueryEngine.BATCH);
            final StringSink rarePlan = new StringSink();
            TestUtils.printSql(compiler, ctx, "EXPLAIN SELECT sym, val, ts FROM t_bmp_idx WHERE sym = 'rare'", rarePlan);
            TestUtils.assertContains(rarePlan, "Index Scan");
            TestUtils.assertNotContains(rarePlan, "sampled rows");

            final StringSink hotPlan = new StringSink();
            TestUtils.printSql(compiler, ctx, "EXPLAIN SELECT sym, val, ts FROM t_bmp_idx WHERE sym = 'hot'", hotPlan);
            TestUtils.assertContains(hotPlan, "sampled rows, threshold 1/4");

            for (String template : new String[]{
                    "SELECT sym, val, ts FROM TBL WHERE sym = 'rare'",
                    "SELECT sym, val, ts FROM TBL WHERE sym = 'hot'",
                    "SELECT sym, val, ts FROM TBL WHERE sym IN ('rare', 'm1', 'm3') ORDER BY sym, ts",
                    "SELECT sym, val, ts FROM TBL ORDER BY sym, ts",
                    "SELECT sym, val, ts FROM TBL ORDER BY sym DESC, ts DESC"
            }) {
                assertMatchesLegacy(compiler, ctx, template.replace("TBL", "t_bmp_idx"), template.replace("TBL", "t_bmp_plain"));
            }
        }, configuration, LOG));
    }

    @Test
    public void testCoveringFallbacksEnsureNativeAddresses() throws Exception {
        final TestWorkerPool pool = new TestWorkerPool("covering-fallback-ensure", 4, Metrics.DISABLED, WorkerPoolMode.FIBER_HOST);
        assertMemoryLeak(() -> TestUtils.execute(pool, (db, compiler, ctx) -> {
            ctx.setQueryEngine(QueryEngine.LEGACY);
            // 1. NULL + columnTop > 0 fallback (fwd, bwd, LIMIT -10, multi-driver)
            db.execute("""
                    CREATE TABLE t_fb_plain (
                        val DOUBLE,
                        vc VARCHAR,
                        uncovered_vc VARCHAR,
                        ts TIMESTAMP
                    ) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL""", ctx);
            db.execute("""
                    CREATE TABLE t_fb_cov (
                        val DOUBLE,
                        vc VARCHAR,
                        uncovered_vc VARCHAR,
                        ts TIMESTAMP
                    ) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL""", ctx);

            for (String tbl : new String[]{"t_fb_plain", "t_fb_cov"}) {
                db.execute("INSERT INTO " + tbl + " " + """
                        SELECT
                            x::DOUBLE,
                            CASE WHEN x % 7 = 0 THEN NULL ELSE ('pre_' || x)::VARCHAR END,
                            ('uncov_pre_' || x)::VARCHAR,
                            timestamp_sequence('2024-01-01', 30_000_000L)
                        FROM long_sequence(800)""", ctx);
                db.execute("ALTER TABLE " + tbl + " ADD COLUMN sym SYMBOL", ctx);
                db.execute("ALTER TABLE " + tbl + " ADD COLUMN extra_vc VARCHAR", ctx);
            }
            db.execute("ALTER TABLE t_fb_cov ALTER COLUMN sym ADD INDEX TYPE POSTING INCLUDE (val, vc, extra_vc, ts)", ctx);

            for (String tbl : new String[]{"t_fb_plain", "t_fb_cov"}) {
                // Mid-partition insert after columnTop in day 1 + O3 composite insert in day 2
                db.execute("INSERT INTO " + tbl + " " + """
                        SELECT
                            (10_000 + x)::DOUBLE,
                            ('post1_' || x)::VARCHAR,
                            ('uncov_post1_' || x)::VARCHAR,
                            timestamp_sequence('2024-01-01T14:00:00.000000Z', 30_000_000L),
                            CASE WHEN x % 9 = 0 THEN NULL ELSE ('k' || (x % 5))::SYMBOL END,
                            CASE WHEN x % 5 = 0 THEN NULL ELSE ('ext1_' || x)::VARCHAR END
                        FROM long_sequence(600)""", ctx);
                db.execute("INSERT INTO " + tbl + " " + """
                        SELECT
                            (20_000 + x)::DOUBLE,
                            ('post2_late_' || x)::VARCHAR,
                            ('uncov_post2_late_' || x)::VARCHAR,
                            timestamp_sequence('2024-01-02T12:00:00.000000Z', 30_000_000L),
                            CASE WHEN x % 11 = 0 THEN NULL ELSE ('k' || (x % 5))::SYMBOL END,
                            ('ext2_late_' || x)::VARCHAR
                        FROM long_sequence(700)""", ctx);
                db.execute("INSERT INTO " + tbl + " " + """
                        SELECT
                            (30_000 + x)::DOUBLE,
                            ('post2_o3_' || x)::VARCHAR,
                            ('uncov_post2_o3_' || x)::VARCHAR,
                            timestamp_sequence('2024-01-02T01:00:00.000000Z', 30_000_000L),
                            CASE WHEN x % 13 = 0 THEN NULL ELSE ('k' || (x % 5))::SYMBOL END,
                            ('ext2_o3_' || x)::VARCHAR
                        FROM long_sequence(500)""", ctx);
            }

            final String[] queries = {
                    // NULL + columnTop fallback in forward, backward, and tail LIMIT -10
                    "SELECT sym, val, vc, extra_vc, ts FROM TBL WHERE sym IS NULL",
                    "SELECT sym, val, vc, extra_vc, ts FROM TBL WHERE sym IS NULL ORDER BY ts DESC",
                    "SELECT sym, val, vc, extra_vc, ts FROM TBL WHERE sym IS NULL LIMIT -10",
                    "SELECT sym, val, vc, extra_vc, ts FROM TBL WHERE sym IN ('k1', NULL)",
                    "SELECT sym, val, vc, extra_vc, ts FROM TBL WHERE sym IN ('k1', NULL) ORDER BY ts DESC",
                    // Non-covering hint and non-covered column projection
                    "SELECT /*+ no_covering */ sym, val, vc, extra_vc, ts FROM TBL WHERE sym = 'k1'",
                    "SELECT sym, val, vc, uncovered_vc, ts FROM TBL WHERE sym = 'k1'",
                    "SELECT sym, val, vc, uncovered_vc, ts FROM TBL WHERE sym IS NULL ORDER BY ts DESC",
                    // Key-ordered scan on covering + composite native
                    "SELECT sym, val, vc, extra_vc, ts FROM TBL WHERE sym IN ('k0', 'k2', 'k4') ORDER BY sym, ts"
            };
            for (String template : queries) {
                assertMatchesLegacy(compiler, ctx, template.replace("TBL", "t_fb_cov"), template.replace("TBL", "t_fb_plain"));
            }

            // Convert day 2 to Parquet -> exercises mixed Native + Parquet with ORDER BY sym, ts (retainer != null!)
            db.execute("ALTER TABLE t_fb_cov CONVERT PARTITION TO PARQUET LIST '2024-01-02'", ctx);
            assertMatchesLegacy(
                    compiler,
                    ctx,
                    "SELECT sym, val, vc, extra_vc, ts FROM t_fb_cov WHERE sym IN ('k0', 'k2', 'k4') ORDER BY sym, ts",
                    "SELECT sym, val, vc, extra_vc, ts FROM t_fb_plain WHERE sym IN ('k0', 'k2', 'k4') ORDER BY sym, ts"
            );
            assertMatchesLegacy(
                    compiler,
                    ctx,
                    "SELECT sym, val, vc, extra_vc, ts FROM t_fb_cov WHERE sym IS NULL",
                    "SELECT sym, val, vc, extra_vc, ts FROM t_fb_plain WHERE sym IS NULL"
            );

            // 2. Gap 6 adaptive fallback (LIKE '%' on 250 symbols with VARCHAR in INCLUDE)
            db.execute("CREATE TABLE t_adap_plain (sym SYMBOL, vc VARCHAR, val DOUBLE, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL", ctx);
            db.execute("CREATE TABLE t_adap_cov (sym SYMBOL INDEX TYPE POSTING INCLUDE (vc, val, ts), vc VARCHAR, val DOUBLE, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL", ctx);
            for (String tbl : new String[]{"t_adap_plain", "t_adap_cov"}) {
                db.execute("INSERT INTO " + tbl + " " + """
                        SELECT ('a' || (x % 250))::SYMBOL, ('text_' || x)::VARCHAR, x::DOUBLE,
                               timestamp_sequence('2024-02-01', 20_000_000L)
                        FROM long_sequence(8_000)""", ctx);
            }
            for (String sql : new String[]{
                    "SELECT sym, vc, val, ts FROM TBL WHERE sym LIKE '%'",
                    "SELECT sym, vc, val, ts FROM TBL WHERE sym LIKE '%' ORDER BY ts DESC",
                    "SELECT sym, vc, val, ts FROM TBL WHERE sym LIKE '%' LIMIT -15"
            }) {
                assertMatchesLegacy(compiler, ctx, sql.replace("TBL", "t_adap_cov"), sql.replace("TBL", "t_adap_plain"));
            }
        }, configuration, LOG));
    }

    @Test
    public void testCoveringScanWarmReaderAndSubsequentNonCoveringSelect() throws Exception {
        final AtomicInteger nonTsBaseOpens = new AtomicInteger();
        final AtomicInteger tsBaseOpens = new AtomicInteger();
        final FilesFacade trackingFf = new TestFilesFacadeImpl() {
            @Override
            public long openRO(LPSZ name) {
                if (Utf8s.containsAscii(name, "t_warm_cov")) {
                    classifyBaseOpen(name, nonTsBaseOpens, tsBaseOpens);
                }
                return super.openRO(name);
            }
        };
        assertMemoryLeak(trackingFf, () -> {
            createWideCoveringTables("t_warm_plain", "t_warm_cov");
            try (SqlCompiler compiler = engine.getSqlCompiler()) {
                final String covSql = "SELECT sym, val, vc, s, bin, arr, ts FROM t_warm_cov WHERE sym = 'k1'";
                final String plainCovSql = covSql.replace("t_warm_cov", "t_warm_plain");
                final String fullSql = "SELECT sym, val, vc, s, bin, arr, ts FROM t_warm_cov";
                final String plainFullSql = fullSql.replace("t_warm_cov", "t_warm_plain");

                // 1. Cold covering scan -> 0 base opens, then immediate full SELECT * on the SAME pooled reader!
                engine.releaseInactive();
                nonTsBaseOpens.set(0);
                tsBaseOpens.set(0);
                assertMatchesLegacy(compiler, sqlExecutionContext, covSql, plainCovSql);
                Assert.assertEquals("cold covering scan must open 0 non-ts base files", 0, nonTsBaseOpens.get());
                Assert.assertEquals("cold covering scan must open 0 ts.d files", 0, tsBaseOpens.get());

                // Without releaseInactive(), run non-covering SELECT * and /*+ no_covering */ on the warm pooled reader
                assertMatchesLegacy(compiler, sqlExecutionContext, fullSql, plainFullSql);
                assertMatchesLegacy(
                        compiler,
                        sqlExecutionContext,
                        "SELECT /*+ no_covering */ sym, val, vc, s, bin, arr, ts FROM t_warm_cov WHERE sym = 'k1'",
                        plainCovSql
                );
                Assert.assertTrue("non-covering SELECT * must lazily open base files", nonTsBaseOpens.get() > 0);

                // 2. Warm reader (base files already open) -> covering scan still returns exact rows cleanly
                assertMatchesLegacy(compiler, sqlExecutionContext, covSql, plainCovSql);
                assertMatchesLegacy(
                        compiler,
                        sqlExecutionContext,
                        covSql + " ORDER BY ts DESC",
                        plainCovSql + " ORDER BY ts DESC"
                );
                assertMatchesLegacy(
                        compiler,
                        sqlExecutionContext,
                        covSql + " LIMIT -10",
                        plainCovSql + " LIMIT -10"
                );
            }
        });
    }

    @Test
    public void testCoveringScanZeroBaseFileOpensFullBackwardTailAndInterval() throws Exception {
        final AtomicInteger nonTsBaseOpens = new AtomicInteger();
        final AtomicInteger tsBaseOpens = new AtomicInteger();
        final FilesFacade trackingFf = new TestFilesFacadeImpl() {
            @Override
            public long openRO(LPSZ name) {
                if (Utf8s.containsAscii(name, "t_zero_cov")) {
                    classifyBaseOpen(name, nonTsBaseOpens, tsBaseOpens);
                }
                return super.openRO(name);
            }
        };

        final TestWorkerPool pool = new TestWorkerPool("covering-zero-aux", 4, Metrics.DISABLED, WorkerPoolMode.FIBER_HOST);
        assertMemoryLeak(trackingFf, () -> TestUtils.execute(pool, (db, compiler, ctx) -> {
            ctx.setQueryEngine(QueryEngine.LEGACY);
            createWideCoveringTables(db, ctx, "t_zero_plain", "t_zero_cov");

            final String[] fullCoveringQueries = {
                    "SELECT sym, val, vc, s, bin, arr, ts FROM TBL WHERE sym = 'k1'",
                    "SELECT sym, val, vc, s, bin, arr, ts FROM TBL WHERE sym = 'k1' ORDER BY ts DESC",
                    "SELECT sym, val, vc, s, bin, arr, ts FROM TBL WHERE sym = 'k1' LIMIT -10",
                    "SELECT sym, val, vc, s, bin, arr, ts FROM TBL WHERE sym IN ('k1', 'k3')",
                    "SELECT sym, val, vc, s, bin, arr, ts FROM TBL WHERE sym IN ('k1', 'k3') ORDER BY ts DESC",
                    "SELECT sym, val, vc, s, bin, arr, ts FROM TBL WHERE sym = 'k2' AND val > 10.0 LIMIT 25"
            };
            for (String template : fullCoveringQueries) {
                final String batchSql = template.replace("TBL", "t_zero_cov");
                final String legacySql = template.replace("TBL", "t_zero_plain");

                final StringSink expected = new StringSink();
                ctx.setQueryEngine(QueryEngine.LEGACY);
                TestUtils.printSql(compiler, ctx, legacySql, expected);

                db.releaseInactive();
                nonTsBaseOpens.set(0);
                tsBaseOpens.set(0);

                ctx.setQueryEngine(QueryEngine.BATCH);
                try (RecordCursorFactory factory = compiler.compile(batchSql, ctx).getRecordCursorFactory()) {
                    for (int run = 0; run < 2; run++) {
                        try (RecordCursor cursor = factory.getCursor(ctx)) {
                            TestUtils.assertCursor(expected, cursor, factory.getMetadata(), true, new StringSink());
                        }
                    }
                }
                Assert.assertEquals("expected 0 non-ts base .d/.i opens for " + batchSql, 0, nonTsBaseOpens.get());
                Assert.assertEquals("expected 0 ts.d opens for full covering scan " + batchSql, 0, tsBaseOpens.get());
            }

            // EXPLAIN ANALYZE on cold covering scan must also open 0 base files and not dereference aux addresses
            db.releaseInactive();
            nonTsBaseOpens.set(0);
            tsBaseOpens.set(0);
            final StringSink analyzeOut = new StringSink();
            ctx.setQueryEngine(QueryEngine.BATCH);
            TestUtils.printSql(compiler, ctx, "EXPLAIN ANALYZE SELECT sym, val, vc, s, bin, arr, ts FROM t_zero_cov WHERE sym = 'k1'", analyzeOut);
            TestUtils.assertContains(analyzeOut, "covering index");
            Assert.assertEquals("expected 0 non-ts base opens for EXPLAIN ANALYZE", 0, nonTsBaseOpens.get());
            Assert.assertEquals("expected 0 ts.d opens for EXPLAIN ANALYZE", 0, tsBaseOpens.get());

            // Interval covering scan: only ts.d may open for timestamp binary search; all other base .d/.i remain 0
            final String intervalBatch = "SELECT sym, val, vc, s, bin, arr, ts FROM t_zero_cov WHERE sym = 'k1' AND ts >= '2024-01-02T03:00:00.000000Z' AND ts < '2024-01-03T18:00:00.000000Z'";
            final String intervalLegacy = intervalBatch.replace("t_zero_cov", "t_zero_plain");
            final StringSink expectedInterval = new StringSink();
            ctx.setQueryEngine(QueryEngine.LEGACY);
            TestUtils.printSql(compiler, ctx, intervalLegacy, expectedInterval);

            db.releaseInactive();
            nonTsBaseOpens.set(0);
            tsBaseOpens.set(0);
            final StringSink actualInterval = new StringSink();
            ctx.setQueryEngine(QueryEngine.BATCH);
            TestUtils.printSql(compiler, ctx, intervalBatch, actualInterval);

            TestUtils.assertEquals(intervalBatch, expectedInterval, actualInterval);
            Assert.assertEquals("expected 0 non-ts base opens for interval covering scan", 0, nonTsBaseOpens.get());
        }, configuration, LOG));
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

    private static void classifyBaseOpen(LPSZ name, AtomicInteger nonTsBaseOpens, AtomicInteger tsBaseOpens) {
        if (Utf8s.endsWithAscii(name, Files.SEPARATOR + "ts.d")) {
            tsBaseOpens.incrementAndGet();
            return;
        }
        if (Utf8s.endsWithAscii(name, Files.SEPARATOR + "sym.d")
                || Utf8s.endsWithAscii(name, Files.SEPARATOR + "val.d")
                || Utf8s.endsWithAscii(name, Files.SEPARATOR + "vc.d")
                || Utf8s.endsWithAscii(name, Files.SEPARATOR + "vc.i")
                || Utf8s.endsWithAscii(name, Files.SEPARATOR + "s.d")
                || Utf8s.endsWithAscii(name, Files.SEPARATOR + "s.i")
                || Utf8s.endsWithAscii(name, Files.SEPARATOR + "bin.d")
                || Utf8s.endsWithAscii(name, Files.SEPARATOR + "bin.i")
                || Utf8s.endsWithAscii(name, Files.SEPARATOR + "arr.d")
                || Utf8s.endsWithAscii(name, Files.SEPARATOR + "arr.i")) {
            nonTsBaseOpens.incrementAndGet();
        }
    }

    private static void createWideCoveringTables(String plainName, String covName) throws SqlException {
        createWideCoveringTables(engine, sqlExecutionContext, plainName, covName);
    }

    private static void createWideCoveringTables(io.questdb.cairo.CairoEngine db, SqlExecutionContext ctx, String plainName, String covName) throws SqlException {
        db.execute("CREATE TABLE " + plainName + " " + """
                (
                    sym SYMBOL,
                    val DOUBLE,
                    vc VARCHAR,
                    s STRING,
                    bin BINARY,
                    arr DOUBLE[],
                    ts TIMESTAMP
                ) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL""", ctx);
        db.execute("CREATE TABLE " + covName + " " + """
                (
                    sym SYMBOL INDEX TYPE POSTING INCLUDE (val, vc, s, bin, arr, ts),
                    val DOUBLE,
                    vc VARCHAR,
                    s STRING,
                    bin BINARY,
                    arr DOUBLE[],
                    ts TIMESTAMP
                ) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL""", ctx);

        for (int day = 1; day <= 4; day++) {
            final String dayStr = String.format("2024-01-%02d", day);
            final String select = "SELECT "
                    + "CASE WHEN x % 19 = 0 THEN NULL ELSE ('k' || (x % 6))::SYMBOL END sym, "
                    + "CASE WHEN x % 11 = 0 THEN NULL ELSE (x / 10.0)::DOUBLE END val, "
                    + "CASE WHEN x % 9 = 0 THEN NULL WHEN x % 9 = 1 THEN ''::VARCHAR ELSE ('vc_item_' || x || '_' || " + day + ")::VARCHAR END vc, "
                    + "CASE WHEN x % 8 = 0 THEN NULL WHEN x % 8 = 1 THEN '' ELSE ('str_item_' || x || '_' || " + day + ") END s, "
                    + "CASE WHEN x % 7 = 0 THEN NULL ELSE rnd_bin(4, 16, 0) END bin, "
                    + "CASE WHEN x % 6 = 0 THEN NULL ELSE ARRAY[(x % 10)::DOUBLE, (x % 7)::DOUBLE] END arr, "
                    + "timestamp_sequence('" + dayStr + "', 30_000_000L) ts "
                    + "FROM long_sequence(2_000)";
            db.execute("INSERT INTO " + plainName + " " + select, ctx);
        }
        db.execute("INSERT INTO " + covName + " SELECT * FROM " + plainName, ctx);
    }
}
