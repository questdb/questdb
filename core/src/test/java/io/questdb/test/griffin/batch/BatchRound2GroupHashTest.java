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
import io.questdb.griffin.QueryEngine;
import io.questdb.griffin.SqlCompiler;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.SqlExecutionContextImpl;
import io.questdb.mp.WorkerPoolMode;
import io.questdb.std.MemoryTracker;
import io.questdb.std.MemoryTrackerWorkload;
import io.questdb.std.Unsafe;
import io.questdb.std.str.StringSink;
import io.questdb.test.AbstractCairoTest;
import io.questdb.test.mp.TestWorkerPool;
import io.questdb.test.tools.TestUtils;
import org.junit.Assert;
import org.junit.Test;

import java.util.Arrays;
import java.util.Comparator;
import java.util.HashSet;
import java.util.Set;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.LongPredicate;

/**
 * End-to-end regression tests for Round-2 hash GROUP BY and fused consumer fixes:
 * <ol>
 *     <li>P1-6 (S1): cyclic >65,536 keys (SYMBOL with dictionary bound, INT, LONG, lone and parallel drivers).</li>
 *     <li>P1-14 (M1): query memory limit scaling of compaction buffers on 100K-key GROUP BY.</li>
 *     <li>F5: bounded cooperative cancellation during heavy {@code mode()} merges and fused Top-N/OuterAgg finish.</li>
 *     <li>S2: filter selectivity scaling for {@code expected_rows} across 1/2..1/64 and 100% pass rates.</li>
 *     <li>S3: two-stage sort-key pruning in fused Top-N over costly aggregates and wide payloads.</li>
 *     <li>S4: wide-row (>=56B..>256B) partition splits and medium-cardinality multi-driver direct array merge.</li>
 * </ol>
 */
public class BatchRound2GroupHashTest extends AbstractCairoTest {

    @Test(timeout = 120_000)
    public void testF5CancelHeavyModeInFusedTopNAndOuterAgg() throws Exception {
        final TestWorkerPool pool = new TestWorkerPool("r2-f5", 4, Metrics.DISABLED, WorkerPoolMode.FIBER_HOST);
        assertMemoryLeak(() -> TestUtils.execute(pool, (db, compiler, ctx) -> {
            ctx.setQueryEngine(QueryEngine.BATCH);
            // 3 groups with ~50,000 distinct values per group (total 200,000 rows), where value 42
            // repeats 10 times per group so mode(k) is uniquely 42 in every group.
            db.execute("""
                    CREATE TABLE mode_cancel AS (
                        SELECT
                            (x % 3)::INT g,
                            CASE WHEN x <= 30 THEN 42L ELSE x END k,
                            x::DOUBLE v,
                            timestamp_sequence('2024-01-01', 1_000L) ts
                        FROM long_sequence(200_000)
                    ) TIMESTAMP(ts) PARTITION BY DAY""", ctx);

            final String[][] queries = {
                    // Fused Top-N sorting by key (two-stage prunes group g=2, steps mode(k) on g=0,1).
                    {"SELECT g, mode(k) m, count() c FROM mode_cancel GROUP BY g ORDER BY g LIMIT 2",
                            "g\tm\tc\n0\t42\t66666\n1\t42\t66667\n"},
                    // Fused Top-N sorting by mode(k) itself (steps mode(k) during Phase 1 / single-stage).
                    {"SELECT g, mode(k) m, count() c FROM mode_cancel GROUP BY g ORDER BY m DESC, g ASC LIMIT 2",
                            "g\tm\tc\n0\t42\t66666\n1\t42\t66667\n"},
                    // Fused outer aggregate over grouped mode(k).
                    {"SELECT count() gs, sum(m) sm, sum(c) sc FROM (SELECT g, mode(k) m, count() c FROM mode_cancel GROUP BY g)",
                            "gs\tsm\tsc\n3\t126\t200000\n"}
            };

            final AtomicBooleanCircuitBreaker breaker = new AtomicBooleanCircuitBreaker(db);
            try (SqlExecutionContextImpl parallelCtx = new SqlExecutionContextImpl(db, 4).with(ctx.getSecurityContext());
                 SqlExecutionContextImpl serialCtx = new SqlExecutionContextImpl(db, 0).with(ctx.getSecurityContext())) {
                parallelCtx.with(breaker);
                serialCtx.with(breaker);
                parallelCtx.setQueryEngine(QueryEngine.BATCH);
                serialCtx.setQueryEngine(QueryEngine.BATCH);

                for (String[] testCase : queries) {
                    final String sql = testCase[0];
                    final String expected = testCase[1];
                    for (SqlExecutionContextImpl runCtx : new SqlExecutionContextImpl[]{parallelCtx, serialCtx}) {
                        breaker.reset();
                        try (RecordCursorFactory factory = compiler.compile(sql, runCtx).getRecordCursorFactory()) {
                            // Cancel deterministically after observing bounded native steps during merge/finish.
                            final AtomicInteger steps = new AtomicInteger();
                            db.getBatchTestHooks().setNativeStepObserver(() -> {
                                if (steps.incrementAndGet() >= 2) {
                                    breaker.cancel();
                                }
                            });
                            final CairoException err;
                            try {
                                err = Assert.assertThrows(CairoException.class, () -> rows(factory, runCtx));
                            } finally {
                                db.getBatchTestHooks().setNativeStepObserver(null);
                            }
                            Assert.assertTrue("expected native steps to fire for: " + sql, steps.get() >= 2);
                            Assert.assertTrue("expected cancellation error, got: " + err.getMessage(), err.isCancellation());
                            assertZeroTrackedMemory(runCtx);

                            // Reuse the same compiled factory after cancellation and verify exact parity.
                            breaker.reset();
                            TestUtils.assertEquals("reuse after cancel: " + sql, expected, rows(factory, runCtx));
                            assertZeroTrackedMemory(runCtx);
                        }
                    }
                }
            }
        }, configuration, LOG));
    }

    @Test(timeout = 120_000)
    public void testP1_14TightQueryMemoryLimit100kGroups() throws Exception {
        // 20 MiB query memory limit with 2 workers (3 drivers) across INT, sum(LONG), sparse LONG,
        // and VARCHAR keys, plus 16 MiB on the M1 100K-key count() benchmark shape (where BATCH
        // previously failed below 64 MiB).
        setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 20L * 1024 * 1024);
        final TestWorkerPool pool = new TestWorkerPool("r2-m1", 2, Metrics.DISABLED, WorkerPoolMode.FIBER_HOST);
        assertMemoryLeak(() -> TestUtils.execute(pool, (db, compiler, ctx) -> {
            ctx.setQueryEngine(QueryEngine.BATCH);
            db.execute("""
                    CREATE TABLE tight_mem AS (
                        SELECT
                            (x % 100_000)::INT cyc,
                            ((x % 100_000) * 1_000_003L) sparse,
                            ('vc_' || (x % 40_000))::VARCHAR vc,
                            x::LONG v,
                            timestamp_sequence('2024-01-01', 1_000L) ts
                        FROM long_sequence(500_000)
                    ) TIMESTAMP(ts) PARTITION BY DAY""", ctx);

            final String countSql = "SELECT count() g, sum(c) total FROM (SELECT cyc, count() c FROM tight_mem GROUP BY cyc)";
            final String expectedCount = "g\ttotal\n100000\t500000\n";
            final String[][] queries = {
                    {countSql, expectedCount},
                    {"SELECT count() g, sum(s) total FROM (SELECT cyc, sum(v) s FROM tight_mem GROUP BY cyc)",
                            "g\ttotal\n100000\t125000250000\n"},
                    {"SELECT count() g, sum(c) total FROM (SELECT sparse, count() c FROM tight_mem GROUP BY sparse)",
                            expectedCount},
                    {"SELECT count() g, sum(c) total FROM (SELECT vc, count() c FROM tight_mem GROUP BY vc)",
                            "g\ttotal\n40000\t500000\n"}
            };
            try (SqlExecutionContextImpl parallelCtx = new SqlExecutionContextImpl(db, 2).with(ctx.getSecurityContext());
                 SqlExecutionContextImpl serialCtx = new SqlExecutionContextImpl(db, 0).with(ctx.getSecurityContext())) {
                for (String[] testCase : queries) {
                    for (SqlExecutionContextImpl runCtx : new SqlExecutionContextImpl[]{parallelCtx, serialCtx}) {
                        runCtx.setQueryEngine(QueryEngine.BATCH);
                        assertToTopAndReuse(compiler, runCtx, testCase[0], testCase[1]);
                    }
                }
                // Verify the exact M1 100K-key count() shape even tighter at 16 MiB (parallel & serial).
                try (MemoryTracker tight16 = newLimitedTracker(16L * 1024 * 1024)) {
                    for (SqlExecutionContextImpl runCtx : new SqlExecutionContextImpl[]{parallelCtx, serialCtx}) {
                        final MemoryTracker prev = runCtx.getMemoryTracker();
                        runCtx.setMemoryTracker(tight16);
                        try {
                            runCtx.setQueryEngine(QueryEngine.BATCH);
                            assertToTopAndReuse(compiler, runCtx, countSql, expectedCount);
                        } finally {
                            runCtx.setMemoryTracker(prev);
                        }
                    }
                }
            }
        }, configuration, LOG));
    }

    @Test(timeout = 120_000)
    public void testP1_14OomRecoveryBelowMinimumMemoryLimit() throws Exception {
        // Tiny 2 MiB limit must fail cleanly with out-of-memory (zero leaks) on 100K sparse keys
        // while keeping the engine and connection healthy for subsequent small queries.
        setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 2L * 1024 * 1024);
        final TestWorkerPool pool = new TestWorkerPool("r2-m1-oom", 2, Metrics.DISABLED, WorkerPoolMode.FIBER_HOST);
        assertMemoryLeak(() -> TestUtils.execute(pool, (db, compiler, ctx) -> {
            ctx.setQueryEngine(QueryEngine.BATCH);
            db.execute("""
                    CREATE TABLE tiny_lim AS (
                        SELECT
                            ((x % 100_000) * 1_000_003L) sparse,
                            (x % 16)::INT small_k,
                            x::LONG v,
                            timestamp_sequence('2024-01-01', 1_000L) ts
                        FROM long_sequence(250_000)
                    ) TIMESTAMP(ts) PARTITION BY DAY""", ctx);

            final String smallSql = "SELECT small_k, count(), sum(v) FROM tiny_lim GROUP BY small_k ORDER BY small_k";
            final long[] counts = new long[16];
            final long[] sums = new long[16];
            for (long x = 1; x <= 250_000; x++) {
                final int k = (int) (x % 16);
                counts[k]++;
                sums[k] += x;
            }
            final StringSink expectedSmall = new StringSink();
            expectedSmall.put("small_k\tcount\tsum\n");
            for (int k = 0; k < 16; k++) {
                expectedSmall.put(k).put('\t').put(counts[k]).put('\t').put(sums[k]).put('\n');
            }

            final CairoException err = Assert.assertThrows(
                    CairoException.class,
                    () -> rows(compiler, ctx, "SELECT sparse, count() FROM tiny_lim GROUP BY sparse")
            );
            Assert.assertTrue("expected out of memory, got: " + err.getMessage(), err.isOutOfMemory());
            assertZeroTrackedMemory(ctx);

            // Subsequent small query on the same context must still succeed with exact results.
            TestUtils.assertEquals(expectedSmall, rows(compiler, ctx, smallSql));
            assertZeroTrackedMemory(ctx);
        }, configuration, LOG));
    }

    @Test(timeout = 120_000)
    public void testP1_14CachedPlanReuseAcrossChangedMemoryLimits() throws Exception {
        final TestWorkerPool pool = new TestWorkerPool("r2-m1-reuse", 2, Metrics.DISABLED, WorkerPoolMode.FIBER_HOST);
        assertMemoryLeak(() -> TestUtils.execute(pool, (db, compiler, ctx) -> {
            ctx.setQueryEngine(QueryEngine.BATCH);
            db.execute("""
                    CREATE TABLE limit_reuse AS (
                        SELECT
                            (x % 100_000)::INT cyc,
                            ((x % 100_000) * 1_000_003L) sparse,
                            x::LONG v,
                            timestamp_sequence('2024-01-01', 1_000L) ts
                        FROM long_sequence(400_000)
                    ) TIMESTAMP(ts) PARTITION BY DAY""", ctx);

            final String sql = "SELECT count() g, sum(c) total FROM (SELECT sparse, count() c FROM limit_reuse GROUP BY sparse)";
            final String expected = "g\ttotal\n100000\t400000\n";

            // Reuse the EXACT same compiled factory and worker count (2) while switching the
            // per-query memory limit: unlimited -> tight 18 MiB -> unlimited.
            try (SqlExecutionContextImpl unlimitedCtx = new SqlExecutionContextImpl(db, 2).with(ctx.getSecurityContext());
                 SqlExecutionContextImpl tightCtx = new SqlExecutionContextImpl(db, 2).with(ctx.getSecurityContext());
                 MemoryTracker unlimitedTracker = newLimitedTracker(0L);
                 MemoryTracker tightTracker = newLimitedTracker(18L * 1024 * 1024)) {
                unlimitedCtx.setQueryEngine(QueryEngine.BATCH);
                tightCtx.setQueryEngine(QueryEngine.BATCH);
                unlimitedCtx.setMemoryTracker(unlimitedTracker);
                tightCtx.setMemoryTracker(tightTracker);

                try (RecordCursorFactory factory = compiler.compile(sql, unlimitedCtx).getRecordCursorFactory()) {
                    TestUtils.assertEquals("unlimited run 1", expected, rows(factory, unlimitedCtx));
                    assertZeroTrackedMemory(unlimitedCtx);

                    TestUtils.assertEquals("tight 18 MiB reuse", expected, rows(factory, tightCtx));
                    assertZeroTrackedMemory(tightCtx);

                    TestUtils.assertEquals("unlimited run 2", expected, rows(factory, unlimitedCtx));
                    assertZeroTrackedMemory(unlimitedCtx);
                }
            }
        }, configuration, LOG));
    }

    @Test(timeout = 120_000)
    public void testP1_6Cyclic100kSymbolIntLongParity() throws Exception {
        final TestWorkerPool pool = new TestWorkerPool("r2-s1", 4, Metrics.DISABLED, WorkerPoolMode.FIBER_HOST);
        assertMemoryLeak(() -> TestUtils.execute(pool, (db, compiler, ctx) -> {
            ctx.setQueryEngine(QueryEngine.BATCH);
            // 100,000 keys in turn (devices reporting once per interval) across 600,000 rows.
            db.execute("""
                    CREATE TABLE cyclic_100k AS (
                        SELECT
                            ('dev_' || (x % 100_000))::SYMBOL sym,
                            (x % 100_000)::INT ik,
                            ((x % 100_000) * 1_000_003L) lk,
                            x::LONG v,
                            (x * 0.5) d,
                            timestamp_sequence('2024-01-01', 1_000L) ts
                        FROM long_sequence(600_000)
                    ) TIMESTAMP(ts) PARTITION BY DAY""", ctx);

            final long totalSum = 600_000L * 600_001L / 2;
            long sumMax = 0;
            for (long r = 0; r < 100_000; r++) {
                sumMax += r == 0 ? 600_000L : 500_000L + r;
            }
            final StringSink top10 = new StringSink();
            top10.put("sym\tc\ts\n");
            top10.put("dev_0\t6\t2100000\n");
            for (long r = 99_999; r >= 99_991; r--) {
                top10.put("dev_").put(r).put("\t6\t").put(1_500_000L + 6 * r).put('\n');
            }

            final String[][] queries = {
                    {"SELECT count() g, sum(c) total FROM (SELECT sym, count() c FROM cyclic_100k GROUP BY sym)",
                            "g\ttotal\n100000\t600000\n"},
                    {"SELECT count() g, sum(mx) total FROM (SELECT sym, max(v) mx FROM cyclic_100k GROUP BY sym)",
                            "g\ttotal\n100000\t" + sumMax + "\n"},
                    {"SELECT count() g, sum(c) tc, sum(sv) tv, sum(mx) tm FROM (SELECT sym, count() c, sum(v) sv, max(v) mx FROM cyclic_100k GROUP BY sym)",
                            "g\ttc\ttv\ttm\n100000\t600000\t" + totalSum + "\t" + sumMax + "\n"},
                    {"SELECT count() g, sum(c) total FROM (SELECT ik, count() c FROM cyclic_100k GROUP BY ik)",
                            "g\ttotal\n100000\t600000\n"},
                    {"SELECT count() g, sum(sv) total, sum(c) tc FROM (SELECT lk, sum(v) sv, count() c FROM cyclic_100k GROUP BY lk)",
                            "g\ttotal\ttc\n100000\t" + totalSum + "\t600000\n"},
                    {"SELECT sym, count() c, sum(v) s FROM cyclic_100k GROUP BY sym ORDER BY s DESC, sym ASC LIMIT 10",
                            top10.toString()}
            };
            try (SqlExecutionContextImpl parallelCtx = new SqlExecutionContextImpl(db, 4).with(ctx.getSecurityContext());
                 SqlExecutionContextImpl serialCtx = new SqlExecutionContextImpl(db, 0).with(ctx.getSecurityContext())) {
                for (String[] testCase : queries) {
                    for (SqlExecutionContextImpl runCtx : new SqlExecutionContextImpl[]{parallelCtx, serialCtx}) {
                        runCtx.setQueryEngine(QueryEngine.BATCH);
                        assertToTopAndReuse(compiler, runCtx, testCase[0], testCase[1]);
                    }
                }
            }
        }, configuration, LOG));
    }

    @Test(timeout = 120_000)
    public void testS2FilteredGroupByAcrossSelectivities() throws Exception {
        final TestWorkerPool pool = new TestWorkerPool("r2-s2", 4, Metrics.DISABLED, WorkerPoolMode.FIBER_HOST);
        assertMemoryLeak(() -> TestUtils.execute(pool, (db, compiler, ctx) -> {
            ctx.setQueryEngine(QueryEngine.BATCH);
            db.execute("""
                    CREATE TABLE filt_gb AS (
                        SELECT
                            (x % 50_000)::INT k,
                            (x % 64)::INT f,
                            ('s_' || (x % 20_000))::SYMBOL sym,
                            x::LONG v,
                            timestamp_sequence('2024-01-01', 1_000L) ts
                        FROM long_sequence(400_000)
                    ) TIMESTAMP(ts) PARTITION BY DAY""", ctx);

            final String[][] queries = {
                    // 100%, 1/2, 1/4, 1/8, 1/16, 1/64 kept
                    {"SELECT count() g, sum(s) ts, sum(c) tc FROM (SELECT k, sum(v) s, count() c FROM filt_gb WHERE f >= 0 GROUP BY k)",
                            expectedFilteredGroupBy(50_000, f -> f >= 0)},
                    {"SELECT count() g, sum(s) ts, sum(c) tc FROM (SELECT k, sum(v) s, count() c FROM filt_gb WHERE f < 32 GROUP BY k)",
                            expectedFilteredGroupBy(50_000, f -> f < 32)},
                    {"SELECT count() g, sum(s) ts, sum(c) tc FROM (SELECT k, sum(v) s, count() c FROM filt_gb WHERE f < 16 GROUP BY k)",
                            expectedFilteredGroupBy(50_000, f -> f < 16)},
                    {"SELECT count() g, sum(s) ts, sum(c) tc FROM (SELECT k, sum(v) s, count() c FROM filt_gb WHERE f < 8 GROUP BY k)",
                            expectedFilteredGroupBy(50_000, f -> f < 8)},
                    {"SELECT count() g, sum(s) ts, sum(c) tc FROM (SELECT k, sum(v) s, count() c FROM filt_gb WHERE f < 4 GROUP BY k)",
                            expectedFilteredGroupBy(50_000, f -> f < 4)},
                    {"SELECT count() g, sum(s) ts, sum(c) tc FROM (SELECT k, sum(v) s, count() c FROM filt_gb WHERE f = 3 GROUP BY k)",
                            expectedFilteredGroupBy(50_000, f -> f == 3)},
                    // Filtered static SYMBOL key
                    {"SELECT count() g, sum(s) ts, sum(c) tc FROM (SELECT sym, sum(v) s, count() c FROM filt_gb WHERE f < 8 GROUP BY sym)",
                            expectedFilteredGroupBy(20_000, f -> f < 8)}
            };
            try (SqlExecutionContextImpl parallelCtx = new SqlExecutionContextImpl(db, 4).with(ctx.getSecurityContext());
                 SqlExecutionContextImpl serialCtx = new SqlExecutionContextImpl(db, 0).with(ctx.getSecurityContext())) {
                for (String[] testCase : queries) {
                    for (SqlExecutionContextImpl runCtx : new SqlExecutionContextImpl[]{parallelCtx, serialCtx}) {
                        runCtx.setQueryEngine(QueryEngine.BATCH);
                        assertToTopAndReuse(compiler, runCtx, testCase[0], testCase[1]);
                    }
                }
            }
        }, configuration, LOG));
    }

    @Test(timeout = 120_000)
    public void testS3FusedTopNTwoStageCostlyAndWideAggregates() throws Exception {
        final TestWorkerPool pool = new TestWorkerPool("r2-s3", 4, Metrics.DISABLED, WorkerPoolMode.FIBER_HOST);
        assertMemoryLeak(() -> TestUtils.execute(pool, (db, compiler, ctx) -> {
            ctx.setQueryEngine(QueryEngine.BATCH);
            // Deterministic unique mode per group so ORDER BY c DESC, k ASC LIMIT N has a completely
            // deterministic winner set.
            db.execute("""
                    CREATE TABLE topn_s3 AS (
                        SELECT
                            ((x * 37) % 5_000)::INT k,
                            ('sym_' || ((x * 37) % 5_000))::SYMBOL sym,
                            CASE WHEN x % 3 = 0 THEN ((x * 37) % 5_000)::LONG ELSE x END mv,
                            ((x % 97) * 1.25) dv,
                            ('tok_' || (x % 17))::VARCHAR sv,
                            CASE WHEN x % 2 = 0 THEN ('tag_' || ((x * 37) % 5_000))::VARCHAR ELSE NULL END sv1,
                            x::LONG v,
                            timestamp_sequence('2024-01-01', 1_000L) ts
                        FROM long_sequence(120_000)
                    ) TIMESTAMP(ts) PARTITION BY DAY""", ctx);

            final String[][] queries = {
                    // Costly percentile_cont pruned to Top 10
                    {"SELECT k, percentile_cont(dv, 0.5) p, count() c FROM topn_s3 GROUP BY k ORDER BY c DESC, k ASC LIMIT 10",
                            expectedTopNS3Percentile()},
                    // Costly mode(mv) pruned to Top 10 and with offset
                    {"SELECT k, mode(mv) m, count() c FROM topn_s3 GROUP BY k ORDER BY c DESC, k ASC LIMIT 10",
                            expectedTopNS3Mode(0, 10)},
                    {"SELECT k, mode(mv) m, count() c FROM topn_s3 GROUP BY k ORDER BY k ASC LIMIT 5, 15",
                            expectedTopNS3Mode(5, 15)},
                    // Negative LIMIT (-10) with costly string_distinct_agg and count_distinct
                    {"SELECT k, string_distinct_agg(sv1, ',') sd, count_distinct(sv) cd, count() c FROM topn_s3 GROUP BY k ORDER BY k ASC LIMIT -10",
                            expectedTopNS3DistinctTail()},
                    // Static SYMBOL sort key with costly percentile_cont + mode
                    {"SELECT sym, percentile_cont(dv, 0.5) p, mode(mv) m, count() c FROM topn_s3 GROUP BY sym ORDER BY sym DESC LIMIT 12",
                            expectedTopNS3SymDesc()},
                    // Cheap wide query (8 non-sort aggregates) pruned to Top 15
                    {"SELECT k, count() c, sum(v) s1, min(v) mn1, max(v) mx1, avg(dv) a1, min(dv) mn2, max(dv) mx2, sum(dv) s2 "
                            + "FROM topn_s3 GROUP BY k ORDER BY k DESC LIMIT 15",
                            expectedTopNS3WideDesc()},
                    // LIMIT 0 edge case
                    {"SELECT k, mode(mv) m, count() c FROM topn_s3 GROUP BY k ORDER BY c DESC LIMIT 0",
                            "k\tm\tc\n"}
            };

            try (SqlExecutionContextImpl parallelCtx = new SqlExecutionContextImpl(db, 4).with(ctx.getSecurityContext());
                 SqlExecutionContextImpl serialCtx = new SqlExecutionContextImpl(db, 0).with(ctx.getSecurityContext())) {
                for (String[] testCase : queries) {
                    final String sql = testCase[0];
                    final String expected = testCase[1];
                    for (SqlExecutionContextImpl runCtx : new SqlExecutionContextImpl[]{parallelCtx, serialCtx}) {
                        runCtx.setQueryEngine(QueryEngine.BATCH);
                        db.getBatchTestHooks().setGroupMergeFusionDeclined(false);
                        assertToTopAndReuse(compiler, runCtx, sql, expected);

                        db.getBatchTestHooks().setGroupMergeFusionDeclined(true);
                        assertToTopAndReuse(compiler, runCtx, sql, expected);
                    }
                }
            } finally {
                db.getBatchTestHooks().setGroupMergeFusionDeclined(false);
            }
        }, configuration, LOG));
    }

    @Test(timeout = 120_000)
    public void testS4WideRowPartitioningAndSection4DirectArrayMerge() throws Exception {
        final TestWorkerPool pool = new TestWorkerPool("r2-s4", 4, Metrics.DISABLED, WorkerPoolMode.FIBER_HOST);
        assertMemoryLeak(() -> TestUtils.execute(pool, (db, compiler, ctx) -> {
            ctx.setQueryEngine(QueryEngine.BATCH);
            db.execute("""
                    CREATE TABLE wide_and_med AS (
                        SELECT
                            (x % 40_000)::INT k40,
                            (x % 25_000)::INT k25,
                            ('s_' || (x % 30_000))::SYMBOL sym30,
                            x::LONG v1,
                            (x * 2)::LONG v2,
                            (x * 3)::LONG v3,
                            (x * 0.25) d1,
                            timestamp_sequence('2024-01-01', 1_000L) ts
                        FROM long_sequence(240_000)
                    ) TIMESTAMP(ts) PARTITION BY DAY""", ctx);

            final String[][] queries = {
                    // Wide row (>128 bytes: key + 16 aggregates) forcing partition split across wide strides
                    {"SELECT count() g, sum(s1) a, sum(s2) b, sum(s3) c FROM ("
                            + "SELECT k40, count() c0, sum(v1) s1, min(v1) mn1, max(v1) mx1, "
                            + "sum(v2) s2, min(v2) mn2, max(v2) mx2, "
                            + "sum(v3) s3, min(v3) mn3, max(v3) mx3, "
                            + "avg(d1) a1, min(d1) md1, max(d1) xd1, "
                            + "bit_or(v1) bo, bit_and(v1) ba, bit_xor(v1) bx "
                            + "FROM wide_and_med GROUP BY k40)",
                            "g\ta\tb\tc\n40000\t28800120000\t57600240000\t86400360000\n"},
                    // Medium cardinality dense INT & SYMBOL across 1, 2, 4 drivers (Section 4 direct array merge)
                    {"SELECT count() g, sum(c) tc, sum(s) ts FROM (SELECT k25, count() c, sum(v1) s FROM wide_and_med GROUP BY k25)",
                            "g\ttc\tts\n25000\t240000\t28800120000\n"},
                    {"SELECT count() g, sum(c) tc, sum(s) ts FROM (SELECT sym30, count() c, sum(v1) s FROM wide_and_med GROUP BY sym30)",
                            "g\ttc\tts\n30000\t240000\t28800120000\n"}
            };

            try (SqlExecutionContextImpl ctx4 = new SqlExecutionContextImpl(db, 4).with(ctx.getSecurityContext());
                 SqlExecutionContextImpl ctx2 = new SqlExecutionContextImpl(db, 2).with(ctx.getSecurityContext());
                 SqlExecutionContextImpl ctx1 = new SqlExecutionContextImpl(db, 0).with(ctx.getSecurityContext())) {
                for (String[] testCase : queries) {
                    for (SqlExecutionContextImpl runCtx : new SqlExecutionContextImpl[]{ctx4, ctx2, ctx1}) {
                        runCtx.setQueryEngine(QueryEngine.BATCH);
                        assertToTopAndReuse(compiler, runCtx, testCase[0], testCase[1]);
                    }
                }
            }
        }, configuration, LOG));
    }

    @Test
    public void testKeyedCountDistinctRepeatingPairsBoundedMemory() throws Exception {
        assertMemoryLeak(() -> TestUtils.execute(
                new TestWorkerPool("p1-32-distinct", 4, Metrics.DISABLED, WorkerPoolMode.FIBER_HOST),
                (engine, compiler, ctx) -> {
                    final String sqlWithSum = "SELECT (x % 10)::INT k, count_distinct((x * 7919 % 10007)::INT) u, sum(x) s "
                            + "FROM long_sequence(2_000_000) GROUP BY k ORDER BY k";
                    final String sqlNoSum = "SELECT (x % 10)::INT k, count_distinct((x * 7919 % 10007)::INT) u "
                            + "FROM long_sequence(2_000_000) GROUP BY k ORDER BY k";
                    // gcd(10, 10007) = gcd(7919, 10007) = 1 and each group has 200_000 > 10_007 rows, so every residue appears.
                    final StringSink expectedWithSum = new StringSink();
                    expectedWithSum.put("k\tu\ts\n");
                    final StringSink expectedNoSum = new StringSink();
                    expectedNoSum.put("k\tu\n");
                    for (int k = 0; k < 10; k++) {
                        final long sum = k == 0 ? 200_001_000_000L : 199_999_000_000L + 200_000L * k;
                        expectedWithSum.put(k).put("\t10007\t").put(sum).put('\n');
                        expectedNoSum.put(k).put("\t10007\n");
                    }

                    final QueryEngine prev = ctx.getQueryEngine();
                    final MemoryTracker prevTracker = ctx.getMemoryTracker();
                    try (MemoryTracker limited = newLimitedTracker(16L << 20)) {
                        ctx.setQueryEngine(QueryEngine.BATCH);
                        ctx.setMemoryTracker(limited);
                        assertToTopAndReuse(compiler, ctx, sqlWithSum, expectedWithSum.toString());
                        assertToTopAndReuse(compiler, ctx, sqlNoSum, expectedNoSum.toString());
                    } finally {
                        ctx.setMemoryTracker(prevTracker);
                        ctx.setQueryEngine(prev);
                    }
                },
                configuration,
                LOG
        ));
    }

    private static void assertToTopAndReuse(
            SqlCompiler compiler,
            SqlExecutionContext ctx,
            String sql,
            String expected
    ) throws SqlException {
        try (RecordCursorFactory factory = compiler.compile(sql, ctx).getRecordCursorFactory()) {
            try (RecordCursor cursor = factory.getCursor(ctx)) {
                final StringSink pass1 = new StringSink();
                CursorPrinter.println(cursor, factory.getMetadata(), pass1);
                TestUtils.assertEquals("pass 1: " + sql, expected, pass1);

                cursor.toTop();
                final StringSink pass2 = new StringSink();
                CursorPrinter.println(cursor, factory.getMetadata(), pass2);
                TestUtils.assertEquals("toTop pass 2: " + sql, expected, pass2);
            }
            assertZeroTrackedMemory(ctx);

            // Second independent cursor on the cached factory verifies renew() resets all new fields.
            TestUtils.assertEquals("re-execution: " + sql, expected, rows(factory, ctx));
            assertZeroTrackedMemory(ctx);
        }
    }

    private static void assertZeroTrackedMemory(SqlExecutionContext ctx) {
        final MemoryTracker tracker = ctx.getMemoryTracker();
        if (tracker != null) {
            Assert.assertEquals("expected zero leaked tracked bytes", 0L, tracker.getUsed());
        }
    }

    private static MemoryTracker newLimitedTracker(long limitBytes) {
        return new MemoryTracker() {
            {
                Unsafe.putLongVolatile(nativeAddress() + Unsafe.MEMORY_TRACKER_LIMIT_OFFSET, limitBytes);
            }

            @Override
            public void close() {
                if (nativeAddress() != 0) {
                    destroyNativeBlock();
                }
            }

            @Override
            public long getQueryId() {
                return 0;
            }

            @Override
            public MemoryTrackerWorkload getWorkload() {
                return MemoryTrackerWorkload.QUERY;
            }
        };
    }

    private static String expectedFilteredGroupBy(int modKeys, LongPredicate filter) {
        final boolean[] seen = new boolean[modKeys];
        int groups = 0;
        long totalSum = 0;
        long totalCount = 0;
        for (long x = 1; x <= 400_000; x++) {
            if (filter.test(x % 64)) {
                final int key = (int) (x % modKeys);
                if (!seen[key]) {
                    seen[key] = true;
                    groups++;
                }
                totalSum += x;
                totalCount++;
            }
        }
        return "g\tts\ttc\n" + groups + '\t' + totalSum + '\t' + totalCount + '\n';
    }

    private static String expectedTopNS3DistinctTail() {
        final StringSink sink = new StringSink();
        sink.put("k\tsd\tcd\tc\n");
        for (int k = 4_990; k < 5_000; k++) {
            final Set<Integer> tokens = new HashSet<>();
            int count = 0;
            boolean hasTag = false;
            for (long x = 1; x <= 120_000; x++) {
                if ((int) ((x * 37L) % 5_000L) == k) {
                    tokens.add((int) (x % 17));
                    if ((x & 1L) == 0) {
                        hasTag = true;
                    }
                    count++;
                }
            }
            sink.put(k).put('\t');
            if (hasTag) {
                sink.put("tag_").put(k);
            }
            sink.put('\t').put(tokens.size()).put('\t').put(count).put('\n');
        }
        return sink.toString();
    }

    private static String expectedTopNS3Mode(int lo, int hi) {
        final StringSink sink = new StringSink();
        sink.put("k\tm\tc\n");
        for (int k = lo; k < hi; k++) {
            sink.put(k).put('\t').put(k).put("\t24\n");
        }
        return sink.toString();
    }

    private static String expectedTopNS3Percentile() {
        final StringSink sink = new StringSink();
        sink.put("k\tp\tc\n");
        for (int k = 0; k < 10; k++) {
            sink.put(k).put('\t').put(topNS3MedianDv(k)).put("\t24\n");
        }
        return sink.toString();
    }

    private static String expectedTopNS3SymDesc() {
        final Integer[] ks = new Integer[5_000];
        for (int k = 0; k < 5_000; k++) {
            ks[k] = k;
        }
        Arrays.sort(ks, Comparator.comparing((Integer k) -> "sym_" + k).reversed());
        final StringSink sink = new StringSink();
        sink.put("sym\tp\tm\tc\n");
        for (int i = 0; i < 12; i++) {
            final int k = ks[i];
            sink.put("sym_").put(k).put('\t').put(topNS3MedianDv(k)).put('\t').put(k).put("\t24\n");
        }
        return sink.toString();
    }

    private static String expectedTopNS3WideDesc() {
        final StringSink sink = new StringSink();
        sink.put("k\tc\ts1\tmn1\tmx1\ta1\tmn2\tmx2\ts2\n");
        for (int k = 4_999; k >= 4_985; k--) {
            long count = 0;
            long sumV = 0;
            long minV = Long.MAX_VALUE;
            long maxV = Long.MIN_VALUE;
            double sumDv = 0;
            double minDv = Double.POSITIVE_INFINITY;
            double maxDv = Double.NEGATIVE_INFINITY;
            for (long x = 1; x <= 120_000; x++) {
                if ((int) ((x * 37L) % 5_000L) == k) {
                    count++;
                    sumV += x;
                    if (x < minV) {
                        minV = x;
                    }
                    if (x > maxV) {
                        maxV = x;
                    }
                    final double dv = (x % 97) * 1.25;
                    sumDv += dv;
                    if (dv < minDv) {
                        minDv = dv;
                    }
                    if (dv > maxDv) {
                        maxDv = dv;
                    }
                }
            }
            sink.put(k).put('\t').put(count).put('\t').put(sumV).put('\t').put(minV).put('\t').put(maxV)
                    .put('\t').put(sumDv / count).put('\t').put(minDv).put('\t').put(maxDv).put('\t').put(sumDv).put('\n');
        }
        return sink.toString();
    }

    private static double topNS3MedianDv(int k) {
        final double[] vals = new double[24];
        int n = 0;
        for (long x = 1; x <= 120_000; x++) {
            if ((int) ((x * 37L) % 5_000L) == k) {
                vals[n++] = (x % 97) * 1.25;
            }
        }
        Assert.assertEquals(24, n);
        Arrays.sort(vals);
        return (vals[11] + vals[12]) * 0.5;
    }

    private static String rows(
            SqlCompiler compiler,
            SqlExecutionContext ctx,
            String sql
    ) throws SqlException {
        try (RecordCursorFactory factory = compiler.compile(sql, ctx).getRecordCursorFactory()) {
            return rows(factory, ctx);
        }
    }

    private static String rows(RecordCursorFactory factory, SqlExecutionContext ctx) throws SqlException {
        final StringSink sink = new StringSink();
        try (RecordCursor cursor = factory.getCursor(ctx)) {
            CursorPrinter.println(cursor, factory.getMetadata(), sink);
        }
        return sink.toString();
    }
}
