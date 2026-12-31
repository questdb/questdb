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
import io.questdb.cairo.SqlJitMode;
import io.questdb.cairo.read.ScanReadMode;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.cairo.sql.RecordMetadata;
import io.questdb.griffin.QueryEngine;
import io.questdb.griffin.SqlCompiler;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.SqlExecutionContextImpl;
import io.questdb.griffin.batch.BatchLease;
import io.questdb.griffin.batch.BatchRecordCursorFactory;
import io.questdb.griffin.batch.BatchView;
import io.questdb.griffin.batch.BufferOwner;
import io.questdb.griffin.batch.ColumnView;
import io.questdb.griffin.batch.ResultBatch;
import io.questdb.griffin.batch.agg.PhysicalAdaptiveFillInput;
import io.questdb.griffin.batch.expr.PhysicalFilter;
import io.questdb.griffin.batch.plan.BatchPlannerTestHooks;
import io.questdb.griffin.batch.plan.PhysicalOperator;
import io.questdb.griffin.batch.plan.PhysicalPipeline;
import io.questdb.griffin.plan.logical.BoundExpression;
import io.questdb.griffin.plan.logical.ColumnExpression;
import io.questdb.griffin.plan.logical.FunctionExpression;
import io.questdb.griffin.plan.logical.LogicalPlans;
import io.questdb.griffin.plan.logical.OutputSchema;
import io.questdb.griffin.plan.logical.TreeWalk;
import io.questdb.mp.WorkerPoolMode;
import io.questdb.mp.continuation.FiberRuntime;
import io.questdb.mp.continuation.LaunchResult;
import io.questdb.std.DirectIntList;
import io.questdb.std.MemoryTag;
import io.questdb.std.MemoryTracker;
import io.questdb.std.MemoryTrackerWorkload;
import io.questdb.std.Numbers;
import io.questdb.std.ObjList;
import io.questdb.std.Rnd;
import io.questdb.std.Unsafe;
import io.questdb.std.datetime.microtime.MicrosFormatUtils;
import io.questdb.std.str.StringSink;
import io.questdb.std.str.Utf8Sequence;
import io.questdb.std.str.Utf8SplitString;
import io.questdb.std.str.Utf8s;
import io.questdb.test.AbstractCairoTest;
import io.questdb.test.mp.TestWorkerPool;
import io.questdb.test.tools.TestUtils;
import org.junit.After;
import org.junit.Assert;
import org.junit.Test;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;

/**
 * Deterministic verification suite for Round-2 pure-Java performance, native mmap cold-read parity,
 * and physical engine fixes:
 * <ul>
 *     <li>1A: Static pure {@code AND} conjunct ordering ahead of Adaptive on native {@code mmap};</li>
 *     <li>1B: Frozen-group {@code ScanPrefilter} pushdown on native {@code mmap} {@code TableScan};</li>
 *     <li>P1-19: Multi-partition interval morsel coalescing (forward and backward);</li>
 *     <li>P1-21: {@code AdaptiveWindowInput} for partitioned and unpartitioned sliding windows under aggregates;</li>
 *     <li>P1-26: Inline network-thread eligibility predicate on {@code BatchRecordCursorFactory};</li>
 *     <li>P1-29: {@code IntervalExtractor} bounded union preference and static union intersection;</li>
 *     <li>P1-31: {@code TimeStepPlanner} + {@code AdaptiveAsofSource} open-time parallel/sweep selection;</li>
 *     <li>physical.md M3: {@code AdaptiveFillInput} single-driver streaming on small tables with large-span fallback;</li>
 *     <li>physical.md M4: {@code ColumnView} pin refusal for kernel-arena texts and unconditional {@code retain} checks.</li>
 * </ul>
 */
public class Round2JavaPerfAndMmapFixesTest extends AbstractCairoTest {
    private static final String FILL_PARALLEL_NOTE = "filled in parallel";
    private static final String FILL_STREAMED_NOTE = "streamed on one driver";
    private static final String WINDOW_PARALLEL_NOTE = "computed in parallel over all rows";
    private static final String WINDOW_STREAMED_NOTE = "computed one part of its input at a time";

    @After
    @Override
    public void tearDown() throws Exception {
        setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_MODE, ScanReadMode.MMAP.getName());
        setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 0);
        super.tearDown();
    }

    @Test
    public void testMmapStaticAndConjunctOrdering() throws Exception {
        assertMemoryLeak(() -> {
            setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_MODE, ScanReadMode.MMAP.getName());
            execute("""
                    CREATE TABLE mmap_ord AS (
                        SELECT
                            x::INT id,
                            (x % 5)::INT flag,
                            CASE
                                WHEN x % 17 = 0 THEN NULL
                                WHEN x % 19 = 0 THEN ''
                                WHEN x % 3 = 0 THEN 'v_' || (x % 97)
                                ELSE 'long_varchar_payload_value_' || (x % 1_009)
                            END::VARCHAR s,
                            CASE
                                WHEN x % 13 = 0 THEN NULL
                                ELSE 'str_payload_' || (x % 251)
                            END::STRING t_str,
                            CASE WHEN x > 5_000 THEN 'bad' ELSE (x % 100)::STRING END bad,
                            ('2024-01-01'::TIMESTAMP + x * 1_000L)::TIMESTAMP ts2,
                            ('2024-01-01'::TIMESTAMP + x * 1_000L)::TIMESTAMP ts
                        FROM long_sequence(10_000)
                    ) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL
                    """);

            try (SqlCompiler compiler = engine.getSqlCompiler()) {
                sqlExecutionContext.setJitMode(SqlJitMode.JIT_MODE_DISABLED);

                // 1. Worst-case input order on mmap: negative var-len, positive var-len, aux-only VARCHAR, fixed-width.
                //    Inspect the lowered PhysicalFilter's actual conjunct order (ahead of Adaptive):
                //    tier 0 fixed-width -> tier 1 aux-only VARCHAR -> tier 2 positive var-len -> tier 3 negative var-len.
                final String worstOrderSql = "SELECT id, s FROM mmap_ord "
                        + "WHERE s NOT LIKE '%999%' AND s != 'long_varchar_payload_value_0' "
                        + "AND t_str LIKE '%42%' AND length_bytes(s) > 0 AND id > 100 AND flag = 1";
                final ObjList<String> orderedConjuncts = extractLoweredFilterConjuncts(compiler, sqlExecutionContext, worstOrderSql);
                Assert.assertEquals("expected 6 conjuncts in lowered filter: " + orderedConjuncts, 6, orderedConjuncts.size());
                // Tier 0: fixed-width predicates come first, preserving relative order (id > 100 before flag = 1).
                Assert.assertTrue("expected fixed-width id first: " + orderedConjuncts, orderedConjuncts.getQuick(0).contains("id"));
                Assert.assertTrue("expected fixed-width flag second: " + orderedConjuncts, orderedConjuncts.getQuick(1).contains("flag"));
                // Tier 1: aux-only VARCHAR length_bytes(s) > 0 comes third.
                Assert.assertTrue("expected aux-only length_bytes(s) third: " + orderedConjuncts, orderedConjuncts.getQuick(2).contains("length_bytes"));
                // Tier 2: positive data-reading var-len t_str LIKE comes fourth.
                Assert.assertTrue("expected positive t_str LIKE fourth: " + orderedConjuncts, orderedConjuncts.getQuick(3).contains("t_str"));
                // Tier 3: negative data-reading var-len (NOT LIKE, !=) come last.
                Assert.assertTrue("expected negative NOT LIKE fifth: " + orderedConjuncts, orderedConjuncts.getQuick(4).contains("not like"));
                Assert.assertTrue("expected negative != sixth: " + orderedConjuncts, orderedConjuncts.getQuick(5).contains("!="));
                assertBatchReturns(compiler, sqlExecutionContext, worstOrderSql, expectedMmapOrdWorstOrder());

                // 2. NOT IN on VARCHAR also lands in the negative var-len tier after positive var-len.
                final String notInSql = "SELECT count(), sum(id) FROM mmap_ord "
                        + "WHERE s NOT IN ('v_1', 'v_2', 'long_varchar_payload_value_3') "
                        + "AND s LIKE '%payload%' AND length_bytes(s) > 0 AND flag = 2";
                final ObjList<String> notInConjuncts = extractLoweredFilterConjuncts(compiler, sqlExecutionContext, notInSql);
                Assert.assertEquals("expected 4 conjuncts: " + notInConjuncts, 4, notInConjuncts.size());
                Assert.assertTrue("expected fixed flag first: " + notInConjuncts, notInConjuncts.getQuick(0).contains("flag"));
                Assert.assertTrue("expected aux length_bytes(s) second: " + notInConjuncts, notInConjuncts.getQuick(1).contains("length_bytes"));
                Assert.assertTrue("expected positive LIKE third: " + notInConjuncts, notInConjuncts.getQuick(2).contains("like"));
                Assert.assertTrue("expected negative NOT IN fourth: " + notInConjuncts, notInConjuncts.getQuick(3).contains("not"));
                assertBatchReturns(compiler, sqlExecutionContext, notInSql, expectedMmapOrdNotIn());

                // 3. Fallible predicate guards:
                //    (a) bad::INT > 0 MUST NOT move ahead of id <= 5_000.
                final String guardedCastSql = "SELECT count(), sum(id) FROM mmap_ord "
                        + "WHERE id <= 5_000 AND bad::INT > 0 AND s LIKE '%payload%'";
                assertBatchReturns(compiler, sqlExecutionContext, guardedCastSql, expectedMmapOrdGuardedCast());

                //    (b) Implicit conversion on constant operand (i + 'x' > 0) MUST NOT hoist ahead of short-circuiting s = 'never_matches'.
                final String guardedConstConvSql = "SELECT id, s FROM mmap_ord "
                        + "WHERE s = 'never_matches_anything' AND id + 'x' > 0";
                final ObjList<String> constConvConjuncts = extractLoweredFilterConjuncts(compiler, sqlExecutionContext, guardedConstConvSql);
                Assert.assertEquals("expected 2 conjuncts: " + constConvConjuncts, 2, constConvConjuncts.size());
                Assert.assertTrue("expected s guard to remain first: " + constConvConjuncts, constConvConjuncts.getQuick(0).contains("s"));
                TestUtils.assertEquals(guardedConstConvSql, "id\ts\n",
                        runSql(compiler, sqlExecutionContext, guardedConstConvSql));

                //    (c) CONCAT and TIMESTAMP_FLOOR are treated as fallible so later fixed-width predicates stay in order.
                final String guardedConcatSql = "SELECT id FROM mmap_ord "
                        + "WHERE s = 'never_matches_anything' AND concat(s, '_suffix') = 'x' AND flag = 1";
                final ObjList<String> concatConjuncts = extractLoweredFilterConjuncts(compiler, sqlExecutionContext, guardedConcatSql);
                Assert.assertEquals("expected 3 conjuncts: " + concatConjuncts, 3, concatConjuncts.size());
                Assert.assertTrue("expected flag to remain last under CONCAT guard: " + concatConjuncts,
                        concatConjuncts.getQuick(2).contains("flag"));
                assertBatchReturns(compiler, sqlExecutionContext, guardedConcatSql, "id\n");

                final String guardedFloorSql = "SELECT id FROM mmap_ord "
                        + "WHERE s = 'never_matches_anything' AND timestamp_floor('1d', ts2) > '2024-01-01'::TIMESTAMP AND flag = 1";
                final ObjList<String> floorConjuncts = extractLoweredFilterConjuncts(compiler, sqlExecutionContext, guardedFloorSql);
                Assert.assertEquals("expected 3 conjuncts: " + floorConjuncts, 3, floorConjuncts.size());
                Assert.assertTrue("expected flag to remain last under TIMESTAMP_FLOOR guard: " + floorConjuncts,
                        floorConjuncts.getQuick(2).contains("flag"));
                assertBatchReturns(compiler, sqlExecutionContext, guardedFloorSql, "id\n");

                // 4. Volatile predicate guard: rnd_int must keep its exact position vs id > 100 (same seed -> identical draws).
                final String volatileSql = "SELECT id, s FROM mmap_ord WHERE rnd_int(0, 9, 0) < 3 AND id > 100";
                final String expectedVolatile = expectedMmapOrdVolatile(42L);
                sqlExecutionContext.setParallelFilterEnabled(true);
                sqlExecutionContext.setRandom(new Rnd(42L, 42L));
                TestUtils.assertEquals(volatileSql, expectedVolatile,
                        runSql(compiler, sqlExecutionContext, volatileSql));

                // 5. All permutations of 4 pure conjuncts return identical expected rows on mmap.
                final ObjList<String> parts = new ObjList<>(4);
                parts.add("s NOT LIKE '%7%'");
                parts.add("t_str LIKE '%1%'");
                parts.add("s IS NOT NULL");
                parts.add("flag <> 0");
                final String expectedPerm = expectedMmapOrdPerm();
                final ObjList<String> perms = new ObjList<>();
                buildPermutations("", parts, 0, perms);
                for (int i = 0, n = perms.size(); i < n; i++) {
                    final String q = "SELECT id, s, t_str FROM mmap_ord WHERE " + perms.getQuick(i);
                    TestUtils.assertEquals(q, expectedPerm, runSql(compiler, sqlExecutionContext, q));
                }
            }
        });
    }

    @Test
    public void testMmapFrozenGroupScanPrefilter() throws Exception {
        for (int workers : new int[]{1, 4}) {
            assertMemoryLeak(() -> {
                final TestWorkerPool pool = new TestWorkerPool("mmap-prefilter-" + workers, workers, Metrics.DISABLED, WorkerPoolMode.FIBER_HOST);
                TestUtils.execute(pool, (engine, compiler, context) -> {
                    setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_MODE, ScanReadMode.MMAP.getName());
                    final ObjList<String> dropTables = new ObjList<>(4);
                    dropTables.add("mm_disjoint");
                    dropTables.add("mm_sparse");
                    dropTables.add("mm_dense");
                    dropTables.add("mm_mixed");
                    for (int i = 0, n = dropTables.size(); i < n; i++) {
                        engine.execute("DROP TABLE IF EXISTS " + dropTables.getQuick(i), context);
                    }
                    // 1. Disjoint key ranges across native mmap partitions: partition 1 fills admission cap,
                    //    partitions 2..6 have 0 surviving rows -> prefilter skips wide VARCHAR columns!
                    engine.execute("""
                            CREATE TABLE mm_disjoint AS (
                                SELECT
                                    CASE WHEN x <= 8_000 THEN (x % 500)::LONG ELSE (10_000 + (x % 20_000))::LONG END UserID,
                                    rpad(('disjoint_phrase_' || (x % 1_000))::VARCHAR, 256, 'p')::VARCHAR SearchPhrase,
                                    rpad(('https://example.test/disjoint/' || x::VARCHAR)::VARCHAR, 256, 'u')::VARCHAR URL,
                                    ('2024-01-01'::TIMESTAMP + ((x - 1) / 8_000) * 86_400_000_000L + ((x - 1) % 8_000) * 1_000L)::TIMESTAMP ts
                                FROM long_sequence(48_000)
                            ) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL
                            """, context);

                    // 2. Sparse survival across all native mmap partitions (~0.5% survival).
                    engine.execute("""
                            CREATE TABLE mm_sparse AS (
                                SELECT
                                    ((x * 6364136223846793005L + 1442695040888963407L) % 4_000) UserID,
                                    rpad(('sparse_phrase_' || (x % 2_000))::VARCHAR, 256, 's')::VARCHAR SearchPhrase,
                                    ('2024-01-01'::TIMESTAMP + ((x - 1) / 8_000) * 86_400_000_000L + ((x - 1) % 8_000) * 1_000L)::TIMESTAMP ts
                                FROM long_sequence(48_000)
                            ) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL
                            """, context);

                    // 3. Skewed dense single-key (dense fallback / MATCH_ALL).
                    engine.execute("""
                            CREATE TABLE mm_dense AS (
                                SELECT
                                    7L UserID,
                                    rpad(('dense_phrase_' || (x % 500))::VARCHAR, 192, 'd')::VARCHAR SearchPhrase,
                                    ('2024-01-01'::TIMESTAMP + ((x - 1) / 8_000) * 86_400_000_000L + ((x - 1) % 8_000) * 1_000L)::TIMESTAMP ts
                                FROM long_sequence(24_000)
                            ) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL
                            """, context);

                    // 4. Added column (columnTop / LAYOUT_ABSENT in early partition) + mixed native/Parquet partition.
                    engine.execute("""
                            CREATE TABLE mm_mixed AS (
                                SELECT
                                    (x % 400)::LONG UserID,
                                    rpad(('mixed_phrase_' || (x % 200))::VARCHAR, 128, 'm')::VARCHAR SearchPhrase,
                                    ('2024-01-01'::TIMESTAMP + (x - 1) * 1_000L)::TIMESTAMP ts
                                FROM long_sequence(8_000)
                            ) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL
                            """, context);
                    engine.execute("ALTER TABLE mm_mixed ADD COLUMN extra VARCHAR", context);
                    engine.execute("""
                            INSERT INTO mm_mixed
                            SELECT
                                (10_000 + (x % 5_000))::LONG,
                                rpad(('mixed_day2_' || (x % 200))::VARCHAR, 128, 'n')::VARCHAR,
                                ('2024-01-02'::TIMESTAMP + (x - 1) * 1_000L)::TIMESTAMP,
                                'ext_' || x
                            FROM long_sequence(8_000)
                            """, context);
                    engine.execute("ALTER TABLE mm_mixed CONVERT PARTITION TO PARQUET WHERE ts < '2024-01-02'", context);

                    final String disjointBase = "SELECT UserID, SearchPhrase, count(*) c FROM mm_disjoint GROUP BY UserID, SearchPhrase";
                    final String sparseBase = "SELECT UserID, SearchPhrase, count(*) c FROM mm_sparse GROUP BY UserID, SearchPhrase";
                    final String denseBase = "SELECT UserID, SearchPhrase, count(*) c FROM mm_dense GROUP BY UserID, SearchPhrase";
                    final String mixedBase = "SELECT UserID, extra, count(*) c FROM mm_mixed GROUP BY UserID, extra";
                    final String singleKeyBase = "SELECT UserID, max(SearchPhrase), count(*) c FROM mm_disjoint GROUP BY UserID";

                    final HashMap<String, String> disjointRef = buildDisjointGroupOracle();
                    final Map<String, long[]> sparseGroups = computeSparseGroups();
                    final HashMap<String, String> sparseRef = buildSparseGroupOracle(sparseGroups);
                    final HashMap<String, String> denseRef = buildDenseGroupOracle();
                    final HashMap<String, String> mixedRef = buildMixedGroupOracle();
                    final HashMap<String, String> singleKeyRef = buildSingleKeyDisjointOracle();

                    assertUnorderedGroupLimitMatchesOracle(compiler, context, disjointBase + " LIMIT 10", 2, 10, disjointRef);
                    assertUnorderedGroupLimitMatchesOracle(compiler, context, sparseBase + " LIMIT 10", 2, 10, sparseRef);
                    assertUnorderedGroupLimitMatchesOracle(compiler, context, denseBase + " LIMIT 10", 2, 10, denseRef);
                    assertUnorderedGroupLimitMatchesOracle(compiler, context, mixedBase + " LIMIT 10", 2, 10, mixedRef);
                    assertUnorderedGroupLimitMatchesOracle(compiler, context, singleKeyBase + " LIMIT 10", 1, 10, singleKeyRef);

                    // Backward scan with GROUP BY ... LIMIT
                    final String bwdSql = "SELECT UserID, SearchPhrase, count(*) c FROM (SELECT * FROM mm_disjoint ORDER BY ts DESC) GROUP BY UserID, SearchPhrase LIMIT 10";
                    assertUnorderedGroupLimitMatchesOracle(compiler, context, bwdSql, 2, 10, disjointRef);

                    // Ordered top-K exact expectation
                    assertBatchReturns(compiler, context,
                            "SELECT UserID, SearchPhrase, count(*) c FROM mm_sparse GROUP BY UserID, SearchPhrase ORDER BY c DESC, UserID ASC, SearchPhrase ASC LIMIT 10",
                            expectedSparseTop10(sparseGroups));

                    // Tight MemoryTracker bound: succeeds or throws OOM cleanly with zero leaked memory.
                    setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 2L << 20);
                    try (MemoryTracker tracker = engine.getMemoryTrackerProvider().acquire(
                            context.getSecurityContext(), 101L, MemoryTrackerWorkload.QUERY);
                         SqlExecutionContextImpl limited = newLimitedContext(engine, context, tracker)) {
                        try {
                            assertUnorderedGroupLimitMatchesOracle(compiler, limited, disjointBase + " LIMIT 10", 2, 10, disjointRef);
                        } catch (CairoException e) {
                            Assert.assertTrue("unexpected non-OOM failure: " + e.getMessage(), e.isOutOfMemory());
                        }
                        Assert.assertEquals("memory tracker leak", 0L, tracker.getUsed());
                    } finally {
                        setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 0);
                    }
                }, configuration, LOG);
            });
        }
    }

    @Test
    public void testMultiPartitionIntervalMorselsP119() throws Exception {
        for (int workers : new int[]{1, 4}) {
            assertMemoryLeak(() -> {
                final TestWorkerPool pool = new TestWorkerPool("interval-morsels-" + workers, workers, Metrics.DISABLED, WorkerPoolMode.FIBER_HOST);
                TestUtils.execute(pool, (engine, compiler, context) -> {
                    engine.execute("DROP TABLE IF EXISTS p19_t", context);
                    // 400 small hourly partitions (250 rows each = 100,000 rows), with an empty gap at hours 100..104.
                    engine.execute("""
                            CREATE TABLE p19_t AS (
                                SELECT
                                    x,
                                    (x % 97)::INT k,
                                    ('v_' || (x % 31))::VARCHAR s,
                                    ('2024-01-01T00:00:00.000000Z'::TIMESTAMP
                                        + (((x - 1) / 250) + CASE WHEN ((x - 1) / 250) >= 100 THEN 5 ELSE 0 END) * 3_600_000_000L
                                        + ((x - 1) % 250) * 1_000_000L)::TIMESTAMP ts
                                FROM long_sequence(100_000)
                            ) TIMESTAMP(ts) PARTITION BY HOUR BYPASS WAL
                            """, context);

                    final ObjList<String> queries = new ObjList<>(7);
                    // Open upper bound crossing partial start partition + ~387 whole interior partitions
                    queries.add("SELECT count(), sum(x), min(ts), max(ts) FROM p19_t WHERE ts > '2024-01-01T12:02:00.000000Z'");
                    // Bounded range with partial start and partial end partitions + hundreds of whole interior partitions
                    queries.add("SELECT count(), sum(x), min(ts), max(ts) FROM p19_t WHERE ts BETWEEN '2024-01-02T00:01:00.000000Z' AND '2024-01-15T12:03:00.000000Z'");
                    // Multiple disjoint intervals spanning whole and partial partitions
                    queries.add("SELECT count(), sum(x), min(ts), max(ts) FROM p19_t WHERE ts BETWEEN '2024-01-02T00:00:00.000000Z' AND '2024-01-06T00:00:00.000000Z' OR ts BETWEEN '2024-01-10T00:01:00.000000Z' AND '2024-01-14T23:02:00.000000Z'");
                    // Backward scan over interval spanning hundreds of whole partitions
                    queries.add("SELECT x, k, ts FROM p19_t WHERE ts > '2024-01-01T12:02:00.000000Z' ORDER BY ts DESC LIMIT 500");
                    queries.add("SELECT count(), sum(x) FROM (SELECT x, ts FROM p19_t WHERE ts BETWEEN '2024-01-02T00:01:00.000000Z' AND '2024-01-15T12:03:00.000000Z' ORDER BY ts DESC)");
                    // Single-day IN interval
                    queries.add("SELECT k, count(), sum(x) FROM p19_t WHERE ts IN '2024-01-05' GROUP BY k ORDER BY k");
                    // Empty gap interval
                    queries.add("SELECT count(), sum(x) FROM p19_t WHERE ts BETWEEN '2024-01-05T04:10:00.000000Z' AND '2024-01-05T08:50:00.000000Z'");
                    final String[] expectedP119 = expectedP119Queries();
                    for (int i = 0, n = queries.size(); i < n; i++) {
                        assertBatchReturns(compiler, context, queries.getQuick(i), expectedP119[i]);
                    }

                    // Verify EXPLAIN ANALYZE on a 380+ partition interval coalesces whole partitions into far fewer morsels than partitions.
                    final String analyze = runSql(compiler, context,
                            "EXPLAIN ANALYZE SELECT count(), sum(x) FROM p19_t WHERE ts > '2024-01-01T12:02:00.000000Z'");
                    TestUtils.assertContains(analyze, "Interval Scan");
                    Assert.assertFalse("unexpected 380+ separate morsels:\n" + analyze, analyze.contains("morsels: 38"));
                }, configuration, LOG);
            });
        }
    }

    @Test
    public void testAdaptiveWindowUnderAggregatesP121() throws Exception {
        assertMemoryLeak(() -> {
            final TestWorkerPool pool = new TestWorkerPool("adaptive-win-agg", 4, Metrics.DISABLED, WorkerPoolMode.FIBER_HOST);
            TestUtils.execute(pool, (engine, compiler, context) -> {
                engine.execute("""
                        CREATE TABLE w_agg_t AS (
                            SELECT
                                x,
                                ('k' || (x % 50))::SYMBOL k,
                                (x * 13 % 10_007)::LONG v,
                                ('txt_' || (x % 200))::VARCHAR w,
                                ('2024-01-01'::TIMESTAMP + x * 1_000_000L)::TIMESTAMP ts
                            FROM long_sequence(25_000)
                        ) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL
                        """, context);

                final String partitionedSliding = "SELECT max(m), count() FROM ("
                        + "SELECT max(v) OVER (PARTITION BY k ORDER BY ts ROWS 99 PRECEDING) m FROM w_agg_t)";
                final String partitionedRangeSliding = "SELECT max(s), count() FROM ("
                        + "SELECT max(v) OVER (PARTITION BY k ORDER BY ts RANGE '5' MINUTE PRECEDING) s FROM w_agg_t)";
                final String groupedPartitioned = "SELECT k, max(m), count() FROM ("
                        + "SELECT k, max(v) OVER (PARTITION BY k ORDER BY ts ROWS 99 PRECEDING) m FROM w_agg_t) GROUP BY k ORDER BY k";
                final String unpartitionedSliding = "SELECT max(m), count() FROM ("
                        + "SELECT max(v) OVER (ORDER BY ts ROWS 99 PRECEDING) m FROM w_agg_t)";

                // Generous memory: partitioned sliding window above 8_192 rows runs in parallel via AdaptiveWindowInput.
                final String[] expectedP121 = expectedP121Queries();
                assertBatchReturns(compiler, context, partitionedSliding, expectedP121[0]);
                assertBatchReturns(compiler, context, partitionedRangeSliding, expectedP121[1]);
                assertBatchReturns(compiler, context, groupedPartitioned, expectedP121[2]);
                assertBatchReturns(compiler, context, unpartitionedSliding, expectedP121[3]);

                final String parallelAnalyze = runSql(compiler, context, "EXPLAIN ANALYZE " + partitionedSliding);
                TestUtils.assertContains("expected parallel adaptive window on 25k rows:\n" + parallelAnalyze,
                        parallelAnalyze, WINDOW_PARALLEL_NOTE);

                final String groupedAnalyze = runSql(compiler, context, "EXPLAIN ANALYZE " + groupedPartitioned);
                TestUtils.assertContains("expected parallel adaptive window under GROUP BY:\n" + groupedAnalyze,
                        groupedAnalyze, WINDOW_PARALLEL_NOTE);

                engine.getBatchTestHooks().setUnpartitionedWindowParallelRows(5_000);
                try {
                    final String unpartAnalyze = runSql(compiler, context, "EXPLAIN ANALYZE " + unpartitionedSliding);
                    TestUtils.assertContains("expected parallel unpartitioned window on 25k rows:\n" + unpartAnalyze,
                            unpartAnalyze, WINDOW_PARALLEL_NOTE);
                } finally {
                    engine.getBatchTestHooks().setUnpartitionedWindowParallelRows(0);
                }

                // Tight MemoryTracker limit: AdaptiveWindowInput chooses streaming mode cleanly without OOM or leaks!
                final String expected = expectedP121[0];
                context.setQueryEngine(QueryEngine.BATCH);
                try (RecordCursorFactory factory = compiler.compile(partitionedSliding, context).getRecordCursorFactory()) {
                    // Pass 1: generous memory (parallel stored)
                    TestUtils.assertEquals("generous pass 1", expected, drain(factory, context));

                    // Pass 2: tight memory limit (2 MiB, where stored 60k-row budget would exceed maxAllowed = limit/4)
                    // forces streaming fallback on the SAME compiled factory cleanly with zero OOM and zero leaks.
                    setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 2L << 20);
                    try (MemoryTracker tight = engine.getMemoryTrackerProvider().acquire(
                            context.getSecurityContext(), 201L, MemoryTrackerWorkload.QUERY);
                         SqlExecutionContextImpl tightCtx = newLimitedContext(engine, context, tight)) {
                        TestUtils.assertEquals("tight pass 2", expected, drain(factory, tightCtx));
                        Assert.assertEquals("tracker leak after tight pass", 0L, tight.getUsed());

                        final String streamedAnalyze = runSql(compiler, tightCtx, "EXPLAIN ANALYZE " + partitionedSliding);
                        TestUtils.assertContains("expected streamed window under tight limit:\n" + streamedAnalyze, streamedAnalyze, WINDOW_STREAMED_NOTE);
                        Assert.assertEquals("tracker leak after explain analyze", 0L, tight.getUsed());
                    } finally {
                        setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 0);
                    }

                    // Pass 3: back to generous memory on the SAME compiled factory
                    TestUtils.assertEquals("generous pass 3", expected, drain(factory, context));
                }
            }, configuration, LOG);
        });
    }

    @Test
    public void testInlineSmallQueryEligibilityPredicateP126() throws Exception {
        assertMemoryLeak(() -> {
            execute("""
                    CREATE TABLE p26_pred AS (
                        SELECT x, ('v_' || x)::VARCHAR s, ('2024-01-01'::TIMESTAMP + x * 1_000_000L)::TIMESTAMP ts
                        FROM long_sequence(5_000)
                    ) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL
                    """);
            execute("""
                    CREATE TABLE p26_big AS (
                        SELECT x, ('v_' || x)::VARCHAR s, ('2024-01-01'::TIMESTAMP + x * 1_000_000L)::TIMESTAMP ts
                        FROM long_sequence(25_000)
                    ) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL
                    """);

            execute("""
                    CREATE TABLE p26_pq AS (
                        SELECT
                            x,
                            ('p_' || x)::VARCHAR s,
                            ('2024-01-01'::TIMESTAMP + ((x - 1) / 500) * 86_400_000_000L + ((x - 1) % 500) * 1_000_000L)::TIMESTAMP ts
                        FROM long_sequence(1_000)
                    ) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL
                    """);

            try (SqlCompiler compiler = engine.getSqlCompiler()) {
                sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);

                // Small bounded series / point / small-LIMIT batch queries are eligible and ready for inline execution.
                final String[][] inlineEligible = {
                        {"SELECT x, s FROM p26_pred LIMIT 5", "x\ts\n1\tv_1\n2\tv_2\n3\tv_3\n4\tv_4\n5\tv_5\n"},
                        {"SELECT x, s FROM p26_big LIMIT 5", "x\ts\n1\tv_1\n2\tv_2\n3\tv_3\n4\tv_4\n5\tv_5\n"},
                        {"SELECT x, s FROM p26_pred WHERE ts = '2024-01-01T00:00:10.000000Z' LIMIT 5", "x\ts\n10\tv_10\n"},
                        {"SELECT x FROM p26_pred WHERE x > 10 LIMIT 10", "x\n11\n12\n13\n14\n15\n16\n17\n18\n19\n20\n"},
                        {"SELECT x FROM long_sequence(100) LIMIT 5, 15", "x\n6\n7\n8\n9\n10\n11\n12\n13\n14\n15\n"},
                        {"SELECT generate_series + 1 v FROM generate_series(1, 5)", "v\n2\n3\n4\n5\n6\n"},
                };
                for (String[] entry : inlineEligible) {
                    final String sql = entry[0];
                    try (RecordCursorFactory factory = compiler.compile(sql, sqlExecutionContext).getRecordCursorFactory()) {
                        Assert.assertTrue("expected BatchRecordCursorFactory for " + sql,
                                unwrapBatchFactory(factory) != null);
                        Assert.assertTrue("expected inline-eligible for " + sql,
                                BatchRecordCursorFactory.isInlineEligible(factory));
                        try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                            Assert.assertTrue("expected cursor inline-ready for " + sql,
                                    BatchRecordCursorFactory.isCursorInlineReady(cursor));
                        }
                    }
                    assertBatchReturns(compiler, sqlExecutionContext, sql, entry[1]);
                }

                // Unbounded scans, large/negative/high-skip LIMITs, aggregations, and sorts are NOT inline-eligible at plan time.
                final ObjList<String> planRejected = new ObjList<>(8);
                planRejected.add("SELECT x, s FROM p26_pred");
                planRejected.add("SELECT x, s FROM p26_pred LIMIT 500");
                planRejected.add("SELECT x FROM p26_pred LIMIT -5");
                planRejected.add("SELECT x FROM long_sequence(100_000_000) LIMIT 99_999_990, 100_000_000");
                planRejected.add("SELECT x FROM long_sequence(100_000_000) LIMIT -10");
                planRejected.add("SELECT x FROM long_sequence(100_000_000) LIMIT 99_999_980, -10");
                planRejected.add("SELECT count(), sum(x) FROM p26_pred");
                planRejected.add("SELECT x FROM p26_pred ORDER BY s LIMIT 5");
                for (int i = 0, n = planRejected.size(); i < n; i++) {
                    final String sql = planRejected.getQuick(i);
                    try (RecordCursorFactory factory = compiler.compile(sql, sqlExecutionContext).getRecordCursorFactory()) {
                        Assert.assertTrue("expected BatchRecordCursorFactory for " + sql,
                                unwrapBatchFactory(factory) != null);
                        Assert.assertFalse("expected NOT inline-eligible at plan time for " + sql,
                                BatchRecordCursorFactory.isInlineEligible(factory));
                        try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                            Assert.assertFalse("expected NOT inline-ready for " + sql,
                                    BatchRecordCursorFactory.isCursorInlineReady(cursor));
                        }
                    }
                }

                // Bind-variable LIMIT must be rejected at plan time so bind changes cannot skip millions of rows inline.
                bindVariableService.clear();
                bindVariableService.setLong(0, 5L);
                try (RecordCursorFactory factory = compiler.compile("SELECT x FROM p26_pred LIMIT $1", sqlExecutionContext).getRecordCursorFactory()) {
                    Assert.assertFalse("expected bind-variable LIMIT NOT inline-eligible",
                            BatchRecordCursorFactory.isInlineEligible(factory));
                    try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                        Assert.assertFalse("expected bind-variable LIMIT NOT inline-ready",
                                BatchRecordCursorFactory.isCursorInlineReady(cursor));
                    }
                } finally {
                    bindVariableService.clear();
                }

                // Open-time rejection + sticky demotion: unpushed high skip on long_sequence & large filtered scan.
                final ObjList<String> openDemoted = new ObjList<>(2);
                openDemoted.add("SELECT x FROM long_sequence(10_000) LIMIT 1_000, 1_010");
                openDemoted.add("SELECT x FROM p26_big WHERE x > 24_990 LIMIT 5");
                for (int i = 0, n = openDemoted.size(); i < n; i++) {
                    final String sql = openDemoted.getQuick(i);
                    try (RecordCursorFactory factory = compiler.compile(sql, sqlExecutionContext).getRecordCursorFactory()) {
                        try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                            Assert.assertFalse("expected NOT inline-ready for " + sql,
                                    BatchRecordCursorFactory.isCursorInlineReady(cursor));
                        }
                        Assert.assertFalse("expected sticky demotion after non-ready open for " + sql,
                                BatchRecordCursorFactory.isInlineEligible(factory));
                    }
                }

                // Cached factory demotes after table grows beyond INLINE_FILTER_MAX_INPUT_ROWS.
                try (RecordCursorFactory factory = compiler.compile("SELECT x FROM p26_pred WHERE x > 10 LIMIT 5", sqlExecutionContext).getRecordCursorFactory()) {
                    Assert.assertTrue(BatchRecordCursorFactory.isInlineEligible(factory));
                    try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                        Assert.assertTrue(BatchRecordCursorFactory.isCursorInlineReady(cursor));
                    }
                    Assert.assertTrue(BatchRecordCursorFactory.isInlineEligible(factory));

                    execute("""
                            INSERT INTO p26_pred
                            SELECT x + 5_000, ('v_' || (x + 5_000))::VARCHAR, ('2024-01-02'::TIMESTAMP + x * 1_000_000L)::TIMESTAMP
                            FROM long_sequence(5_000)
                            """);
                    try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                        Assert.assertFalse("expected grown filtered table NOT inline-ready",
                                BatchRecordCursorFactory.isCursorInlineReady(cursor));
                    }
                    Assert.assertFalse("expected grown filtered factory to be demoted",
                            BatchRecordCursorFactory.isInlineEligible(factory));
                }

                // Cached factory demotes after native partition converts to Parquet.
                try (RecordCursorFactory factory = compiler.compile("SELECT x, s FROM p26_pq LIMIT 5", sqlExecutionContext).getRecordCursorFactory()) {
                    Assert.assertTrue(BatchRecordCursorFactory.isInlineEligible(factory));
                    try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                        Assert.assertTrue(BatchRecordCursorFactory.isCursorInlineReady(cursor));
                    }

                    execute("ALTER TABLE p26_pq CONVERT PARTITION TO PARQUET WHERE ts < '2024-01-02'");
                    try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                        Assert.assertFalse("expected Parquet table NOT inline-ready",
                                BatchRecordCursorFactory.isCursorInlineReady(cursor));
                    }
                    Assert.assertFalse("expected Parquet factory to be demoted",
                            BatchRecordCursorFactory.isInlineEligible(factory));
                }
            }
        });
    }

    @Test
    public void testIntervalExtractorUnionSelectionAndIntersectionP129() throws Exception {
        assertMemoryLeak(() -> {
            execute("""
                    CREATE TABLE p29_t AS (
                        SELECT
                            x,
                            ('2024-01-01T00:00:00.000000Z'::TIMESTAMP + (x - 1) * 3_600_000_000L)::TIMESTAMP ts
                        FROM long_sequence(480)
                    ) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL
                    """);

            try (SqlCompiler compiler = engine.getSqlCompiler()) {
                final ObjList<String> queries = new ObjList<>(6);
                // Bounded IN combined with open-ended OR (both orders must yield identical pruned result)
                queries.add("SELECT count(), sum(x) FROM p29_t WHERE ts IN ('2024-01-03T00:00:00.000000Z', '2024-01-10T00:00:00.000000Z') AND (ts < '2024-01-05T00:00:00.000000Z' OR ts > '2024-01-15T00:00:00.000000Z')");
                queries.add("SELECT count(), sum(x) FROM p29_t WHERE (ts < '2024-01-05T00:00:00.000000Z' OR ts > '2024-01-15T00:00:00.000000Z') AND ts IN ('2024-01-03T00:00:00.000000Z', '2024-01-10T00:00:00.000000Z')");
                // Two static IN lists intersected
                queries.add("SELECT count(), sum(x), min(ts), max(ts) FROM p29_t WHERE ts IN ('2024-01-03T00:00:00.000000Z', '2024-01-05T00:00:00.000000Z', '2024-01-09T00:00:00.000000Z') AND ts IN ('2024-01-05T00:00:00.000000Z', '2024-01-09T00:00:00.000000Z', '2024-01-12T00:00:00.000000Z')");
                // Disjoint static IN lists -> empty result
                queries.add("SELECT count(), sum(x) FROM p29_t WHERE ts IN ('2024-01-03T00:00:00.000000Z') AND ts IN ('2024-01-04T00:00:00.000000Z')");
                // Two OR unions intersected with each other
                queries.add("SELECT count(), sum(x) FROM p29_t WHERE (ts BETWEEN '2024-01-02' AND '2024-01-06' OR ts BETWEEN '2024-01-12' AND '2024-01-16') AND (ts BETWEEN '2024-01-04' AND '2024-01-14')");
                // Two OR unions intersected with a point IN
                queries.add("SELECT count(), sum(x) FROM p29_t WHERE (ts < '2024-01-05' OR ts > '2024-01-15') AND (ts BETWEEN '2024-01-02' AND '2024-01-17') AND ts IN ('2024-01-03T00:00:00.000000Z', '2024-01-10T00:00:00.000000Z', '2024-01-16T00:00:00.000000Z')");
                final String[] expectedP129 = expectedP129Queries();
                for (int i = 0, n = queries.size(); i < n; i++) {
                    assertBatchReturns(compiler, sqlExecutionContext, queries.getQuick(i), expectedP129[i]);
                }

                // On BATCH, both orders (IN then open-ended OR, and open-ended OR then IN) must select the bounded point list
                // as the scan interval instead of scanning the entire table with the open-ended OR.
                final ObjList<String> explainQueries = new ObjList<>(2);
                explainQueries.add("EXPLAIN SELECT x FROM p29_t WHERE ts IN ('2024-01-03T00:00:00.000000Z', '2024-01-10T00:00:00.000000Z') AND (ts < '2024-01-05T00:00:00.000000Z' OR ts > '2024-01-15T00:00:00.000000Z')");
                explainQueries.add("EXPLAIN SELECT x FROM p29_t WHERE (ts < '2024-01-05T00:00:00.000000Z' OR ts > '2024-01-15T00:00:00.000000Z') AND ts IN ('2024-01-03T00:00:00.000000Z', '2024-01-10T00:00:00.000000Z')");
                for (int i = 0, n = explainQueries.size(); i < n; i++) {
                    final String plan = runSql(compiler, sqlExecutionContext, explainQueries.getQuick(i));
                    Assert.assertTrue("expected bounded IN points in interval scan:\n" + plan,
                            plan.contains("2024-01-03T00:00:00") && plan.contains("2024-01-10T00:00:00"));
                    Assert.assertFalse("open-ended OR must not replace bounded IN as scan interval:\n" + plan,
                            plan.contains("intervals: ts <") || plan.contains("intervals: (ts <"));
                }
            }
        });
    }

    @Test
    public void testAdaptiveAsofSingleStreamOrderedRightP131() throws Exception {
        assertMemoryLeak(() -> {
            final TestWorkerPool pool = new TestWorkerPool("adaptive-asof-p31", 4, Metrics.DISABLED, WorkerPoolMode.FIBER_HOST);
            TestUtils.execute(pool, (engine, compiler, context) -> {
                engine.execute("""
                        CREATE TABLE lhs_big AS (
                            SELECT x, ('k' || (x % 16))::SYMBOL k, x * 2 v, ('2024-01-01'::TIMESTAMP + x * 1_000L)::TIMESTAMP ts
                            FROM long_sequence(30_000)
                        ) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL
                        """, context);
                engine.execute("""
                        CREATE TABLE lhs_small AS (
                            SELECT x, ('k' || (x % 16))::SYMBOL k, x * 2 v, ('2024-01-01'::TIMESTAMP + x * 1_000L)::TIMESTAMP ts
                            FROM long_sequence(100)
                        ) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL
                        """, context);
                engine.execute("""
                        CREATE TABLE rhs_src AS (
                            SELECT x, ('k' || (x % 16))::SYMBOL k, x * 10 rv, ('2024-01-01'::TIMESTAMP + x * 3_000L)::TIMESTAMP ts
                            FROM long_sequence(10_000)
                        ) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL
                        """, context);

                // Single-stream ordered right (LIMIT 3_000) joined against large left and small left, ASOF & LT.
                final String bigLeftLimitRightAsof = "SELECT count(), sum(l.v), sum(r.rv) FROM lhs_big l "
                        + "ASOF JOIN (SELECT ts, k, rv FROM rhs_src LIMIT 3_000) r ON (k)";
                final String bigLeftLimitRightLt = "SELECT count(), sum(l.v), sum(r.rv) FROM lhs_big l "
                        + "LT JOIN (SELECT ts, k, rv FROM rhs_src LIMIT 3_000) r ON (k)";
                final String smallLeftLimitRightAsof = "SELECT count(), sum(l.v), sum(r.rv) FROM lhs_small l "
                        + "ASOF JOIN (SELECT ts, k, rv FROM rhs_src LIMIT 3_000) r ON (k)";
                final String windowRightAsof = "SELECT count(), sum(l.v), sum(r.mv) FROM lhs_big l "
                        + "ASOF JOIN (SELECT ts, k, max(rv) OVER (ORDER BY ts ROWS 4 PRECEDING) mv FROM rhs_src LIMIT 2_000) r ON (k)";

                final String expectedBigAsof = expectedP131TimeJoin(30_000, 3_000, false);
                final String expectedBigLt = expectedP131TimeJoin(30_000, 3_000, true);
                final String expectedSmallAsof = expectedP131TimeJoin(100, 3_000, false);
                final String expectedWinRightAsof = expectedP131TimeJoin(30_000, 2_000, false);

                assertBatchReturns(compiler, context, bigLeftLimitRightAsof, expectedBigAsof);
                assertBatchReturns(compiler, context, bigLeftLimitRightLt, expectedBigLt);
                assertBatchReturns(compiler, context, smallLeftLimitRightAsof, expectedSmallAsof);
                assertBatchReturns(compiler, context, windowRightAsof, expectedWinRightAsof);

                // Reuse compiled factory under generous memory and tight memory (clean sweep fallback, zero leaks).
                final String expected = expectedBigAsof;
                context.setQueryEngine(QueryEngine.BATCH);
                try (RecordCursorFactory factory = compiler.compile(bigLeftLimitRightAsof, context).getRecordCursorFactory()) {
                    TestUtils.assertEquals("generous asof pass 1", expected, drain(factory, context));

                    setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 128L << 10);
                    try (MemoryTracker tight = engine.getMemoryTrackerProvider().acquire(
                            context.getSecurityContext(), 301L, MemoryTrackerWorkload.QUERY);
                         SqlExecutionContextImpl tightCtx = newLimitedContext(engine, context, tight)) {
                        try {
                            TestUtils.assertEquals("tight asof pass 2", expected, drain(factory, tightCtx));
                        } catch (CairoException e) {
                            Assert.assertTrue("unexpected non-OOM error: " + e.getMessage(), e.isOutOfMemory());
                        }
                        Assert.assertEquals("memory tracker leak on tight asof", 0L, tight.getUsed());
                    } finally {
                        setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 0);
                    }

                    TestUtils.assertEquals("generous asof pass 3", expected, drain(factory, context));
                }
            }, configuration, LOG);
        });
    }

    @Test
    public void testAdaptiveFillSmallTablesM3() throws Exception {
        assertMemoryLeak(() -> {
            final TestWorkerPool pool = new TestWorkerPool("adaptive-fill-m3", 4, Metrics.DISABLED, WorkerPoolMode.FIBER_HOST);
            final FiberRuntime runtime = pool.getFiberRuntime();
            TestUtils.execute(pool, (engine, compiler, context) -> {
                // Small tables: 100, 1_000, 10_000 rows with 1s spacing (10, 100, 1_000 buckets at 10s).
                for (int rows : new int[]{100, 1_000, 10_000}) {
                    final String tbl = "m3_small_" + rows;
                    engine.execute("CREATE TABLE " + tbl + " AS ("
                            + "SELECT ('2024-01-01'::TIMESTAMP + (x * 2) * 1_000_000L)::TIMESTAMP ts, "
                            + "x * 10 v, x * 1.5 d, ('txt_' || x)::VARCHAR s "
                            + "FROM long_sequence(" + rows + ")) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL", context);

                    final ObjList<String> fills = new ObjList<>(4);
                    fills.add("SELECT ts, sum(v), avg(d), last(s) FROM " + tbl + " SAMPLE BY 10s FILL(PREV, PREV, PREV)");
                    fills.add("SELECT ts, sum(v), avg(d) FROM " + tbl + " SAMPLE BY 10s FILL(NULL)");
                    fills.add("SELECT ts, sum(v), avg(d) FROM " + tbl + " SAMPLE BY 10s FILL(LINEAR)");
                    fills.add("SELECT ts, sum(v), avg(d) FROM " + tbl + " SAMPLE BY 10s FILL(42, 3.25)");
                    final String expectedWithLast = expectedM3SmallFill(rows, true);
                    final String expectedNoLast = expectedM3SmallFill(rows, false);
                    for (int i = 0, n = fills.size(); i < n; i++) {
                        final String sql = fills.getQuick(i);
                        assertBatchReturns(compiler, context, sql, i == 0 ? expectedWithLast : expectedNoLast);
                        final String analyze = runSql(compiler, context, "EXPLAIN ANALYZE " + sql);
                        TestUtils.assertContains("expected single-driver stream for " + tbl + ":\n" + analyze, analyze, FILL_STREAMED_NOTE);
                    }

                    // Verify 0 worker launches on warm compiled small-table fill!
                    final String prevSql = fills.getQuick(0);
                    context.setQueryEngine(QueryEngine.BATCH);
                    try (RecordCursorFactory factory = compiler.compile(prevSql, context).getRecordCursorFactory()) {
                        final long launchesBefore = runtime.getLaunchCount(LaunchResult.LAUNCHED);
                        drain(factory, context);
                        Assert.assertEquals("expected 0 worker launches for small table " + tbl,
                                launchesBefore, runtime.getLaunchCount(LaunchResult.LAUNCHED));
                    }
                }

                // Large table: 20_000 rows (> 16_384 threshold) fills in parallel.
                engine.execute("""
                        CREATE TABLE m3_large AS (
                            SELECT ('2024-01-01'::TIMESTAMP + x * 1_000_000L)::TIMESTAMP ts, x v, x * 0.5 d
                            FROM long_sequence(20_000)
                        ) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL
                        """, context);
                final String largeSql = "SELECT ts, sum(v), avg(d) FROM m3_large SAMPLE BY 1s FILL(PREV, LINEAR)";
                assertBatchReturns(compiler, context, largeSql, expectedM3LargeFill(20_000));
                final String largeAnalyze = runSql(compiler, context, "EXPLAIN ANALYZE " + largeSql);
                TestUtils.assertContains("expected parallel fill for 20k rows:\n" + largeAnalyze, largeAnalyze, FILL_PARALLEL_NOTE);

                // Reused compiled factory dynamically switching: small (streamed) -> huge gap expansion (parallel) -> small (streamed).
                engine.execute("CREATE TABLE m3_dyn (ts TIMESTAMP, v LONG, d DOUBLE) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL", context);
                engine.execute("""
                        INSERT INTO m3_dyn
                        SELECT ('2024-01-01T00:00:00.000000Z'::TIMESTAMP + x * 10_000_000L)::TIMESTAMP, x, x * 2.0
                        FROM long_sequence(20)
                        """, context);
                final String dynSql = "SELECT ts, sum(v), avg(d) FROM m3_dyn SAMPLE BY 1s FILL(PREV, LINEAR)";
                final String exp1 = expectedM3DynFill(false);
                final String exp2 = expectedM3DynFill(true);
                context.setQueryEngine(QueryEngine.BATCH);
                try (RecordCursorFactory factory = compiler.compile(dynSql, context).getRecordCursorFactory()) {
                    // Pass 1: 20 rows / ~200 buckets -> streamed, 0 launches.
                    final long l1 = runtime.getLaunchCount(LaunchResult.LAUNCHED);
                    context.setQueryEngine(QueryEngine.BATCH);
                    TestUtils.assertEquals("dyn pass 1", exp1, drain(factory, context));
                    Assert.assertEquals("expected 0 launches on small dyn pass 1", l1, runtime.getLaunchCount(LaunchResult.LAUNCHED));

                    // Pass 2: insert 1 row 10 hours later -> 36_000 buckets > 16_384 -> switches to parallel!
                    engine.execute("INSERT INTO m3_dyn VALUES ('2024-01-01T10:00:00.000000Z', 999, 99.5)", context);
                    final long l2 = runtime.getLaunchCount(LaunchResult.LAUNCHED);
                    context.setQueryEngine(QueryEngine.BATCH);
                    TestUtils.assertEquals("dyn pass 2", exp2, drain(factory, context));
                    Assert.assertTrue("expected parallel launches on 36k-bucket expansion", runtime.getLaunchCount(LaunchResult.LAUNCHED) > l2);

                    // Pass 3: truncate and shrink back -> streamed, 0 launches!
                    engine.execute("TRUNCATE TABLE m3_dyn", context);
                    engine.execute("""
                            INSERT INTO m3_dyn
                            SELECT ('2024-01-01T00:00:00.000000Z'::TIMESTAMP + x * 10_000_000L)::TIMESTAMP, x, x * 2.0
                            FROM long_sequence(20)
                            """, context);
                    final long l3 = runtime.getLaunchCount(LaunchResult.LAUNCHED);
                    context.setQueryEngine(QueryEngine.BATCH);
                    TestUtils.assertEquals("dyn pass 3", exp1, drain(factory, context));
                    Assert.assertEquals("expected 0 launches after shrinking back", l3, runtime.getLaunchCount(LaunchResult.LAUNCHED));
                }

                // Unsigned overflow guard: span == Long.MAX_VALUE with minBucketStep == 1 must NOT overflow into negative <= threshold.
                Assert.assertFalse("Long.MAX_VALUE span with step 1 must not stream",
                        PhysicalAdaptiveFillInput.isSpanWithinStreamBucketCap(Long.MAX_VALUE, 1L));
                Assert.assertFalse("unsigned span > Long.MAX_VALUE must not stream",
                        PhysicalAdaptiveFillInput.isSpanWithinStreamBucketCap(-2L, 1L));
                Assert.assertFalse("16_385 buckets exceeds STREAM_ROW_THRESHOLD",
                        PhysicalAdaptiveFillInput.isSpanWithinStreamBucketCap(16_384L, 1L));
                Assert.assertTrue("16_384 buckets fits within STREAM_ROW_THRESHOLD",
                        PhysicalAdaptiveFillInput.isSpanWithinStreamBucketCap(16_383L, 1L));
                Assert.assertTrue("2 buckets at Long.MAX_VALUE step fits within STREAM_ROW_THRESHOLD",
                        PhysicalAdaptiveFillInput.isSpanWithinStreamBucketCap(Long.MAX_VALUE, Long.MAX_VALUE));
                Assert.assertFalse("non-positive step must not stream",
                        PhysicalAdaptiveFillInput.isSpanWithinStreamBucketCap(100L, 0L));
            }, configuration, LOG);
        });
    }

    @Test
    public void testColumnViewPinSafetyM4() throws Exception {
        assertMemoryLeak(() -> {
            execute("""
                    CREATE TABLE pin_t AS (
                        SELECT
                            (x % 2_000)::INT id,
                            ('payload_text_longer_than_inline_' || x || '_' || (x % 997))::VARCHAR b,
                            ('2024-01-01'::TIMESTAMP + x * 1_000_000L)::TIMESTAMP ts
                        FROM long_sequence(12_000)
                    ) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL
                    """);

            try (SqlCompiler compiler = engine.getSqlCompiler()) {
                // 1. Queries whose text payloads live in kernel arenas MUST refuse external pin.
                final ObjList<String> mustRefusePin = new ObjList<>(6);
                mustRefusePin.add("SELECT max(b) b, id FROM pin_t GROUP BY id");
                mustRefusePin.add("SELECT coalesce(max(b), 'fallback_value_long_text') b, id FROM pin_t GROUP BY id");
                mustRefusePin.add("SELECT b, id FROM (SELECT concat(b, '_suffix_y')::VARCHAR b, id FROM pin_t) ORDER BY b");
                mustRefusePin.add("SELECT u.b, t.id FROM pin_t t JOIN (SELECT concat(b, '_suffix_z')::VARCHAR b, id FROM pin_t WHERE id < 500) u ON t.id = u.id");
                mustRefusePin.add("SELECT b, id FROM (SELECT concat(b, '_latest')::VARCHAR b, id, ts FROM pin_t) LATEST ON ts PARTITION BY id");
                mustRefusePin.add("SELECT last(b) b, ts FROM pin_t SAMPLE BY 10s FILL(PREV)");
                for (int qIdx = 0, qCount = mustRefusePin.size(); qIdx < qCount; qIdx++) {
                    final String sql = mustRefusePin.getQuick(qIdx);
                    sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
                    try (RecordCursorFactory factory = compiler.compile(sql, sqlExecutionContext).getRecordCursorFactory();
                         RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                        final ResultBatch batch = ResultBatch.of(cursor);
                        Assert.assertNotNull("expected batch cursor for " + sql, batch);
                        int batchesChecked = 0;
                        while (batch.ensureRows()) {
                            final ColumnView col = batch.mappedColumn(0);
                            if (col != null) {
                                Assert.assertFalse("expected canRetain() == false for " + sql, col.canRetain());
                                final BufferOwner pin = col.tryPinData();
                                if (pin != null) {
                                    pin.unpin(null);
                                    Assert.fail("expected tryPinData() == null for " + sql);
                                }
                                batchesChecked++;
                            }
                            batch.skip(batch.remaining());
                        }
                        Assert.assertTrue("expected non-empty batch output for " + sql, batchesChecked > 0);
                    }
                }

                // 2. Queries where pins ARE granted must keep every pinned UTF-8 text intact after cursor close
                //    and 6 overwriting queries (and any conservatively refused slice query must also have 0 corruptions).
                final ObjList<String> mustGrantAndSurvivePin = new ObjList<>(2);
                mustGrantAndSurvivePin.add("SELECT b, id FROM pin_t");
                mustGrantAndSurvivePin.add("SELECT b, id + 1 id2 FROM pin_t");
                final ObjList<String> mayGrantOrSafelyRefusePin = new ObjList<>(5);
                mayGrantOrSafelyRefusePin.add("SELECT b, count() c FROM pin_t GROUP BY b");
                mayGrantOrSafelyRefusePin.add("SELECT DISTINCT b FROM pin_t");
                mayGrantOrSafelyRefusePin.add("SELECT b, id FROM pin_t ORDER BY b");
                mayGrantOrSafelyRefusePin.add("SELECT b, id FROM pin_t ORDER BY b LIMIT 200");
                mayGrantOrSafelyRefusePin.add("SELECT b, id FROM pin_t LATEST ON ts PARTITION BY id");
                final Utf8SplitString flyweight = new Utf8SplitString();
                for (int group = 0; group < 2; group++) {
                    final boolean isGrantRequired = group == 0;
                    final ObjList<String> queries = isGrantRequired ? mustGrantAndSurvivePin : mayGrantOrSafelyRefusePin;
                    for (int qIdx = 0, qCount = queries.size(); qIdx < qCount; qIdx++) {
                        final String sql = queries.getQuick(qIdx);
                        final ObjList<ColumnView> pinnedCols = new ObjList<>();
                        final ObjList<BufferOwner> pinnedOwners = new ObjList<>();
                        final ObjList<ObjList<String>> expectedTexts = new ObjList<>();
                        try {
                            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
                            try (RecordCursorFactory factory = compiler.compile(sql, sqlExecutionContext).getRecordCursorFactory();
                                 RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                                final ResultBatch batch = ResultBatch.of(cursor);
                                Assert.assertNotNull(batch);
                                while (batch.ensureRows()) {
                                    final int count = batch.remaining();
                                    final ColumnView col = batch.mappedColumn(0);
                                    if (col != null) {
                                        final BufferOwner pin = col.tryPinData();
                                        if (pin != null) {
                                            final ColumnView snapshot = new ColumnView();
                                            snapshot.copyFrom(col);
                                            final ObjList<String> texts = new ObjList<>(count);
                                            for (int r = 0; r < count; r++) {
                                                final Utf8Sequence seq = snapshot.varchar(r, flyweight);
                                                texts.add(seq == null ? null : Utf8s.toString(seq));
                                            }
                                            pinnedCols.add(snapshot);
                                            pinnedOwners.add(pin);
                                            expectedTexts.add(texts);
                                        }
                                    }
                                    batch.skip(count);
                                }
                            }

                            // Cursor is now CLOSED. Run 6 overwriting queries that aggressively reuse arenas & pools.
                            for (int q = 0; q < 6; q++) {
                                runSql(compiler, sqlExecutionContext,
                                        "SELECT id, max(concat('overwrite_run_', " + q + ", '_', b)::VARCHAR) FROM pin_t GROUP BY id ORDER BY id DESC");
                            }

                            // Verify every pinned UTF-8 value is 100% unchanged.
                            int verified = 0;
                            for (int i = 0, n = pinnedCols.size(); i < n; i++) {
                                final ColumnView snapshot = pinnedCols.getQuick(i);
                                final ObjList<String> expected = expectedTexts.getQuick(i);
                                for (int r = 0, rows = expected.size(); r < rows; r++) {
                                    final Utf8Sequence seq = snapshot.varchar(r, flyweight);
                                    final String actual = seq == null ? null : Utf8s.toString(seq);
                                    Assert.assertEquals(sql + " batch=" + i + " row=" + r, expected.getQuick(r), actual);
                                    verified++;
                                }
                            }
                            if (isGrantRequired) {
                                Assert.assertTrue("expected at least one verified pinned text for " + sql, verified > 0);
                            }
                        } finally {
                            for (int i = 0, n = pinnedOwners.size(); i < n; i++) {
                                pinnedOwners.getQuick(i).unpin(null);
                            }
                        }
                    }
                }

                // 3. Direct runtime check in ColumnView.retain(BatchLease) must throw CairoException
                //    under BOTH -ea and -da for (a) unowned transient buffers and (b) unowned mapping.
                final long buf = Unsafe.malloc(Long.BYTES, MemoryTag.NATIVE_DEFAULT);
                try (DirectIntList rawMapping = new DirectIntList(1, MemoryTag.NATIVE_DEFAULT)) {
                    rawMapping.add(0);

                    // (a) Unowned transient column
                    final ColumnView transientCol = new ColumnView();
                    transientCol.of(ColumnView.LAYOUT_FIXED, buf, Long.BYTES, 0, 0, null);
                    transientCol.mapIdentity(0);
                    try (BatchLease lease = new BatchLease(null, 1)) {
                        final BatchView view = new BatchView(1);
                        view.getColumn(0).copyFrom(transientCol);
                        view.setRowCount(1);
                        final CairoException ex = Assert.assertThrows(CairoException.class, () -> lease.accept(view));
                        TestUtils.assertContains(ex.getFlyweightMessage(), "transient column");
                    }

                    // (b) Unowned mapping on a lasting column
                    final ColumnView unownedMapCol = new ColumnView();
                    unownedMapCol.of(ColumnView.LAYOUT_FIXED, buf, Long.BYTES, 0, 0, null);
                    unownedMapCol.markLasting();
                    unownedMapCol.mapIndexed(rawMapping, 1, 1);
                    try (BatchLease lease = new BatchLease(null, 1)) {
                        final BatchView view = new BatchView(1);
                        view.getColumn(0).copyFrom(unownedMapCol);
                        view.setRowCount(1);
                        final CairoException ex = Assert.assertThrows(CairoException.class, () -> lease.accept(view));
                        TestUtils.assertContains(ex.getFlyweightMessage(), "mapping without an owner");
                    }
                } finally {
                    Unsafe.free(buf, Long.BYTES, MemoryTag.NATIVE_DEFAULT);
                }
            }
        });
    }

    private static void assertBatchReturns(SqlCompiler compiler, SqlExecutionContext context, String sql, String expected) throws Exception {
        final String actual = runSql(compiler, context, sql);
        TestUtils.assertEquals(sql, expected, actual);
    }

    private static void assertUnorderedGroupLimitMatchesOracle(
            SqlCompiler compiler,
            SqlExecutionContext context,
            String sql,
            int keyCols,
            int expectedRows,
            HashMap<String, String> oracle
    ) throws Exception {
        context.setQueryEngine(QueryEngine.BATCH);
        final StringSink sink = new StringSink();
        final HashSet<String> seen = new HashSet<>();
        try (RecordCursorFactory factory = compiler.compile(sql, context).getRecordCursorFactory();
             RecordCursor cursor = factory.getCursor(context)) {
            final RecordMetadata meta = factory.getMetadata();
            while (cursor.hasNext()) {
                sink.clear();
                CursorPrinter.println(cursor.getRecord(), meta, sink);
                final String line = sink.toString().trim();
                final String key = keyPrefix(line, keyCols);
                Assert.assertTrue("duplicate group key in " + sql + ": " + key, seen.add(key));
                final String expectedLine = oracle.get(key);
                Assert.assertNotNull("unknown group key in " + sql + ": " + key, expectedLine);
                Assert.assertEquals("group row mismatch in " + sql, expectedLine, line);
            }
        }
        Assert.assertEquals("row count mismatch for " + sql, Math.min(expectedRows, oracle.size()), seen.size());
    }

    private static HashMap<String, String> buildDenseGroupOracle() {
        final long[] counts = new long[500];
        for (int x = 1; x <= 24_000; x++) {
            counts[x % 500]++;
        }
        final HashMap<String, String> oracle = new HashMap<>(1_024);
        for (int r = 0; r < 500; r++) {
            final String phrase = rpad("dense_phrase_" + r, 192, 'd');
            final String key = "7\t" + phrase;
            oracle.put(key, key + '\t' + counts[r]);
        }
        return oracle;
    }

    private static HashMap<String, String> buildDisjointGroupOracle() {
        final String[] phrases = new String[1_000];
        for (int i = 0; i < 1_000; i++) {
            phrases[i] = rpad("disjoint_phrase_" + i, 256, 'p');
        }
        final Map<String, long[]> counts = new HashMap<>(32_768);
        for (int x = 1; x <= 48_000; x++) {
            final long uid = x <= 8_000 ? (x % 500L) : (10_000L + (x % 20_000L));
            final String key = uid + "\t" + phrases[x % 1_000];
            counts.computeIfAbsent(key, _ -> new long[1])[0]++;
        }
        final HashMap<String, String> oracle = new HashMap<>(counts.size() * 2);
        for (Map.Entry<String, long[]> e : counts.entrySet()) {
            oracle.put(e.getKey(), e.getKey() + '\t' + e.getValue()[0]);
        }
        return oracle;
    }

    private static HashMap<String, String> buildMixedGroupOracle() {
        final HashMap<String, String> oracle = new HashMap<>(16_384);
        final long[] batch1Counts = new long[400];
        for (int x = 1; x <= 8_000; x++) {
            batch1Counts[x % 400]++;
        }
        for (int r = 0; r < 400; r++) {
            final String key = r + "\t";
            oracle.put(key, key + '\t' + batch1Counts[r]);
        }
        for (int x = 1; x <= 8_000; x++) {
            final long uid = 10_000L + (x % 5_000L);
            final String key = uid + "\text_" + x;
            oracle.put(key, key + "\t1");
        }
        return oracle;
    }

    private static HashMap<String, String> buildSingleKeyDisjointOracle() {
        final String[] phrases = new String[1_000];
        for (int i = 0; i < 1_000; i++) {
            phrases[i] = rpad("disjoint_phrase_" + i, 256, 'p');
        }
        final Map<Long, long[]> counts = new HashMap<>(32_768);
        final Map<Long, String> maxPhrase = new HashMap<>(32_768);
        for (int x = 1; x <= 48_000; x++) {
            final long uid = x <= 8_000 ? (x % 500L) : (10_000L + (x % 20_000L));
            final String p = phrases[x % 1_000];
            counts.computeIfAbsent(uid, _ -> new long[1])[0]++;
            maxPhrase.merge(uid, p, (a, b) -> a.compareTo(b) >= 0 ? a : b);
        }
        final HashMap<String, String> oracle = new HashMap<>(counts.size() * 2);
        for (Map.Entry<Long, long[]> e : counts.entrySet()) {
            final String key = Long.toString(e.getKey());
            oracle.put(key, key + '\t' + maxPhrase.get(e.getKey()) + '\t' + e.getValue()[0]);
        }
        return oracle;
    }

    private static HashMap<String, String> buildSparseGroupOracle(Map<String, long[]> sparseGroups) {
        final HashMap<String, String> oracle = new HashMap<>(sparseGroups.size() * 2);
        for (Map.Entry<String, long[]> e : sparseGroups.entrySet()) {
            oracle.put(e.getKey(), e.getKey() + '\t' + e.getValue()[0]);
        }
        return oracle;
    }

    private static Map<String, long[]> computeSparseGroups() {
        final String[] phrases = new String[2_000];
        for (int i = 0; i < 2_000; i++) {
            phrases[i] = rpad("sparse_phrase_" + i, 256, 's');
        }
        final Map<String, long[]> counts = new HashMap<>(65_536);
        for (long x = 1; x <= 48_000; x++) {
            final long uid = (x * 6364136223846793005L + 1442695040888963407L) % 4_000L;
            final String key = uid + "\t" + phrases[(int) (x % 2_000)];
            counts.computeIfAbsent(key, _ -> new long[1])[0]++;
        }
        return counts;
    }

    private static String expectedM3DynFill(boolean includeTenHourRow) throws Exception {
        final long baseUs = MicrosFormatUtils.parseTimestamp("2024-01-01T00:00:00.000000Z");
        final int pointCount = includeTenHourRow ? 21 : 20;
        final long[] ptsTs = new long[pointCount];
        final long[] ptsSum = new long[pointCount];
        final double[] ptsAvg = new double[pointCount];
        for (int i = 0; i < 20; i++) {
            final int x = i + 1;
            ptsTs[i] = baseUs + x * 10_000_000L;
            ptsSum[i] = x;
            ptsAvg[i] = x * 2.0;
        }
        if (includeTenHourRow) {
            ptsTs[20] = MicrosFormatUtils.parseTimestamp("2024-01-01T10:00:00.000000Z");
            ptsSum[20] = 999L;
            ptsAvg[20] = 99.5;
        }
        final StringSink sink = new StringSink();
        sink.put("ts\tsum\tavg\n");
        final long stepUs = 1_000_000L;
        int idx = 0;
        for (long ts = ptsTs[0]; ts <= ptsTs[pointCount - 1]; ts += stepUs) {
            MicrosTimestampDriver.INSTANCE.append(sink, ts);
            sink.put('\t');
            if (ts == ptsTs[idx]) {
                sink.put(ptsSum[idx]).put('\t');
                Numbers.append(sink, ptsAvg[idx]);
                idx++;
            } else {
                final int prev = idx - 1;
                final double x1 = ptsTs[prev];
                final double x2 = ptsTs[idx];
                final double left = x2 - ts;
                final double right = ts - x1;
                final double span = x2 - x1;
                final double y = (ptsAvg[prev] * left + ptsAvg[idx] * right) / span;
                sink.put(ptsSum[prev]).put('\t');
                Numbers.append(sink, y);
            }
            sink.put('\n');
        }
        return sink.toString();
    }

    private static String expectedM3LargeFill(int rows) throws Exception {
        final long baseUs = MicrosFormatUtils.parseTimestamp("2024-01-01T00:00:00.000000Z");
        final StringSink sink = new StringSink();
        sink.put("ts\tsum\tavg\n");
        for (int x = 1; x <= rows; x++) {
            MicrosTimestampDriver.INSTANCE.append(sink, baseUs + x * 1_000_000L);
            sink.put('\t').put(x).put('\t');
            Numbers.append(sink, x * 0.5);
            sink.put('\n');
        }
        return sink.toString();
    }

    private static String expectedM3SmallFill(int rows, boolean includeLast) throws Exception {
        final long baseUs = MicrosFormatUtils.parseTimestamp("2024-01-01T00:00:00.000000Z");
        final long stepUs = 10_000_000L;
        final int buckets = (rows * 2) / 10 + 1;
        final long[] sumV = new long[buckets];
        final double[] sumD = new double[buckets];
        final int[] cnt = new int[buckets];
        final String[] lastS = new String[buckets];
        for (int x = 1; x <= rows; x++) {
            final int b = (x * 2) / 10;
            sumV[b] += x * 10L;
            sumD[b] += x * 1.5;
            cnt[b]++;
            lastS[b] = "txt_" + x;
        }
        final StringSink sink = new StringSink();
        sink.put(includeLast ? "ts\tsum\tavg\tlast\n" : "ts\tsum\tavg\n");
        for (int b = 0; b < buckets; b++) {
            MicrosTimestampDriver.INSTANCE.append(sink, baseUs + b * stepUs);
            sink.put('\t').put(sumV[b]).put('\t');
            Numbers.append(sink, sumD[b] / cnt[b]);
            if (includeLast) {
                sink.put('\t').put(lastS[b]);
            }
            sink.put('\n');
        }
        return sink.toString();
    }

    private static String expectedMmapOrdGuardedCast() {
        long count = 0;
        long sum = 0;
        for (int x = 1; x <= 5_000; x++) {
            if ((x % 100) > 0) {
                final String s = mmapOrdS(x);
                if (s != null && s.contains("payload")) {
                    count++;
                    sum += x;
                }
            }
        }
        return "count\tsum\n" + count + '\t' + sum + '\n';
    }

    private static String expectedMmapOrdNotIn() {
        long count = 0;
        long sum = 0;
        for (int x = 1; x <= 10_000; x++) {
            if (x % 5 != 2) {
                continue;
            }
            final String s = mmapOrdS(x);
            if (s != null && !s.isEmpty() && s.contains("payload")
                    && !s.equals("v_1") && !s.equals("v_2") && !s.equals("long_varchar_payload_value_3")) {
                count++;
                sum += x;
            }
        }
        return "count\tsum\n" + count + '\t' + sum + '\n';
    }

    private static String expectedMmapOrdPerm() {
        final StringSink sink = new StringSink();
        sink.put("id\ts\tt_str\n");
        for (int x = 1; x <= 10_000; x++) {
            if (x % 5 == 0) {
                continue;
            }
            final String s = mmapOrdS(x);
            final String tStr = mmapOrdTStr(x);
            if (s != null && !s.contains("7") && tStr != null && tStr.contains("1")) {
                sink.put(x).put('\t').put(s).put('\t').put(tStr).put('\n');
            }
        }
        return sink.toString();
    }

    private static String expectedMmapOrdVolatile(long seed) {
        final Rnd rnd = new Rnd(seed, seed);
        final StringSink sink = new StringSink();
        sink.put("id\ts\n");
        for (int x = 1; x <= 10_000; x++) {
            // RndIntCCFunctionFactory(0, 9, 0): nanRate=1 so (nextInt() % 1) == 1 is always false, then nextPositiveInt() % 10.
            rnd.nextInt();
            final int draw = rnd.nextPositiveInt() % 10;
            if (draw < 3 && x > 100) {
                final String s = mmapOrdS(x);
                sink.put(x).put('\t');
                if (s != null) {
                    sink.put(s);
                }
                sink.put('\n');
            }
        }
        return sink.toString();
    }

    private static String expectedMmapOrdWorstOrder() {
        final StringSink sink = new StringSink();
        sink.put("id\ts\n");
        for (int x = 101; x <= 10_000; x++) {
            if (x % 5 != 1) {
                continue;
            }
            final String s = mmapOrdS(x);
            final String tStr = mmapOrdTStr(x);
            if (s != null && !s.isEmpty() && !s.contains("999") && !s.equals("long_varchar_payload_value_0")
                    && tStr != null && tStr.contains("42")) {
                sink.put(x).put('\t').put(s).put('\n');
            }
        }
        return sink.toString();
    }

    private static String[] expectedP119Queries() throws Exception {
        final long baseUs = MicrosFormatUtils.parseTimestamp("2024-01-01T00:00:00.000000Z");
        final long q0Gt = MicrosFormatUtils.parseTimestamp("2024-01-01T12:02:00.000000Z");
        final long q1Lo = MicrosFormatUtils.parseTimestamp("2024-01-02T00:01:00.000000Z");
        final long q1Hi = MicrosFormatUtils.parseTimestamp("2024-01-15T12:03:00.000000Z");
        final long q2Lo1 = MicrosFormatUtils.parseTimestamp("2024-01-02T00:00:00.000000Z");
        final long q2Hi1 = MicrosFormatUtils.parseTimestamp("2024-01-06T00:00:00.000000Z");
        final long q2Lo2 = MicrosFormatUtils.parseTimestamp("2024-01-10T00:01:00.000000Z");
        final long q2Hi2 = MicrosFormatUtils.parseTimestamp("2024-01-14T23:02:00.000000Z");
        final long q5Lo = MicrosFormatUtils.parseTimestamp("2024-01-05T00:00:00.000000Z");
        final long q5Hi = MicrosFormatUtils.parseTimestamp("2024-01-05T23:59:59.999999Z");

        long c0 = 0, s0 = 0, min0 = Long.MAX_VALUE, max0 = Long.MIN_VALUE;
        long c1 = 0, s1 = 0, min1 = Long.MAX_VALUE, max1 = Long.MIN_VALUE;
        long c2 = 0, s2 = 0, min2 = Long.MAX_VALUE, max2 = Long.MIN_VALUE;
        final long[] kCnt = new long[97];
        final long[] kSum = new long[97];

        for (long x = 1; x <= 100_000; x++) {
            final long hour = (x - 1) / 250;
            final long ts = baseUs + (hour + (hour >= 100 ? 5 : 0)) * 3_600_000_000L + ((x - 1) % 250) * 1_000_000L;
            if (ts > q0Gt) {
                c0++;
                s0 += x;
                if (ts < min0) {
                    min0 = ts;
                }
                if (ts > max0) {
                    max0 = ts;
                }
            }
            if (ts >= q1Lo && ts <= q1Hi) {
                c1++;
                s1 += x;
                if (ts < min1) {
                    min1 = ts;
                }
                if (ts > max1) {
                    max1 = ts;
                }
            }
            if ((ts >= q2Lo1 && ts <= q2Hi1) || (ts >= q2Lo2 && ts <= q2Hi2)) {
                c2++;
                s2 += x;
                if (ts < min2) {
                    min2 = ts;
                }
                if (ts > max2) {
                    max2 = ts;
                }
            }
            if (ts >= q5Lo && ts <= q5Hi) {
                final int k = (int) (x % 97);
                kCnt[k]++;
                kSum[k] += x;
            }
        }

        final StringSink q3 = new StringSink();
        q3.put("x\tk\tts\n");
        for (long x = 100_000; x > 100_000 - 500; x--) {
            final long hour = (x - 1) / 250;
            final long ts = baseUs + (hour + (hour >= 100 ? 5 : 0)) * 3_600_000_000L + ((x - 1) % 250) * 1_000_000L;
            q3.put(x).put('\t').put((int) (x % 97)).put('\t');
            MicrosTimestampDriver.INSTANCE.append(q3, ts);
            q3.put('\n');
        }

        final StringSink q5 = new StringSink();
        q5.put("k\tcount\tsum\n");
        for (int k = 0; k < 97; k++) {
            if (kCnt[k] > 0) {
                q5.put(k).put('\t').put(kCnt[k]).put('\t').put(kSum[k]).put('\n');
            }
        }

        return new String[]{
                formatCountSumMinMax(c0, s0, min0, max0),
                formatCountSumMinMax(c1, s1, min1, max1),
                formatCountSumMinMax(c2, s2, min2, max2),
                q3.toString(),
                "count\tsum\n" + c1 + '\t' + s1 + '\n',
                q5.toString(),
                "count\tsum\n0\tnull\n",
        };
    }

    private static String[] expectedP121Queries() {
        long globalMax = Long.MIN_VALUE;
        final TreeMap<String, long[]> byK = new TreeMap<>();
        for (long x = 1; x <= 25_000; x++) {
            final long v = (x * 13L) % 10_007L;
            if (v > globalMax) {
                globalMax = v;
            }
            final long[] mc = byK.computeIfAbsent("k" + (x % 50), _ -> new long[]{Long.MIN_VALUE, 0L});
            if (v > mc[0]) {
                mc[0] = v;
            }
            mc[1]++;
        }
        // Every sliding window (ROWS 99 PRECEDING or RANGE 5 MINUTE PRECEDING) includes the current row,
        // so max(max(v) OVER (...)) over all rows equals max(v) globally, and per partition equals max(v) in that partition.
        final String globalExpected = "max\tcount\n" + globalMax + "\t25000\n";
        final StringSink grouped = new StringSink();
        grouped.put("k\tmax\tcount\n");
        for (Map.Entry<String, long[]> e : byK.entrySet()) {
            grouped.put(e.getKey()).put('\t').put(e.getValue()[0]).put('\t').put(e.getValue()[1]).put('\n');
        }
        return new String[]{globalExpected, globalExpected, grouped.toString(), globalExpected};
    }

    private static String[] expectedP129Queries() throws Exception {
        final long baseUs = MicrosFormatUtils.parseTimestamp("2024-01-01T00:00:00.000000Z");
        final long d02 = MicrosFormatUtils.parseTimestamp("2024-01-02T00:00:00.000000Z");
        final long d04 = MicrosFormatUtils.parseTimestamp("2024-01-04T00:00:00.000000Z");
        final long d06 = MicrosFormatUtils.parseTimestamp("2024-01-06T00:00:00.000000Z");
        final long d12 = MicrosFormatUtils.parseTimestamp("2024-01-12T00:00:00.000000Z");
        final long d14 = MicrosFormatUtils.parseTimestamp("2024-01-14T00:00:00.000000Z");
        final long d16 = MicrosFormatUtils.parseTimestamp("2024-01-16T00:00:00.000000Z");
        long c4 = 0;
        long s4 = 0;
        for (long x = 1; x <= 480; x++) {
            final long ts = baseUs + (x - 1) * 3_600_000_000L;
            if (((ts >= d02 && ts <= d06) || (ts >= d12 && ts <= d16)) && (ts >= d04 && ts <= d14)) {
                c4++;
                s4 += x;
            }
        }
        return new String[]{
                "count\tsum\n1\t49\n",
                "count\tsum\n1\t49\n",
                "count\tsum\tmin\tmax\n2\t290\t2024-01-05T00:00:00.000000Z\t2024-01-09T00:00:00.000000Z\n",
                "count\tsum\n0\tnull\n",
                "count\tsum\n" + c4 + '\t' + s4 + '\n',
                "count\tsum\n2\t410\n",
        };
    }

    private static String expectedP131TimeJoin(int leftRows, int rightLimit, boolean strictLt) {
        final long[] lastRvByKey = new long[16];
        for (int i = 0; i < 16; i++) {
            lastRvByKey[i] = Numbers.LONG_NULL;
        }
        long sumL = 0;
        long sumR = 0;
        boolean hasR = false;
        int rx = 1;
        for (int lx = 1; lx <= leftRows; lx++) {
            final long lTs = lx * 1_000L;
            while (rx <= rightLimit) {
                final long rTs = rx * 3_000L;
                if (strictLt ? (rTs < lTs) : (rTs <= lTs)) {
                    lastRvByKey[rx % 16] = rx * 10L;
                    rx++;
                } else {
                    break;
                }
            }
            sumL += lx * 2L;
            final long matched = lastRvByKey[lx % 16];
            if (matched != Numbers.LONG_NULL) {
                sumR += matched;
                hasR = true;
            }
        }
        return "count\tsum\tsum1\n" + leftRows + '\t' + sumL + '\t' + (hasR ? Long.toString(sumR) : "null") + '\n';
    }

    private static String expectedSparseTop10(Map<String, long[]> sparseGroups) {
        final List<SparseGroupRow> rows = new ArrayList<>(sparseGroups.size());
        for (Map.Entry<String, long[]> e : sparseGroups.entrySet()) {
            final String key = e.getKey();
            final int tab = key.indexOf('\t');
            final long uid = Long.parseLong(key.substring(0, tab));
            final String phrase = key.substring(tab + 1);
            rows.add(new SparseGroupRow(uid, phrase, e.getValue()[0]));
        }
        rows.sort((a, b) -> {
            int cmp = Long.compare(b.count, a.count);
            if (cmp != 0) {
                return cmp;
            }
            cmp = Long.compare(a.uid, b.uid);
            return cmp != 0 ? cmp : a.phrase.compareTo(b.phrase);
        });
        final StringSink sink = new StringSink();
        sink.put("UserID\tSearchPhrase\tc\n");
        for (int i = 0, n = Math.min(10, rows.size()); i < n; i++) {
            final SparseGroupRow r = rows.get(i);
            sink.put(r.uid).put('\t').put(r.phrase).put('\t').put(r.count).put('\n');
        }
        return sink.toString();
    }

    private static String formatCountSumMinMax(long count, long sum, long minTs, long maxTs) {
        final StringSink sink = new StringSink();
        sink.put("count\tsum\tmin\tmax\n").put(count).put('\t').put(sum).put('\t');
        MicrosTimestampDriver.INSTANCE.append(sink, minTs);
        sink.put('\t');
        MicrosTimestampDriver.INSTANCE.append(sink, maxTs);
        sink.put('\n');
        return sink.toString();
    }

    private static String mmapOrdS(int x) {
        if (x % 17 == 0) {
            return null;
        }
        if (x % 19 == 0) {
            return "";
        }
        if (x % 3 == 0) {
            return "v_" + (x % 97);
        }
        return "long_varchar_payload_value_" + (x % 1_009);
    }

    private static String mmapOrdTStr(int x) {
        return x % 13 == 0 ? null : "str_payload_" + (x % 251);
    }

    private static String rpad(String s, int targetLen, char pad) {
        if (s.length() >= targetLen) {
            return s.substring(0, targetLen);
        }
        final StringBuilder sb = new StringBuilder(targetLen);
        sb.append(s);
        while (sb.length() < targetLen) {
            sb.append(pad);
        }
        return sb.toString();
    }

    private static void buildPermutations(String prefix, ObjList<String> parts, int usedMask, ObjList<String> out) {
        final int n = parts.size();
        if (usedMask == (1 << n) - 1) {
            out.add(prefix);
            return;
        }
        for (int i = 0; i < n; i++) {
            if ((usedMask & (1 << i)) == 0) {
                final String part = parts.getQuick(i);
                final String next = prefix.isEmpty() ? part : prefix + " AND " + part;
                buildPermutations(next, parts, usedMask | (1 << i), out);
            }
        }
    }

    private static String drain(RecordCursorFactory factory, SqlExecutionContext context) throws Exception {
        final StringSink sink = new StringSink();
        try (RecordCursor cursor = factory.getCursor(context)) {
            CursorPrinter.println(cursor, factory.getMetadata(), sink);
        }
        return sink.toString();
    }

    private static ObjList<String> extractLoweredFilterConjuncts(
            SqlCompiler compiler,
            SqlExecutionContext context,
            String sql
    ) throws Exception {
        final QueryEngine prev = context.getQueryEngine();
        context.setQueryEngine(QueryEngine.BATCH);
        try (RecordCursorFactory factory = compiler.compile(sql, context).getRecordCursorFactory()) {
            RecordCursorFactory current = factory;
            while (current != null && !(current instanceof BatchRecordCursorFactory)) {
                current = current.getBaseFactory();
            }
            Assert.assertTrue("expected BatchRecordCursorFactory for " + sql, current instanceof BatchRecordCursorFactory);
            final PhysicalPipeline pipeline = BatchPlannerTestHooks.planPipeline((BatchRecordCursorFactory) current);
            final ObjList<PhysicalOperator<?>> ops = new ObjList<>();
            BatchPlannerTestHooks.collectOperators(pipeline, ops);
            final ObjList<String> out = new ObjList<>();
            final ObjList<BoundExpression> conjuncts = new ObjList<>();
            for (int i = 0, n = ops.size(); i < n; i++) {
                if (ops.getQuick(i) instanceof PhysicalFilter filter) {
                    final OutputSchema schema = filter.getInput();
                    conjuncts.clear();
                    LogicalPlans.collectConjuncts(filter.getPredicate(), conjuncts);
                    for (int j = 0, m = conjuncts.size(); j < m; j++) {
                        out.add(describeConjunct(conjuncts.getQuick(j), schema));
                    }
                }
            }
            return out;
        } finally {
            context.setQueryEngine(prev);
        }
    }

    private static String describeConjunct(BoundExpression expr, OutputSchema schema) {
        final StringBuilder sb = new StringBuilder();
        expr.walk(node -> {
            if (node instanceof FunctionExpression fn) {
                if (sb.length() > 0) {
                    sb.append(' ');
                }
                sb.append(fn.getIntrinsicName().toString().toLowerCase());
            } else if (node instanceof ColumnExpression col) {
                final int idx = schema.getColumnIndexById(col.getColumnId());
                if (idx >= 0) {
                    if (sb.length() > 0) {
                        sb.append(' ');
                    }
                    sb.append(schema.getColumnName(idx).toString().toLowerCase());
                }
            }
            return TreeWalk.CONTINUE;
        });
        return sb.toString();
    }

    private static String keyPrefix(String tabLine, int keyCols) {
        int tabs = 0;
        for (int i = 0, n = tabLine.length(); i < n; i++) {
            if (tabLine.charAt(i) == '\t' && ++tabs == keyCols) {
                return tabLine.substring(0, i);
            }
        }
        return tabLine;
    }

    private static SqlExecutionContextImpl newLimitedContext(
            CairoEngine engine,
            SqlExecutionContext base,
            MemoryTracker tracker
    ) {
        final SqlExecutionContextImpl ctx = new SqlExecutionContextImpl(engine, base.getSharedQueryWorkerCount());
        ctx.with(base.getSecurityContext(), null, null, -1, null);
        ctx.setMemoryTracker(tracker);
        ctx.setQueryEngine(QueryEngine.BATCH);
        return ctx;
    }

    private static BatchRecordCursorFactory unwrapBatchFactory(RecordCursorFactory factory) {
        RecordCursorFactory cur = factory;
        while (cur != null) {
            if (cur instanceof BatchRecordCursorFactory batch) {
                return batch;
            }
            cur = cur.getBaseFactory();
        }
        return null;
    }

    private static String runSql(
            SqlCompiler compiler,
            SqlExecutionContext context,
            String sql
    ) throws Exception {
        final QueryEngine prev = context.getQueryEngine();
        context.setQueryEngine(QueryEngine.BATCH);
        try {
            final StringSink sink = new StringSink();
            TestUtils.printSql(compiler, context, sql, sink);
            return sink.toString();
        } finally {
            context.setQueryEngine(prev);
        }
    }

    private record SparseGroupRow(long uid, String phrase, long count) {
    }
}
