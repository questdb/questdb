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
import io.questdb.cairo.CairoConfiguration;
import io.questdb.cairo.CairoEngine;
import io.questdb.cairo.CairoException;
import io.questdb.cairo.CursorPrinter;
import io.questdb.cairo.MicrosTimestampDriver;
import io.questdb.cairo.NanosTimestampDriver;
import io.questdb.cairo.lv.LiveViewRefreshJob;
import io.questdb.cairo.security.AllowAllSecurityContext;
import io.questdb.cairo.sql.AtomicBooleanCircuitBreaker;
import io.questdb.cairo.sql.Function;
import io.questdb.cairo.sql.Record;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.cairo.sql.SymbolTableSource;
import io.questdb.griffin.FunctionFactory;
import io.questdb.griffin.QueryEngine;
import io.questdb.griffin.QueryPendingException;
import io.questdb.griffin.SqlCompiler;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.SqlExecutionContextImpl;
import io.questdb.griffin.batch.BatchTestHooks;
import io.questdb.griffin.engine.functions.StrFunction;
import io.questdb.mp.WorkerPoolMode;
import io.questdb.mp.continuation.FiberWaitCoordinator;
import io.questdb.mp.continuation.TaskWait;
import io.questdb.std.IntList;
import io.questdb.std.MemoryTracker;
import io.questdb.std.ObjList;
import io.questdb.std.Rnd;
import io.questdb.std.str.StringSink;
import io.questdb.test.AbstractCairoTest;
import io.questdb.test.mp.TestWorkerPool;
import io.questdb.test.tools.TestUtils;
import org.junit.Assert;
import org.junit.Test;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashSet;
import java.util.Set;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * Deterministic regression tests for S5 pure-Java fixes and Item #17 zero-copy IN (subquery) texts:
 * S5-C1 BatchUnnest late-open & MemoryTurns OOM serialization,
 * S5-H2 SubsampleParameters shrinking cadence($1, NULL) reuse + toTop(),
 * S5-H3 BatchMerge.release() cleanup failure without native leak or masking,
 * S5-H4 CircuitBreaker checks in JoinBuildReader, BatchAsofSweep, BatchMarkoutJoin, WindowSlices,
 * S5-L7/L8 SampleByGrid extreme timestamp overflow, SpliceInput MemoryTracker, WindowInput/LatestByKeys/StreamGroups cleanup,
 * Item #17 Zero-copy NativeCursorReader.Texts + per-batch TimeThrottled breaker.
 */
public class BatchS5FixesTest extends AbstractCairoTest {

    @Test
    public void testBatchMergeReleaseCleanupFailure() throws Exception {
        assertMemoryLeak(() -> BatchOperatorWhiteBoxVerifiers.verifyBatchMergeReleaseCleanupFailure(sqlExecutionContext));
    }

    @Test
    public void testCircuitBreakerCancellationAllFourOperators() throws Exception {
        assertMemoryLeak(() -> {
            // Prepare multi-batch tables (> 2,048 rows) to force multiple iterations inside each operator loop.
            execute("CREATE TABLE cb_l (ts TIMESTAMP, k SYMBOL, lv INT) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL");
            execute("CREATE TABLE cb_r (ts TIMESTAMP, k SYMBOL, rv INT) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL");
            execute("INSERT INTO cb_l SELECT ('2024-01-01'::TIMESTAMP + x * 1_000_000L)::TIMESTAMP, 'k' || (x % 7), x::INT FROM long_sequence(8_000)");
            execute("INSERT INTO cb_r SELECT ('2024-01-01'::TIMESTAMP + x * 1_000_000L)::TIMESTAMP, 'k' || (x % 11), x::INT FROM long_sequence(12_000)");

            final String[] queries = {
                    // 1. JoinBuildReader (RIGHT / FULL JOIN emitting unmatched build rows across batches)
                    "SELECT l.lv, r.rv FROM cb_l l FULL JOIN cb_r r ON l.lv = r.rv",
                    // 2. BatchAsofSweep (sorted right subquery ASOF JOIN draining many slave batches)
                    "SELECT l.ts, r.rv FROM cb_l l ASOF JOIN (SELECT ts, k, rv FROM cb_r WHERE rv > 0) r ON (k)",
                    // 3. BatchMarkoutJoin (HORIZON JOIN exercising prepareInput() and emit() across many steps)
                    "SELECT h.timestamp, count(r.rv) FROM cb_l l HORIZON JOIN (SELECT ts, k, rv FROM cb_r WHERE rv > 0) r ON (k) RANGE FROM 0s TO 10s STEP 1s AS h",
                    // 4. WindowSlices (WINDOW JOIN draining multi-batch table slice)
                    "SELECT l.ts, sum(r.rv) FROM cb_l l WINDOW JOIN (SELECT ts, k, rv FROM cb_r WHERE rv > 0) r ON (k) RANGE BETWEEN 60 SECONDS PRECEDING AND CURRENT ROW"
            };

            // Test both pre-cancelled breaker AND delayed breaker (trips after several TimeThrottled checks).
            try (SqlCompiler compiler = engine.getSqlCompiler()) {
                for (String sql : queries) {
                    for (int tripAfter : new int[]{1, 3}) {
                        final CountingCircuitBreaker breaker = new CountingCircuitBreaker(engine, tripAfter);
                        final SqlExecutionContextImpl ctx = new SqlExecutionContextImpl(engine, 1);
                        ctx.with(AllowAllSecurityContext.INSTANCE, null, null).with(breaker);
                        ctx.setQueryEngine(QueryEngine.BATCH);
                        boolean interrupted = false;
                        try (RecordCursorFactory f = compiler.compile(sql, ctx).getRecordCursorFactory();
                             RecordCursor c = f.getCursor(ctx)) {
                            while (c.hasNext()) {
                                // keep draining until breaker trips
                            }
                        } catch (CairoException e) {
                            Assert.assertTrue("expected interruption for " + sql + ", got: " + e.getFlyweightMessage(), e.isInterruption());
                            interrupted = true;
                        }
                        Assert.assertTrue("expected CircuitBreaker cancellation for " + sql + " (tripAfter=" + tripAfter + ")", interrupted);
                    }
                }
            }

            // Verify tables & engine remain completely healthy after cancellations.
            assertBatch("SELECT count() FROM cb_l", "count\n8000\n");
            assertBatch("SELECT count() FROM cb_r", "count\n12000\n");
        });
    }

    @Test
    public void testInSubqueryLiveViewInMemoryStringsNoUaf() throws Exception {
        assertMemoryLeak(() -> {
            setCurrentMicros(0L);
            try {
                execute("CREATE TABLE lv_base (ts TIMESTAMP, k SYMBOL, s STRING) TIMESTAMP(ts) PARTITION BY DAY WAL");
                execute("CREATE TABLE main_lv (id INT, sym SYMBOL CAPACITY 32, str STRING)");
                execute("""
                        INSERT INTO main_lv VALUES
                        (1, 'disk_a', 'disk_a'),
                        (2, 'disk_b', 'disk_b'),
                        (3, 'lead_a', 'lead_a'),
                        (4, 'lead_b', 'lead_b'),
                        (5, 'café', 'café'),
                        (6, 'miss', 'miss'),
                        (7, NULL, NULL)
                        """);
                execute("""
                        CREATE LIVE VIEW lv_str FLUSH EVERY 1s IN MEMORY 30m START FROM NOW AS
                        SELECT ts, k, s, count(*) OVER (PARTITION BY k ORDER BY ts ROWS BETWEEN 100 PRECEDING AND CURRENT ROW) AS rn
                        FROM lv_base
                        """);

                try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                    // Batch 1 flushes to the live view's on-disk table.
                    execute("""
                            INSERT INTO lv_base VALUES
                            ('2026-05-12T00:00:01.000000Z', 'k1', 'disk_a'),
                            ('2026-05-12T00:00:02.000000Z', 'k2', 'disk_b')
                            """);
                    drainWalQueue();
                    while (job.run()) {
                        // flush batch 1
                    }
                    drainWalQueue();

                    // Batch 2 arrives with clock unchanged (inside FLUSH EVERY 1s), staying in the un-flushed in-memory tier.
                    execute("""
                            INSERT INTO lv_base VALUES
                            ('2026-05-12T00:00:03.000000Z', 'k1', 'lead_a'),
                            ('2026-05-12T00:00:04.000000Z', 'k2', 'lead_b'),
                            ('2026-05-12T00:00:05.000000Z', 'k1', 'café')
                            """);
                    drainWalQueue();
                    while (job.run()) {
                        // load batch 2 into in-memory lead
                    }

                    // Verify live view genuinely holds all 5 rows (2 flushed on disk + 3 un-flushed in-memory lead).
                    assertQuery("SELECT count() FROM lv_str").noLeakCheck().noRandomAccess().expectSize().returns("count\n5\n");

                    final AtomicInteger zeroCopyFlag = new AtomicInteger(-1);
                    engine.getBatchTestHooks().setTextSlotZeroCopyObserver(zeroCopyFlag::set);
                    final QueryEngine previousEngine2 = sqlExecutionContext.getQueryEngine();
                    try {
                        // Both computed SYMBOL (direct Rust TextSet) and SYMBOL column over LiveView IN-subquery
                        // (evaluated via SELECT projection to stay on InSymbolCursorFunctionFactory rather than mark join)
                        // MUST copy (observer == 0), never pin disk snapshot for in-memory slot frames!
                        final String expectedStr = """
                                id\tstr
                                1\tdisk_a
                                2\tdisk_b
                                3\tlead_a
                                4\tlead_b
                                5\tcafé
                                """;
                        final String expectedSym = """
                                id\tsym
                                1\tdisk_a
                                2\tdisk_b
                                3\tlead_a
                                4\tlead_b
                                5\tcafé
                                """;
                        final String[][] lvCases = {
                                {"SELECT id, str FROM (SELECT id, str, str::SYMBOL IN (SELECT s FROM lv_str) matched FROM main_lv) WHERE matched ORDER BY id", expectedStr},
                                {"SELECT id, sym FROM (SELECT id, sym, sym IN (SELECT s FROM lv_str) matched FROM main_lv) WHERE matched ORDER BY id", expectedSym}
                        };
                        for (String[] tc : lvCases) {
                            zeroCopyFlag.set(-1);
                            assertBatch(tc[0], tc[1]);
                            Assert.assertEquals("LiveView subquery must NOT pin disk snapshot for in-memory slot frames: " + tc[0],
                                    0, zeroCopyFlag.get());
                        }

                        // Keep outer cursor open after reading row 0 while refreshing and dropping the live view:
                        // must NOT UAF the LiveViewInMemoryTier slot buffer!
                        final String sql = "SELECT id, sym FROM (SELECT id, sym, sym IN (SELECT s FROM lv_str) matched FROM main_lv) WHERE matched ORDER BY id";
                        final StringSink actual = new StringSink();
                        final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
                        sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
                        zeroCopyFlag.set(-1);
                        try (RecordCursorFactory bf = select(sql); RecordCursor bc = bf.getCursor(sqlExecutionContext)) {
                            CursorPrinter.println(bf.getMetadata(), actual);
                            Assert.assertTrue(bc.hasNext());
                            CursorPrinter.println(bc.getRecord(), bf.getMetadata(), actual);
                            Assert.assertEquals("LiveView subquery must copy into ColumnBuffer", 0, zeroCopyFlag.get());

                            // Mutate, refresh, and drop the live view while the outer cursor still holds its slot value.
                            execute("INSERT INTO lv_base VALUES ('2026-05-12T00:00:06.000000Z', 'k1', 'lead_after')");
                            drainWalQueue();
                            while (job.run()) {
                                // advance live view slot
                            }
                            execute("DROP LIVE VIEW lv_str");

                            while (bc.hasNext()) {
                                CursorPrinter.println(bc.getRecord(), bf.getMetadata(), actual);
                            }
                        } finally {
                            sqlExecutionContext.setQueryEngine(previousEngine);
                        }
                        TestUtils.assertEquals("outer cursor after live view drop", expectedSym, actual);
                    } finally {
                        engine.getBatchTestHooks().setTextSlotZeroCopyObserver(null);
                        sqlExecutionContext.setQueryEngine(previousEngine2);
                    }
                }
            } finally {
                setCurrentMicros(-1L);
            }
        });
    }

    @Test
    public void testInSubqueryTextsZeroCopyAndEdgeCases() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE main_t (ts TIMESTAMP, id INT, sym SYMBOL CAPACITY 64, str_col STRING, vch_col VARCHAR) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL");
            execute("""
                    INSERT INTO main_t
                    SELECT ('2024-01-01'::TIMESTAMP + x * 1_000_000L)::TIMESTAMP,
                           x::INT,
                           CASE
                               WHEN x % 10 = 0 THEN NULL
                               WHEN x % 10 = 1 THEN ''
                               WHEN x % 10 = 2 THEN 'café'
                               WHEN x % 10 = 3 THEN '🚀rocket'
                               ELSE 's' || (x % 25)
                           END,
                           CASE
                               WHEN x % 10 = 0 THEN NULL
                               WHEN x % 10 = 1 THEN ''
                               WHEN x % 10 = 2 THEN 'café'
                               WHEN x % 10 = 3 THEN '🚀rocket'
                               ELSE 's' || (x % 25)
                           END,
                           CASE
                               WHEN x % 10 = 0 THEN NULL
                               WHEN x % 10 = 1 THEN ''
                               WHEN x % 10 = 2 THEN 'café'
                               WHEN x % 10 = 3 THEN '🚀rocket'
                               ELSE 's' || (x % 25)
                           END
                    FROM long_sequence(500)
                    """);

            // Small single-frame STRING lookup table (hits DriverSegment.SingleFrame!)
            execute("CREATE TABLE small_str (s STRING, k INT)");
            execute("INSERT INTO small_str VALUES ('s4', 1), ('s5', 2), ('café', 3), ('🚀rocket', 4), ('', 5)");

            // Small single-frame STRING table containing NULL
            execute("CREATE TABLE small_str_null (s STRING)");
            execute("INSERT INTO small_str_null VALUES ('s4'), (NULL), ('café')");

            // Empty STRING, VARCHAR, SYMBOL tables
            execute("CREATE TABLE empty_str (s STRING)");
            execute("CREATE TABLE empty_vch (s VARCHAR)");
            execute("CREATE TABLE empty_sym (s SYMBOL)");

            // Table with newly added LAYOUT_ABSENT STRING column
            execute("CREATE TABLE absent_str (id INT)");
            execute("INSERT INTO absent_str SELECT x::INT FROM long_sequence(10)");
            execute("ALTER TABLE absent_str ADD COLUMN s STRING");

            // Multi-batch (> 2,048 rows) STRING, VARCHAR, and SYMBOL tables
            execute("CREATE TABLE big_str (s STRING)");
            execute("INSERT INTO big_str SELECT CASE WHEN x = 3000 THEN 'café' WHEN x = 4000 THEN '🚀rocket' ELSE 's' || (x % 15) END FROM long_sequence(4_500)");
            execute("CREATE TABLE big_vch (s VARCHAR)");
            execute("INSERT INTO big_vch SELECT CASE WHEN x = 1 THEN NULL WHEN x = 2 THEN '' WHEN x = 3000 THEN 'café' WHEN x = 4000 THEN '🚀rocket' ELSE 's' || (x % 15) END FROM long_sequence(4_500)");
            execute("CREATE TABLE big_sym (s SYMBOL CAPACITY 64)");
            execute("INSERT INTO big_sym SELECT CASE WHEN x = 1 THEN NULL WHEN x = 3000 THEN 'café' ELSE 's' || (x % 15) END FROM long_sequence(4_500)");

            final Set<String> smallStrSet = textSet("s4", "s5", "café", "🚀rocket", "");
            final Set<String> smallStrNullSet = textSet("s4", null, "café");
            final Set<String> smallStrTop3Desc = textSet("🚀rocket", "s5", "s4");
            final Set<String> seq10Set = textSet("s1", "s2", "s3", "s4", "s5", "s6", "s7", "s8", "s9", "s10");
            final Set<String> s4OnlySet = textSet("s4");
            final Set<String> nullOnlySet = textSet((String) null);
            final Set<String> emptySet = textSet();
            final Set<String> smallStrKgt1 = textSet("s5", "café", "🚀rocket", "");
            final Set<String> bigStrSet = bigStrLimitSet(4_500);
            final Set<String> absentUnionSmallSet = textSet(null, "s4", "s5", "café", "🚀rocket", "");
            final Set<String> bigVchLimit10 = textSet("", "s3", "s4", "s5", "s6", "s7", "s8", "s9", "s10", "s11");
            final Set<String> bigVchSet = new HashSet<>(bigStrSet);
            bigVchSet.add(null);
            bigVchSet.add("");
            final Set<String> bigSymLimit10 = textSet(null, "s2", "s3", "s4", "s5", "s6", "s7", "s8", "s9", "s10");
            final Set<String> bigSymSet = new HashSet<>(bigStrSet);
            bigSymSet.remove("🚀rocket");
            bigSymSet.add(null);

            final AtomicInteger zeroCopyFlag = new AtomicInteger(-1);
            final String previousReadMode = configuration.getBatchReadMode().getName();
            // Pin mmap read mode because these assertions verify SingleFrame and multi-batch native mmap zero-copy.
            setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_MODE, "mmap");
            engine.getBatchTestHooks().setTextSlotZeroCopyObserver(zeroCopyFlag::set);
            final QueryEngine previousEngine2 = sqlExecutionContext.getQueryEngine();
            try {
                // 1. Single-frame STRING table -> ZERO-COPY (observer == 1, no ColumnBuffer opened)!
                //    Evaluating IN in a SELECT projection keeps unindexed sym IN/NOT IN on InSymbolCursorFunctionFactory
                //    instead of Hash Semi/Anti or Mark Join.
                zeroCopyFlag.set(-1);
                assertBatch("SELECT id, sym FROM (SELECT id, sym, sym IN (SELECT s FROM small_str) matched FROM main_t) WHERE matched ORDER BY id",
                        expectedMainT("sym", smallStrSet, false));
                Assert.assertEquals("SingleFrame STRING subquery must use zero-copy path", 1, zeroCopyFlag.get());

                // 2. Single-batch STRING with NULL -> ZERO-COPY!
                zeroCopyFlag.set(-1);
                assertBatch("SELECT id, sym FROM (SELECT id, sym, sym IN (SELECT s FROM small_str_null) matched FROM main_t) WHERE matched ORDER BY id",
                        expectedMainT("sym", smallStrNullSet, false));
                Assert.assertEquals("SingleFrame STRING subquery with NULL must use zero-copy path", 1, zeroCopyFlag.get());

                // 3. NOT IN with single-batch STRING + NULL -> ZERO-COPY!
                zeroCopyFlag.set(-1);
                assertBatch("SELECT id, sym FROM (SELECT id, sym, sym IN (SELECT s FROM small_str_null) matched FROM main_t) WHERE NOT matched ORDER BY id",
                        expectedMainT("sym", smallStrNullSet, true));
                Assert.assertEquals("NOT IN SingleFrame STRING must use zero-copy path", 1, zeroCopyFlag.get());

                // 4. Non-SingleFrame single-batch STRING (ORDER BY + LIMIT, DISTINCT, computed, smallDataShared) -> ZERO-COPY!
                final Object[][] singleBatchCases = {
                        {"SELECT id, sym FROM (SELECT id, sym, sym IN (SELECT s FROM small_str ORDER BY s DESC LIMIT 3) matched FROM main_t) WHERE matched ORDER BY id", smallStrTop3Desc},
                        {"SELECT id, sym FROM (SELECT id, sym, sym IN (SELECT DISTINCT s FROM small_str) matched FROM main_t) WHERE matched ORDER BY id", smallStrSet},
                        {"SELECT id, sym FROM (SELECT id, sym, sym IN (SELECT 's' || x FROM long_sequence(10)) matched FROM main_t) WHERE matched ORDER BY id", seq10Set},
                        {"SELECT id, sym FROM (SELECT id, sym, sym IN (SELECT 's4' FROM long_sequence(50)) matched FROM main_t) WHERE matched ORDER BY id", s4OnlySet},
                        {"SELECT id, sym FROM (SELECT id, sym, sym IN (SELECT s FROM absent_str) matched FROM main_t) WHERE matched ORDER BY id", nullOnlySet},
                        {"SELECT id, sym FROM (SELECT id, sym, sym IN (SELECT NULL FROM long_sequence(5)) matched FROM main_t) WHERE matched ORDER BY id", nullOnlySet},
                        {"SELECT id, sym FROM (SELECT id, sym, sym IN (SELECT s FROM empty_str) matched FROM main_t) WHERE matched ORDER BY id", emptySet},
                        {"SELECT id, sym FROM (SELECT id, sym, sym IN (SELECT s FROM empty_vch) matched FROM main_t) WHERE matched ORDER BY id", emptySet},
                        {"SELECT id, sym FROM (SELECT id, sym, sym IN (SELECT s FROM empty_sym) matched FROM main_t) WHERE matched ORDER BY id", emptySet},
                        {"SELECT id, sym FROM (SELECT id, sym, sym IN (SELECT NULL FROM long_sequence(0)) matched FROM main_t) WHERE matched ORDER BY id", emptySet}
                };
                for (Object[] tc : singleBatchCases) {
                    final String sql = (String) tc[0];
                    @SuppressWarnings("unchecked")
                    final Set<String> set = (Set<String>) tc[1];
                    zeroCopyFlag.set(-1);
                    assertBatch(sql, expectedMainT("sym", set, false));
                    Assert.assertEquals("Expected zero-copy path for: " + sql, 1, zeroCopyFlag.get());
                }

                // Also test SingleFrame disabled via smallDataShared=true (MorselSource + SnapshotPages + BatchFilter mappingOwner -> ZERO-COPY!)
                engine.getBatchTestHooks().setSmallDataShared(true);
                try {
                    zeroCopyFlag.set(-1);
                    assertBatch("SELECT id, sym FROM (SELECT id, sym, sym IN (SELECT s FROM small_str WHERE k > 1) matched FROM main_t) WHERE matched ORDER BY id",
                            expectedMainT("sym", smallStrKgt1, false));
                    Assert.assertEquals("Filtered non-SingleFrame STRING subquery must use zero-copy path", 1, zeroCopyFlag.get());

                    zeroCopyFlag.set(-1);
                    assertBatch("SELECT id, str_col FROM (SELECT id, str_col, str_col::SYMBOL IN (SELECT s FROM small_str WHERE k > 1) matched FROM main_t) WHERE matched ORDER BY id",
                            expectedMainT("str_col", smallStrKgt1, false));
                    Assert.assertEquals("Filtered non-SingleFrame STRING subquery (TextSet) must use zero-copy path", 1, zeroCopyFlag.get());
                } finally {
                    engine.getBatchTestHooks().setSmallDataShared(false);
                }

                // 4b. Direct Rust TextSet zero-copy coverage: non-column SYMBOL expressions in SELECT projection stay as
                //     InSymbolCursorFunctionFactory (no SEMI/mark join rewrite) with symbol == -1 (no SymbolLookups), so
                //     Rust TextSet reads SlotValue.view directly across SingleFrame, NOT IN, constant, absent, NULL, and empty.
                final String[][] textSetCases = {
                        {"SELECT id, str_col FROM (SELECT id, str_col, str_col::SYMBOL IN (SELECT s FROM small_str) matched FROM main_t) WHERE matched ORDER BY id", expectedMainT("str_col", smallStrSet, false)},
                        {"SELECT id, str_col FROM (SELECT id, str_col, str_col::SYMBOL IN (SELECT s FROM small_str_null) matched FROM main_t) WHERE NOT matched ORDER BY id", expectedMainT("str_col", smallStrNullSet, true)},
                        {"SELECT id, vch_col FROM (SELECT id, vch_col, vch_col::SYMBOL IN (SELECT s FROM small_str) matched FROM main_t) WHERE matched ORDER BY id", expectedMainT("vch_col", smallStrSet, false)},
                        {"SELECT id, str_col::SYMBOL IN (SELECT s FROM small_str) matched FROM main_t ORDER BY id", expectedMainTMatched(smallStrSet)},
                        {"SELECT id, str_col FROM (SELECT id, str_col, str_col::SYMBOL IN (SELECT 's4' FROM long_sequence(50)) matched FROM main_t) WHERE matched ORDER BY id", expectedMainT("str_col", s4OnlySet, false)},
                        {"SELECT id, str_col FROM (SELECT id, str_col, str_col::SYMBOL IN (SELECT s FROM absent_str) matched FROM main_t) WHERE matched ORDER BY id", expectedMainT("str_col", nullOnlySet, false)},
                        {"SELECT id, str_col FROM (SELECT id, str_col, str_col::SYMBOL IN (SELECT NULL FROM long_sequence(5)) matched FROM main_t) WHERE matched ORDER BY id", expectedMainT("str_col", nullOnlySet, false)},
                        {"SELECT id, str_col FROM (SELECT id, str_col, str_col::SYMBOL IN (SELECT s FROM empty_str) matched FROM main_t) WHERE matched ORDER BY id", expectedMainT("str_col", emptySet, false)},
                        {"SELECT id, vch_col FROM (SELECT id, vch_col, vch_col::SYMBOL IN (SELECT s FROM empty_str) matched FROM main_t) WHERE matched ORDER BY id", expectedMainT("vch_col", emptySet, false)}
                };
                for (String[] tc : textSetCases) {
                    zeroCopyFlag.set(-1);
                    assertBatch(tc[0], tc[1]);
                    Assert.assertEquals("Expected zero-copy TextSet path for: " + tc[0], 1, zeroCopyFlag.get());
                }

                // 5. Multi-batch (> 2,048 rows) native mmap STRING -> multi-chunk zero-copy (observer == 1), exact expected output!
                zeroCopyFlag.set(-1);
                assertBatch("SELECT id, sym FROM (SELECT id, sym, sym IN (SELECT s FROM big_str) matched FROM main_t) WHERE matched ORDER BY id",
                        expectedMainT("sym", bigStrSet, false));
                Assert.assertEquals("Multi-batch native mmap STRING subquery must use multi-chunk zero-copy path", 1, zeroCopyFlag.get());

                // 6. Multi-batch starting with LAYOUT_ABSENT batch 1 followed by LAYOUT_STRING batch 2!
                assertBatch("SELECT id, sym FROM (SELECT id, sym, sym IN (SELECT s FROM absent_str UNION ALL SELECT s FROM small_str) matched FROM main_t) WHERE matched ORDER BY id",
                        expectedMainT("sym", absentUnionSmallSet, false));

                // 7. Single-batch & multi-batch VARCHAR and SYMBOL subqueries -> exact expected outputs!
                assertBatch("SELECT id, sym FROM (SELECT id, sym, sym IN (SELECT 's4'::SYMBOL FROM long_sequence(5)) matched FROM main_t) WHERE matched ORDER BY id",
                        expectedMainT("sym", s4OnlySet, false));
                assertBatch("SELECT id, sym FROM (SELECT id, sym, sym IN (SELECT s FROM big_vch WHERE s IS NOT NULL LIMIT 10) matched FROM main_t) WHERE matched ORDER BY id",
                        expectedMainT("sym", bigVchLimit10, false));
                assertBatch("SELECT id, sym FROM (SELECT id, sym, sym IN (SELECT s FROM big_vch) matched FROM main_t) WHERE matched ORDER BY id",
                        expectedMainT("sym", bigVchSet, false));
                assertBatch("SELECT id, sym FROM (SELECT id, sym, sym IN (SELECT s FROM big_sym LIMIT 10) matched FROM main_t) WHERE matched ORDER BY id",
                        expectedMainT("sym", bigSymLimit10, false));
                assertBatch("SELECT id, sym FROM (SELECT id, sym, sym IN (SELECT s FROM big_sym) matched FROM main_t) WHERE matched ORDER BY id",
                        expectedMainT("sym", bigSymSet, false));

                // 8. Pooled factory reuse across single-batch zero-copy -> multi-batch -> single-batch zero-copy -> empty!
                final String reuseSql = "SELECT count() FROM (SELECT sym IN (SELECT s FROM big_str LIMIT $1) matched FROM main_t) WHERE matched";
                final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
                sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
                bindVariableService.clear();
                bindVariableService.setLong(0, 10);
                try (RecordCursorFactory pooled = select(reuseSql)) {
                    for (long[] pair : new long[][]{{10, 1}, {4000, 1}, {5, 1}, {0, 1}, {3500, 1}}) {
                        bindVariableService.clear();
                        bindVariableService.setLong(0, pair[0]);
                        final String expected = "count\n" + expectedMainTCount(bigStrLimitSet((int) pair[0])) + "\n";
                        zeroCopyFlag.set(-1);
                        final StringSink actual = new StringSink();
                        try (RecordCursor bc = pooled.getCursor(sqlExecutionContext)) {
                            CursorPrinter.println(bc, pooled.getMetadata(), actual);
                        }
                        TestUtils.assertEquals("reuse LIMIT=" + pair[0], expected, actual);
                        Assert.assertEquals("zero-copy mode for LIMIT=" + pair[0], (int) pair[1], zeroCopyFlag.get());
                    }
                } finally {
                    bindVariableService.clear();
                    sqlExecutionContext.setQueryEngine(previousEngine);
                }

                // 9. PendingInjection WAL-suspend before batch 1 AND between batch 1 & batch 2 (while batch 1 is pinned!),
                //    plus aborting mid-suspend to verify zero pinned-owner leaks!
                final AtomicInteger suspends = new AtomicInteger();
                final AtomicBoolean shouldSuspend = new AtomicBoolean(true);
                engine.getBatchTestHooks().setPendingInjection((pipeline, sink, stage) -> {
                    if (shouldSuspend.get() && suspends.incrementAndGet() <= 4) {
                        sink.accept(new TaskWait() {
                            @Override
                            public void arm(Runnable wake) {
                                wake.run();
                            }

                            @Override
                            public void close() {
                            }

                            @Override
                            public int getReason() {
                                return FiberWaitCoordinator.REASON_PROGRESS;
                            }
                        });
                        throw QueryPendingException.INSTANCE;
                    }
                });
                try {
                    // Single-batch zero-copy with suspend/resume.
                    suspends.set(0);
                    assertBatch("SELECT id, sym FROM (SELECT id, sym, sym IN (SELECT s FROM small_str) matched FROM main_t) WHERE matched ORDER BY id",
                            expectedMainT("sym", smallStrSet, false));
                    // Multi-batch spill with suspend/resume between batch 1 peek and batch 2!
                    suspends.set(0);
                    assertBatch("SELECT id, sym FROM (SELECT id, sym, sym IN (SELECT s FROM big_str) matched FROM main_t) WHERE matched ORDER BY id",
                            expectedMainT("sym", bigStrSet, false));
                } finally {
                    shouldSuspend.set(false);
                    engine.getBatchTestHooks().setPendingInjection(null);
                }

                // 9b. Deterministic mid-suspend abort while isFirstBatchPinned == true (on batch-2 peek):
                //     batch 1 is pulled & pinned (SnapshotPages + mappingOwner); on the 2nd source read (batch-2 peek),
                //     PendingInjection suspends and TaskWait.arm() trips the circuit breaker so resume aborts inside
                //     `if (isFirstBatchPinned)` -> SlotValue.end() -> releaseState() -> unpinAll() with zero leak!
                final AtomicBooleanCircuitBreaker abortBreaker = new AtomicBooleanCircuitBreaker(engine);
                final SqlExecutionContextImpl abortCtx = new SqlExecutionContextImpl(engine, 1);
                abortCtx.with(AllowAllSecurityContext.INSTANCE, null, null).with(abortBreaker);
                final AtomicInteger sourceReads = new AtomicInteger();
                final AtomicBoolean armedAbortWait = new AtomicBoolean();
                engine.getBatchTestHooks().setSmallDataShared(true);
                engine.getBatchTestHooks().setPendingInjection((pipeline, sink, stage) -> {
                    if (stage == -1 && sourceReads.incrementAndGet() == 2) {
                        sink.accept(new TaskWait() {
                            @Override
                            public void arm(Runnable wake) {
                                armedAbortWait.set(true);
                                abortBreaker.cancel();
                                wake.run();
                            }

                            @Override
                            public void close() {
                            }

                            @Override
                            public int getReason() {
                                return FiberWaitCoordinator.REASON_PROGRESS;
                            }
                        });
                        throw QueryPendingException.INSTANCE;
                    }
                });
                try (SqlCompiler compiler = engine.getSqlCompiler()) {
                    abortCtx.setQueryEngine(QueryEngine.BATCH);
                    final String abortSql = "SELECT id, sym FROM (SELECT id, sym, sym IN (SELECT s FROM big_str) matched FROM main_t) WHERE matched ORDER BY id";
                    try (RecordCursorFactory pooled = compiler.compile(abortSql, abortCtx).getRecordCursorFactory()) {
                        boolean aborted = false;
                        try (RecordCursor c = pooled.getCursor(abortCtx)) {
                            while (c.hasNext()) {
                                // aborts on resume while batch 1 is pinned
                            }
                        } catch (CairoException e) {
                            Assert.assertTrue(e.isInterruption());
                            aborted = true;
                        }
                        Assert.assertTrue("expected suspend on batch-2 peek with batch 1 pinned", armedAbortWait.get());
                        Assert.assertTrue("expected cancellation abort on resume while isFirstBatchPinned", aborted);

                        // Pooled factory must recover cleanly after aborting with pinned batch 1.
                        engine.getBatchTestHooks().setPendingInjection(null);
                        abortBreaker.reset();
                        final String expected = expectedMainT("sym", bigStrSet, false);
                        final StringSink actual = new StringSink();
                        try (RecordCursor bc = pooled.getCursor(abortCtx)) {
                            CursorPrinter.println(bc, pooled.getMetadata(), actual);
                        }
                        TestUtils.assertEquals("pooled factory recovery after mid-suspend pinned abort", expected, actual);
                    }
                } finally {
                    engine.getBatchTestHooks().setPendingInjection(null);
                    engine.getBatchTestHooks().setSmallDataShared(false);
                }

                // 10. CircuitBreaker interruption during multi-batch IN subquery drain.
                final CountingCircuitBreaker breaker = new CountingCircuitBreaker(engine, 2);
                final SqlExecutionContextImpl cancelCtx = new SqlExecutionContextImpl(engine, 1);
                cancelCtx.with(AllowAllSecurityContext.INSTANCE, null, null).with(breaker);
                cancelCtx.setQueryEngine(QueryEngine.BATCH);
                boolean interrupted = false;
                try (SqlCompiler compiler = engine.getSqlCompiler();
                     RecordCursorFactory f = compiler.compile("SELECT id FROM (SELECT id, sym IN (SELECT s FROM big_str) matched FROM main_t) WHERE matched", cancelCtx).getRecordCursorFactory();
                     RecordCursor c = f.getCursor(cancelCtx)) {
                    while (c.hasNext()) {
                        // drain until interrupted
                    }
                } catch (CairoException e) {
                    Assert.assertTrue(e.isInterruption());
                    interrupted = true;
                }
                Assert.assertTrue("expected CircuitBreaker interruption in multi-batch IN subquery", interrupted);
            } finally {
                setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_MODE, previousReadMode);
                engine.getBatchTestHooks().setTextSlotZeroCopyObserver(null);
                sqlExecutionContext.setQueryEngine(previousEngine2);
            }
        });
    }

    @Test
    public void testSampleByExtremeTimestampsAndCleanupSymmetries() throws Exception {
        assertMemoryLeak(() -> {
            // 1. SampleByGrid extreme timestamp overflow guards (S5-L7) across micro & nano timestamps + TZ + OFFSET.
            execute("CREATE TABLE sb_micro (ts TIMESTAMP, v LONG) TIMESTAMP(ts) PARTITION BY YEAR BYPASS WAL");
            execute("INSERT INTO sb_micro VALUES ('2024-01-01T00:00:00.000000Z', 1)");
            execute("CREATE TABLE sb_nano (ts TIMESTAMP_NS, v LONG) TIMESTAMP(ts) PARTITION BY YEAR BYPASS WAL");
            execute("INSERT INTO sb_nano VALUES ('2024-01-01T00:00:00.000000000Z', 1)");

            // Each FROM..TO window excludes the single 2024-01-01 data row, leaving 1 FILL(0) bucket anchored at
            // local (FROM + OFFSET) converted to UTC (for Europe/Berlin in Jan 294247, CET offset is +01:00).
            final String[][] extremeCases = {
                    // Near Long.MAX_VALUE with positive TZ / OFFSET that would wrap signed long without shiftWithinRange
                    {
                            "SELECT ts, count() FROM sb_micro SAMPLE BY 1d FROM (9223372036854775807L - 86_400_000_000L)::TIMESTAMP TO 9223372036854775807L::TIMESTAMP FILL(0) ALIGN TO CALENDAR TIME ZONE '+05:00' WITH OFFSET '02:00'",
                            singleFilledBucket(false, 9223372036854775807L - 97_200_000_000L)
                    },
                    {
                            "SELECT ts, count() FROM sb_micro SAMPLE BY 1d FROM (9223372036854775807L - 86_400_000_000L)::TIMESTAMP TO 9223372036854775807L::TIMESTAMP FILL(0) ALIGN TO CALENDAR TIME ZONE 'Europe/Berlin'",
                            singleFilledBucket(false, 9223372036854775807L - 90_000_000_000L)
                    },
                    // Near Long.MIN_VALUE + 1 with negative TZ / OFFSET
                    {
                            "SELECT ts, count() FROM sb_micro SAMPLE BY 1d FROM (-9223372036854775807L)::TIMESTAMP TO (-9223372036854775807L + 86_400_000_000L)::TIMESTAMP FILL(0) ALIGN TO CALENDAR TIME ZONE '-05:00' WITH OFFSET '02:00'",
                            singleFilledBucket(false, -9223372036854775807L + 25_200_000_000L)
                    },
                    // Nano extreme timestamps
                    {
                            "SELECT ts, count() FROM sb_nano SAMPLE BY 1d FROM (9223372036854775807L - 86_400_000_000_000L)::TIMESTAMP_NS TO 9223372036854775807L::TIMESTAMP_NS FILL(0) ALIGN TO CALENDAR TIME ZONE '+05:00' WITH OFFSET '02:00'",
                            singleFilledBucket(true, 9223372036854775807L - 97_200_000_000_000L)
                    }
            };
            for (String[] tc : extremeCases) {
                assertBatch(tc[0], tc[1]);
            }

            // 2. SpliceInput passes execution MemoryTracker (S5-L8) -- bounded execution under query memory limit without leak.
            execute("CREATE TABLE sp_l (ts TIMESTAMP, lv LONG) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL");
            execute("CREATE TABLE sp_r (ts TIMESTAMP, rv LONG) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL");
            execute("INSERT INTO sp_l SELECT ('2024-01-01'::TIMESTAMP + x * 60_000_000L)::TIMESTAMP, x FROM long_sequence(500)");
            execute("INSERT INTO sp_r SELECT ('2024-01-01'::TIMESTAMP + x * 60_000_000L)::TIMESTAMP, x * 2 FROM long_sequence(500)");
            setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 64L << 20);
            final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            try (RecordCursorFactory f = select("SELECT l.ts, l.lv, r.rv FROM sp_l l SPLICE JOIN sp_r r");
                 RecordCursor c = f.getCursor(sqlExecutionContext)) {
                int rows = 0;
                while (c.hasNext()) {
                    rows++;
                }
                Assert.assertEquals(500, rows);
            } finally {
                setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 0);
                sqlExecutionContext.setQueryEngine(previousEngine);
            }

            // 3. WindowInput Reader.close() early termination without leak (S5-L8).
            execute("CREATE TABLE win_t (ts TIMESTAMP, k SYMBOL, v LONG) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL");
            execute("INSERT INTO win_t SELECT ('2024-01-01'::TIMESTAMP + x * 1_000_000L)::TIMESTAMP, 'k' || (x % 5), x FROM long_sequence(5_000)");
            final QueryEngine previousEngine2 = sqlExecutionContext.getQueryEngine();
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            try (RecordCursorFactory f = select("SELECT ts, k, sum(v) OVER (PARTITION BY k ORDER BY ts) FROM win_t");
                 RecordCursor c = f.getCursor(sqlExecutionContext)) {
                Assert.assertTrue(c.hasNext());
                // Close after 1 row to verify WindowInput.Reader.close() releases rows cleanly.
            } finally {
                sqlExecutionContext.setQueryEngine(previousEngine2);
            }

            // 4. LatestByKeys.release() calls cursorClosed() on listed values (S5-L8).
            final AtomicInteger latestInit = new AtomicInteger();
            final AtomicInteger latestClose = new AtomicInteger();
            final FunctionFactory trackedStrFactory = new FunctionFactory() {
                @Override
                public String getSignature() {
                    return "tracked_sym(S)";
                }

                @Override
                public boolean isRuntimeConstant() {
                    return true;
                }

                @Override
                public Function newInstance(
                        int position,
                        ObjList<Function> args,
                        IntList argPositions,
                        CairoConfiguration configuration,
                        SqlExecutionContext sqlExecutionContext
                ) {
                    final Function arg = args.getQuick(0);
                    return new StrFunction() {
                        private CharSequence val;

                        @Override
                        public void cursorClosed() {
                            latestClose.incrementAndGet();
                            arg.cursorClosed();
                        }

                        @Override
                        public CharSequence getStrA(Record rec) {
                            return val;
                        }

                        @Override
                        public CharSequence getStrB(Record rec) {
                            return val;
                        }

                        @Override
                        public void init(SymbolTableSource symbolTableSource, SqlExecutionContext executionContext) throws SqlException {
                            arg.init(symbolTableSource, executionContext);
                            val = arg.getStrA(null);
                            latestInit.incrementAndGet();
                        }

                        @Override
                        public boolean isNonDeterministic() {
                            return arg.isNonDeterministic();
                        }

                        @Override
                        public boolean isRuntimeConstant() {
                            return true;
                        }

                        @Override
                        public boolean isStableWithinExecution() {
                            return true;
                        }
                    };
                }
            };
            try (CairoEngine customEngine = new CairoEngine(configuration) {
                @Override
                public Iterable<FunctionFactory> getFunctionFactories() {
                    final ArrayList<FunctionFactory> list = new ArrayList<>();
                    for (FunctionFactory f : super.getFunctionFactories()) {
                        list.add(f);
                    }
                    list.add(trackedStrFactory);
                    return list;
                }
            }) {
                final SqlExecutionContextImpl ctx = new SqlExecutionContextImpl(customEngine, 1);
                ctx.with(AllowAllSecurityContext.INSTANCE, null, null);
                try (SqlCompiler compiler = customEngine.getSqlCompiler()) {
                    customEngine.execute("CREATE TABLE lat_t (ts TIMESTAMP, sym SYMBOL CAPACITY 32 INDEX, v LONG) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL", ctx);
                    customEngine.execute("INSERT INTO lat_t SELECT ('2024-01-01'::TIMESTAMP + x * 1_000_000L)::TIMESTAMP, 'k' || (x % 5), x FROM long_sequence(50)", ctx);
                    ctx.setQueryEngine(QueryEngine.BATCH);
                    final String sql = "SELECT ts, sym, v FROM lat_t WHERE sym IN (tracked_sym('k1'), tracked_sym('k3')) LATEST ON ts PARTITION BY sym";
                    try (RecordCursorFactory f = compiler.compile(sql, ctx).getRecordCursorFactory()) {
                        for (int run = 0; run < 2; run++) {
                            try (RecordCursor c = f.getCursor(ctx)) {
                                int rows = 0;
                                while (c.hasNext()) {
                                    rows++;
                                }
                                Assert.assertEquals(2, rows);
                            }
                        }
                    }
                    Assert.assertTrue("expected tracked_sym init calls", latestInit.get() > 0);
                    Assert.assertEquals("LatestByKeys must invoke cursorClosed() symmetrically", latestInit.get(), latestClose.get());
                }
            }
        });
    }

    @Test
    public void testSubsampleCadenceFactoryReuseWithShrinkingBindStride() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE sub_t (ts TIMESTAMP, i INT) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL");
            execute("INSERT INTO sub_t SELECT ('2024-01-01'::TIMESTAMP + (x - 1) * 1_000_000L)::TIMESTAMP, x::INT FROM long_sequence(100)");

            // Find a deterministic Rnd seed whose first nextInt(20) is >= 3, so that caching drawnOffset would
            // produce offset >= 3 when stride later shrinks to 3 or 2 (out-of-range offset bug S5-H2!).
            long seed0 = 1L;
            final long seed1 = 997L;
            while (new Rnd(seed0, seed1).nextInt(20) < 3) {
                seed0++;
            }

            final Rnd previousRandom = sqlExecutionContext.getRandom();
            final Rnd testRandom = new Rnd(seed0, seed1);
            sqlExecutionContext.setRandom(testRandom);
            final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);

            final String sql = "SELECT ts, i FROM sub_t SUBSAMPLE cadence($1, NULL)";
            bindVariableService.clear();
            bindVariableService.setLong(0, 20);
            try (RecordCursorFactory factory = select(sql)) {
                // Execution 1: stride = 20 -> cadence keeps ordinal 0 first, then stride + offset, 2*stride + offset, ..., last.
                // Verify offset >= 3 (confirms our test reliably triggers the old cached drawnOffset bug!).
                final IntList run20First = readInts(factory, 1);
                final int firstOffset20 = run20First.getQuick(1) - 1 - 20;
                Assert.assertTrue("expected first cadence(20, NULL) offset >= 3, got " + firstOffset20, firstOffset20 >= 3 && firstOffset20 < 20);
                assertCadenceRows(run20First, 20, firstOffset20, 100);

                // Execution 2 on SAME compiled factory: shrink stride to 3 -> offset MUST be freshly drawn in [0, 3)!
                bindVariableService.clear();
                bindVariableService.setLong(0, 3);
                final IntList run3First = new IntList();
                final IntList run3ToTop = new IntList();
                try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                    while (cursor.hasNext()) {
                        run3First.add(cursor.getRecord().getInt(1));
                    }
                    // cursor.toTop() must rewindRandom() and emit the EXACT same rows!
                    cursor.toTop();
                    while (cursor.hasNext()) {
                        run3ToTop.add(cursor.getRecord().getInt(1));
                    }
                }
                final int offset3 = run3First.getQuick(1) - 1 - 3;
                Assert.assertTrue("stride=3 offset must be in [0, 3), got " + offset3, offset3 >= 0 && offset3 < 3);
                assertCadenceRows(run3First, 3, offset3, 100);
                Assert.assertEquals(run3First, run3ToTop);

                // Execution 3 on SAME compiled factory: shrink stride to 2 -> offset MUST be freshly drawn in [0, 2)!
                bindVariableService.clear();
                bindVariableService.setLong(0, 2);
                final IntList run2 = readInts(factory, 1);
                final int offset2 = run2.getQuick(1) - 1 - 2;
                Assert.assertTrue("stride=2 offset must be in [0, 2), got " + offset2, offset2 >= 0 && offset2 < 2);
                assertCadenceRows(run2, 2, offset2, 100);
            } finally {
                bindVariableService.clear();
                sqlExecutionContext.setRandom(previousRandom);
                sqlExecutionContext.setQueryEngine(previousEngine);
            }
        });
    }

    @Test
    public void testUnnestLateOpenAndMemoryTurnsOomNoDeadlock() throws Exception {
        // 1. White-box latch-synchronized verification that late MemoryTurns.open() never resets active OOM state.
        BatchWhiteBoxVerifiers.verifyMemoryTurnsConcurrentOpenNoReset(sqlExecutionContext);

        // 2. End-to-end 4-worker parallel BatchUnnest with LIMIT, ORDER BY, GROUP BY under tight memory limit.
        assertMemoryLeak(() -> TestUtils.execute(
                new TestWorkerPool("s5-c1-unnest", 4, Metrics.DISABLED, WorkerPoolMode.FIBER_HOST),
                (engine, compiler, context) -> {
                    final int rows = 20;
                    engine.execute(
                            "CREATE TABLE un_t AS (SELECT x id, ('[{\"v\":' || x || ',\"s\":\"' || rpad('', 524_000, 'a') || '\"},{\"v\":-1}]')::VARCHAR j,"
                                    + " timestamp_sequence('2024-01-01', 86_400_000_000) ts FROM long_sequence(" + rows + ")) TIMESTAMP(ts) PARTITION BY DAY",
                            context
                    );

                    // Pin mmap so explicit I/O read buffers for 5x524 KiB rows do not consume >2.5 MiB of the
                    // tight 4 MiB MemoryTurns budget meant to serialize UNNEST JSON parsing across 4 workers.
                    final String previousReadMode = configuration.getBatchReadMode().getName();
                    setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_MODE, "mmap");
                    setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 4L << 20);
                    final QueryEngine previousEngine = context.getQueryEngine();
                    context.setQueryEngine(QueryEngine.BATCH);
                    try {
                        for (int run = 0; run < 3; run++) {
                            // LIMIT triggers isOpenedByNeed (late driver open path when canOpenLate() would be true).
                            try (RecordCursorFactory f = compiler.compile(
                                    "SELECT t.id, u.v FROM un_t t, UNNEST(t.j COLUMNS(v INT)) u LIMIT 10", context
                            ).getRecordCursorFactory();
                                 RecordCursor c = f.getCursor(context)) {
                                int count = 0;
                                while (c.hasNext()) {
                                    count++;
                                }
                                Assert.assertEquals(10, count);
                            }
                            // GROUP BY + ORDER BY under tight memory limit across all 4 workers.
                            try (RecordCursorFactory f = compiler.compile(
                                    "SELECT t.id, count(*), sum(u.v) FROM un_t t, UNNEST(t.j COLUMNS(v INT)) u GROUP BY t.id ORDER BY t.id", context
                            ).getRecordCursorFactory();
                                 RecordCursor c = f.getCursor(context)) {
                                int count = 0;
                                while (c.hasNext()) {
                                    count++;
                                    Assert.assertEquals(count, c.getRecord().getLong(0));
                                    Assert.assertEquals(2L, c.getRecord().getLong(1));
                                    Assert.assertEquals(count - 1L, c.getRecord().getLong(2));
                                }
                                Assert.assertEquals(rows, count);
                            }
                        }
                    } finally {
                        setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_MODE, previousReadMode);
                        setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 0);
                        context.setQueryEngine(previousEngine);
                    }
                },
                configuration,
                LOG
        ));
    }

    private void assertBatch(String sql, CharSequence expected) throws Exception {
        final StringSink batch = new StringSink();
        final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
        sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
        try (RecordCursorFactory f = select(sql); RecordCursor c = f.getCursor(sqlExecutionContext)) {
            CursorPrinter.println(c, f.getMetadata(), batch);
        } finally {
            sqlExecutionContext.setQueryEngine(previousEngine);
        }
        TestUtils.assertEquals(sql, expected, batch);
    }

    private static Set<String> bigStrLimitSet(int limit) {
        final Set<String> set = new HashSet<>();
        for (int x = 1; x <= limit; x++) {
            if (x == 3_000) {
                set.add("café");
            } else if (x == 4_000) {
                set.add("🚀rocket");
            } else {
                set.add("s" + (x % 15));
            }
        }
        return set;
    }

    private static String expectedMainT(String colName, Set<String> values, boolean negate) {
        final StringSink sink = new StringSink();
        sink.put("id\t").put(colName).put('\n');
        for (int x = 1; x <= 500; x++) {
            final String v = mainTValue(x);
            if (values.contains(v) != negate) {
                sink.put(x).put('\t');
                if (v != null) {
                    sink.put(v);
                }
                sink.put('\n');
            }
        }
        return sink.toString();
    }

    private static int expectedMainTCount(Set<String> values) {
        int count = 0;
        for (int x = 1; x <= 500; x++) {
            if (values.contains(mainTValue(x))) {
                count++;
            }
        }
        return count;
    }

    private static String expectedMainTMatched(Set<String> values) {
        final StringSink sink = new StringSink();
        sink.put("id\tmatched\n");
        for (int x = 1; x <= 500; x++) {
            sink.put(x).put('\t').put(values.contains(mainTValue(x))).put('\n');
        }
        return sink.toString();
    }

    private static String mainTValue(int x) {
        return switch (x % 10) {
            case 0 -> null;
            case 1 -> "";
            case 2 -> "café";
            case 3 -> "🚀rocket";
            default -> "s" + (x % 25);
        };
    }

    private static String singleFilledBucket(boolean isNano, long ts) {
        final StringSink sink = new StringSink();
        sink.put("ts\tcount\n");
        if (isNano) {
            NanosTimestampDriver.INSTANCE.append(sink, ts);
        } else {
            MicrosTimestampDriver.INSTANCE.append(sink, ts);
        }
        sink.put("\t0\n");
        return sink.toString();
    }

    private static Set<String> textSet(String... values) {
        return new HashSet<>(Arrays.asList(values));
    }

    private static void assertCadenceRows(IntList values, int stride, int offset, int totalRows) {
        final IntList expected = new IntList();
        expected.add(1); // ordinal 0 is always kept
        for (int ord = stride + offset; ord < totalRows; ord += stride) {
            expected.add(ord + 1);
        }
        if (expected.getQuick(expected.size() - 1) != totalRows) {
            expected.add(totalRows); // last ordinal is pinned unless already selected
        }
        Assert.assertEquals("cadence rows for stride=" + stride + ", offset=" + offset, expected, values);
    }

    private IntList readInts(RecordCursorFactory factory, int colIndex) throws SqlException {
        final IntList out = new IntList();
        try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
            while (cursor.hasNext()) {
                out.add(cursor.getRecord().getInt(colIndex));
            }
        }
        return out;
    }

    /**
     * Circuit breaker that trips deterministically on the N-th {@code statefulThrowExceptionIfTrippedTimeThrottled()}
     * or {@code statefulThrowExceptionIfTripped()} call, verifying per-batch loop checks without wall-clock sleeps.
     */
    private static final class CountingCircuitBreaker extends AtomicBooleanCircuitBreaker {
        private final AtomicInteger checks = new AtomicInteger();
        private final int tripAt;

        private CountingCircuitBreaker(CairoEngine engine, int tripAt) {
            super(engine, 0);
            this.tripAt = tripAt;
        }

        private void tickAndThrow() {
            if (checkIfTripped() || checks.incrementAndGet() >= tripAt) {
                cancel();
                throw CairoException.queryCancelled();
            }
        }

        @Override
        public void statefulThrowExceptionIfTripped() {
            tickAndThrow();
        }

        @Override
        public void statefulThrowExceptionIfTrippedNoThrottle() {
            tickAndThrow();
        }

        @Override
        public void statefulThrowExceptionIfTrippedTimeThrottled() {
            tickAndThrow();
        }
    }
}
