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

import io.questdb.PropertyKey;
import io.questdb.cairo.CursorPrinter;
import io.questdb.cairo.sql.Record;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.cairo.sql.RecordMetadata;
import io.questdb.griffin.QueryEngine;
import io.questdb.griffin.SqlCompiler;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.SqlExecutionContextImpl;
import io.questdb.mp.WorkerPool;
import io.questdb.mp.WorkerPoolMode;
import io.questdb.mp.continuation.FiberRuntime;
import io.questdb.std.MemoryTracker;
import io.questdb.std.str.StringSink;
import io.questdb.std.str.Utf8Sequence;
import io.questdb.test.AbstractCairoTest;
import io.questdb.test.mp.TestWorkerPool;
import io.questdb.test.tools.TestUtils;
import org.junit.Assert;
import org.junit.Test;

import java.util.BitSet;
import java.util.HashMap;

public class BatchGroupMergeTest extends AbstractCairoTest {
    @Test
    public void testMergeAfterRuntimeCapacityChanges() throws Exception {
        setProperty(PropertyKey.CAIRO_SQL_PAGE_FRAME_MAX_ROWS, 32);
        final TestWorkerPool pool = new TestWorkerPool(4, WorkerPoolMode.FIBER_HOST);
        assertMemoryLeak(() -> TestUtils.execute(pool, (engine, compiler, context) -> {
            engine.getBatchTestHooks().setSmallDataShared(true);
            engine.execute("create table a as (select (129-x)::int k, 1::int v from long_sequence(128))", context);
            engine.execute("create table b as (select k, 2::int v from a)", context);
            engine.execute("create table g as (select k, v, k::string s from (select * from a union all select * from b))", context);
            context.setQueryEngine(QueryEngine.BATCH);
            assertAcrossLimits(compiler, context, pool.getFiberRuntime(),
                    "select k,count_distinct(v) from (select k,v from a union select k,v from b) group by k order by k",
                    "merges partial groups", true);
            assertAcrossLimits(compiler, context, pool.getFiberRuntime(),
                    "select k,count_distinct(v),s from g group by k,s", "Partial Group By", false);
        }, configuration, LOG));
    }

    @Test
    public void testCountDistinctSymbolDirectArrayAndEdgeCases() throws Exception {
        setProperty(PropertyKey.CAIRO_SQL_PAGE_FRAME_MAX_ROWS, 2_048);
        final TestWorkerPool pool = new TestWorkerPool(4, WorkerPoolMode.FIBER_HOST);
        assertMemoryLeak(() -> TestUtils.execute(pool, (engine, compiler, context) -> {
            engine.getBatchTestHooks().setSmallDataShared(true);
            engine.execute("CREATE TABLE empty_sym (s SYMBOL, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY", context);
            engine.execute(
                    "CREATE TABLE sym_data AS ("
                            + "SELECT x, "
                            + "CASE WHEN x % 7 = 0 THEN NULL::SYMBOL ELSE (x % 5_000)::SYMBOL END s_null, "
                            + "(CASE WHEN x % 50 = 0 THEN x % 60_000 ELSE (x % 1_000) * 60 END)::SYMBOL s_sparse, "
                            + "NULL::SYMBOL s_all_null, "
                            + "(x % 16)::INT g16, "
                            + "(x % 100)::INT g100, "
                            + "timestamp_sequence(0, 1_000) ts "
                            + "FROM long_sequence(40_000)"
                            + ") TIMESTAMP(ts) PARTITION BY YEAR",
                    context
            );
            final String[] queries = {
                    "SELECT count_distinct(s), count() FROM empty_sym",
                    "SELECT count_distinct(s_all_null), count() FROM sym_data",
                    "SELECT count_distinct(s_null), count_distinct(s_sparse), count() FROM sym_data",
                    "SELECT count_distinct(s_sparse) FILTER (WHERE x % 3 = 0), count() FROM sym_data",
                    "SELECT count_distinct((x % 50_000)::SYMBOL), count() FROM sym_data",
                    "SELECT g16, count_distinct(s_sparse), count_distinct(s_null) FROM sym_data GROUP BY g16 ORDER BY g16",
                    "SELECT g100, count_distinct(s_null) FILTER (WHERE x % 2 = 0) FROM sym_data GROUP BY g100 ORDER BY g100",
            };
            for (String sql : queries) {
                assertBatchMatchesLegacyAndReusesCleanly(compiler, context, sql);
            }
        }, configuration, LOG));
    }

    @Test
    public void testParallelCountDistinctMergeAcrossTypesAndMorsels() throws Exception {
        setProperty(PropertyKey.CAIRO_SQL_PAGE_FRAME_MAX_ROWS, 2_048);
        final TestWorkerPool pool = new TestWorkerPool(4, WorkerPoolMode.FIBER_HOST);
        assertMemoryLeak(() -> TestUtils.execute(pool, (engine, compiler, context) -> {
            engine.getBatchTestHooks().setSmallDataShared(true);
            engine.execute(
                    "CREATE TABLE cd_types AS ("
                            + "SELECT x, "
                            + "((x * 17) % 25_000)::INT i, "
                            + "((x * 2654435761L) % 30_000) l, "
                            + "CASE WHEN x % 23 = 0 THEN NULL ELSE ('val_' || ((x * 13) % 20_000))::VARCHAR END v, "
                            + "CASE WHEN x % 29 = 0 THEN NULL ELSE ('str_' || ((x * 11) % 20_000))::STRING END st, "
                            + "((x * 19) % 20_000)::SYMBOL sym, "
                            + "rnd_uuid4() u, "
                            + "CAST('0x' || lpad(to_str((x % 20_000), '00000000'), 64, '0') AS LONG256) l256, "
                            + "((x % 1_000)::DOUBLE * 0.125) d, "
                            + "timestamp_sequence(0, 1_000) ts "
                            + "FROM long_sequence(50_000)"
                            + ") TIMESTAMP(ts) PARTITION BY YEAR",
                    context
            );
            final String[] queries = {
                    "SELECT count_distinct(i), count_distinct(l), count_distinct(sym), count() FROM cd_types",
                    "SELECT count_distinct(l), count_distinct(v), count_distinct(st), sum(d) FROM cd_types",
                    "SELECT count_distinct(u), count_distinct(l256), sum(d) FROM cd_types",
                    "SELECT count_distinct(a.l), count_distinct(a.sym), sum(a.d) "
                            + "FROM (SELECT l, sym, d FROM cd_types WHERE x > 100) a",
            };
            for (String sql : queries) {
                assertBatchMatchesLegacyAndReusesCleanly(compiler, context, sql);
            }
        }, configuration, LOG));
    }

    @Test
    public void testApproxPercentileUnsortedArrayOrderAndEpochNanos() throws Exception {
        setProperty(PropertyKey.CAIRO_SQL_PAGE_FRAME_MAX_ROWS, 2_048);
        final TestWorkerPool pool = new TestWorkerPool(4, WorkerPoolMode.FIBER_HOST);
        assertMemoryLeak(() -> TestUtils.execute(pool, (engine, compiler, context) -> {
            engine.getBatchTestHooks().setSmallDataShared(true);
            engine.execute(
                    "CREATE TABLE hist_t AS ("
                            + "SELECT x, "
                            + "((x * 37) % 100_000)::DOUBLE d, "
                            + "CASE WHEN x % 17 = 0 THEN NULL ELSE 1_700_000_000_000_000_000L + x * 1_000_000L END ns, "
                            + "timestamp_sequence(0, 1_000) ts "
                            + "FROM long_sequence(30_000)"
                            + ") TIMESTAMP(ts) PARTITION BY YEAR",
                    context
            );
            final String[] queries = {
                    "SELECT approx_percentile(d, ARRAY[0.99, 0.95, 0.9, 0.5, 0.0], 3) FROM hist_t",
                    "SELECT approx_percentile(d, ARRAY[0.5, 0.5, 0.99, 0.1, 0.95], 3) FROM hist_t",
                    "SELECT approx_percentile(ns, ARRAY[0.99, 0.5, 0.0, 0.95], 3) FROM hist_t",
            };
            for (String sql : queries) {
                assertBatchMatchesLegacyAndReusesCleanly(compiler, context, sql);
            }
        }, configuration, LOG));
    }

    @Test
    public void testCountFloatDoubleSpecialsAndFoldFilterConst() throws Exception {
        setProperty(PropertyKey.CAIRO_SQL_PAGE_FRAME_MAX_ROWS, 2_048);
        final TestWorkerPool pool = new TestWorkerPool(4, WorkerPoolMode.FIBER_HOST);
        assertMemoryLeak(() -> TestUtils.execute(pool, (engine, compiler, context) -> {
            engine.getBatchTestHooks().setSmallDataShared(true);
            engine.execute(
                    "CREATE TABLE flt_t ("
                            + "g INT, sel INT, d DOUBLE, d2 DOUBLE, f FLOAT, ts TIMESTAMP"
                            + ") TIMESTAMP(ts) PARTITION BY YEAR",
                    context
            );
            engine.execute(
                    "INSERT INTO flt_t "
                            + "SELECT (x % 32)::INT, (x % 10)::INT, "
                            + "CASE WHEN x % 13 = 0 THEN NULL WHEN x % 13 = 1 THEN -0.0 WHEN x % 13 = 2 THEN 1.0/0.0 WHEN x % 13 = 3 THEN -1.0/0.0 ELSE (x % 500) * 0.25 END, "
                            + "((x * 7) % 500) * 0.5, "
                            + "CASE WHEN x % 11 = 0 THEN NULL::FLOAT "
                            + "WHEN x % 11 = 1 THEN (-0.0)::FLOAT "
                            + "WHEN x % 11 = 2 THEN (1.0/0.0)::FLOAT "
                            + "WHEN x % 11 = 3 THEN (-1.0/0.0)::FLOAT "
                            + "ELSE ((x % 500) * 0.25)::FLOAT END, "
                            + "timestamp_sequence(0, 1_000) "
                            + "FROM long_sequence(20_000)",
                    context
            );
            final String[] queries = {
                    "SELECT count(d), count(f), count() FROM flt_t",
                    "SELECT g, sum(1.5), count(1), sum(d) FILTER (WHERE sel < 5), count(f) FILTER (WHERE sel < 5) "
                            + "FROM flt_t GROUP BY g ORDER BY g",
                    "SELECT g, round(covar_pop(d, d2) FILTER (WHERE sel < 5), 4), covar_pop(d, 2.0) FILTER (WHERE sel < 5) "
                            + "FROM flt_t GROUP BY g ORDER BY g",
            };
            for (String sql : queries) {
                assertBatchMatchesLegacyAndReusesCleanly(compiler, context, sql);
            }
        }, configuration, LOG));
    }

    /**
     * The groups of a native table have their texts in its pages, which stay until the cursor closes, whatever happens to
     * the table. Those of a table in Parquet have copies.
     */
    @Test
    public void testTextsOfGroupsOutliveTheScanAndTheTable() throws Exception {
        setProperty(PropertyKey.CAIRO_SQL_PAGE_FRAME_MAX_ROWS, 2_048);
        setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 1L << 30);
        final int rows = 100_000;
        final int groups = 60_000;
        final int textBytes = 500;
        final String[] changes = {
                "ALTER TABLE t DROP COLUMN v",
                "ALTER TABLE t DROP PARTITION WHERE ts < '1970-01-15'",
                // rows among those of each partition
                "INSERT INTO t SELECT 'other', (x * 1_000_000_000 + 1)::TIMESTAMP FROM long_sequence(" + rows / 100 + ")",
                "DROP TABLE t",
        };
        final HashMap<String, Long> expected = new HashMap<>();
        final String filler = ".".repeat(textBytes);
        for (int x = 1; x <= rows; x++) {
            final String key = x % 1_000 == 0 ? null : (x % groups + filler).substring(0, textBytes);
            expected.merge(key, 1L, Long::sum);
        }
        assertMemoryLeak(() -> {
            final TestWorkerPool pool = new TestWorkerPool(4, WorkerPoolMode.FIBER_HOST);
            // the tables with a WAL need the engine that owns the registry
            try (
                    SqlCompiler compiler = engine.getSqlCompiler();
                    // one driver finds all groups in one table, and several merge theirs
                    SqlExecutionContextImpl alone = TestUtils.createSqlExecutionCtx(engine, 1);
                    SqlExecutionContextImpl shared = TestUtils.createSqlExecutionCtx(engine, 4)
            ) {
                TestUtils.setupWorkerPool(pool, engine);
                pool.start(LOG);
                engine.getBatchTestHooks().setSmallDataShared(true);
                for (SqlExecutionContextImpl context : new SqlExecutionContextImpl[]{alone, shared}) {
                    for (boolean isNative : new boolean[]{true, false}) {
                        for (String change : changes) {
                            context.setQueryEngine(QueryEngine.LEGACY);
                            engine.execute("CREATE TABLE t AS (SELECT CASE WHEN x % 1_000 <> 0 THEN rpad((x % " + groups + ")::VARCHAR, " + textBytes + ", '.')::VARCHAR END v, " +
                                    "(x * 20_000_000)::TIMESTAMP ts FROM long_sequence(" + rows + ")) TIMESTAMP(ts) PARTITION BY DAY WAL", context);
                            TestUtils.drainWalQueue(engine);
                            if (!isNative) {
                                engine.execute("ALTER TABLE t CONVERT PARTITION TO PARQUET WHERE ts >= 0", context);
                                TestUtils.drainWalQueue(engine);
                            }
                            context.setQueryEngine(QueryEngine.BATCH);
                            final String message = change + ", native " + isNative + ", alone " + (context == alone);
                            try (
                                    RecordCursorFactory factory = compiler.compile("SELECT v, count() c FROM t", context).getRecordCursorFactory();
                                    RecordCursor cursor = factory.getCursor(context)
                            ) {
                                // the first group comes after the last row of the table
                                Assert.assertTrue(cursor.hasNext());
                                final long used = context.getMemoryTracker().getUsed();
                                final long allTexts = (long) groups * textBytes;
                                // Only mmap scans of native tables pin pages directly; Parquet and explicit I/O copy key texts.
                                final boolean hasMappedPages = isNative && !configuration.getBatchReadMode().isExplicit();
                                Assert.assertEquals(message + ", used " + used, hasMappedPages, used < allTexts / 2);
                                engine.execute(change, context);
                                TestUtils.drainWalQueue(engine);
                                TestUtils.drainPurgeJob(engine);
                                final HashMap<String, Long> actual = new HashMap<>();
                                final Record record = cursor.getRecord();
                                do {
                                    final Utf8Sequence text = record.getVarcharA(0);
                                    Assert.assertNull(message, actual.put(text != null ? text.toString() : null, record.getLong(1)));
                                } while (cursor.hasNext());
                                Assert.assertEquals(message, expected, actual);
                            }
                            engine.execute("DROP TABLE IF EXISTS t", context);
                            TestUtils.drainWalQueue(engine);
                            TestUtils.drainPurgeJob(engine);
                        }
                    }
                }
            } finally {
                engine.getBatchTestHooks().setSmallDataShared(false);
                pool.haltAndAssertCleanForTest(WorkerPool.DEFAULT_HALT_TIMEOUT_NANOS);
            }
        });
    }

    private void assertBatchMatchesLegacyAndReusesCleanly(
            SqlCompiler compiler,
            SqlExecutionContext context,
            String sql
    ) throws SqlException {
        final StringSink legacyOut = new StringSink();
        context.setQueryEngine(QueryEngine.LEGACY);
        TestUtils.printSql(compiler, context, sql, legacyOut);

        context.setQueryEngine(QueryEngine.BATCH);
        try (RecordCursorFactory factory = compiler.compile(sql, context).getRecordCursorFactory()) {
            // Execute twice to verify `renew()` reuse and zero leaked memory on the query tracker.
            for (int run = 0; run < 2; run++) {
                final StringSink batchOut = new StringSink();
                final MemoryTracker tracker;
                try (RecordCursor cursor = factory.getCursor(context)) {
                    tracker = context.getMemoryTracker();
                    final RecordMetadata metadata = factory.getMetadata();
                    CursorPrinter.println(metadata, batchOut);
                    final Record record = cursor.getRecord();
                    while (cursor.hasNext()) {
                        TestUtils.println(record, metadata, batchOut);
                    }
                }
                Assert.assertEquals(sql + " (run " + run + ")", legacyOut.toString(), batchOut.toString());
                if (tracker != null) {
                    Assert.assertEquals(0, tracker.getUsed());
                }
            }
        }
    }

    private static void assertAcrossLimits(
            SqlCompiler compiler,
            SqlExecutionContext context,
            FiberRuntime runtime,
            String sql,
            String planNode,
            boolean isOrdered
    ) throws SqlException {
        final StringSink plan = new StringSink();
        TestUtils.printSql(compiler, context, "explain " + sql, plan);
        TestUtils.assertContains(plan, planNode);
        final int maxLive = runtime.getMaxLiveFiberCount();
        final int retained = runtime.getMaxRetainedFiberCount();
        final int budget = runtime.getMountBudget();
        try (RecordCursorFactory factory = compiler.compile(sql, context).getRecordCursorFactory()) {
            for (int capacity : new int[]{4, 1, 2, 4}) {
                runtime.updateConfiguration(capacity, Math.min(capacity, retained), budget);
                for (int rows : new int[]{1, 128}) {
                    final MemoryTracker tracker;
                    try (RecordCursor cursor = factory.getCursor(context)) {
                        tracker = context.getMemoryTracker();
                        final BitSet keys = new BitSet();
                        for (int i = 0; i < rows; i++) {
                            Assert.assertTrue(cursor.hasNext());
                            final int k = cursor.getRecord().getInt(0);
                            Assert.assertTrue(isOrdered ? k == i + 1 : k > 0 && k <= 128 && !keys.get(k));
                            keys.set(k);
                            Assert.assertEquals(2, cursor.getRecord().getLong(1));
                        }
                        if (rows == 128) {
                            Assert.assertFalse(cursor.hasNext());
                        }
                    }
                    Assert.assertEquals(0, tracker.getUsed());
                }
            }
        } finally {
            runtime.updateConfiguration(maxLive, retained, budget);
        }
    }
}
