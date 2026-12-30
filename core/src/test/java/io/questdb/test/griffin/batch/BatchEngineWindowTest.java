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
import io.questdb.cairo.ImplicitCastException;
import io.questdb.cairo.lv.LiveViewCompiledPlan;
import io.questdb.cairo.security.AllowAllSecurityContext;
import io.questdb.cairo.sql.AtomicBooleanCircuitBreaker;
import io.questdb.cairo.sql.Record;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.cairo.sql.SqlExecutionCircuitBreaker;
import io.questdb.cairo.sql.SymbolTable;
import io.questdb.cairo.sql.TableReferenceOutOfDateException;
import io.questdb.griffin.LiveViewCompileMode;
import io.questdb.griffin.QueryEngine;
import io.questdb.griffin.SqlCompiler;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.SqlExecutionContextImpl;
import io.questdb.griffin.batch.BatchRuntime;
import io.questdb.griffin.batch.PlanAnalysis;
import io.questdb.griffin.batch.ResultBatch;
import io.questdb.griffin.engine.functions.catalogue.TxIDCurrentFunctionFactory;
import io.questdb.griffin.engine.functions.test.TestLatchedCounterFunctionFactory;
import io.questdb.griffin.engine.table.parquet.ParquetPartitionDecoder;
import io.questdb.griffin.engine.table.parquet.RowGroupBuffers;
import io.questdb.griffin.engine.window.WindowFunction;
import io.questdb.mp.WorkerPoolMode;
import io.questdb.mp.continuation.TaskWait;
import io.questdb.std.Chars;
import io.questdb.std.DirectIntList;
import io.questdb.std.FlyweightMessageContainer;
import io.questdb.std.Hash;
import io.questdb.std.IntList;
import io.questdb.std.MemoryTag;
import io.questdb.std.MemoryTracker;
import io.questdb.std.Misc;
import io.questdb.std.Numbers;
import io.questdb.std.ObjList;
import io.questdb.std.Os;
import io.questdb.std.Rnd;
import io.questdb.std.Unsafe;
import io.questdb.std.str.StringSink;
import io.questdb.std.str.Utf8s;
import io.questdb.test.cairo.DefaultTestCairoConfiguration;
import io.questdb.test.mp.TestWorkerPool;
import io.questdb.test.tools.TestUtils;
import org.junit.Assert;
import org.junit.Test;

import java.util.Objects;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.stream.Stream;


public class BatchEngineWindowTest extends AbstractBatchEngineTest {
    @Test
    public void testAggregateParCountWindowsKeepSignedKeysAcrossReopens() throws Exception {
        setProperty(PropertyKey.CAIRO_SQL_PAGE_FRAME_MAX_ROWS, 32768);
        runParallel(4, (engine, compiler, context) -> {
            engine.execute("""
                    CREATE TABLE count_windows AS (
                        SELECT x id, ((x * 17 % 4096) +
                            CASE WHEN x <= 131072 THEN 0 ELSE ((x-1) / 32768 % 4 - 2) * 4096 END)::INT k,
                            ((x-1) / 32768 * 3600000000L + (x-1) % 32768)::TIMESTAMP ts
                        FROM long_sequence(262144)
                    ) TIMESTAMP(ts) PARTITION BY HOUR
                    """, context);
            final String sql = "SELECT k, count(*) FROM count_windows WHERE id BETWEEN :lo AND :hi";
            context.getBindVariableService().setLong("lo", 1);
            context.getBindVariableService().setLong("hi", 131072);
            assertPlanLine(compiler, context, sql, "Partial Group By", 4);
            try (SqlExecutionContextImpl serial = aggregateParSerialContext(engine, context)) {
                final QueryEngine previousEngine = context.getQueryEngine();
                context.setQueryEngine(QueryEngine.BATCH);
                try (RecordCursorFactory groups = compiler.compile(sql, context).getRecordCursorFactory()) {
                    for (int phase : new int[]{1, 2, 1}) {
                        long lo = phase == 1 ? 1 : 131073;
                        long hi = phase == 1 ? 131072 : 262144;
                        context.getBindVariableService().setLong("lo", lo);
                        context.getBindVariableService().setLong("hi", hi);
                        serial.getBindVariableService().setLong("lo", lo);
                        serial.getBindVariableService().setLong("hi", hi);
                        final String expected = printRows(compiler, serial, sql, QueryEngine.LEGACY);
                        TestUtils.assertEquals(sql, sortedRows(expected), sortedRows(printFactoryRows(groups, context)));
                    }
                } finally {
                    context.setQueryEngine(previousEngine);
                }
            }
        });
    }

    @Test
    public void testAggregateParStreamingWindowResolvesExactPartitionKeysAcrossReopen() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE stream_keys (v LONG, i INT, l LONG, s SYMBOL NOCACHE, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            final String sql = "SELECT ts, row_number() OVER (PARTITION BY i ORDER BY ts) r, "
                    + "lag(v) OVER (PARTITION BY l ORDER BY ts) prev, "
                    + "row_number() OVER (PARTITION BY s ORDER BY ts) sr, "
                    + "count(*) OVER (PARTITION BY i ORDER BY ts RANGE BETWEEN 1 SECOND PRECEDING AND CURRENT ROW) n FROM stream_keys";
            final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            try (SqlCompiler compiler = engine.getSqlCompiler(); RecordCursorFactory factory = compiler.compile(sql, sqlExecutionContext).getRecordCursorFactory()) {
                final String plan = explainBatch(compiler, sqlExecutionContext, sql);
                Assert.assertTrue(plan, countPlanLines(plan, "Window", 1) > 0);
                final StringSink sink = new StringSink();
                for (int generation = 0; generation < 2; generation++) {
                    execute("TRUNCATE TABLE stream_keys");
                    // The INT and LONG keys include collisions, NULL and a high-cardinality tail. TRUNCATE replaces the symbol dictionary.
                    execute("INSERT INTO stream_keys SELECT x, "
                            + "(CASE WHEN x%41=0 THEN NULL WHEN x>12000 THEN x WHEN x%3=0 THEN (x%12)*64 ELSE x%16 END)::INT, "
                            + "(CASE WHEN x%53=0 THEN NULL WHEN x>12000 THEN x WHEN x%5=0 THEN (x%9)*4294967297L ELSE x%16 END)::LONG, "
                            + "(CASE WHEN x%7=0 THEN NULL ELSE 'g" + generation + "-' || ((x*" + (3 + generation * 2) + ")%11) END)::SYMBOL, "
                            + "(x*1000L)::TIMESTAMP FROM long_sequence(16387)");
                    final String expected = printRows(compiler, sqlExecutionContext, sql, QueryEngine.LEGACY);
                    sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
                    for (long limit : new long[]{0, 1, 64L << 20}) {
                        if (limit == 1) {
                            Assert.assertNull(memoryFloorRows(factory, sqlExecutionContext, limit, sink));
                        } else {
                            Assert.assertNotNull(memoryFloorRows(factory, sqlExecutionContext, limit, sink));
                            TestUtils.assertEquals(expected, sink);
                        }
                        Assert.assertNull(sqlExecutionContext.getMemoryTracker());
                    }
                }
            } finally {
                sqlExecutionContext.setQueryEngine(previousEngine);
            }
        });
    }

    @Test
    public void testAggregateSeqPercentilesFailAsCellErrors() throws Exception {
        // an exact percentile outside [0, 1], an array of percentiles that is NULL, and a sparkline over inverted bounds
        // or of a width below 1 are errors of the cells of the groups with values, which fail the rows that read them, as
        // legacy's functions fail as they read such a group, and fail nothing when no row reads them
        assertMemoryLeak(() -> {
            execute(aggregateSeqTable("seq", 2_000, "HOUR"));
            bindVariableService.clear();
            bindVariableService.setDouble(0, 2.0);
            final String[][] failures = {
                    {"SELECT k, percentile_cont(d, 1.5) FROM seq", "[29] invalid percentile [expected=range(0.0, 1.0), actual=1.5]"},
                    {"SELECT percentile_disc(l, -0.5) FROM seq", "[26] invalid percentile [expected=range(0.0, 1.0), actual=-0.5]"},
                    {"SELECT k, quantile_disc(d, $1) FROM seq", "[27] invalid percentile [expected=range(0.0, 1.0), actual=2.0]"},
                    {"SELECT k, percentile_cont(d, ARRAY[0.5, 1.5]) FROM seq", "[34] invalid percentile [expected=range(0.0, 1.0), actual=1.5]"},
                    {"SELECT k, percentile_disc(d, NULL::DOUBLE[]) FROM seq", "[33] percentile array must not be NULL"},
                    {"SELECT approx_percentile(p, ARRAY[0.5, NULL]) FROM seq", "[33] invalid percentile [expected=range(0.0, 1.0), actual=NaN]"},
                    {"SELECT k, sparkline(d, 10, 5, 3) FROM seq", "[20] sparkline() min must not exceed max [min=10.0, max=5.0]"},
                    {"SELECT k, sparkline(d, 0, 10, 0) FROM seq", "[30] width must be a positive integer"}
            };
            for (String[] failure : failures) {
                final String expected = aggregateSeqFailure(failure[0]);
                TestUtils.assertContains(failure[0], expected, failure[1]);
                final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
                sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
                try {
                    TestUtils.assertEquals(failure[0], expected, aggregateSeqFailure(failure[0]));
                } finally {
                    sqlExecutionContext.setQueryEngine(previousEngine);
                }
                Assert.assertEquals(failure[0], 0, aggregateKernelLegacyCalls(failure[0]));
                // no group has values, or no row reads the failing cells
                assertAggregateKernelMatchesLegacy(failure[0].replace("FROM seq", "FROM seq WHERE id < 0"));
                if (failure[0].startsWith("SELECT k")) {
                    assertBatchMatchesLegacy("SELECT k FROM (" + failure[0] + ") WHERE k < 0");
                }
            }
        });
    }

    @Test
    public void testAggregateTextCountsVarcharInEveryWindowFrame() throws Exception {
        // count() of a VARCHAR counts the values other than NULL, an empty one included, in every frame shape, streamed
        // and over sorted rows, partitioned and not, of a column, of a STRING it converts and of a computed value
        assertMemoryLeak(() -> {
            createAggregateTextTable("at", 3_000);
            final String[] frames = {"", " ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW", " ROWS BETWEEN 3 PRECEDING AND CURRENT ROW",
                    " ROWS BETWEEN 2 PRECEDING AND 4 FOLLOWING", " ROWS BETWEEN CURRENT ROW AND CURRENT ROW", " ROWS BETWEEN 1 PRECEDING AND 3 PRECEDING",
                    " ROWS BETWEEN 5 PRECEDING AND CURRENT ROW EXCLUDE CURRENT ROW", " ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING",
                    " RANGE BETWEEN 10 SECOND PRECEDING AND CURRENT ROW", " RANGE BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING"};
            final String[] windows = {"PARTITION BY k ORDER BY ts", "ORDER BY ts", "PARTITION BY k ORDER BY d, id", "PARTITION BY k", ""};
            for (String window : windows) {
                for (String frame : frames) {
                    // a frame needs ORDER BY, a time range the designated timestamp; legacy's unpartitioned RANGE over the
                    // whole partition returns wrong rows, see the design's W1
                    if (!frame.isEmpty() && (!window.contains("ORDER BY") || frame.contains("SECOND") && !window.endsWith("ORDER BY ts")
                            || frame.contains("RANGE BETWEEN UNBOUNDED") && !window.startsWith("PARTITION BY"))) {
                        continue;
                    }
                    final String over = " OVER (" + window + frame + ")";
                    final String sql = "SELECT id, count(vc)" + over + " c, count(st)" + over + " cs, count(CASE WHEN k > 2 THEN vc END)" + over + " cc FROM at";
                    assertBatchMatchesLegacy(sql);
                }
            }
            // the rows of k = 1 below id 30, whose VARCHAR is empty at id 1 and NULL at id 8, then of other values
            assertQuery("SELECT id, count(vc) OVER (PARTITION BY k ORDER BY ts ROWS BETWEEN 1 PRECEDING AND CURRENT ROW) c FROM at WHERE id % 7 = 1 AND id < 30")
                    .noRandomAccess()
                    .returns("""
                            id\tc
                            1\t1
                            8\t1
                            15\t1
                            22\t2
                            29\t2
                            """);
        });
    }

    @Test
    public void testAggregateTextWindowArrayResultsInParallelSurviveSorts() throws Exception {
        // the drivers evaluate partitions of a window of array results, among them a partition without values, whose
        // results stay NULL, and a sort above the window carries them, as it does serially
        runParallel(4, (engine, compiler, context) -> {
            engine.execute("""
                    CREATE TABLE wp AS (SELECT x id, (x % 97)::INT k, CASE WHEN x % 97 = 0 THEN NULL ELSE rnd_double() END d,
                    timestamp_sequence(0, 1_000_000) ts FROM long_sequence(40_000)) TIMESTAMP(ts) PARTITION BY HOUR""", context);
            for (String sql : new String[]{
                    "SELECT id, quantile_cont(d, ARRAY[0.1, 0.9]) OVER (PARTITION BY k) q FROM wp ORDER BY id DESC",
                    "SELECT id, k, percentile_disc(d, ARRAY[0.5]) OVER (PARTITION BY k) q FROM wp WHERE id % 3 > 0 ORDER BY k, id"
            }) {
                assertParallelMatchesLegacy(compiler, context, sql);
            }
        });
    }

    @Test
    public void testAggregateTextWindowArrayResultsSurviveSorts() throws Exception {
        // a window's array results come out in the layout of a column whatever the order its kernels write them in: a
        // partition's percentiles go to its rows, which the input scatters, and the rows of a partition without values
        // stay NULL; a sort, which copies the values of runs of consecutive rows as one range, carries them
        assertMemoryLeak(() -> {
            execute("CREATE TABLE wa AS (SELECT * FROM (SELECT x - 1 r FROM long_sequence(10) UNION ALL SELECT NULL UNION ALL SELECT NULL UNION ALL SELECT NULL))");
            for (String sql : new String[]{
                    "SELECT r % 2 k, r, quantile_cont(r, ARRAY[0.25, 0.75]) OVER (PARTITION BY r % 2) q FROM wa ORDER BY 1, 2",
                    "SELECT r, quantile_disc(r, ARRAY[0.25, 0.75]) OVER (PARTITION BY r % 2) q FROM wa ORDER BY r DESC",
                    "SELECT r, percentile_cont(r, ARRAY[0.5]) OVER (PARTITION BY r % 3) q FROM wa ORDER BY r",
                    "SELECT r, quantile_cont(r, ARRAY[0.25, 0.75]) OVER (PARTITION BY r % 2) q FROM wa",
                    "SELECT r, quantile_cont(r, ARRAY[0.25, 0.75]) OVER () q FROM wa ORDER BY r DESC"
            }) {
                assertBatchMatchesLegacy(sql);
            }
            // the quartiles of the even values 0 to 8 are 2.0 and 6.0, of the odd ones 3.0 and 7.0; the partition of the
            // NULLs has no value
            assertBatch("SELECT r, quantile_cont(r, ARRAY[0.25, 0.75]) OVER (PARTITION BY r % 2) q FROM wa ORDER BY r DESC", """
                    r\tq
                    9\t[3.0,7.0]
                    8\t[2.0,6.0]
                    7\t[3.0,7.0]
                    6\t[2.0,6.0]
                    5\t[3.0,7.0]
                    4\t[2.0,6.0]
                    3\t[3.0,7.0]
                    2\t[2.0,6.0]
                    1\t[3.0,7.0]
                    0\t[2.0,6.0]
                    null\tnull
                    null\tnull
                    null\tnull
                    """, null);
            // the arrays of an aggregate under a sort
            assertBatchMatchesLegacy("SELECT r % 2 k, array_agg(r) a FROM wa ORDER BY k");
        });
    }

    @Test
    public void testAggregateTimestampGetterUsesOnlyDemandedTextInSamplesAndWindows() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE uuid_text AS (SELECT id, s, s::VARCHAR v, s::SYMBOL sym,"
                    + " '10000000-0000-0000-0000-000000000001'::UUID u, ts FROM (SELECT x id,"
                    + " CASE WHEN x IN (1,4,31) THEN '1970-01-02T00:00:00.987654321Z' ELSE 'outside' END s,"
                    + " (x*1_000_000)::TIMESTAMP ts FROM long_sequence(40))) TIMESTAMP(ts)");
            execute("CREATE TABLE uuid_probes AS (SELECT ts FROM uuid_text WHERE id IN (1,4,31)) TIMESTAMP(ts)");
            for (String value : new String[]{"s", "v", "sym"}) {
                assertAggregateKernelMatchesLegacy("SELECT ts, arg_max(" + value + ",u) stamp FROM uuid_text WHERE id IN (1,4,31)"
                        + " SAMPLE BY 10s ALIGN TO FIRST OBSERVATION");
                assertAggregateKernelMatchesLegacy("SELECT arg_min(" + value + ",u) FILTER (WHERE id IN (1,4,31)) stamp FROM uuid_text");
                assertAggregateKernelMatchesLegacy("SELECT m.ts, arg_max(t." + value + ",t.u) stamp FROM uuid_probes m WINDOW JOIN uuid_text t"
                        + " RANGE BETWEEN 1 PRECEDING AND CURRENT ROW EXCLUDE PREVAILING");
                for (QueryEngine mode : new QueryEngine[]{QueryEngine.LEGACY, QueryEngine.BATCH}) {
                    sqlExecutionContext.setQueryEngine(mode);
                    TestUtils.assertContains(failure("SELECT arg_max(" + value + ",u) FROM uuid_text WHERE id=2"), "outside");
                }
                sqlExecutionContext.setQueryEngine(QueryEngine.LEGACY);
            }
        });
    }

    @Test
    public void testCachedWindowEvaluatesWholePartitionsOnWorkers() throws Exception {
        final TestWorkerPool pool = new TestWorkerPool("batch-window", 4, Metrics.DISABLED, WorkerPoolMode.FIBER_HOST);
        assertMemoryLeak(() -> TestUtils.execute(pool, (engine, compiler, context) -> {
            engine.getBatchTestHooks().setSmallDataShared(true);
            engine.execute("create table wp as (select x, (case when x % 11 = 0 then null else 'p' || (x % 37) end)::symbol k, "
                    + "(x%17)::int v, ('long shared string prefix ' || (x%13))::varchar label from long_sequence(12347))", context);
            final String sql = "select x, k, rank() over (partition by k order by label) r, "
                    + "percent_rank() over (partition by k order by v desc) p, "
                    + "lead(x) over (partition by k order by v) l from wp";
            final QueryEngine previousEngine = context.getQueryEngine();
            context.setQueryEngine(QueryEngine.LEGACY);
            final StringSink expected = new StringSink();
            TestUtils.printSql(compiler, context, sql, expected);
            context.setQueryEngine(QueryEngine.BATCH);
            final SqlExecutionCircuitBreaker previous = context.getCircuitBreaker();
            try (RecordCursorFactory factory = select(compiler, sql, context)) {
                // cancels at each check of a worker in turn: as it keeps, sorts, evaluates and returns the rows
                final Thread owner = Thread.currentThread();
                int cancellations = 0;
                int cancelAt = 1;
                for (int runs = 0; runs < 10_000; runs++) {
                    final AtomicInteger checks = new AtomicInteger();
                    final int checkToCancel = cancelAt;
                    ((SqlExecutionContextImpl) context).with(new AtomicBooleanCircuitBreaker(engine) {
                        @Override
                        public int getState(long millis, long fd) {
                            final boolean isDue = Thread.currentThread() != owner && checks.incrementAndGet() == checkToCancel;
                            return isDue ? STATE_CANCELLED : super.getState(millis, fd);
                        }
                    });
                    try (RecordCursor cursor = factory.getCursor(context)) {
                        TestUtils.assertCursor(expected, cursor, factory.getMetadata(), true, sink);
                    } catch (CairoException e) {
                        Assert.assertEquals(SqlExecutionCircuitBreaker.STATE_CANCELLED, e.getInterruptionReason());
                        cancellations++;
                    } finally {
                        ((SqlExecutionContextImpl) context).with(previous);
                    }
                    Assert.assertNull(context.getMemoryTracker());
                    if (checks.get() >= cancelAt) {
                        cancelAt++;
                    } else if (cancellations > 0) {
                        break;
                    }
                    // else this thread computed all rows before a worker started
                }
                Assert.assertTrue("no worker evaluated the window", cancellations > 0);
                setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 256 * 1024);
                try (RecordCursor cursor = factory.getCursor(context)) {
                    cursor.hasNext();
                    Assert.fail("expected memory limit");
                } catch (CairoException e) {
                    Assert.assertTrue(e.isOutOfMemory());
                } finally {
                    setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 0);
                }
                try (RecordCursor cursor = factory.getCursor(context)) {
                    TestUtils.assertCursor(expected, cursor, factory.getMetadata(), true, sink);
                }
            } finally {
                context.setQueryEngine(previousEngine);
            }
        }, configuration, LOG));
    }

    @Test
    public void testCurrentRowWindowOrdinalsReadEachRowAtMostOnce() throws Exception {
        readOnTheDriver();
        assertMemoryLeak(() -> {
            execute("CREATE TABLE waiting (ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("CREATE TABLE vals AS (SELECT x, ((x-1)%2)::INT k, ((x-1)/2)::TIMESTAMP ts FROM long_sequence(8)) TIMESTAMP(ts)");
            final QueryEngine saved = sqlExecutionContext.getQueryEngine();
            try {
                for (String key : new String[]{"", "PARTITION BY k ", "PARTITION BY (x-1)/2 "}) {
                    for (String frame : new String[]{"ROWS CURRENT ROW", "RANGE CURRENT ROW"}) {
                        for (String function : new String[]{"first_value($)", "first_value($) IGNORE NULLS", "nth_value($,1)", "nth_value($,2)"}) {
                            final boolean unreachable = frame.startsWith("ROWS") && function.equals("nth_value($,2)");
                            final String query = "SELECT x," + function + " OVER (" + key + "ORDER BY ts " + frame + ") result FROM vals LIMIT 6";
                            final String value = "CASE WHEN x <> 3 THEN x::DECIMAL(24,0) END";
                            final StringSink expected = new StringSink();
                            sqlExecutionContext.setQueryEngine(QueryEngine.LEGACY);
                            printSql(query.replace("$", value), expected);
                            for (int trigger : new int[]{2, 5, 7}) {
                                final String expr = "CASE WHEN test_latched_counter() AND (x <> " + trigger
                                        + " OR wait_wal_table('waiting')) THEN " + value + " END";
                                final String sql = query.replace("$", expr);
                                execute("INSERT INTO waiting VALUES (" + trigger + ")");
                                TestLatchedCounterFunctionFactory.reset(null);
                                final StringSink actual = new StringSink();
                                final int waits = pollFilterBatches(sql, new IntList(), actual);
                                Assert.assertTrue(sql, waits == 1 || waits == 0 && (unreachable || trigger > 6));
                                TestUtils.assertEquals(sql, expected, actual);
                                Assert.assertTrue(sql, TestLatchedCounterFunctionFactory.getCount() <= 8);
                                drainWalQueue();
                            }
                            final String plain = query.replace("$", "CASE WHEN rnd_long(1,20,0)>0 AND test_latched_counter() THEN " + value + " END");
                            final Rnd reference = new Rnd(421, 17);
                            sqlExecutionContext.setQueryEngine(QueryEngine.LEGACY);
                            sqlExecutionContext.setRandom(reference);
                            TestLatchedCounterFunctionFactory.reset(null);
                            final StringSink legacy = new StringSink();
                            printSql(plain, legacy);
                            Assert.assertEquals(plain, unreachable ? 0 : 6, TestLatchedCounterFunctionFactory.getCount());
                            final Rnd random = new Rnd(421, 17);
                            sqlExecutionContext.setRandom(random);
                            TestLatchedCounterFunctionFactory.reset(null);
                            final StringSink actual = new StringSink();
                            Assert.assertEquals(0, pollFilterBatches(plain, new IntList(), actual));
                            TestUtils.assertEquals(plain, legacy, actual);
                            Assert.assertTrue(plain, TestLatchedCounterFunctionFactory.getCount() <= 8);
                        }
                    }
                }
            } finally {
                sqlExecutionContext.setQueryEngine(saved);
                sqlExecutionContext.setRandom(null);
                drainWalQueue();
            }
        });
    }

    @Test
    public void testDecodeWindowBackwardScanDecompressesEachPageOnce() throws Exception {
        final int frameRows = 16_384;
        setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_ROW_GROUP_SIZE, frameRows);
        setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_DATA_PAGE_SIZE, 16 * 1024);
        final TestWorkerPool pool = new TestWorkerPool("decode-window-backward", 4, Metrics.DISABLED, WorkerPoolMode.FIBER_HOST);
        runParallel(pool, (engine, compiler, context) -> {
            // a parquet day of four row groups in pages of 16 KiB; c became VARCHAR after its day became parquet, whose
            // file keeps it INT
            engine.execute("""
                    CREATE TABLE t AS (
                        SELECT x, x * 0.5 d, rpad(x::VARCHAR, (x % 60)::INT, '.')::VARCHAR v, ('s' || (x % 17))::SYMBOL s, x::INT c,
                            timestamp_sequence('1970-01-01', 1_000_000) ts
                        FROM long_sequence(65_536)
                    ) TIMESTAMP(ts) PARTITION BY DAY""", context);
            engine.execute("INSERT INTO t (x, ts) VALUES (0, '1970-01-02')", context);
            engine.execute("ALTER TABLE t CONVERT PARTITION TO PARQUET LIST '1970-01-01'", context);
            engine.execute("ALTER TABLE t ALTER COLUMN c TYPE VARCHAR", context);
            final String forward = "SELECT x, d, v, s, c, ts FROM t";
            final String sql = forward + " ORDER BY ts DESC";
            final String expected = printRows(compiler, context, sql, QueryEngine.LEGACY);
            final long initialLimit = configuration.getQueryMemoryLimitBytes();
            try {
                // a forward read decompresses each page of the day once
                final long pages = decodeEvidence(compiler, context, forward, printRows(compiler, context, forward, QueryEngine.LEGACY)).getMetric(PlanAnalysis.Metric.DECOMPRESSED_PAGES);
                Assert.assertTrue("pages " + pages, pages >= 4 * 6);
                for (long limit : new long[]{0, 1L << 40, 4L << 20}) {
                    setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, limit);
                    final PlanAnalysis evidence = decodeEvidence(compiler, context, sql, expected);
                    final long windows = evidence.getMetric(PlanAnalysis.Metric.DECODE_WINDOWS);
                    if (limit == 4L << 20) {
                        // a small limit splits each frame into windows of a batch, from its last rows down
                        Assert.assertEquals(4 * frameRows / BatchRuntime.BATCH_ROW_COUNT + nativeRowWindows(), windows);
                    } else {
                        Assert.assertTrue("windows " + windows, windows > 4 && windows < 4 * frameRows / BatchRuntime.BATCH_ROW_COUNT);
                    }
                    // the windows descend and decompress the pages a forward read does, each once
                    Assert.assertEquals(pages, evidence.getMetric(PlanAnalysis.Metric.DECOMPRESSED_PAGES));
                }
                for (String limited : new String[]{sql + " LIMIT 10", sql + " LIMIT -10", sql + " LIMIT 20_000, 20_010"}) {
                    decodeEvidence(compiler, context, limited, printRows(compiler, context, limited, QueryEngine.LEGACY));
                }
            } finally {
                setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, initialLimit);
            }
        });
    }

    @Test
    public void testDecodeWindowBackwardSparseScanCopiesNothing() throws Exception {
        // the drivers the test awaits park as the gather is full, not for a read
        readOnTheDriver();
        final int frameRows = 8192;
        final int tag = MemoryTag.NATIVE_PARQUET_PARTITION_DECODER;
        setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_ROW_GROUP_SIZE, frameRows);
        final TestWorkerPool pool = new TestWorkerPool("decode-window-backward-sparse", 4, Metrics.DISABLED, WorkerPoolMode.FIBER_HOST);
        runParallel(pool, (engine, compiler, context) -> {
            engine.execute("CREATE TABLE t AS (SELECT x, x::TIMESTAMP ts FROM long_sequence(" + 16 * frameRows + ")) TIMESTAMP(ts) PARTITION BY DAY", context);
            engine.execute("INSERT INTO t VALUES (0, '1970-01-02')", context);
            engine.execute("ALTER TABLE t CONVERT PARTITION TO PARQUET LIST '1970-01-01'", context);
            final long before = Unsafe.getMemUsedByTag(tag);
            final QueryEngine previousEngine = context.getQueryEngine();
            context.setQueryEngine(QueryEngine.BATCH);
            // a backward scan decodes descending windows: the filter reads x of a window, its one row survives and decodes
            // packed, and the window's storage goes to the next window
            try (RecordCursorFactory factory = compiler.compile("SELECT x FROM t WHERE x % 8192 = 1 ORDER BY ts DESC", context).getRecordCursorFactory()) {
                try (BatchMetrics metrics = BatchMetrics.open(); RecordCursor cursor = factory.getCursor(context)) {
                    Assert.assertTrue(cursor.hasNext());
                    awaitDriversParked(pool);
                    final PlanAnalysis evidence = metrics.metrics();
                    // the windows after the first of each driver, whose filter samples its selectivity and whose batch
                    // reads it, pack the x of their row
                    Assert.assertTrue(evidence.getMetric(PlanAnalysis.Metric.PACKED_COPIED_BYTES) >= (16 - 4) * Long.BYTES);
                    // the queued batches keep the first window of each of the four drivers, the x of a frame, and the
                    // packed rows of the others
                    final long peakRetained = evidence.getMetric(PlanAnalysis.Metric.PEAK_RETAINED_BYTES);
                    Assert.assertTrue("retained " + peakRetained, peakRetained < 5L * frameRows * Long.BYTES);
                    // what stays besides is the memory of a released window each parked driver decodes its next one into
                    Assert.assertTrue(Unsafe.getMemUsedByTag(tag) - before < 5L * frameRows * Long.BYTES);
                    for (long expected = 15L * frameRows + 1; expected > 0; expected -= frameRows) {
                        Assert.assertEquals(expected, cursor.getRecord().getLong(0));
                        Assert.assertEquals(expected > frameRows, cursor.hasNext());
                    }
                }
            } finally {
                context.setQueryEngine(previousEngine);
            }
            Assert.assertEquals(before, Unsafe.getMemUsedByTag(tag));
        });
    }

    @Test
    public void testDecodeWindowCancelAndFailureReleaseLiveLeases() throws Exception {
        final int frameRows = 16_384;
        final int tag = MemoryTag.NATIVE_PARQUET_PARTITION_DECODER;
        setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_ROW_GROUP_SIZE, frameRows);
        setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_DATA_PAGE_SIZE, 8 * 1024);
        final TestWorkerPool pool = new TestWorkerPool("decode-window-cleanup", 4, Metrics.DISABLED, WorkerPoolMode.FIBER_HOST);
        runParallel(pool, (engine, compiler, context) -> {
            engine.execute("""
                    CREATE TABLE t AS (
                        SELECT x, rpad(x::VARCHAR, 100, 'w')::VARCHAR v, timestamp_sequence('1970-01-01', 1_000_000) ts
                        FROM long_sequence(65_536)
                    ) TIMESTAMP(ts) PARTITION BY DAY""", context);
            engine.execute("INSERT INTO t (x, ts) VALUES (0, '1970-01-02')", context);
            engine.execute("ALTER TABLE t CONVERT PARTITION TO PARQUET LIST '1970-01-01'", context);
            final String sql = "SELECT x, v FROM t WHERE test_latched_counter()";
            final String expected = printRows(compiler, context, sql, QueryEngine.LEGACY);
            final long initialLimit = configuration.getQueryMemoryLimitBytes();
            // windows of a batch: each frame's storage is eight windows the queued batches keep
            setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 8L << 20);
            final long before = Unsafe.getMemUsedByTag(tag);
            final QueryEngine previousEngine = context.getQueryEngine();
            context.setQueryEngine(QueryEngine.BATCH);
            try (RecordCursorFactory factory = compiler.compile(sql, context).getRecordCursorFactory()) {
                // a consumer that stops after its first row while the drivers wait with queued windows
                try (BatchMetrics metrics = BatchMetrics.open(); RecordCursor cursor = factory.getCursor(context)) {
                    Assert.assertTrue(cursor.hasNext());
                    awaitDriversParked(pool);
                    Assert.assertTrue(Unsafe.getMemUsedByTag(tag) > before);
                    Assert.assertTrue(metrics.get(PlanAnalysis.Metric.DECODE_WINDOWS) > 1);
                }
                Assert.assertEquals(before, Unsafe.getMemUsedByTag(tag));
                // a query cancelled while the drivers wait with queued windows
                final SqlExecutionCircuitBreaker previous = context.getCircuitBreaker();
                final AtomicBooleanCircuitBreaker breaker = new AtomicBooleanCircuitBreaker(engine);
                ((SqlExecutionContextImpl) context).with(breaker);
                try (RecordCursor cursor = factory.getCursor(context)) {
                    Assert.assertTrue(cursor.hasNext());
                    awaitDriversParked(pool);
                    breaker.cancel();
                    final CairoException error = Assert.assertThrows(CairoException.class, () -> {
                        while (cursor.hasNext()) {
                            cursor.getRecord().getLong(0);
                        }
                    });
                    TestUtils.assertContains(error.getFlyweightMessage(), "cancelled by user");
                } finally {
                    ((SqlExecutionContextImpl) context).with(previous);
                }
                Assert.assertEquals(before, Unsafe.getMemUsedByTag(tag));
            }
            // a failure in a later window of a frame, while batches of the windows before it are queued
            TestLatchedCounterFunctionFactory.reset(new TestLatchedCounterFunctionFactory.Callback() {
                @Override
                public boolean canReadAhead() {
                    return true;
                }

                @Override
                public boolean onGet(Record rec, int count) {
                    if (rec.getLong(0) == 3 * frameRows + 5_000) {
                        throw CairoException.nonCritical().put("window failure");
                    }
                    return true;
                }
            });
            try (RecordCursorFactory factory = compiler.compile(sql, context).getRecordCursorFactory()) {
                try (RecordCursor cursor = factory.getCursor(context)) {
                    final CairoException error = Assert.assertThrows(CairoException.class, () -> {
                        while (cursor.hasNext()) {
                            cursor.getRecord().getLong(0);
                        }
                    });
                    TestUtils.assertContains(error.getFlyweightMessage(), "window failure");
                }
                Assert.assertEquals(before, Unsafe.getMemUsedByTag(tag));
                // the query reads every row once the failure is gone
                TestLatchedCounterFunctionFactory.reset(null);
                TestUtils.assertEquals(expected, printRows(compiler, context, sql, QueryEngine.BATCH));
            } finally {
                TestLatchedCounterFunctionFactory.reset(null);
                setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, initialLimit);
                context.setQueryEngine(previousEngine);
            }
            Assert.assertEquals(before, Unsafe.getMemUsedByTag(tag));
        });
    }

    @Test
    public void testDecodeWindowConvertedColumnTopsMatchLegacy() throws Exception {
        final int frameRows = 16_384;
        setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_ROW_GROUP_SIZE, frameRows);
        final TestWorkerPool pool = new TestWorkerPool("decode-window-tops", 4, Metrics.DISABLED, WorkerPoolMode.FIBER_HOST);
        runParallel(pool, (engine, compiler, context) -> {
            // i, s and b join after 10_000 rows, inside the fifth window of the first frame; they change type after their
            // day became parquet, whose file keeps the type they had, so the batches read them converted
            engine.execute("""
                    CREATE TABLE t AS (
                        SELECT x, timestamp_sequence('1970-01-01', 1_000_000) ts FROM long_sequence(10_000)
                    ) TIMESTAMP(ts) PARTITION BY DAY""", context);
            engine.execute("ALTER TABLE t ADD COLUMN i INT", context);
            engine.execute("ALTER TABLE t ADD COLUMN s SHORT", context);
            engine.execute("ALTER TABLE t ADD COLUMN b BOOLEAN", context);
            engine.execute("ALTER TABLE t ADD COLUMN v VARCHAR", context);
            engine.execute("""
                    INSERT INTO t
                        SELECT x + 10_000, timestamp_sequence(10_000_000_000, 1_000_000),
                            CASE WHEN x % 7 = 0 THEN NULL ELSE (x * 31)::INT END, (x % 300)::SHORT, x % 3 = 0,
                            CASE WHEN x % 5 = 0 THEN NULL ELSE (x % 1_000)::VARCHAR END
                        FROM long_sequence(55_536)""", context);
            engine.execute("INSERT INTO t (x, ts) VALUES (0, '1970-01-02')", context);
            engine.execute("ALTER TABLE t CONVERT PARTITION TO PARQUET LIST '1970-01-01'", context);
            engine.execute("ALTER TABLE t ALTER COLUMN i TYPE VARCHAR", context);
            engine.execute("ALTER TABLE t ALTER COLUMN s TYPE STRING", context);
            engine.execute("ALTER TABLE t ALTER COLUMN b TYPE VARCHAR", context);
            engine.execute("ALTER TABLE t ALTER COLUMN v TYPE INT", context);
            Assert.assertEquals(1, count(compiler, context, "SELECT * FROM table_partitions('t') WHERE isParquet"));
            final long initialLimit = configuration.getQueryMemoryLimitBytes();
            try {
                for (long limit : new long[]{0, 4L << 20}) {
                    setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, limit);
                    for (String sql : new String[]{
                            "SELECT x, i, s, b, v, ts FROM t",
                            // the filter reads x first and the payload of the rows it keeps afterwards
                            "SELECT x, i, s, b, v FROM t WHERE x % 997 = 3",
                            "SELECT count(*), count(i), count(s), sum(length(b)), sum(v) FROM t"
                    }) {
                        final String expected = printRows(compiler, context, sql, QueryEngine.LEGACY);
                        Assert.assertFalse(expected, expected.contains("error"));
                        final PlanAnalysis evidence = decodeEvidence(compiler, context, sql, expected);
                        Assert.assertTrue(sql, evidence.getMetric(PlanAnalysis.Metric.DECODE_WINDOWS) > (limit == 0 ? 0 : 4));
                    }
                }
            } finally {
                setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, initialLimit);
            }
        });
    }

    @Test
    public void testDecodeWindowDecompressesEachPageOnce() throws Exception {
        final int frameRows = 16_384;
        setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_ROW_GROUP_SIZE, frameRows);
        setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_DATA_PAGE_SIZE, 16 * 1024);
        final TestWorkerPool pool = new TestWorkerPool("decode-window-pages", 4, Metrics.DISABLED, WorkerPoolMode.FIBER_HOST);
        runParallel(pool, (engine, compiler, context) -> {
            // a parquet day of four row groups in pages of 16 KiB; c became VARCHAR after its day became parquet, whose
            // file keeps it INT
            engine.execute("""
                    CREATE TABLE t AS (
                        SELECT x, x * 0.5 d, rpad(x::VARCHAR, (x % 60)::INT, '.')::VARCHAR v, ('s' || (x % 17))::SYMBOL s, x::INT c,
                            timestamp_sequence('1970-01-01', 1_000_000) ts
                        FROM long_sequence(65_536)
                    ) TIMESTAMP(ts) PARTITION BY DAY""", context);
            engine.execute("INSERT INTO t (x, ts) VALUES (0, '1970-01-02')", context);
            engine.execute("ALTER TABLE t CONVERT PARTITION TO PARQUET LIST '1970-01-01'", context);
            engine.execute("ALTER TABLE t ALTER COLUMN c TYPE VARCHAR", context);
            final String sql = "SELECT x, d, v, s, c, ts FROM t";
            final String expected = printRows(compiler, context, sql, QueryEngine.LEGACY);
            final long initialLimit = configuration.getQueryMemoryLimitBytes();
            try {
                // without a memory limit, the server default, and under a large one, a driver decodes the first batch of
                // its first frame, which measures the bytes of a row, and the rest of a frame in few windows
                for (long limit : new long[]{0, 1L << 40}) {
                    setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, limit);
                    final PlanAnalysis unbounded = decodeEvidence(compiler, context, sql, expected);
                    final long windows = unbounded.getMetric(PlanAnalysis.Metric.DECODE_WINDOWS);
                    Assert.assertTrue("windows " + windows, windows > 4 && windows < 4 * frameRows / BatchRuntime.BATCH_ROW_COUNT);
                    // the pages of each frame's six chunks
                    Assert.assertTrue("pages " + unbounded.getMetric(PlanAnalysis.Metric.DECOMPRESSED_PAGES), unbounded.getMetric(PlanAnalysis.Metric.DECOMPRESSED_PAGES) >= 4 * 6);
                    // a small limit splits each frame into windows of a batch, which decompress the same pages
                    setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 4L << 20);
                    final PlanAnalysis windowed = decodeEvidence(compiler, context, sql, expected);
                    Assert.assertEquals(4 * frameRows / BatchRuntime.BATCH_ROW_COUNT + nativeRowWindows(), windowed.getMetric(PlanAnalysis.Metric.DECODE_WINDOWS));
                    Assert.assertEquals(unbounded.getMetric(PlanAnalysis.Metric.DECOMPRESSED_PAGES), windowed.getMetric(PlanAnalysis.Metric.DECOMPRESSED_PAGES));
                }
            } finally {
                setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, initialLimit);
            }
        });
    }

    @Test
    public void testDecodeWindowDeferredIndexRowsStayWithinASlot() throws Exception {
        final int frameRows = 262_144;
        setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_ROW_GROUP_SIZE, frameRows);
        // Keep the single 262,144-row row group intact as one frame so key 'a' exceeds one 64-lease gather slot.
        setProperty(PropertyKey.CAIRO_PARQUET_PAGE_INDEX_MIN_SLICE_ROWS, frameRows);
        final TestWorkerPool pool = new TestWorkerPool("decode-window-deferred", 4, Metrics.DISABLED, WorkerPoolMode.FIBER_HOST);
        runParallel(pool, (engine, compiler, context) -> {
            final long initialLimit = configuration.getQueryMemoryLimitBytes();
            try {
                for (String index : new String[]{"INDEX(s)", "INDEX(s TYPE POSTING)"}) {
                    engine.execute("DROP TABLE IF EXISTS t", context);
                    // a parquet day of one row group, whose key 'a' takes 63 rows in 64
                    engine.execute("CREATE TABLE t AS (SELECT x, CASE WHEN x % 64 = 0 THEN 'b' ELSE 'a' END::SYMBOL s, x::TIMESTAMP ts "
                            + "FROM long_sequence(" + frameRows + ")), " + index + " TIMESTAMP(ts) PARTITION BY DAY", context);
                    engine.execute("INSERT INTO t (x, s, ts) VALUES (0, 'b', '1970-01-02')", context);
                    engine.execute("ALTER TABLE t CONVERT PARTITION TO PARQUET LIST '1970-01-01'", context);
                    // in key order the index scan of a day hands the row ids of a parquet frame to a fetch; the row ids of
                    // 'a' would take 1 MiB at once, and a slot of the gather holds at most 64 batches of them
                    final String sql = "SELECT x, s FROM t WHERE s IN ('a', 'b') AND ts IN '1970-01-01' ORDER BY s, ts";
                    TestUtils.assertContains(explainBatch(compiler, context, sql), "order: s, ts");
                    final long selectedBytes = (long) (frameRows - frameRows / 64) * Integer.BYTES;
                    for (long limit : new long[]{0, 64L << 20}) {
                        setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, initialLimit);
                        final String expected = printRows(compiler, context, sql, QueryEngine.LEGACY);
                        setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, limit);
                        final PlanAnalysis evidence = decodeEvidence(compiler, context, sql, expected);
                        Assert.assertTrue(index + " limit " + limit + " retained " + evidence.getMetric(PlanAnalysis.Metric.PEAK_RETAINED_BYTES),
                                evidence.getMetric(PlanAnalysis.Metric.PEAK_RETAINED_BYTES) < selectedBytes);
                    }
                }
            } finally {
                setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, initialLimit);
            }
        });
    }

    @Test
    public void testDecodeWindowExternalFileDecompressesEachPageOnce() throws Exception {
        final TestWorkerPool pool = new TestWorkerPool("decode-window-external", 4, Metrics.DISABLED, WorkerPoolMode.FIBER_HOST);
        runParallel(pool, (engine, compiler, context) -> {
            engine.execute("""
                    CREATE TABLE e AS (
                        SELECT x, x * 0.5 d, rpad(x::VARCHAR, (x % 60)::INT, '.')::VARCHAR v, ('s' || (x % 17))::VARCHAR s,
                            timestamp_sequence('1970-01-01', 1_000_000) ts
                        FROM long_sequence(65_536)
                    )""", context);
            // four row groups of compressed pages of 16 KiB
            writeCompressedParquet(engine, "e", "e.parquet", 16_384, 16 * 1024);
            final String[] queries = {
                    "SELECT x, d, v, s, ts FROM read_parquet('e.parquet')",
                    "SELECT x, v FROM read_parquet('e.parquet') WHERE x % 3 = 0",
                    "SELECT x, v FROM read_parquet('e.parquet') LIMIT 10",
                    "SELECT x, v FROM read_parquet('e.parquet') LIMIT -10"
            };
            final long initialLimit = configuration.getQueryMemoryLimitBytes();
            try {
                for (String sql : queries) {
                    final String expected = printRows(compiler, context, sql, QueryEngine.LEGACY);
                    setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 0);
                    final PlanAnalysis unbounded = decodeEvidence(compiler, context, sql, expected);
                    // a small limit splits each row group into windows of a batch, which decompress the same pages
                    setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 4L << 20);
                    final PlanAnalysis windowed = decodeEvidence(compiler, context, sql, expected);
                    Assert.assertTrue(sql, windowed.getMetric(PlanAnalysis.Metric.DECODE_WINDOWS) > 0);
                    if (sql == queries[0]) {
                        Assert.assertTrue(unbounded.getMetric(PlanAnalysis.Metric.DECOMPRESSED_PAGES) >= 4 * 5);
                        Assert.assertEquals(4 * 16_384 / BatchRuntime.BATCH_ROW_COUNT, windowed.getMetric(PlanAnalysis.Metric.DECODE_WINDOWS));
                        Assert.assertEquals(unbounded.getMetric(PlanAnalysis.Metric.DECOMPRESSED_PAGES), windowed.getMetric(PlanAnalysis.Metric.DECOMPRESSED_PAGES));
                    }
                }
            } finally {
                setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, initialLimit);
            }
        });
    }

    @Test
    public void testDecodeWindowHeadsAdvanceWhenTheSharedAheadCapacityIsFull() throws Exception {
        final int frameRows = 8_192;
        setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_ROW_GROUP_SIZE, frameRows);
        final TestWorkerPool pool = new TestWorkerPool("decode-window-ahead", 4, Metrics.DISABLED, WorkerPoolMode.FIBER_HOST);
        runParallel(pool, (engine, compiler, context) -> {
            for (String table : new String[]{"a", "b"}) {
                engine.execute("CREATE TABLE " + table + " AS (SELECT x, rpad(x::VARCHAR, 64, 'w')::VARCHAR v, (x * 2)::TIMESTAMP ts "
                        + "FROM long_sequence(" + 16 * frameRows + ")) TIMESTAMP(ts) PARTITION BY DAY", context);
                engine.execute("INSERT INTO " + table + " (x, ts) VALUES (0, '1970-01-02')", context);
                engine.execute("ALTER TABLE " + table + " CONVERT PARTITION TO PARQUET LIST '1970-01-01'", context);
            }
            // the merge holds the head of both gathers, whose windows run ahead into the capacity they share
            final String sql = "SELECT ts, x, v FROM (SELECT ts, x, v FROM a UNION ALL SELECT ts, x, v FROM b) ORDER BY ts";
            final long initialLimit = configuration.getQueryMemoryLimitBytes();
            setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 8L << 20);
            final QueryEngine previousEngine = context.getQueryEngine();
            context.setQueryEngine(QueryEngine.BATCH);
            engine.getBatchTestHooks().setParallelMergeDeclined(true);
            try (RecordCursorFactory factory = compiler.compile(sql, context).getRecordCursorFactory()) {
                final StringSink plan = new StringSink();
                TestUtils.printSql(compiler, context, "EXPLAIN " + sql, plan);
                TestUtils.assertContains(plan, "Merge Union All");
                try (BatchMetrics metrics = BatchMetrics.open(); RecordCursor cursor = factory.getCursor(context)) {
                    Assert.assertTrue(cursor.hasNext());
                    awaitDriversParked(pool);
                    final MemoryTracker tracker = context.getMemoryTracker();
                    final long ahead = tracker.getBudget().getGatherAheadBytes();
                    // the windows ahead of both heads stay within the quarter of the limit the exchanges share
                    Assert.assertTrue("ahead " + ahead, ahead > 0 && ahead <= tracker.getLimit() / 4);
                    long rows = 1;
                    long previous = Long.MIN_VALUE;
                    while (cursor.hasNext()) {
                        final long ts = cursor.getRecord().getTimestamp(0);
                        Assert.assertTrue(ts >= previous);
                        previous = ts;
                        rows++;
                    }
                    Assert.assertEquals(2 * (16L * frameRows + 1), rows);
                    Assert.assertEquals(0, tracker.getBudget().getGatherAheadBytes());
                    Assert.assertTrue(metrics.get(PlanAnalysis.Metric.DECODE_WINDOWS) > 2 * 16);
                    // producers that waited for the shared capacity resumed when the other exchange released some
                    final long aheadWakes = metrics.get(PlanAnalysis.Metric.AHEAD_WAKES);
                    Assert.assertTrue("wakes " + aheadWakes, aheadWakes > 0);
                }
            } finally {
                engine.getBatchTestHooks().setParallelMergeDeclined(false);
                setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, initialLimit);
                context.setQueryEngine(previousEngine);
            }
        });
    }

    @Test
    public void testDecodeWindowIndexReadsDecompressEachPageOnce() throws Exception {
        final int frameRows = 65_536;
        setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_ROW_GROUP_SIZE, frameRows);
        setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_DATA_PAGE_SIZE, 16 * 1024);
        final TestWorkerPool pool = new TestWorkerPool("decode-window-index", 4, Metrics.DISABLED, WorkerPoolMode.FIBER_HOST);
        runParallel(pool, (engine, compiler, context) -> {
            final long initialLimit = configuration.getQueryMemoryLimitBytes();
            try {
                for (String index : new String[]{"INDEX(s)", "INDEX(s TYPE POSTING)"}) {
                    engine.execute("DROP TABLE IF EXISTS t", context);
                    // a parquet day of two row groups; 'a' is every 8th row, 'b' every 64th, 'd' most rows of a run in
                    // each row group, and c became VARCHAR after the day became parquet
                    engine.execute("""
                            CREATE TABLE t AS (
                                SELECT x, rpad(x::VARCHAR, (x % 60)::INT, '.')::VARCHAR v,
                                    CASE WHEN x % 8 = 0 THEN 'a' WHEN x % 64 = 1 THEN 'b'
                                        WHEN x % 65_536 BETWEEN 30_000 AND 36_000 THEN 'd' ELSE 'c' END::SYMBOL s, x::INT c,
                                    timestamp_sequence('1970-01-01', 500_000) ts
                                FROM long_sequence(131_072)
                            ), """ + index + " TIMESTAMP(ts) PARTITION BY DAY", context);
                    // the native day holds no selected row, whose batch would read its storage of selected rows
                    engine.execute("INSERT INTO t (x, s, ts) VALUES (0, 'c', '1970-01-02')", context);
                    engine.execute("ALTER TABLE t CONVERT PARTITION TO PARQUET LIST '1970-01-01'", context);
                    engine.execute("ALTER TABLE t ALTER COLUMN c TYPE VARCHAR", context);
                    setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 0);
                    // every page of the day holds rows of 'a' and of 'b', which a scan decompresses once
                    final String scan = "SELECT x, v, s, c, ts FROM t";
                    final long pages = decodeEvidence(compiler, context, scan, printRows(compiler, context, scan, QueryEngine.LEGACY)).getMetric(PlanAnalysis.Metric.DECOMPRESSED_PAGES);
                    final String[] everyPage = {
                            scan + " WHERE s = 'a'",
                            scan + " WHERE s = 'b'",
                            scan + " WHERE s = 'a' ORDER BY ts DESC"
                    };
                    // in key order the scan defers the rows of a parquet frame to a fetch, which copies them
                    final String deferred = scan + " WHERE s IN ('a', 'b')";
                    final String[] queries = {
                            scan + " WHERE s IN ('a', 'b') ORDER BY ts",
                            scan + " WHERE s = 'a' LIMIT 5",
                            scan + " WHERE s = 'a' LIMIT -5",
                            scan + " WHERE s = 'b' ORDER BY ts DESC LIMIT 7",
                            scan + " WHERE s IN ('a', 'b') LATEST ON ts PARTITION BY s"
                    };
                    for (long limit : new long[]{0, 4L << 20}) {
                        for (String sql : everyPage) {
                            setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, initialLimit);
                            final String expected = printRows(compiler, context, sql, QueryEngine.LEGACY);
                            setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, limit);
                            final PlanAnalysis evidence = decodeEvidence(compiler, context, sql, expected);
                            // the selected rows decode in windows of packed rows, which keep no frame and copy no batch
                            Assert.assertTrue(index + ": " + sql + " windows " + evidence.getMetric(PlanAnalysis.Metric.DECODE_WINDOWS), evidence.getMetric(PlanAnalysis.Metric.DECODE_WINDOWS) >= 2);
                            Assert.assertEquals(index + ": " + sql, pages, evidence.getMetric(PlanAnalysis.Metric.DECOMPRESSED_PAGES));
                        }
                        for (String sql : queries) {
                            setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, initialLimit);
                            final String expected = printRows(compiler, context, sql, QueryEngine.LEGACY);
                            setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, limit);
                            decodeEvidence(compiler, context, sql, expected);
                        }
                        setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, initialLimit);
                        String expected = printRows(compiler, context, deferred, QueryEngine.LEGACY);
                        setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, limit);
                        decodeEvidence(compiler, context, deferred, expected);
                        // the windows of a run of rows are dense: their VARCHAR values stay in their pages
                        final String run = scan + " WHERE s = 'd'";
                        setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, initialLimit);
                        expected = printRows(compiler, context, run, QueryEngine.LEGACY);
                        setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, limit);
                        final PlanAnalysis dense = decodeEvidence(compiler, context, run, expected);
                        Assert.assertTrue(index + " windows " + dense.getMetric(PlanAnalysis.Metric.DECODE_WINDOWS), dense.getMetric(PlanAnalysis.Metric.DECODE_WINDOWS) >= 2);
                        Assert.assertEquals(index, 0, dense.getMetric(PlanAnalysis.Metric.PACKED_COPIED_BYTES));
                    }
                    // under a limit a window holds a batch of packed rows: the queued batches keep at most the windows
                    // of a slot
                    setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, initialLimit);
                    final String expected = printRows(compiler, context, everyPage[0], QueryEngine.LEGACY);
                    setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 4L << 20);
                    final PlanAnalysis evidence = decodeEvidence(compiler, context, everyPage[0], expected);
                    Assert.assertTrue("retained " + evidence.getMetric(PlanAnalysis.Metric.PEAK_RETAINED_BYTES), evidence.getMetric(PlanAnalysis.Metric.PEAK_RETAINED_BYTES) < (4L << 20) / 4);
                }
            } finally {
                setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, initialLimit);
            }
        });
    }

    @Test
    public void testDecodeWindowKeyFilterOverNativeFramesReleasesReadRows() throws Exception {
        final TestWorkerPool pool = new TestWorkerPool("decode-window-key-filter", 4, Metrics.DISABLED, WorkerPoolMode.FIBER_HOST);
        runParallel(pool, (engine, compiler, context) -> {
            // one native frame, a morsel, whose key 'a' takes three rows in four: the index scan samples the key and
            // reads the frame with the key as a filter
            engine.execute("CREATE TABLE t AS (SELECT x, CASE WHEN x % 4 = 0 THEN 'b' ELSE 'a' END::SYMBOL s, x::TIMESTAMP ts "
                    + "FROM long_sequence(100_000)), INDEX(s) TIMESTAMP(ts) PARTITION BY DAY", context);
            final String sql = "SELECT x FROM t WHERE s = 'a'";
            final String expected = printRows(compiler, context, sql, QueryEngine.LEGACY);
            final int selected = 75_000;
            final long initialLimit = configuration.getQueryMemoryLimitBytes();
            setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 64L << 20);
            context.changePageFrameSizes(1_000_000, 1_000_000);
            TestUtils.assertContains(explainBatch(compiler, context, sql), "sampled rows, threshold 1/4");
            final QueryEngine previousEngine = context.getQueryEngine();
            context.setQueryEngine(QueryEngine.BATCH);
            try (RecordCursorFactory factory = compiler.compile(sql, context).getRecordCursorFactory();
                 RecordCursor cursor = factory.getCursor(context)) {
                final StringSink actual = new StringSink();
                CursorPrinter.println(factory.getMetadata(), actual);
                Assert.assertTrue(cursor.hasNext());
                // every batch of the morsel waits in the gather
                awaitDriversParked(pool);
                final MemoryTracker tracker = context.getMemoryTracker();
                final long queued = tracker.getUsed();
                long held = -1;
                int rows = 0;
                do {
                    CursorPrinter.println(cursor.getRecord(), factory.getMetadata(), actual);
                    if (++rows == selected) {
                        held = tracker.getUsed();
                    }
                } while (cursor.hasNext());
                TestUtils.assertEquals(sql, expected, actual);
                // each batch holds the rows it selected, which the consumer releases with it: at the last row the batches
                // before it have let go of theirs
                Assert.assertTrue("released " + (queued - held), held >= 0 && queued - held >= (long) selected * Integer.BYTES / 2);
            } finally {
                context.restoreToDefaultPageFrameSizes();
                setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, initialLimit);
                context.setQueryEngine(previousEngine);
            }
            // a backward read selects the rows of each batch from the end of the frame
            final String backward = sql + " ORDER BY ts DESC";
            TestUtils.assertContains(explainBatch(compiler, context, backward), "sampled rows, threshold 1/4");
            decodeEvidence(compiler, context, backward, printRows(compiler, context, backward, QueryEngine.LEGACY));
            // a day written before the key column existed reads its rows as the NULL key, as do NULL values
            engine.execute("CREATE TABLE u (x LONG, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY", context);
            engine.execute("INSERT INTO u SELECT x, x::TIMESTAMP FROM long_sequence(1_000)", context);
            engine.execute("ALTER TABLE u ADD COLUMN s SYMBOL INDEX", context);
            engine.execute("INSERT INTO u SELECT x, '1970-01-02'::TIMESTAMP + x, CASE WHEN x % 8 = 0 THEN NULL WHEN x % 8 = 4 THEN 'b' ELSE 'a' END "
                    + "FROM long_sequence(8_000)", context);
            for (String keys : new String[]{"s = 'a'", "s IN ('a', NULL)"}) {
                final String nulls = "SELECT x, s FROM u WHERE " + keys;
                TestUtils.assertContains(explainBatch(compiler, context, nulls), "sampled rows, threshold 1/");
                decodeEvidence(compiler, context, nulls, printRows(compiler, context, nulls, QueryEngine.LEGACY));
            }
        });
    }

    @Test
    public void testDecodeWindowLatestCandidatesKeepOnlyTheirWinners() throws Exception {
        final int frameRows = 8192;
        final int frameCount = 16;
        final int tag = MemoryTag.NATIVE_PARQUET_PARTITION_DECODER;
        // a winner is one row of x, k, v and ts
        final long rowBytes = 3L * Long.BYTES + Integer.BYTES;
        setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_ROW_GROUP_SIZE, frameRows);
        setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_DATA_PAGE_SIZE, 4 * 1024);
        // eight drivers claim up to 32 morsels ahead of the gather's head, every morsel of the query, so the others
        // complete while the head waits, whichever thread evaluates it
        final TestWorkerPool pool = new TestWorkerPool("decode-window-latest", 8, Metrics.DISABLED, WorkerPoolMode.FIBER_HOST);
        runParallel(pool, (engine, compiler, context) -> {
            // frame i of the parquet day holds the rows of key ki alone; the native day holds no key the query reads
            engine.execute("CREATE TABLE t AS (SELECT x, ('k' || ((x - 1) / " + frameRows + "))::SYMBOL k, x * 3 v, x::TIMESTAMP ts "
                    + "FROM long_sequence(" + frameCount * frameRows + ")), INDEX(k) TIMESTAMP(ts) PARTITION BY DAY", context);
            engine.execute("INSERT INTO t VALUES (0, 'z', 0, '1970-01-02')", context);
            engine.execute("ALTER TABLE t CONVERT PARTITION TO PARQUET LIST '1970-01-01'", context);
            final StringSink keys = new StringSink();
            for (int i = 0; i < frameCount; i++) {
                keys.put(i == 0 ? "'k" : ", 'k").put(i).put('\'');
            }
            // a LATEST ON whose candidate predicate reads columns of a parquet frame evaluates its candidates over the
            // columns it decodes for them, and decodes its winners packed, so no batch holds the decoded frame. No row
            // of the newest frame, the head of the gather, passes the predicate, which row group statistics cannot prune
            final String sql = "SELECT x, k, v, ts FROM t WHERE k IN (" + keys + ") AND test_latched_counter() AND (x - 1) / "
                    + frameRows + " < " + (frameCount - 1) + " LATEST ON ts PARTITION BY k";
            TestLatchedCounterFunctionFactory.reset(null);
            final String expected = printRows(compiler, context, sql, QueryEngine.LEGACY);
            final long before = Unsafe.getMemUsedByTag(tag);
            final AtomicReference<PlanAnalysis> runningMetrics = new AtomicReference<>();
            final AtomicLong decodedWhileHeadWaits = new AtomicLong(-1);
            final AtomicBoolean isGuardFired = new AtomicBoolean();
            // the evaluation of the head waits until the drivers have decoded the winner of every other frame and let go
            // of the columns they decoded for their candidates, while the consumer waits for the head
            TestLatchedCounterFunctionFactory.reset(new TestLatchedCounterFunctionFactory.Callback() {
                @Override
                public boolean canReadAhead() {
                    return true;
                }

                @Override
                public boolean onGet(Record rec, int count) {
                    if (rec.getLong(0) > (frameCount - 1) * frameRows && decodedWhileHeadWaits.get() < 0) {
                        final long deadline = System.nanoTime() + 10_000_000_000L;
                        while (runningMetrics.get().getMetric(PlanAnalysis.Metric.DECODE_WINDOWS) < frameCount - 1
                                || Unsafe.getMemUsedByTag(tag) - before >= 2L * frameRows * rowBytes) {
                            if (System.nanoTime() > deadline) {
                                isGuardFired.set(true);
                                break;
                            }
                            Os.pause();
                        }
                        decodedWhileHeadWaits.set(Unsafe.getMemUsedByTag(tag) - before);
                    }
                    return true;
                }
            });
            final QueryEngine previousEngine = context.getQueryEngine();
            context.setQueryEngine(QueryEngine.BATCH);
            try (RecordCursorFactory factory = compiler.compile(sql, context).getRecordCursorFactory()) {
                final StringSink actual = new StringSink();
                try (BatchMetrics metrics = BatchMetrics.open()) {
                    runningMetrics.set(metrics.metrics());
                    try (RecordCursor cursor = factory.getCursor(context)) {
                        CursorPrinter.println(factory.getMetadata(), actual);
                        while (cursor.hasNext()) {
                            CursorPrinter.println(cursor.getRecord(), factory.getMetadata(), actual);
                        }
                    }
                }
                TestUtils.assertEquals(sql, expected, actual);
                // the queued winners of the 15 frames below the head hold their packed rows alone: what is decoded is the
                // head's candidate column, where 15 frames whose decoded columns the winners read would hold 15 frames
                Assert.assertFalse("decoded " + decodedWhileHeadWaits.get(), isGuardFired.get());
                Assert.assertTrue("decoded " + decodedWhileHeadWaits.get(), decodedWhileHeadWaits.get() >= 0);
            } finally {
                TestLatchedCounterFunctionFactory.reset(null);
                context.setQueryEngine(previousEngine);
            }
            Assert.assertEquals(before, Unsafe.getMemUsedByTag(tag));

            // 16_384 keys in a parquet frame of 32_768 rows in pages of 512 rows: the candidates decode the columns their
            // predicate reads and the winners the others in packed windows, which decompress each page once however many
            // windows a limit splits them into, as a scan of those columns does
            final int keyCount = 16_384;
            setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_ROW_GROUP_SIZE, 2 * keyCount);
            final long initialLimit = configuration.getQueryMemoryLimitBytes();
            try {
                for (String index : new String[]{"INDEX(k)", "INDEX(k TYPE POSTING)"}) {
                    engine.execute("DROP TABLE IF EXISTS u", context);
                    engine.execute("DROP TABLE IF EXISTS n", context);
                    engine.execute("CREATE TABLE u AS (SELECT x, ('k' || (x % " + keyCount + "))::SYMBOL k, rpad(x::VARCHAR, 40, 'v')::VARCHAR v, "
                            + "x::TIMESTAMP ts FROM long_sequence(" + 2 * keyCount + ")), " + index + " TIMESTAMP(ts) PARTITION BY DAY", context);
                    engine.execute("CREATE TABLE n AS (SELECT * FROM u), " + index + " TIMESTAMP(ts) PARTITION BY DAY", context);
                    engine.execute("INSERT INTO u (x, k, ts) VALUES (0, 'k1', '1970-01-02')", context);
                    engine.execute("ALTER TABLE u CONVERT PARTITION TO PARQUET LIST '1970-01-01'", context);
                    // the index reads the latest candidates of every key, whose predicate fails the newest row of a key in
                    // three or more, whose winner is an older row; the native day holds the winner of k1
                    final StringSink allKeys = new StringSink();
                    for (int i = 0; i < keyCount; i++) {
                        allKeys.put(i == 0 ? "'k" : ", 'k").put(i).put('\'');
                    }
                    // a predicate over a LONG, one over a LONG, a VARCHAR and the SYMBOL key, whose winners copy the
                    // values of those columns, and one over every column the read decodes, which leaves the winners
                    // nothing to decode
                    final String[][] shapes = {
                            {"x, k, v, ts", "x % 3 <> 0"},
                            {"x, k, v, ts", "x % 3 <> 0 AND v NOT LIKE '%5v%' AND k <> 'k5'"},
                            {"x, k, ts", "x % 3 <> 0 AND ts::LONG % 7 <> 0 AND k <> 'k5'"}
                    };
                    for (String[] shape : shapes) {
                        final String predicate = shape[1];
                        final String latest = " WHERE k IN (" + allKeys + ") AND " + predicate + " LATEST ON ts PARTITION BY k";
                        final String parquet = "SELECT " + shape[0] + " FROM u" + latest;
                        TestUtils.assertContains(explainBatch(compiler, context, parquet), "Index Scan");
                        setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 0);
                        final String scan = "SELECT " + shape[0] + " FROM u WHERE ts IN '1970-01-01'";
                        final long pages = decodeEvidence(compiler, context, scan, printRows(compiler, context, scan, QueryEngine.LEGACY)).getMetric(PlanAnalysis.Metric.DECOMPRESSED_PAGES);
                        final String parquetExpected = printRows(compiler, context, parquet, QueryEngine.LEGACY);
                        final String nativeLatest = "SELECT " + shape[0] + " FROM n" + latest;
                        final String nativeExpected = printRows(compiler, context, nativeLatest, QueryEngine.LEGACY);
                        for (long limit : new long[]{0, 16L << 20}) {
                            setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, limit);
                            final PlanAnalysis evidence = decodeEvidence(compiler, context, parquet, parquetExpected);
                            // the first window takes a batch of the winners, the next the rest or what a limit allows
                            Assert.assertTrue(index + " " + predicate + " limit " + limit + " windows " + evidence.getMetric(PlanAnalysis.Metric.DECODE_WINDOWS),
                                    evidence.getMetric(PlanAnalysis.Metric.DECODE_WINDOWS) >= 2);
                            Assert.assertEquals(index + " " + predicate + " limit " + limit, pages, evidence.getMetric(PlanAnalysis.Metric.DECOMPRESSED_PAGES));
                            decodeEvidence(compiler, context, nativeLatest, nativeExpected);
                        }
                    }
                }
            } finally {
                setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, initialLimit);
            }
        });
    }

    @Test
    public void testDecodeWindowOversizedValueTravelsAsTheHead() throws Exception {
        final int frameRows = 8_192;
        setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_ROW_GROUP_SIZE, frameRows);
        final TestWorkerPool pool = new TestWorkerPool("decode-window-oversized", 4, Metrics.DISABLED, WorkerPoolMode.FIBER_HOST);
        runParallel(pool, (engine, compiler, context) -> {
            // one value of 600_000 bytes in the third frame of a parquet day
            engine.execute("""
                    CREATE TABLE t AS (
                        SELECT x, CASE WHEN x = 20_000 THEN rpad('v', 600_000, 'w') ELSE 'v' END::VARCHAR v,
                            timestamp_sequence('1970-01-01', 1_000_000) ts
                        FROM long_sequence(40_000)
                    ) TIMESTAMP(ts) PARTITION BY DAY""", context);
            engine.execute("INSERT INTO t (x, ts) VALUES (0, '1970-01-02')", context);
            engine.execute("ALTER TABLE t CONVERT PARTITION TO PARQUET LIST '1970-01-01'", context);
            final long initialLimit = configuration.getQueryMemoryLimitBytes();
            // a window of the gather takes about 50 KiB under this limit; the window that holds the value takes more
            setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 4L << 20);
            final QueryEngine previousEngine = context.getQueryEngine();
            context.setQueryEngine(QueryEngine.BATCH);
            try {
                try (RecordCursorFactory factory = compiler.compile("SELECT x, v FROM t", context).getRecordCursorFactory();
                     RecordCursor cursor = factory.getCursor(context)) {
                    for (long x = 1; x <= 40_000; x++) {
                        Assert.assertTrue(cursor.hasNext());
                        Assert.assertEquals(x, cursor.getRecord().getLong(0));
                        Assert.assertEquals(x == 20_000 ? 600_000 : 1, cursor.getRecord().getVarcharSize(1));
                    }
                    // the row of the native day, whose v is NULL
                    Assert.assertTrue(cursor.hasNext());
                    Assert.assertEquals(0, cursor.getRecord().getLong(0));
                    Assert.assertEquals(-1, cursor.getRecord().getVarcharSize(1));
                    Assert.assertFalse(cursor.hasNext());
                }
                // a value above the query's limit fails as any allocation over it does
                setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 512L << 10);
                try (RecordCursorFactory factory = compiler.compile("SELECT x, v FROM t", context).getRecordCursorFactory();
                     RecordCursor cursor = factory.getCursor(context)) {
                    final CairoException error = Assert.assertThrows(CairoException.class, () -> {
                        while (cursor.hasNext()) {
                            cursor.getRecord().getLong(0);
                        }
                    });
                    TestUtils.assertContains(error.getFlyweightMessage(), "query memory limit exceeded");
                    Assert.assertTrue(error.isOutOfMemory());
                }
            } finally {
                setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, initialLimit);
                context.setQueryEngine(previousEngine);
            }
        });
    }

    @Test
    public void testDecodeWindowPayloadPartFailureReleasesItsStorage() throws Exception {
        setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_ROW_GROUP_SIZE, 16_384);
        final TestWorkerPool pool = new TestWorkerPool("decode-window-part-failure", 4, Metrics.DISABLED, WorkerPoolMode.FIBER_HOST);
        runParallel(pool, (engine, compiler, context) -> {
            // a chunk of v is one page of 64 MiB, which the payload of the first part of a window decompresses
            engine.execute("""
                    CREATE TABLE t AS (
                        SELECT x, rpad(x::VARCHAR, 4_000, 'w')::VARCHAR v, timestamp_sequence('1970-01-01', 100_000) ts
                        FROM long_sequence(32_768)
                    ) TIMESTAMP(ts) PARTITION BY DAY""", context);
            engine.execute("INSERT INTO t (x, ts) VALUES (0, '1970-01-02')", context);
            engine.execute("ALTER TABLE t CONVERT PARTITION TO PARQUET LIST '1970-01-01'", context);
            final String sql = "SELECT x, v FROM t WHERE x % 2 = 0";
            final String expected = printRows(compiler, context, sql, QueryEngine.LEGACY);
            final long initialLimit = configuration.getQueryMemoryLimitBytes();
            setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 4L << 20);
            final QueryEngine previousEngine = context.getQueryEngine();
            context.setQueryEngine(QueryEngine.BATCH);
            try (RecordCursorFactory factory = compiler.compile(sql, context).getRecordCursorFactory()) {
                for (int execution = 0; execution < 2; execution++) {
                    try (RecordCursor cursor = factory.getCursor(context)) {
                        while (cursor.hasNext()) {
                            cursor.getRecord().getLong(0);
                        }
                        Assert.fail("the payload fits the limit");
                    } catch (CairoException e) {
                        // the decode's own failure, which the release of the part's storage keeps
                        TestUtils.assertContains(e.getFlyweightMessage(), "query memory limit exceeded [workload=QUERY");
                    }
                }
            } finally {
                setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, initialLimit);
                context.setQueryEngine(previousEngine);
            }
            // nothing the failed executions decoded stays, and the table reads again
            decodeEvidence(compiler, context, sql, expected);
        });
    }

    @Test
    public void testDecodeWindowSparseFilterCopiesOnlyKeptRows() throws Exception {
        final int frameRows = 32_768;
        setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_ROW_GROUP_SIZE, frameRows);
        final TestWorkerPool pool = new TestWorkerPool("decode-window-sparse", 4, Metrics.DISABLED, WorkerPoolMode.FIBER_HOST);
        runParallel(pool, (engine, compiler, context) -> {
            // a: one frame of 4_096 rows, which a filtered scan decodes in one window
            engine.execute("""
                    CREATE TABLE a AS (
                        SELECT x, x * 2 y, x * 3 z, timestamp_sequence('1970-01-01', 1_000_000) ts FROM long_sequence(4_096)
                    ) TIMESTAMP(ts) PARTITION BY DAY""", context);
            // t: eight frames with a VARCHAR payload, and c converted from INT to VARCHAR
            engine.execute("""
                    CREATE TABLE t AS (
                        SELECT x, x * 2 y, rpad(x::VARCHAR, (x % 40)::INT, '.')::VARCHAR v, x::INT c,
                            timestamp_sequence('1970-01-01', 100_000) ts
                        FROM long_sequence(262_144)
                    ) TIMESTAMP(ts) PARTITION BY DAY""", context);
            for (String table : new String[]{"a", "t"}) {
                engine.execute("INSERT INTO " + table + " (x, ts) VALUES (0, '1970-01-02')", context);
                engine.execute("ALTER TABLE " + table + " CONVERT PARTITION TO PARQUET LIST '1970-01-01'", context);
            }
            engine.execute("ALTER TABLE t ALTER COLUMN c TYPE VARCHAR", context);
            // the filter reads x first; a window that keeps at most a quarter of its rows decodes their payload
            // packed, and its batches copy the 8 bytes of x of each of their rows, while a denser window copies nothing
            final String[][] fixedWidth = {
                    // 1_024 rows of 4_096, a quarter: packs
                    {"SELECT x, y, z FROM a WHERE x % 4 = 1", Long.toString(1_024 * Long.BYTES)},
                    // 1_025 rows, more than a quarter: dense
                    {"SELECT x, y, z FROM a WHERE x % 4 = 1 OR x = 2", "0"},
                    // half the rows: dense
                    {"SELECT x, y, z FROM a WHERE x % 2 = 1", "0"}
            };
            for (String[] query : fixedWidth) {
                final PlanAnalysis evidence = decodeEvidence(compiler, context, query[0], printRows(compiler, context, query[0], QueryEngine.LEGACY));
                Assert.assertEquals(query[0], Long.parseLong(query[1]), evidence.getMetric(PlanAnalysis.Metric.PACKED_COPIED_BYTES));
            }
            final long initialLimit = configuration.getQueryMemoryLimitBytes();
            final long limit = 8L << 20;
            try {
                // one row of each frame survives: a packed window copies its x and the bytes of its v out of the page
                final String sparse = "SELECT x, y, v, c FROM t WHERE x % 32_768 = 1";
                final String expected = printRows(compiler, context, sparse, QueryEngine.LEGACY);
                final String copied = printRows(compiler, context, "SELECT count() * 8 + sum(length(v)) copied FROM t WHERE x % 32_768 = 1", QueryEngine.LEGACY);
                setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, limit);
                PlanAnalysis evidence = decodeEvidence(compiler, context, sparse, expected);
                Assert.assertEquals(copied, "copied\n" + evidence.getMetric(PlanAnalysis.Metric.PACKED_COPIED_BYTES) + "\n");
                Assert.assertTrue(evidence.getMetric(PlanAnalysis.Metric.DECODE_WINDOWS) > 8);
                // the queued batches keep their packed rows, not the x of their windows
                Assert.assertTrue("retained " + evidence.getMetric(PlanAnalysis.Metric.PEAK_RETAINED_BYTES), evidence.getMetric(PlanAnalysis.Metric.PEAK_RETAINED_BYTES) < (long) frameRows * Long.BYTES);
                // half the rows survive: the windows the filter reads first stay dense and copy nothing
                final String dense = "SELECT x, y, v, c FROM t WHERE x % 2 = 0";
                setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, initialLimit);
                final String denseExpected = printRows(compiler, context, dense, QueryEngine.LEGACY);
                setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, limit);
                evidence = decodeEvidence(compiler, context, dense, denseExpected);
                Assert.assertEquals(0, evidence.getMetric(PlanAnalysis.Metric.PACKED_COPIED_BYTES));
            } finally {
                setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, initialLimit);
            }
        });
    }

    @Test
    public void testDecodeWindowSparseFilterLeavesAbsentColumnsUncopied() throws Exception {
        final int frameRows = 4_096;
        setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_ROW_GROUP_SIZE, frameRows);
        assertMemoryLeak(() -> {
            // one Parquet frame, which a filtered scan decodes in one window, and b, added after the conversion, which the
            // frame does not hold
            execute("CREATE TABLE t AS (SELECT x, x * 2 y, x * 3 z, timestamp_sequence('1970-01-01', 1_000_000) ts FROM long_sequence("
                    + frameRows + ")) TIMESTAMP(ts) PARTITION BY DAY");
            execute("INSERT INTO t (x, ts) VALUES (0, '1970-01-02')");
            execute("ALTER TABLE t CONVERT PARTITION TO PARQUET LIST '1970-01-01'");
            execute("ALTER TABLE t ADD COLUMN b INT");
            try (SqlCompiler compiler = engine.getSqlCompiler();
                 SqlExecutionContextImpl serial = new SqlExecutionContextImpl(engine, 0).with(sqlExecutionContext.getSecurityContext())) {
                // the filter reads x and b first; a window that keeps at most a quarter of its rows copies the 8 bytes of
                // x of each row it keeps into its batches, and leaves b absent, while a denser window copies nothing
                final String[][] queries = {
                        {"SELECT x, y, z FROM t WHERE x % 4 = 1 AND b IS NULL", Long.toString(frameRows / 4 * Long.BYTES)},
                        {"SELECT x, y, z FROM t WHERE x % 4 = 1 AND b IS NULL ORDER BY ts DESC", Long.toString(frameRows / 4 * Long.BYTES)},
                        {"SELECT x, y, z FROM t WHERE x % 2 = 1 AND b IS NULL", "0"},
                        {"SELECT x, y, z FROM t WHERE x % 2 = 1 AND b IS NULL ORDER BY ts DESC", "0"},
                        // b alone keeps every row: dense
                        {"SELECT x, y, z FROM t WHERE b IS NULL", "0"}
                };
                for (String[] query : queries) {
                    final PlanAnalysis evidence = decodeEvidence(compiler, serial, query[0], printRows(compiler, serial, query[0], QueryEngine.LEGACY));
                    Assert.assertEquals(query[0], 1 + nativeRowWindows(), evidence.getMetric(PlanAnalysis.Metric.DECODE_WINDOWS));
                    Assert.assertEquals(query[0], Long.parseLong(query[1]), evidence.getMetric(PlanAnalysis.Metric.PACKED_COPIED_BYTES));
                }
            }
        });
    }

    @Test
    public void testDecodeWindowSparseFilterPayloadDecompressesEachPageOnce() throws Exception {
        final int frameRows = 16_384;
        setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_ROW_GROUP_SIZE, frameRows);
        setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_DATA_PAGE_SIZE, 16 * 1024);
        final TestWorkerPool pool = new TestWorkerPool("decode-window-sparse-pages", 4, Metrics.DISABLED, WorkerPoolMode.FIBER_HOST);
        runParallel(pool, (engine, compiler, context) -> {
            // four row groups in pages of 16 KiB; s is dictionary-encoded
            engine.execute("""
                    CREATE TABLE t AS (
                        SELECT x, rpad(x::VARCHAR, (x % 60)::INT, '.')::VARCHAR v, ('s' || (x % 17))::SYMBOL s,
                            timestamp_sequence('1970-01-01', 1_000_000) ts
                        FROM long_sequence(65_536)
                    ) TIMESTAMP(ts) PARTITION BY DAY""", context);
            engine.execute("INSERT INTO t (x, ts) VALUES (0, '1970-01-02')", context);
            engine.execute("ALTER TABLE t CONVERT PARTITION TO PARQUET LIST '1970-01-01'", context);
            // a scan decompresses every page of x, v and s once
            final String scan = "SELECT x, v, s FROM t";
            final long initialLimit = configuration.getQueryMemoryLimitBytes();
            try {
                setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 0);
                final long pages = decodeEvidence(compiler, context, scan, printRows(compiler, context, scan, QueryEngine.LEGACY)).getMetric(PlanAnalysis.Metric.DECOMPRESSED_PAGES);
                Assert.assertTrue("pages " + pages, pages >= 4 * 3);
                // the filter reads x first and keeps a row in five, so every window is sparse and every page of v and s
                // holds kept rows: the windows decompress the pages of x, and their packed payload those of v and s,
                // once, however many windows a limit splits the frames into
                final String sql = scan + " WHERE x % 5 = 0";
                final String expected = printRows(compiler, context, sql, QueryEngine.LEGACY);
                // a count reads x alone, whose windows decode no payload, and a filter that keeps the last row of each
                // frame decodes windows that keep nothing before it, whose rows the estimate of v sizes
                final String count = "SELECT count() FROM t WHERE x % 5 = 0";
                final String countExpected = printRows(compiler, context, count, QueryEngine.LEGACY);
                final String last = scan + " WHERE x % 16_384 = 0";
                final String lastExpected = printRows(compiler, context, last, QueryEngine.LEGACY);
                for (long limit : new long[]{0, 4L << 20}) {
                    setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, limit);
                    final PlanAnalysis evidence = decodeEvidence(compiler, context, sql, expected);
                    Assert.assertTrue("limit " + limit + " windows " + evidence.getMetric(PlanAnalysis.Metric.DECODE_WINDOWS), evidence.getMetric(PlanAnalysis.Metric.DECODE_WINDOWS) >= 4);
                    Assert.assertTrue("limit " + limit + " packed " + evidence.getMetric(PlanAnalysis.Metric.PACKED_COPIED_BYTES), evidence.getMetric(PlanAnalysis.Metric.PACKED_COPIED_BYTES) > 0);
                    Assert.assertEquals("limit " + limit, pages, evidence.getMetric(PlanAnalysis.Metric.DECOMPRESSED_PAGES));
                    decodeEvidence(compiler, context, count, countExpected);
                    final long lastWindows = decodeEvidence(compiler, context, last, lastExpected).getMetric(PlanAnalysis.Metric.DECODE_WINDOWS);
                    // under the limit a window of a filter that has kept no row yet takes a batch: the rows its budget
                    // holds were each kept, whose payload the estimate of v sizes
                    Assert.assertTrue("windows " + lastWindows, limit == 0 || lastWindows >= 4 * frameRows / BatchRuntime.BATCH_ROW_COUNT);
                }
            } finally {
                setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, initialLimit);
            }
        });
    }

    @Test
    public void testDecodeWindowTakesTheRowsThatWouldNotFillABatch() throws Exception {
        // a frame of four batches and 1_808 rows
        final int frameRows = 10_000;
        setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_ROW_GROUP_SIZE, frameRows);
        final TestWorkerPool pool = new TestWorkerPool("decode-window-tail", 4, Metrics.DISABLED, WorkerPoolMode.FIBER_HOST);
        runParallel(pool, (engine, compiler, context) -> {
            engine.execute("""
                    CREATE TABLE t AS (
                        SELECT x, rpad(x::VARCHAR, (x % 30)::INT, '.')::VARCHAR v, timestamp_sequence('1970-01-01', 1_000_000) ts
                        FROM long_sequence(10_000)
                    ) TIMESTAMP(ts) PARTITION BY DAY""", context);
            engine.execute("INSERT INTO t (x, ts) VALUES (0, '1970-01-02')", context);
            engine.execute("ALTER TABLE t CONVERT PARTITION TO PARQUET LIST '1970-01-01'", context);
            // the first window of the morsel takes a batch, which measures the bytes of a row before the next window is
            // sized; the next takes the rest of the frame, which the budget allows: in whole batches it would leave
            // the last 1_808 rows to a window of their own
            String sql = "SELECT x, v FROM t";
            Assert.assertEquals(2 + nativeRowWindows(), decodeEvidence(compiler, context, sql, printRows(compiler, context, sql, QueryEngine.LEGACY)).getMetric(PlanAnalysis.Metric.DECODE_WINDOWS));
            // a filter that reads its columns first brings no batch sooner from a window of a batch: the first window
            // takes the rows the estimate of a row allows, the whole frame
            sql = "SELECT x, v FROM t WHERE x % 1_000 = 1";
            Assert.assertEquals(1 + nativeRowWindows(), decodeEvidence(compiler, context, sql, printRows(compiler, context, sql, QueryEngine.LEGACY)).getMetric(PlanAnalysis.Metric.DECODE_WINDOWS));
        });
    }

    @Test
    public void testDecodeWindowWindowFunctionsDecodeTheirEarlyColumnsInWindows() throws Exception {
        final int frameRows = 16_384;
        setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_ROW_GROUP_SIZE, frameRows);
        setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_DATA_PAGE_SIZE, 16 * 1024);
        final TestWorkerPool pool = new TestWorkerPool("decode-window-early", 4, Metrics.DISABLED, WorkerPoolMode.FIBER_HOST);
        runParallel(pool, (engine, compiler, context) -> {
            engine.execute("""
                    CREATE TABLE t AS (
                        SELECT x id, (x % 5)::INT k, (x * 7 % 1_000) * 0.5 d, rpad((x % 9)::VARCHAR, 40, 'p')::VARCHAR payload,
                            timestamp_sequence('1970-01-01', 1_000_000) ts
                        FROM long_sequence(65_536)
                    ) TIMESTAMP(ts) PARTITION BY DAY""", context);
            engine.execute("INSERT INTO t (id, k, d, ts) VALUES (0, 1, 0.5, '1970-01-02')", context);
            engine.execute("ALTER TABLE t CONVERT PARTITION TO PARQUET LIST '1970-01-01'", context);
            // the windows read k, d and id first, and fetch the payload of the rows they emit
            final String[] queries = {
                    "SELECT id, payload, row_number() OVER (PARTITION BY k ORDER BY d, id) rn FROM t",
                    "SELECT id, payload, sum(d) OVER (PARTITION BY k ORDER BY d DESC, id) s FROM t ORDER BY id DESC LIMIT 20"
            };
            final long initialLimit = configuration.getQueryMemoryLimitBytes();
            try {
                for (String sql : queries) {
                    setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 0);
                    final String expected = printRows(compiler, context, sql, QueryEngine.LEGACY);
                    final PlanAnalysis unbounded = decodeEvidence(compiler, context, sql, expected);
                    setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 32L << 20);
                    final PlanAnalysis windowed = decodeEvidence(compiler, context, sql, expected);
                    // the scan decodes the early columns of each of the four frames in windows, the first window of a
                    // driver a batch, and the windows decompress each page once
                    Assert.assertTrue(sql + " windows " + unbounded.getMetric(PlanAnalysis.Metric.DECODE_WINDOWS), unbounded.getMetric(PlanAnalysis.Metric.DECODE_WINDOWS) > 4);
                    Assert.assertTrue(sql + " windows " + windowed.getMetric(PlanAnalysis.Metric.DECODE_WINDOWS), windowed.getMetric(PlanAnalysis.Metric.DECODE_WINDOWS) > 4);
                    Assert.assertEquals(sql, unbounded.getMetric(PlanAnalysis.Metric.DECOMPRESSED_PAGES), windowed.getMetric(PlanAnalysis.Metric.DECOMPRESSED_PAGES));
                }
            } finally {
                setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, initialLimit);
            }
        });
    }

    @Test
    public void testDistinctOverAggregatesAndWindows() throws Exception {
        assertMemoryLeak(() -> {
            execute("""
                    CREATE TABLE t AS (
                        SELECT CASE WHEN x % 11 = 0 THEN NULL ELSE (x % 5)::INT END a, rnd_symbol('p', 'q', NULL) s,
                            rnd_varchar('u', 'v', NULL) v, (x % 3)::DOUBLE d, timestamp_sequence('2024-01-01', (x % 2) * 60_000_000) ts
                        FROM long_sequence(5_000)
                    ) TIMESTAMP(ts) PARTITION BY HOUR
                    """);
            sqlExecutionContext.changePageFrameSizes(100, 1_000);
            try {
                for (String sql : new String[]{
                        "SELECT DISTINCT count() c, count() c2 FROM t",
                        "SELECT DISTINCT a, max(a) OVER () m FROM t",
                        "SELECT DISTINCT a, row_number() OVER (PARTITION BY a) % 2 p FROM t",
                        "SELECT DISTINCT a, row_number() OVER (PARTITION BY a) % 2 p FROM t LIMIT 3",
                        "SELECT DISTINCT a, s, v, max(d) OVER (PARTITION BY s) m FROM t",
                        "SELECT DISTINCT a, max(a) OVER () m FROM t LIMIT 2",
                        "SELECT DISTINCT a, max(a) OVER () m FROM t LIMIT 1, 3",
                        "SELECT DISTINCT a, max(a) OVER () m FROM t LIMIT -2",
                        "SELECT DISTINCT a, max(a) OVER () m FROM t ORDER BY a DESC",
                        "SELECT DISTINCT a, max(a) OVER () m FROM t WHERE a < 0",
                        "SELECT DISTINCT a, max(a) OVER () m FROM t WHERE ts = '2024-01-01'",
                        // the tuples of each timestamp alone, in the input's order
                        "SELECT DISTINCT ts, a, max(a) OVER () m FROM t",
                        "SELECT * FROM (SELECT DISTINCT a, max(a) OVER () m FROM t) WHERE a > 1",
                        "SELECT DISTINCT a, max(a) OVER () m FROM t UNION ALL SELECT DISTINCT a, min(a) OVER () FROM t"
                }) {
                    assertBatchMatchesLegacy(sql);
                }
                // the order of the rows of one timestamp is open
                assertBatchMatchesLegacyByBucket("SELECT DISTINCT ts, s, v, max(a) OVER () m FROM t ORDER BY ts DESC", true);
                // an aggregate emits its groups in the order of its map
                assertBatchMatchesLegacyUnordered("SELECT DISTINCT s, count() c FROM t");
                assertBatchMatchesLegacyUnordered("SELECT DISTINCT count() > 1_000 big FROM t GROUP BY a");
            } finally {
                sqlExecutionContext.restoreToDefaultPageFrameSizes();
            }
            assertExplain("SELECT DISTINCT s, count() c FROM t", """
                    ---------------------------------------
                    | Id | Operation    | Table | Workers |
                    ---------------------------------------
                    |  0 | Group By     |       |       1 |
                    |  1 | └─Table Scan | t     |       1 |
                    ---------------------------------------
                    
                      0 - keys: [s]
                          values: [count() AS c]
                    """);
        });
    }

    @Test
    public void testFirstValueIgnoreNullsOverPrefixFrames() throws Exception {
        assertMemoryLeak(() -> {
            // every partition starts with NULLs: the first rows of a prefix frame have no value
            execute("""
                    CREATE TABLE pf AS (
                        SELECT x::TIMESTAMP ts, (x % 3)::INT p, CASE WHEN x <= 7 OR x % 5 = 0 THEN NULL ELSE x END n FROM long_sequence(300)
                    ) TIMESTAMP(ts) PARTITION BY DAY""");
            execute("""
                    CREATE TABLE pft AS (
                        SELECT ts, p, n * 1.5 d, n * 3 l, (n * 86_400_000)::DATE dt, (n * 1_000_003)::TIMESTAMP t,
                            ((n % 90) / 10.0)::DECIMAL(2, 1) d8, ((n % 9_000) / 100.0)::DECIMAL(4, 2) d16, (n * 1.125)::DECIMAL(9, 3) d32,
                            (n * 1000.0625)::DECIMAL(18, 4) d64, (n * 1.5)::DECIMAL(38, 6) d128, (n * 2.25)::DECIMAL(76, 10) d256
                        FROM pf
                    ) TIMESTAMP(ts) PARTITION BY DAY""");
            // the window, then the row number its frame ends at
            final String[][] frames = {
                    {"ORDER BY ts", "a.rn"},
                    {"ORDER BY ts ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW", "a.rn"},
                    {"ORDER BY ts RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW", "a.rn"},
                    {"ORDER BY ts ROWS BETWEEN UNBOUNDED PRECEDING AND 2 FOLLOWING", "least(a.rn + 2, a.cnt)"},
                    {"ORDER BY ts ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING", "a.cnt"},
                    {"", "a.cnt"}
            };
            for (String column : new String[]{"d", "l", "dt", "t", "d8", "d16", "d32", "d64", "d128", "d256"}) {
                for (String partition : new String[]{"", "PARTITION BY p "}) {
                    final String key = partition.isEmpty() ? "0" : "p";
                    for (String[] frame : frames) {
                        final String window = "SELECT ts, first_value(" + column + ") IGNORE NULLS OVER w fi, last_value(" + column + ") IGNORE NULLS OVER w li "
                                + "FROM pft WINDOW w AS (" + partition + frame[0] + ")";
                        // the first and the last row of the frame that holds a value, from a self-join of the rows on their numbers
                        final String reference = "WITH n AS (SELECT ts, " + key + " g, " + column + " c, row_number() OVER (" + partition + "ORDER BY ts) rn, "
                                + "count(*) OVER (" + partition + ") cnt FROM pft), "
                                + "f AS (SELECT a.ts, a.g, min(CASE WHEN b.c IS NOT NULL THEN b.rn END) lo, max(CASE WHEN b.c IS NOT NULL THEN b.rn END) hi "
                                + "FROM n a JOIN n b ON a.g = b.g WHERE b.rn <= " + frame[1] + " GROUP BY a.ts, a.g) "
                                + "SELECT f.ts, x.c fi, y.c li FROM f LEFT JOIN n x ON x.g = f.g AND x.rn = f.lo LEFT JOIN n y ON y.g = f.g AND y.rn = f.hi ORDER BY f.ts";
                        final StringSink expected = new StringSink();
                        printSql(reference, expected);
                        assertLegacyWindows(window, expected);
                        assertBatch(window, expected.toString(), "ts");
                    }
                }
            }
        });
    }

    @Test
    public void testFollowingRowsFramesExplain() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE st (ts TIMESTAMP, p SYMBOL, v DOUBLE, n LONG) TIMESTAMP(ts) PARTITION BY DAY");
            final String sql = "SELECT ts, avg(v) OVER (PARTITION BY p ORDER BY ts ROWS BETWEEN 3 PRECEDING AND 2 FOLLOWING) a, "
                    + "count(*) OVER (ORDER BY ts ROWS BETWEEN CURRENT ROW AND 1 FOLLOWING) c, "
                    + "nth_value(n, 2) OVER (ORDER BY ts ROWS BETWEEN UNBOUNDED PRECEDING AND 4 FOLLOWING) nv, "
                    + "last_value(v + 1) IGNORE NULLS OVER (PARTITION BY p, n ORDER BY ts ROWS BETWEEN 1 PRECEDING AND 1 FOLLOWING) l FROM st";
            final QueryEngine previous = sqlExecutionContext.getQueryEngine();
            try {
                sqlExecutionContext.setQueryEngine(QueryEngine.LEGACY);
                assertQuery(sql)
                        .noLeakCheck()
                        .assertsPlanContaining("[avg(v) over (partition by [p] rows between 3 preceding and 2 following),"
                                + "count(*) over (rows between current row and 1 following),nth_value(n,2) over (rows between unbounded preceding and 4 following),"
                                + "last_value(v+1) ignore nulls over (partition by [p,n] rows between 1 preceding and 1 following)]");
                sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
                assertQuery(sql)
                        .noLeakCheck()
                        .assertsPlanContaining(
                                "frame: rows between 3 preceding and 2 following",
                                "frame: rows between current row and 1 following",
                                "frame: rows between unbounded preceding and 4 following",
                                "frame: rows between 1 preceding and 1 following"
                        );
            } finally {
                sqlExecutionContext.setQueryEngine(previous);
            }
        });
    }

    @Test
    public void testFollowingRowsFramesIgnoreNullsAndStatistics() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE st (ts TIMESTAMP, v DOUBLE, w DOUBLE) TIMESTAMP(ts) PARTITION BY DAY");
            execute("INSERT INTO st VALUES (1, NULL, 1), (2, 2, 2), (3, NULL, NULL), (4, 4, 3), (5, 6, 5), (6, NULL, 4)");
            final String functions = "first_value(v) IGNORE NULLS OVER w fi, last_value(v) IGNORE NULLS OVER w li, "
                    + "first_value(v) OVER w f, last_value(v) OVER w l, ksum(v) OVER w k";
            final String statistics = ", stddev_samp(v) OVER w sd, var_pop(v) OVER w vp, covar_pop(v, w) OVER w cp, corr(v, w) OVER w c";
            assertFollowingRows("SELECT ts, " + functions + statistics + " FROM st WINDOW w AS (ORDER BY ts ROWS BETWEEN 1 PRECEDING AND 1 FOLLOWING)", """
                    ts\tfi\tli\tf\tl\tk\tsd\tvp\tcp\tc
                    1970-01-01T00:00:00.000001Z\t2.0\t2.0\tnull\t2.0\t2.0\tnull\t0.0\t0.0\tnull
                    1970-01-01T00:00:00.000002Z\t2.0\t2.0\tnull\tnull\t2.0\tnull\t0.0\t0.0\tnull
                    1970-01-01T00:00:00.000003Z\t2.0\t4.0\t2.0\t4.0\t6.0\t1.4142135623730951\t1.0\t0.5\t1.0
                    1970-01-01T00:00:00.000004Z\t4.0\t6.0\tnull\t6.0\t10.0\t1.4142135623730951\t1.0\t1.0\t1.0
                    1970-01-01T00:00:00.000005Z\t4.0\t6.0\t4.0\tnull\t10.0\t1.4142135623730951\t1.0\t1.0\t1.0
                    1970-01-01T00:00:00.000006Z\t6.0\t6.0\t6.0\tnull\t6.0\tnull\t0.0\t0.0\tnull
                    """);
            assertFollowingRows("SELECT ts, " + functions + " FROM st WINDOW w AS (ORDER BY ts ROWS BETWEEN CURRENT ROW AND 2 FOLLOWING)", """
                    ts\tfi\tli\tf\tl\tk
                    1970-01-01T00:00:00.000001Z\t2.0\t2.0\tnull\tnull\t2.0
                    1970-01-01T00:00:00.000002Z\t2.0\t4.0\t2.0\t4.0\t6.0
                    1970-01-01T00:00:00.000003Z\t4.0\t6.0\tnull\t6.0\t10.0
                    1970-01-01T00:00:00.000004Z\t4.0\t6.0\t4.0\tnull\t10.0
                    1970-01-01T00:00:00.000005Z\t6.0\t6.0\t6.0\tnull\t6.0
                    1970-01-01T00:00:00.000006Z\tnull\tnull\tnull\tnull\tnull
                    """);
            // a frame of more rows than a partition can hold starts at the partition's first row, and the frames that
            // do not start there evaluate anew
            assertFollowingRows("SELECT ts, " + functions + " FROM st WINDOW w AS (ORDER BY ts ROWS BETWEEN 1 PRECEDING AND 2_147_483_646 FOLLOWING)", """
                    ts\tfi\tli\tf\tl\tk
                    1970-01-01T00:00:00.000001Z\t2.0\t6.0\tnull\tnull\t12.0
                    1970-01-01T00:00:00.000002Z\t2.0\t6.0\tnull\tnull\t12.0
                    1970-01-01T00:00:00.000003Z\t2.0\t6.0\t2.0\tnull\t12.0
                    1970-01-01T00:00:00.000004Z\t4.0\t6.0\tnull\tnull\t10.0
                    1970-01-01T00:00:00.000005Z\t4.0\t6.0\t4.0\tnull\t10.0
                    1970-01-01T00:00:00.000006Z\t6.0\t6.0\t6.0\tnull\t6.0
                    """);
            assertFollowingRows("SELECT ts, " + functions + " FROM st WINDOW w AS (ORDER BY ts ROWS BETWEEN UNBOUNDED PRECEDING AND 1 FOLLOWING)", """
                    ts\tfi\tli\tf\tl\tk
                    1970-01-01T00:00:00.000001Z\t2.0\t2.0\tnull\t2.0\t2.0
                    1970-01-01T00:00:00.000002Z\t2.0\t2.0\tnull\tnull\t2.0
                    1970-01-01T00:00:00.000003Z\t2.0\t4.0\tnull\t4.0\t6.0
                    1970-01-01T00:00:00.000004Z\t2.0\t6.0\tnull\t6.0\t12.0
                    1970-01-01T00:00:00.000005Z\t2.0\t6.0\tnull\tnull\t12.0
                    1970-01-01T00:00:00.000006Z\t2.0\t6.0\tnull\tnull\t12.0
                    """);
        });
    }

    @Test
    public void testFollowingRowsFramesInParallelBucketsCheckTheirOwnBreakers() throws Exception {
        runParallel(4, (db, compiler, context) -> {
            db.execute("""
                    CREATE TABLE fb AS (
                        SELECT timestamp_sequence('2024-01-01', 10_000_000) ts, (x % 9)::INT k,
                            CASE WHEN x % 7 = 0 THEN NULL ELSE (x % 13 - 6)::DOUBLE END v
                        FROM long_sequence(20_000)
                    ) TIMESTAMP(ts) PARTITION BY DAY""", context);
            final String sql = "SELECT ts, k, sum(v) OVER w s, count(*) OVER w c, last_value(v) OVER w l "
                    + "FROM fb WINDOW w AS (PARTITION BY k ORDER BY ts ROWS BETWEEN 2 PRECEDING AND 3 FOLLOWING)";
            final String reference = """
                    WITH n AS (SELECT *, row_number() OVER (PARTITION BY k ORDER BY ts) rn, count(*) OVER (PARTITION BY k) cnt FROM fb)
                    SELECT * FROM (
                        SELECT a.ts, a.k, sum(b.v) s, count() c, max(CASE WHEN b.rn = least(a.rn + 3, a.cnt) THEN b.v END) l
                        FROM n a JOIN n b ON a.k = b.k WHERE b.rn BETWEEN a.rn - 2 AND a.rn + 3
                    ) ORDER BY ts""";
            final StringSink expected = new StringSink();
            TestUtils.printSql(compiler, context, reference, expected);
            final SqlExecutionCircuitBreaker previous = context.getCircuitBreaker();
            final QueryEngine previousEngine = context.getQueryEngine();
            try (OwnerBreaker breaker = new OwnerBreaker(db, db.getConfiguration().getCircuitBreakerConfiguration(), Thread.currentThread())) {
                ((SqlExecutionContextImpl) context).with(breaker);
                context.setQueryEngine(QueryEngine.BATCH);
                final StringSink plan = new StringSink();
                TestUtils.printSql(compiler, context, "EXPLAIN " + sql, plan);
                TestUtils.assertContains(plan, "Cached Window");
                final StringSink actual = new StringSink();
                TestUtils.printSql(compiler, context, sql, actual);
                TestUtils.assertEquals(expected, actual);
            } finally {
                ((SqlExecutionContextImpl) context).with(previous);
                context.setQueryEngine(previousEngine);
            }
        });
    }

    @Test
    public void testFollowingRowsFramesMatchSelfJoin() throws Exception {
        assertMemoryLeak(() -> {
            createFollowingRowsTable(3_000);
            for (long[] frame : FOLLOWING_ROWS_FRAMES) {
                assertRowsFrameMatchesReference("fr", "p", frame[0], frame[1], FOLLOWING_ROWS_CALLS);
            }
            execute("CREATE TABLE fr_one AS (SELECT * FROM fr WHERE ts < '2024-01-01T21') TIMESTAMP(ts) PARTITION BY DAY");
            for (long[] frame : FOLLOWING_ROWS_FRAMES) {
                assertRowsFrameMatchesReference("fr_one", null, frame[0], frame[1], FOLLOWING_ROWS_CALLS);
            }
        });
    }

    @Test
    public void testFollowingRowsFramesOverEveryType() throws Exception {
        assertMemoryLeak(() -> {
            execute("""
                    CREATE TABLE ty AS (
                        SELECT timestamp_sequence('2024-01-01', 3_600_000_000) ts, (x % 4)::INT p,
                            (x % 9 - 4)::BYTE b, (x % 11 - 5)::SHORT sh,
                            CASE WHEN x <= 8 OR x > 296 OR x % 7 = 0 THEN NULL ELSE (x % 13 - 6)::INT END i,
                            CASE WHEN x <= 8 OR x > 296 OR x % 5 = 0 THEN NULL ELSE x * 1_000_000_000_000 - 150_000_000_000_000 END l,
                            CAST(CASE WHEN x <= 8 OR x > 296 OR x % 6 = 0 THEN NULL ELSE ((x % 20) - 10) / 4.0 END AS FLOAT) f,
                            CASE WHEN x <= 8 OR x > 296 OR x % 8 = 0 THEN NULL ELSE ((x % 40) - 20) / 8.0 END dbl,
                            CASE WHEN x <= 8 OR x > 296 OR x % 9 = 0 THEN NULL ELSE '1969-12-01'::DATE + x * 86_400_000 END dt,
                            CASE WHEN x <= 8 OR x > 296 OR x % 10 = 0 THEN NULL ELSE '1969-12-31T23:00:00'::TIMESTAMP + x * 1_000_003 END t,
                            CASE WHEN x <= 8 OR x > 296 OR x % 10 = 1 THEN NULL ELSE ('1969-12-31T23:00:00'::TIMESTAMP + x * 1_000_003)::TIMESTAMP_NS END tn,
                            CASE WHEN x <= 8 OR x > 296 OR x % 4 = 0 THEN NULL ELSE ((x % 19) - 9) / 10.0 END::DECIMAL(2, 1) d8,
                            CASE WHEN x <= 8 OR x > 296 OR x % 4 = 1 THEN NULL ELSE ((x % 199) - 99) / 100.0 END::DECIMAL(4, 2) d16,
                            CASE WHEN x <= 8 OR x > 296 OR x % 4 = 2 THEN NULL ELSE x * 1.25 - 100 END::DECIMAL(9, 3) d32,
                            CASE WHEN x <= 8 OR x > 296 OR x % 4 = 3 THEN NULL ELSE x * 1000.0625 - 100_000 END::DECIMAL(18, 4) d64,
                            CASE WHEN x <= 8 OR x > 296 OR x % 3 = 0 THEN NULL ELSE x * 1.5 - 220 END::DECIMAL(38, 6) d128,
                            CASE WHEN x <= 8 OR x > 296 OR x % 3 = 1 THEN NULL ELSE x * 2.25 - 330 END::DECIMAL(76, 10) d256
                        FROM long_sequence(300)
                    ) TIMESTAMP(ts) PARTITION BY DAY""");
            // the columns that hold NULLs hold them in the first and the last rows of every partition too
            final ObjList<String[]> calls = new ObjList<>();
            for (String c : new String[]{"b", "sh", "i", "l", "f", "dbl"}) {
                calls.add(new String[]{"sum(" + c + ")", "sum(b." + c + ")"});
                calls.add(new String[]{"avg(" + c + ")", "avg(b." + c + ")"});
                calls.add(new String[]{"min(" + c + ")", "min(b." + c + ")"});
                calls.add(new String[]{"max(" + c + ")", "max(b." + c + ")"});
                calls.add(new String[]{"count(" + c + ")", "count(b." + c + ")"});
                calls.add(new String[]{"first_value(" + c + ")", "sum(CASE WHEN b.rn = $lo THEN b." + c + " END)"});
                calls.add(new String[]{"last_value(" + c + ")", "sum(CASE WHEN b.rn = $hi THEN b." + c + " END)"});
            }
            for (String c : new String[]{"dt", "t", "tn", "d8", "d16", "d32", "d64", "d128", "d256"}) {
                if (c.startsWith("d") && !c.equals("dt")) {
                    calls.add(new String[]{"sum(" + c + ")", "sum(b." + c + ")"});
                    calls.add(new String[]{"avg(" + c + ")", "avg(b." + c + ")"});
                }
                calls.add(new String[]{"min(" + c + ")", "min(b." + c + ")"});
                calls.add(new String[]{"max(" + c + ")", "max(b." + c + ")"});
                calls.add(new String[]{"count(" + c + ")", "count(b." + c + ")"});
                calls.add(new String[]{"first_value(" + c + ")", "max(CASE WHEN b.rn = $lo THEN b." + c + " END)"});
                calls.add(new String[]{"last_value(" + c + ")", "max(CASE WHEN b.rn = $hi THEN b." + c + " END)"});
                calls.add(new String[]{"nth_value(" + c + ", 2)", "max(CASE WHEN b.rn = $lo + 1 THEN b." + c + " END)"});
            }
            final String[][] all = new String[calls.size()][];
            for (int i = 0; i < all.length; i++) {
                all[i] = calls.getQuick(i);
            }
            // frames that end at the current row or at the partition's last row choose their own functions
            for (long[] frame : new long[][]{{1, 2}, {-1, 1}, {0, 4}, {-1, 0}, {-1, Long.MAX_VALUE}}) {
                assertRowsFrameMatchesReference("ty", "p", frame[0], frame[1], all);
                assertRowsFrameMatchesReference("ty", null, frame[0], frame[1], all);
            }
        });
    }

    @Test
    public void testFollowingRowsUnsupportedFramesKeepTheirErrors() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE st (ts TIMESTAMP, v DOUBLE) TIMESTAMP(ts) PARTITION BY DAY");
            execute("INSERT INTO st VALUES (1, 1), (2, 2), (3, 3)");
            final String frameEnd = "frame end supports _number_ PRECEDING and CURRENT ROW only";
            final String[][] legacyOnlyFailures = {
                    {"SELECT sum(v) OVER (ORDER BY ts ROWS BETWEEN 1 PRECEDING AND 1 FOLLOWING EXCLUDE CURRENT ROW) FROM st", "FOLLOWING", frameEnd},
                    {"SELECT avg(v) OVER (ORDER BY ts RANGE BETWEEN 1 SECOND PRECEDING AND 1 SECOND FOLLOWING) FROM st", "FOLLOWING", frameEnd},
                    {"SELECT min(v) OVER (ORDER BY ts GROUPS BETWEEN 1 PRECEDING AND 1 FOLLOWING) FROM st", "FOLLOWING", frameEnd},
                    {"SELECT max(v) OVER (ORDER BY ts ROWS BETWEEN 1 FOLLOWING AND 2 FOLLOWING) FROM st", "FOLLOWING",
                            "frame start supports UNBOUNDED PRECEDING, _number_ PRECEDING and CURRENT ROW only"},
                    {"SELECT count(v) OVER (ORDER BY ts ROWS BETWEEN 1 PRECEDING AND UNBOUNDED FOLLOWING) FROM st", "FOLLOWING",
                            "frame end supports UNBOUNDED FOLLOWING only when frame start is UNBOUNDED PRECEDING"}
            };
            final String[][] bothEngineFailures = {
                    {"SELECT percentile_cont(v, 0.5) OVER (ORDER BY ts ROWS BETWEEN 1 PRECEDING AND 1 FOLLOWING) FROM st", "FOLLOWING", frameEnd},
                    // fails building the function for the frame that ends at the current row, after the partition map
                    {"SELECT sum(v) IGNORE NULLS OVER (PARTITION BY v ORDER BY ts ROWS BETWEEN 1 PRECEDING AND 1 FOLLOWING) FROM st", "IGNORE",
                            "RESPECT/IGNORE NULLS is not supported for current window function"}
            };
            final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
            try {
                sqlExecutionContext.setQueryEngine(QueryEngine.LEGACY);
                for (String[] failure : legacyOnlyFailures) {
                    assertExceptionNoLeakCheck(failure[0], failure[0].indexOf(failure[1]), failure[2]);
                }
                for (QueryEngine queryEngine : new QueryEngine[]{QueryEngine.LEGACY, QueryEngine.BATCH}) {
                    sqlExecutionContext.setQueryEngine(queryEngine);
                    for (String[] failure : bothEngineFailures) {
                        assertExceptionNoLeakCheck(failure[0], failure[0].indexOf(failure[1]), failure[2]);
                    }
                }
                // Batch supports the extended SQL:2011 frames that Legacy continues to reject
                sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
                assertQuery(legacyOnlyFailures[0][0]).noLeakCheck().noRandomAccess().sizeMayVary().returns("""
                        sum
                        2.0
                        4.0
                        2.0
                        """);
                assertQuery(legacyOnlyFailures[1][0]).noLeakCheck().noRandomAccess().sizeMayVary().returns("""
                        avg
                        2.0
                        2.0
                        2.0
                        """);
                assertQuery(legacyOnlyFailures[2][0]).noLeakCheck().noRandomAccess().sizeMayVary().returns("""
                        min
                        1.0
                        1.0
                        2.0
                        """);
                assertQuery(legacyOnlyFailures[3][0]).noLeakCheck().noRandomAccess().sizeMayVary().returns("""
                        max
                        3.0
                        3.0
                        null
                        """);
                assertQuery(legacyOnlyFailures[4][0]).noLeakCheck().noRandomAccess().sizeMayVary().returns("""
                        count
                        3
                        3
                        2
                        """);
            } finally {
                sqlExecutionContext.setQueryEngine(previousEngine);
            }
            // a live view refreshes incrementally, which a frame that waits for later rows cannot
            execute("CREATE TABLE lt (ts TIMESTAMP, g SYMBOL, a INT) TIMESTAMP(ts) PARTITION BY DAY WAL");
            final String liveView = "CREATE LIVE VIEW lv FLUSH EVERY 100ms START FROM NOW AS SELECT ts, a, "
                    + "count(*) OVER (PARTITION BY g ORDER BY ts ROWS BETWEEN 1 PRECEDING AND 1 FOLLOWING) AS c FROM lt";
            assertExceptionNoLeakCheck(liveView, liveView.indexOf("FOLLOWING"), frameEnd);
            // functions without a frame still ignore it
            assertFollowingRows("SELECT ts, row_number() OVER w rn, lag(v) OVER w l FROM st WINDOW w AS (ORDER BY ts ROWS BETWEEN 1 PRECEDING AND 1 FOLLOWING)", """
                    ts\trn\tl
                    1970-01-01T00:00:00.000001Z\t1\tnull
                    1970-01-01T00:00:00.000002Z\t2\t1.0
                    1970-01-01T00:00:00.000003Z\t3\t2.0
                    """);
        });
    }

    @Test
    public void testFrameKeepHorizonCarriesItsWindowAcrossTheBatchesOfAMorsel() throws Exception {
        // the drivers of a HORIZON JOIN over the scan of m keep the place their searches in u reached across the batches
        // of a morsel and across morsels, whose horizons ascend, so together they read each row of u about once,
        // without a limit and under one of 4 MiB
        runParallel(4, (engine, compiler, context) -> {
            for (String ddl : FRAME_KEEP_HORIZON_TABLES) {
                engine.execute(ddl, context);
            }
            for (String sql : FRAME_KEEP_HORIZON_SHAPES) {
                assertPlanLine(compiler, context, sql, "Horizon Join", 4);
                final String expected = printRows(compiler, context, sql, QueryEngine.LEGACY);
                final QueryEngine previousEngine = context.getQueryEngine();
                context.setQueryEngine(QueryEngine.BATCH);
                try (RecordCursorFactory factory = compiler.compile(sql, context).getRecordCursorFactory()) {
                    final StringSink rows = new StringSink();
                    for (long limit : new long[]{0, 4L << 20}) {
                        final PlanAnalysis evidence = memoryFloorRows(factory, context, limit, rows);
                        Assert.assertNotNull(sql, evidence);
                        TestUtils.assertEquals(sql, expected, rows);
                        final long morsels = evidence.getMetric(PlanAnalysis.Metric.MORSELS);
                        Assert.assertTrue(sql + ": " + morsels, morsels >= 6);
                        Assert.assertTrue(sql + ": " + evidence.getMetric(PlanAnalysis.Metric.SEARCHED_ROWS), evidence.getMetric(PlanAnalysis.Metric.SEARCHED_ROWS) <= 2 * 31_000);
                    }
                } finally {
                    context.setQueryEngine(previousEngine);
                }
            }
        });
    }

    @Test
    public void testHorizonJoinStepSpansOffsetWindows() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE m AS (SELECT x id, (x % 5)::STRING::SYMBOL k, (x * 1_000_000)::TIMESTAMP ts FROM long_sequence(3_000)) "
                    + "TIMESTAMP(ts) PARTITION BY HOUR");
            execute("CREATE TABLE s AS (SELECT x id, (x % 5)::STRING::SYMBOL k, (x * 100_000)::TIMESTAMP ts FROM long_sequence(30_000)) "
                    + "TIMESTAMP(ts) PARTITION BY HOUR");
            final String sql = "SELECT m.id, h.offset, s.id FROM m HORIZON JOIN (s WHERE test_latched_counter()) s LIST (-1s, 1s) AS h";
            assertJoinMatchesLegacy(sql);
            assertJoinMatchesLegacy("SELECT m.id, h.offset, s.id FROM m HORIZON JOIN (s WHERE test_latched_counter()) s ON (k) LIST (-1s, 1s) AS h");
            // the 6_000 horizons lie at 0s to 3_001s, and one walk over them all filters each row of the slave at most once;
            // a step per offset span would filter the overlap of every two steps again
            TestLatchedCounterFunctionFactory.reset(null);
            final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            try (RecordCursorFactory factory = select(sql)) {
                Assert.assertEquals(6_000, count(factory, sqlExecutionContext));
                final int filtered = TestLatchedCounterFunctionFactory.getCount();
                Assert.assertTrue("filtered " + filtered, filtered <= 30_000);
            } finally {
                sqlExecutionContext.setQueryEngine(previousEngine);
            }
        });
    }

    @Test
    public void testHorizonParallelDriversFillTheirWindowsInABurstOfRows() throws Exception {
        // b holds 28_000 rows ten a second and one a year later, so offsets 300s apart span 3_000 rows within the burst,
        // more than a batch holds. Over a native slave and its Parquet copy, keyed and by time alone, the rows of four
        // drivers are legacy's and those of one driver
        runParallel(4, (engine, compiler, context) -> {
            engine.execute("CREATE TABLE b AS (SELECT x id, x % 3 k, timestamp_sequence('2024-01-01', 100_000) ts FROM long_sequence(28_000)) "
                    + "TIMESTAMP(ts) PARTITION BY HOUR", context);
            engine.execute("INSERT INTO b VALUES (28_001, 1, '2025-01-01')", context);
            engine.execute("CREATE TABLE u AS (SELECT x id, x % 3 k, timestamp_sequence('2023-12-31T23:55', 70_000) ts FROM long_sequence(45_000)) "
                    + "TIMESTAMP(ts) PARTITION BY HOUR", context);
            engine.execute("CREATE TABLE up AS (SELECT * FROM u) TIMESTAMP(ts) PARTITION BY HOUR", context);
            engine.execute("ALTER TABLE up CONVERT PARTITION TO PARQUET WHERE ts >= 0", context);
            context.changePageFrameSizes(7_000, 7_000);
            try (SqlExecutionContextImpl serial = new SqlExecutionContextImpl(engine, 0).with(context.getSecurityContext())) {
                for (String slave : new String[]{"u u ON (k)", "u u", "up u ON (k)", "up u"}) {
                    final String sql = "SELECT b.id, h.offset, u.id FROM b HORIZON JOIN " + slave + " RANGE FROM -150s TO 150s STEP 10s AS h";
                    assertPlanLine(compiler, context, sql, "Horizon Join", 4);
                    assertParallelMatchesLegacy(compiler, context, sql);
                    final QueryEngine previousEngine = serial.getQueryEngine();
                    serial.setQueryEngine(QueryEngine.BATCH);
                    final QueryEngine previousEngine2 = context.getQueryEngine();
                    context.setQueryEngine(QueryEngine.BATCH);
                    try (
                            RecordCursorFactory sweep = compiler.compile(sql, serial).getRecordCursorFactory();
                            RecordCursorFactory drivers = compiler.compile(sql, context).getRecordCursorFactory();
                            RecordCursor sweepCursor = sweep.getCursor(serial);
                            RecordCursor driversCursor = drivers.getCursor(context)
                    ) {
                        TestUtils.assertEquals(sweepCursor, sweep.getMetadata(), driversCursor, drivers.getMetadata(), false);
                    } finally {
                        serial.setQueryEngine(previousEngine);
                        context.setQueryEngine(previousEngine2);
                    }
                }
            } finally {
                context.restoreToDefaultPageFrameSizes();
            }
        });
    }

    @Test
    public void testHorizonStepParallelWindowsWithinBatches() throws Exception {
        runParallel(4, (engine, compiler, context) -> {
            engine.execute("CREATE TABLE t AS (SELECT x id, rnd_symbol('a', 'b', 'c', NULL) k, timestamp_sequence('2024-01-01', 100_000) ts "
                    + "FROM long_sequence(20_000)) TIMESTAMP(ts) PARTITION BY HOUR", context);
            engine.execute("CREATE TABLE u AS (SELECT x id, rnd_symbol('c', 'b', 'a', NULL) k, timestamp_sequence('2023-12-31T23:58', 70_000) ts "
                    + "FROM long_sequence(40_000)) TIMESTAMP(ts) PARTITION BY HOUR", context);
            // 121 offsets fit 541 rows, 54s against the 120s span, into the window: no row of a full window completes,
            // so its step matches all its horizons and the next window starts at the row after it within the batch
            final String sql = "SELECT t.id, h.offset, u.id FROM t HORIZON JOIN u ON (k) RANGE FROM -1m TO 1m STEP 1s AS h";
            final StringSink plan = new StringSink();
            final QueryEngine previousEngine = context.getQueryEngine();
            context.setQueryEngine(QueryEngine.BATCH);
            try {
                TestUtils.printSql(compiler, context, "EXPLAIN " + sql, plan);
            } finally {
                context.setQueryEngine(previousEngine);
            }
            TestUtils.assertContains(plan, "Ordered Gather");
            assertParallelMatchesLegacy(compiler, context, sql);
        });
    }

    @Test
    public void testLocatorWindowExtremaOfDecimalCastsMatchTheirReference() throws Exception {
        assertMemoryLeak(() -> {
            execute("""
                    CREATE TABLE t AS (
                        SELECT rnd_symbol('a', 'b', NULL) k, CAST(CASE WHEN x % 9 = 0 THEN NULL ELSE rnd_float() * 100 - 50 END AS FLOAT) f,
                            CASE WHEN x % 11 = 0 THEN NULL ELSE rnd_double() * 100 - 50 END d, timestamp_sequence(0, 1_000_000) ts
                        FROM long_sequence(3_000)
                    ) TIMESTAMP(ts) PARTITION BY HOUR
                    """);
            // a cast truncates, so it keeps the order of its values: the extremum of the casts is the cast of the extremum
            final String[] frames = {
                    "", " ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW", " ROWS BETWEEN 3 PRECEDING AND CURRENT ROW",
                    " ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING", " RANGE BETWEEN 5 SECOND PRECEDING AND CURRENT ROW"
            };
            for (String function : new String[]{"min", "max"}) {
                for (String column : new String[]{"f", "d"}) {
                    for (String type : new String[]{"DECIMAL(38, 2)", "DECIMAL(76, 4)", "DECIMAL(18, 3)"}) {
                        for (String partition : new String[]{"", "PARTITION BY k "}) {
                            for (String frame : frames) {
                                final String over = " OVER (" + partition + "ORDER BY ts" + frame + ")";
                                final String actual = "SELECT ts, " + function + "(" + column + "::" + type + ")" + over + " w0 FROM t";
                                // a window over FLOAT returns DOUBLE, which casts back to the FLOAT it came from
                                final String extremum = function + "(" + column + ")" + over;
                                final String reference = "SELECT ts, " + (column.equals("f") ? "CAST(" + extremum + " AS FLOAT)" : "(" + extremum + ")") + "::" + type + " w0 FROM t";
                                for (QueryEngine queryEngine : QueryEngine.values()) {
                                    final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
                                    sqlExecutionContext.setQueryEngine(queryEngine);
                                    try {
                                        assertSqlCursors(reference, actual);
                                        assertSqlCursors(reference + " ORDER BY w0 DESC, ts", actual + " ORDER BY w0 DESC, ts");
                                    } finally {
                                        sqlExecutionContext.setQueryEngine(previousEngine);
                                    }
                                }
                            }
                        }
                    }
                }
            }
            assertBatchMatchesLegacy("SELECT k, f::DECIMAL(38, 2) v, min(f::DECIMAL(38, 2)) OVER (PARTITION BY k ORDER BY ts) w0 FROM t ORDER BY w0 DESC, ts");
        });
    }

    @Test
    public void testLocatorWindowOverComputedPayloadResumesAfterWaits() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t AS (SELECT x id, (x % 4)::INT k, timestamp_sequence(0, 1_000_000) ts FROM long_sequence(5_000)) TIMESTAMP(ts) PARTITION BY HOUR");
            // a projection of columns that read earlier ones, which computes them lazily for the window
            final String sql = "SELECT id, w, rn FROM (SELECT id, k, id * 7 r, rpad((r % 97)::VARCHAR, 300, 'w') w, "
                    + "row_number() OVER (PARTITION BY k ORDER BY id DESC) rn FROM t)";
            assertBatchMatchesLegacy(sql);
            // the projection pauses on a wait while the window evaluates it, and goes on from the same row
            assertPendingMatchesLegacy("SELECT id, k, c, w, v, rank() OVER (PARTITION BY k ORDER BY id DESC) rn FROM "
                    + "(SELECT id, k, test_latched_counter() c, rpad((id * 3)::VARCHAR, 200, 'w') w, rpad(w, 210, 'v') v FROM t)", 7);
            // a window over a set operation whose branches compute the payload
            final String union = "SELECT id, w, rn FROM (SELECT id, k, w, row_number() OVER (PARTITION BY k ORDER BY id DESC) rn FROM "
                    + "(SELECT id, k, rpad((id * 3)::VARCHAR, 200, 'w') w FROM t WHERE id % 2 = 0 UNION ALL SELECT id, k, rpad((id * 5)::VARCHAR, 100, 'v') w FROM t WHERE id % 3 = 0))";
            assertBatchMatchesLegacy(union);
            assertPendingMatchesLegacy("SELECT id, k, c, w, rank() OVER (PARTITION BY k ORDER BY id DESC) rn FROM "
                    + "(SELECT id, k, test_latched_counter() c, rpad((id * 3)::VARCHAR, 200, 'w') w FROM t WHERE id % 2 = 0 "
                    + "UNION ALL SELECT id, k, test_latched_counter() c, rpad((id * 5)::VARCHAR, 100, 'v') w FROM t WHERE id % 3 = 0)", 7);
        });
    }

    @Test
    public void testLocatorWindowsPassPayloadThroughWithEveryFrame() throws Exception {
        runParallel(4, (engine, compiler, context) -> {
            engine.execute("""
                    CREATE TABLE t AS (
                        SELECT x id, (x % 5)::INT k, rnd_double() d, rpad((x % 9)::VARCHAR, 600, 'p')::VARCHAR payload,
                            ARRAY[x::DOUBLE, -x::DOUBLE] a, timestamp_sequence('2024-01-01', 2_000_000) ts
                        FROM long_sequence(12_000)
                    ) TIMESTAMP(ts) PARTITION BY HOUR""", context);
            final String[] inputs = {
                    "t", "(SELECT * FROM t WHERE id % 3 <> 0)", "(SELECT id, k, d, payload || '' payload, a, ts FROM t)",
                    "(SELECT k, k id, sum(d) d, first(payload) payload, first(a) a FROM t GROUP BY k)"
            };
            final String windows = "SELECT id, payload, a, row_number() OVER (PARTITION BY k ORDER BY d) rn, "
                    + "first_value(d) OVER (ORDER BY id DESC ROWS BETWEEN 2 PRECEDING AND CURRENT ROW) f FROM ";
            // the texts and arrays of a table stay in its pages, explicit reads leave them out until the end,
            // dense variable-width buffers from Rust Values/RowBatch (payload || '', first(a)) are shared zero-copy
            // in Rust without per-batch Java objects, and the second window leaves them with the first; only arrays
            // read into Java ColumnBuffers under explicit io reads and HashGroupBy's internal VARCHAR arena copy
            final int arrayBytes = 24;
            final long[] copied = {0, 0, isExplicitRead() ? 12_000L * arrayBytes : 0, 5 * 600};
            for (int i = 0; i < inputs.length; i++) {
                Assert.assertEquals(inputs[i], copied[i], retainedCopyBytes(compiler, context, windows + inputs[i]));
            }
            // sparse (<50% full) computed projection buffer copies only the surviving rows instead of pinning whole buffers;
            // the streaming row_number() keeps the filter above payload || '' so each Values buffer is 10% live
            final String sparse = "(SELECT id, k, d, payload, a, ts FROM (SELECT id, k, d, payload || '' payload, a, ts, row_number() OVER (ORDER BY ts) s_rn FROM t) WHERE s_rn % 10 = 0)";
            Assert.assertEquals("sparse projection", 1_200L * (600 * Character.BYTES + (isExplicitRead() ? arrayBytes : 0)),
                    retainedCopyBytes(compiler, context, windows + sparse));
            engine.execute("ALTER TABLE t CONVERT PARTITION TO PARQUET LIST '2024-01-01T01', '2024-01-01T04'", context);
            final String[] frames = {
                    "", " ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW", " ROWS BETWEEN 3 PRECEDING AND 1 PRECEDING",
                    " ROWS BETWEEN 2 PRECEDING AND 2 FOLLOWING", " ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING",
                    " RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW", " ROWS BETWEEN 4 PRECEDING AND CURRENT ROW EXCLUDE CURRENT ROW"
            };
            // windows whose order is not the input's retain their rows
            for (String frame : frames) {
                final String over = "(PARTITION BY k ORDER BY d DESC" + frame + ")";
                assertParallelMatchesLegacy(compiler, context, "SELECT id, payload, a, sum(d) OVER " + over + " s, count(*) OVER " + over + " c FROM t");
            }
            // a frame of time streams over the input in its order
            assertParallelMatchesLegacy(compiler, context, "SELECT id, payload, a, avg(d) OVER (PARTITION BY k ORDER BY ts RANGE BETWEEN 30 SECOND PRECEDING AND CURRENT ROW) s FROM t");
            for (String input : inputs) {
                assertParallelMatchesLegacy(compiler, context, windows + input);
            }
        });
    }

    @Test
    public void testParquetLimitDecodeWindow() throws Exception {
        assertMemoryLeak(() -> {
            final IntList windows = new IntList();
            final AtomicLong decodedBytes = new AtomicLong();
            final CairoConfiguration tracking = new DefaultTestCairoConfiguration(temp.newFolder().getAbsolutePath()) {
                @Override
                public int getPartitionEncoderParquetRowGroupSize() {
                    return 100_000;
                }

                @Override
                public ParquetPartitionDecoder newParquetPartitionDecoder() {
                    return new ParquetPartitionDecoder() {
                        @Override
                        public int decodeRowGroup(RowGroupBuffers buffers, DirectIntList columns, int group, int lo, int hi) {
                            final int rows = super.decodeRowGroup(buffers, columns, group, lo, hi);
                            windows.add(group);
                            windows.add(lo);
                            windows.add(hi);
                            decodedBytes.addAndGet(buffers.sumChunkBytes(0, (int) (columns.size() / 2)));
                            return rows;
                        }
                    };
                }
            };
            try (CairoEngine localEngine = new CairoEngine(tracking); SqlExecutionContext ctx = TestUtils.createSqlExecutionCtx(localEngine, 1)) {
                localEngine.execute("create table t (ts timestamp, id int, v double) timestamp(ts) partition by day bypass wal", ctx);
                localEngine.execute("insert into t select timestamp_sequence(0,1), x::int, x * 1.25 from long_sequence(200000)", ctx);
                localEngine.execute("insert into t values ('1970-01-02', 0, 0)", ctx);
                localEngine.execute("alter table t convert partition to parquet list '1970-01-01'", ctx);
                ctx.setQueryEngine(QueryEngine.BATCH);
                final String query = "select ts, id, v from t where ts in '1970-01-01'";
                record Window(String suffix, int first, int step, int count, String ranges) {
                }
                for (Window window : new Window[]{
                        new Window(" limit 10", 1, 1, 10, "[0,0,10]"),
                        new Window(" limit 99998,100002", 99999, 1, 4, "[0,99998,100000,1,0,2]"),
                        new Window(" limit 150000,150010", 150001, 1, 10, "[1,50000,50010]"),
                        new Window(" limit -10", 199991, 1, 10, "[1,99990,100000]"),
                        new Window(" order by ts desc limit 10", 200000, -1, 10, "[1,99990,100000]"),
                        new Window(" order by ts desc limit 99998,100002", 100002, -1, 4, "[1,0,2,0,99998,100000]"),
                        new Window(" limit 0", 0, 1, 0, "[]")
                }) {
                    final String sql = query + window.suffix();
                    windows.clear();
                    decodedBytes.set(0);
                    try (RecordCursorFactory factory = localEngine.select(sql, ctx); RecordCursor cursor = factory.getCursor(ctx)) {
                        for (int j = 0; j < window.count(); j++) {
                            Assert.assertTrue(sql, cursor.hasNext());
                            final int id = window.first() + window.step() * j;
                            Assert.assertEquals(id - 1, cursor.getRecord().getTimestamp(0));
                            Assert.assertEquals(id, cursor.getRecord().getInt(1));
                            Assert.assertEquals(id * 1.25, cursor.getRecord().getDouble(2), 0);
                        }
                        Assert.assertFalse(sql, cursor.hasNext());
                    }
                    Assert.assertEquals(sql, window.ranges(), windows.toString());
                    Assert.assertEquals(sql, window.count() * 20L, decodedBytes.get());
                }
            }
        });
    }

    @Test
    public void testRowsFollowingSumAcrossPartitions() throws Exception {
        runParallel(4, (db, compiler, context) -> {
            db.execute("create table inp (t int, id int, x long)", context);
            db.execute("insert into inp values (0,1,10), (0,2,20), (1,3,5)", context);
            db.execute("create table grouped (id int, p symbol, v double)", context);
            db.execute("insert into grouped values (1,'a',null),(2,'b',10),(3,'a',2),(4,'b',null),"
                    + "(5,'a',null),(6,'b',-3),(7,'a',4),(8,'c',null)", context);
            final String sql = "select sum(x) over(order by t,id rows between unbounded preceding and current row),"
                    + "sum(x) over(order by t,id rows between 1 preceding and 1 following) from inp order by id";
            final String partition = "partition by p order by id rows between 1 preceding and 1 following";
            final String grouped = "select sum(v) over (" + partition + ") from grouped order by id";
            // the frame around the current row has a hole without it, which no frame that ends at the current row has
            final String excluded = "select sum(v) over (" + partition + " exclude current row) from grouped order by id";
            for (QueryEngine selected : QueryEngine.values()) {
                context.setQueryEngine(selected);
                assertWindowSums(db, context, sql, new double[][]{{10, 30}, {30, 35}, {35, 25}});
                assertWindowSums(db, context, grouped, new double[][]{{2}, {10}, {2}, {7}, {6}, {-3}, {4}, {Double.NaN}});
                if (selected == QueryEngine.LEGACY) {
                    final SqlException e = Assert.assertThrows(SqlException.class, () -> db.select(excluded, context));
                    TestUtils.assertContains(e.getFlyweightMessage(), "frame end supports _number_ PRECEDING and CURRENT ROW only");
                    Assert.assertEquals(excluded.indexOf("following"), e.getPosition());
                } else {
                    assertWindowSums(db, context, excluded, new double[][]{{2}, {Double.NaN}, {Double.NaN}, {7}, {6}, {Double.NaN}, {Double.NaN}, {Double.NaN}});
                }
            }
        });
    }

    @Test
    public void testSerialScanLiveViewSerialReadAdmitsItsDecodeWindows() throws Exception {
        // a live view whose reads run on one driver reads its applied base on the consumer's thread: under the query's
        // memory limit it decodes a Parquet frame in windows, reserving the pages of each as the head of a delivery does,
        // and lets go of them once the read ended
        setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 64L << 20);
        assertMemoryLeak(() -> {
            execute("CREATE TABLE pv (v LONG, s VARCHAR, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL");
            execute("INSERT INTO pv SELECT x, rpad(x::VARCHAR, 64, 'v'), timestamp_sequence('2024-01-01', 500_000) FROM long_sequence(100_000)");
            execute("INSERT INTO pv VALUES (100_001, 'last', '2024-01-02T12:00:00')");
            execute("ALTER TABLE pv CONVERT PARTITION TO PARQUET WHERE ts < '2024-01-02'");
            final AtomicLong heldPages = new AtomicLong();
            try (SqlExecutionContextImpl context = new SqlExecutionContextImpl(engine, 0).with(AllowAllSecurityContext.INSTANCE)) {
                TestLatchedCounterFunctionFactory.reset(new TestLatchedCounterFunctionFactory.Callback() {
                    @Override
                    public boolean onGet(Record rec, int count) {
                        heldPages.accumulateAndGet(context.getMemoryTracker().getBudget().getDecodePageBytes(), Math::max);
                        // v, the first column of the scan
                        return rec.getLong(0) % 1_000 == 0;
                    }
                });
                context.setQueryEngine(QueryEngine.BATCH);
                context.setLiveViewCompileMode(LiveViewCompileMode.EXPLAIN);
                try (RecordCursorFactory factory = engine.select("SELECT v, s, ts, sum(v) OVER (ORDER BY ts ROWS 1 PRECEDING) w FROM pv "
                        + "WHERE test_latched_counter()", context)) {
                    try (RecordCursor cursor = factory.getCursor(context)) {
                        for (long v = 1_000; v <= 100_000; v += 1_000) {
                            Assert.assertTrue(cursor.hasNext());
                            Assert.assertEquals(v, cursor.getRecord().getLong(0));
                        }
                        Assert.assertFalse(cursor.hasNext());
                        Assert.assertTrue("pages " + heldPages.get(), heldPages.get() > 0);
                        Assert.assertEquals(0, context.getMemoryTracker().getBudget().getDecodePageBytes());
                    }
                }
            } finally {
                TestLatchedCounterFunctionFactory.reset(null);
            }
        });
    }

    @Test
    public void testStoredWindowSharedOrderAndMirroredCalls() throws Exception {
        for (int workers : new int[]{1, 4}) {
            runParallel(workers, (engine, compiler, context) -> {
                engine.execute("""
                        CREATE TABLE t AS (
                            SELECT
                                x id,
                                ((x * 37) % 19)::INT k,
                                rpad((x % 11)::VARCHAR, 40, 'v')::VARCHAR payload,
                                timestamp_sequence('2024-01-01', 1_000_000) ts
                            FROM long_sequence(3_000)
                        ) TIMESTAMP(ts) PARTITION BY HOUR""", context);
                engine.execute("CREATE TABLE empty_t (id LONG, k INT, payload VARCHAR, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY HOUR", context);
                engine.execute("CREATE TABLE one_t AS (SELECT 1L id, 7::INT k, 'only'::VARCHAR payload, 0::TIMESTAMP ts) TIMESTAMP(ts) PARTITION BY HOUR", context);

                final String sql = """
                        SELECT id, k, payload,
                            row_number() OVER (ORDER BY k DESC) rn,
                            lead(id, 1) OVER (ORDER BY k DESC) ld,
                            last_value(id) OVER (ORDER BY k DESC ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING) lv
                        FROM t""";
                try {
                    final String expected = printRows(compiler, context,
                            "SELECT * FROM (" + sql + ") ORDER BY id", QueryEngine.LEGACY);
                    final String actual = printRows(compiler, context,
                            "SELECT * FROM (" + sql + ") ORDER BY id", QueryEngine.BATCH);
                    TestUtils.assertEquals("workers=" + workers + " mirrored calls mismatch", expected, actual);

                    // Empty table (0 rows), filtered-empty input (0 rows reaching StoredWindow), and 1-row table.
                    for (String[] tc : new String[][]{
                            {"empty_t", "SELECT id, k, row_number() OVER (ORDER BY k DESC) rn FROM empty_t"},
                            {"filtered_empty", "SELECT id, k, row_number() OVER (ORDER BY k DESC) rn FROM t WHERE id < 0"},
                            {"one_t", "SELECT id, k, row_number() OVER (ORDER BY k DESC) rn FROM one_t"}
                    }) {
                        final String label = tc[0];
                        final String q = tc[1];
                        final String exp = printRows(compiler, context, q, QueryEngine.LEGACY);
                        final String act = printRows(compiler, context, q, QueryEngine.BATCH);
                        TestUtils.assertEquals("workers=" + workers + " case=" + label, exp, act);
                    }
                } finally {
                    engine.execute("DROP TABLE IF EXISTS t", context);
                    engine.execute("DROP TABLE IF EXISTS empty_t", context);
                    engine.execute("DROP TABLE IF EXISTS one_t", context);
                }
            });
        }
    }

    @Test
    public void testStoredWindowSharedOutputsUnderFanOutJoinAndUnnest() throws Exception {
        runParallel(4, (engine, compiler, context) -> {
            engine.execute("""
                    CREATE TABLE t AS (
                        SELECT
                            x id,
                            (x % 50)::INT k,
                            rpad((x % 13)::VARCHAR, 120, 'p')::VARCHAR vc,
                            rpad((x % 17)::STRING, 120, 's') st,
                            ARRAY[x::DOUBLE, -(x::DOUBLE)] arr,
                            timestamp_sequence('2024-01-01', 1_000_000) ts
                        FROM long_sequence(2_500)
                    ) TIMESTAMP(ts) PARTITION BY HOUR""", context);
            engine.execute("""
                    CREATE TABLE rhs AS (
                        SELECT
                            (x % 50)::INT k,
                            (x % 4)::INT mult
                        FROM long_sequence(200)
                    )""", context);

            // 1) FanOutInput: shared CTE with computed STRING/VARCHAR consumed concurrently by two parallel StoredWindows.
            assertParallelMatchesLegacy(compiler, context, """
                    WITH shared AS (
                        SELECT id, k, vc || '_f' pvc, st || '_f' pst, ts FROM t
                    )
                    SELECT id, pvc, pst, row_number() OVER (ORDER BY id DESC) rn FROM shared
                    UNION ALL
                    SELECT id, pvc, pst, row_number() OVER (PARTITION BY k ORDER BY id DESC) rn FROM shared""");

            // 2) HAVE_MORE_OUTPUT JoinProbe (1-to-4 expansion) feeding computed variable-width columns into parallel StoredWindow.
            assertParallelMatchesLegacy(compiler, context, """
                    SELECT j.id, j.pvc, j.pst, j.arr,
                        row_number() OVER (PARTITION BY j.k ORDER BY j.id DESC, j.mult ASC) rn
                    FROM (
                        SELECT t.id, t.k, r.mult, t.vc || '_j' pvc, t.st || '_j' pst, t.arr
                        FROM t JOIN rhs r ON t.k = r.k
                    ) j""");

            // 3) HAVE_MORE_OUTPUT BatchUnnest expanding arrays beside computed text into parallel StoredWindow.
            assertParallelMatchesLegacy(compiler, context, """
                    SELECT u.id, u.pvc, u.elem,
                        row_number() OVER (ORDER BY u.id DESC, u.elem ASC) rn
                    FROM (
                        SELECT t.id, t.vc || '_u' pvc, e.elem
                        FROM (SELECT id, vc, ARRAY[1L, 2L, 3L, 4L, 5L] a FROM t WHERE id <= 600) t,
                             UNNEST(t.a) e(elem)
                    ) u""");
        });
    }

    @Test
    public void testStreamedDecimalWindowWaitAndOverflowFollowInputOrder() throws Exception {
        readOnTheDriver();
        assertMemoryLeak(() -> {
            execute("CREATE TABLE waiting (ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
            final String value = "9" + "0".repeat(75) + "m";
            execute("CREATE TABLE amounts AS (SELECT x, x::TIMESTAMP ts, CASE WHEN x <= 2 THEN " + value
                    + " ELSE 0m END d FROM long_sequence(4)) TIMESTAMP(ts)");
            final String total = "sum(d) OVER w s";
            for (int waitAt : new int[]{1, 2, 3}) {
                final String average = "avg(CASE WHEN x <> " + waitAt
                        + " OR wait_wal_table('waiting') THEN x::DECIMAL(18,0) END) OVER w av";
                for (boolean waitFirst : new boolean[]{false, true}) {
                    final String sql = "SELECT x," + (waitFirst ? average + "," + total : total + "," + average)
                            + " FROM amounts WINDOW w AS (ORDER BY ts ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW)";
                    final StringSink first = new StringSink();
                    printSql(sql.replace("wait_wal_table('waiting')", "true").replace(" WINDOW", " WHERE x = 1 WINDOW"), first);
                    execute("INSERT INTO waiting VALUES (1)");
                    final StringSink actual = new StringSink();
                    final AtomicInteger waits = new AtomicInteger();
                    try {
                        final CairoException error = Assert.assertThrows(CairoException.class, () -> openWaitSuspendedRows(sql, actual, () -> {
                            waits.incrementAndGet();
                            drainWalQueue();
                        }));
                        Assert.assertEquals(sql, sql.indexOf("d)"), error.getPosition());
                        TestUtils.assertContains(error.getFlyweightMessage(), "sum aggregation failed");
                        TestUtils.assertEquals(sql, first, actual);
                        Assert.assertTrue(sql, waits.get() == 1 || waits.get() == 0 && waitAt > 1);
                    } finally {
                        drainWalQueue();
                    }
                }
            }
        });
    }

    @Test
    public void testStreamedWindowResumesAfterWalWaitWithFullBatches() throws Exception {
        // the test counts the polls that wait, to which the waits of asynchronous reads would add
        readOnTheDriver();
        assertMemoryLeak(() -> {
            execute("CREATE TABLE waiting (ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("CREATE TABLE w AS (SELECT x::TIMESTAMP ts, x v FROM long_sequence(5_000)) TIMESTAMP(ts) PARTITION BY DAY");
            for (String frame : new String[]{"ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW",
                    "ROWS BETWEEN 5 PRECEDING AND CURRENT ROW EXCLUDE CURRENT ROW", "RANGE BETWEEN 5 PRECEDING AND 2 PRECEDING"}) {
                final String window = "SELECT v, sum(v) OVER (ORDER BY ts " + frame + ") s FROM w";
                final StringSink expected = new StringSink();
                printSql(window, expected);
                final IntList expectedBatches = new IntList();
                final StringSink actual = new StringSink();
                Assert.assertEquals(0, pollFilterBatches(window, expectedBatches, actual));
                TestUtils.assertEquals(expected, actual);
                Assert.assertTrue(expectedBatches.toString(), expectedBatches.size() > 1);
                // suspends at the first row, inside the first batch, at its last row, at the first row of the next batch and at
                // the last row; the row that waits sums its v once the wait completes
                final int[] rows = {1, 1_000, 2_048, 2_049, 5_000};
                final IntList batches = new IntList();
                for (int i = 0; i < rows.length; i++) {
                    final String sql = window.replace("sum(v)", "sum(CASE WHEN v <> " + rows[i] + " OR wait_wal_table('waiting') THEN v END)");
                    execute("INSERT INTO waiting VALUES (" + i + ")");
                    batches.clear();
                    actual.clear();
                    Assert.assertEquals(sql, 1, pollFilterBatches(sql, batches, actual));
                    TestUtils.assertEquals(sql, expected, actual);
                    TestUtils.assertEquals(sql, expectedBatches.toString(), batches.toString());
                }
            }
        });
    }

    @Test
    public void testStreamedWindowSiblingsReadAWaitingValueOnlyInsideTheLimit() throws Exception {
        readOnTheDriver();
        assertMemoryLeak(() -> {
            execute("CREATE TABLE waiting (ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("CREATE TABLE w AS (SELECT x::TIMESTAMP ts, x v FROM long_sequence(4103)) TIMESTAMP(ts)");
            for (String calls : new String[]{
                    "min($value) OVER w m",
                    "first_value($value) IGNORE NULLS OVER kc f",
                    "nth_value($value,2) OVER (PARTITION BY (v-1)/3 ORDER BY ts RANGE BETWEEN 5 PRECEDING AND 2 PRECEDING) n",
                    "lag($value,2) OVER ko l,rank() OVER ko r",
                    "covar_pop(v,$value) OVER kc c,dense_rank() OVER ko r",
                    "avg($value,'alpha',0.25) OVER ko a,row_number() OVER ko n",
                    "covar_pop(v,$value) OVER w c,lag(v,2) OVER w0 l",
                    "lag($value,2) OVER w0 l,row_number() OVER w0 rn",
                    "avg($value,'alpha',0.25) OVER w0 a,rank() OVER w0 r",
                    "avg(v,'period',4,$value) OVER w0 a,count(*) OVER w c,dense_rank() OVER w0 r",
                    "avg($value,'period',4,v::DOUBLE) OVER w0 a,dense_rank() OVER w0 r",
                    "first_value($value) OVER w f",
                    "nth_value($value,2) OVER (ORDER BY ts RANGE BETWEEN 5 PRECEDING AND 2 PRECEDING) n",
                    "first_value($value) IGNORE NULLS OVER (ORDER BY ts ROWS BETWEEN 5 PRECEDING AND 2 PRECEDING) f",
                    "last_value($value) OVER w v1",
                    "last_value($value) OVER (ORDER BY ts ROWS BETWEEN 5 PRECEDING AND 2 PRECEDING) v2",
                    "last_value($value) IGNORE NULLS OVER w v3",
                    "last_value($value) IGNORE NULLS OVER (ORDER BY ts RANGE BETWEEN 5 PRECEDING AND 2 PRECEDING) v4"
            }) {
                final String query = "SELECT v," + calls + " FROM w WINDOW w AS (ORDER BY ts ROWS 5 PRECEDING), w0 AS (ORDER BY ts),"
                        + " kc AS (PARTITION BY (v-1)/3 ORDER BY ts ROWS 5 PRECEDING), ko AS (PARTITION BY (v-1)/3 ORDER BY ts) LIMIT 10";
                final StringSink expected = new StringSink();
                printSql(query.replace("$value", "v"), expected);
                for (int row : new int[]{5, 2049}) {
                    final String value = "CASE WHEN test_latched_counter() AND (v <> " + row + " OR wait_wal_table('waiting')) THEN v END";
                    final String sql = query.replace("$value", value);
                    execute("INSERT INTO waiting VALUES (" + row + ")");
                    TestLatchedCounterFunctionFactory.reset(null);
                    final StringSink actual = new StringSink();
                    Assert.assertEquals(sql, row <= 10 ? 1 : 0, pollFilterBatches(sql, new IntList(), actual));
                    TestUtils.assertEquals(sql, expected, actual);
                    Assert.assertEquals(sql, 10, TestLatchedCounterFunctionFactory.getCount());
                    drainWalQueue();
                }
            }
        });
    }

    @Test
    public void testStreamedWindowUnderLimitEvaluatesOnlyTheRowsTheLimitReads() throws Exception {
        // the test counts the polls that wait, to which the waits of asynchronous reads would add
        readOnTheDriver();
        assertMemoryLeak(() -> {
            execute("CREATE TABLE waiting (ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("CREATE TABLE w AS (SELECT x::TIMESTAMP ts, x v FROM long_sequence(5_000)) TIMESTAMP(ts) PARTITION BY DAY");
            // a window that waits evaluates the rows the LIMIT reads, including those it skips; one above a filter that
            // waits leaves the filter where the demand reaches it, which evaluates the rows up to the last one the LIMIT
            // reads, the n-th kept row, v % 3 <> 0, being v = 3n/2 - 1 for an even n and 3(n+1)/2 - 2 for an odd one
            final String windowed = "SELECT v, sum(CASE WHEN test_latched_counter() AND (v <> %d OR wait_wal_table('waiting')) THEN v END) "
                    + "OVER (ORDER BY ts ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) s FROM w LIMIT %s";
            final String filtered = "SELECT v, row_number() OVER () r FROM w WHERE test_latched_counter() AND v %% 3 <> 0 "
                    + "AND (v <> %d OR wait_wal_table('waiting')) LIMIT %s";
            final String[] limits = {"10", "2_100", "10", "2, 5", "5, 2_100", "10", "1400", "10", "2, 5", "5, 1_400"};
            final int[] waits = {4_000, 4_000, 5, 4, 2_090, 4_000, 4_000, 5, 7, 2_090};
            final int[] evaluated = {10, 2_100, 10, 5, 2_100, 14, 2_099, 14, 7, 2_099};
            for (int i = 0; i < limits.length; i++) {
                final String sql = String.format(i < 5 ? windowed : filtered, waits[i], limits[i]);
                // legacy waits in place, so it reads the table once its WAL is applied, and its parallel filter
                // evaluates whole frames
                execute("INSERT INTO waiting VALUES (" + i + ")");
                drainWalQueue();
                final StringSink expected = new StringSink();
                TestLatchedCounterFunctionFactory.reset(null);
                sqlExecutionContext.setParallelFilterEnabled(false);
                try {
                    printSql(sql, expected);
                } finally {
                    sqlExecutionContext.setParallelFilterEnabled(true);
                }
                Assert.assertEquals(sql, evaluated[i], TestLatchedCounterFunctionFactory.getCount());
                execute("INSERT INTO waiting VALUES (" + i + ")");
                TestLatchedCounterFunctionFactory.reset(null);
                final StringSink actual = new StringSink();
                Assert.assertEquals(sql, waits[i] <= evaluated[i] ? 1 : 0, pollFilterBatches(sql, new IntList(), actual));
                Assert.assertEquals(sql, evaluated[i], TestLatchedCounterFunctionFactory.getCount());
                TestUtils.assertEquals(sql, expected, actual);
            }
        });
    }

    @Test
    public void testStreamingWindowDeliversRowsBeforeOverflow() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE w (k INT, v DECIMAL(76,0), ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            final String max = "9".repeat(76);
            execute("INSERT INTO w VALUES (1, 1, 0), (2, 2, 1), (1, '" + max + "', 2)");
            final String sql = "SELECT k, sum(v) OVER (PARTITION BY k ORDER BY ts ROWS 5 PRECEDING) s FROM w";
            final String first = "k\ts\n1\t1\n2\t2\n";
            assertBatch(sql + " LIMIT 2", first, null);
            for (QueryEngine axis : new QueryEngine[]{QueryEngine.LEGACY, QueryEngine.BATCH}) {
                final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
                sqlExecutionContext.setQueryEngine(axis);
                try (RecordCursorFactory factory = select(sql)) {
                    for (int i = 0; i < 2; i++) {
                        try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                            for (int k = 1; k <= 2; k++) {
                                Assert.assertTrue(cursor.hasNext());
                                Assert.assertEquals(k, cursor.getRecord().getInt(0));
                            }
                            CairoException e = Assert.assertThrows(CairoException.class, cursor::hasNext);
                            TestUtils.assertEquals("sum aggregation failed: an overflow occurred", e.getFlyweightMessage());
                        }
                    }
                } finally {
                    sqlExecutionContext.setQueryEngine(previousEngine);
                }
            }
        });
    }

    @Test
    public void testWindowArgumentSharesNameWithComputedColumn() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE tmp AS (SELECT rnd_symbol('abc', 'cde') sym, rnd_double() price, timestamp_sequence('2024-01-01', 1_000_000) ts FROM long_sequence(20)) TIMESTAMP(ts)");
            assertBatchMatchesLegacy("SELECT sym, -price price, lag(price) OVER (PARTITION BY sym) prev FROM tmp", null);
            assertBatchMatchesLegacy("SELECT sym, price * 2 price, sum(price) OVER (PARTITION BY sym ORDER BY ts) s, ts FROM tmp", "ts");
        });
    }

    @Test
    public void testWindowArgumentTypesMatchLegacy() throws Exception {
        assertMemoryLeak(() -> {
            createAllTypes(5_000, "DAY");
            // sums that are exact in whatever order an engine adds the values
            execute("UPDATE all_types SET a_double = floor(a_double * 1_024) / 1_024");
            for (String column : new String[]{
                    "a_byte", "a_short", "a_int", "a_long", "a_float", "a_double", "a_date", "ts", "a_decimal16",
                    "a_decimal32", "a_decimal64", "a_decimal128", "a_decimal256"
            }) {
                assertBatchMatchesLegacy("SELECT ts, " + column + " v, "
                        + "min(" + column + ") OVER (PARTITION BY a_boolean) mi, "
                        + "max(" + column + ") OVER (ORDER BY ts DESC ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) ma, "
                        + "count(" + column + ") OVER (PARTITION BY a_symbol) c, "
                        + "first_value(" + column + ") OVER (PARTITION BY a_symbol ORDER BY ts) f, "
                        + "last_value(" + column + ") OVER (ORDER BY a_long ROWS BETWEEN 2 PRECEDING AND CURRENT ROW) l, "
                        + "nth_value(" + column + ", 2) OVER (PARTITION BY a_boolean ORDER BY ts) n, "
                        + "lag(" + column + ", 2) OVER (PARTITION BY a_symbol ORDER BY ts) lg, "
                        + "lead(" + column + ") OVER (ORDER BY a_int DESC) ld, "
                        + "max(" + column + ") OVER (ORDER BY ts RANGE BETWEEN 1 HOUR PRECEDING AND CURRENT ROW) mr "
                        + "FROM all_types", "ts");
            }
            for (String column : new String[]{"a_byte", "a_short", "a_int", "a_long", "a_float", "a_double", "a_decimal8", "a_decimal64", "a_decimal128"}) {
                assertBatchMatchesLegacy("SELECT ts, " + column + " v, "
                        + "sum(" + column + ") OVER (PARTITION BY a_symbol ORDER BY ts ROWS 3 PRECEDING) s, "
                        + "avg(" + column + ") OVER (ORDER BY a_int, a_long) a, "
                        + "sum(" + column + ") OVER (PARTITION BY a_boolean) sp "
                        + "FROM all_types", "ts");
            }
            assertBatchMatchesLegacy("""
                    SELECT ts, count(a_char) OVER (PARTITION BY a_symbol) c_char, count(a_ipv4) OVER (ORDER BY ts) c_ipv4,
                    count(a_string) OVER (PARTITION BY a_boolean ORDER BY a_int) c_string,
                    count(a_varchar) OVER (ORDER BY ts ROWS 10 PRECEDING) c_varchar, count(a_symbol) OVER (PARTITION BY a_byte) c_symbol
                    FROM all_types
                    """, "ts");
        });
    }

    @Test
    public void testWindowBindVariables() throws Exception {
        assertMemoryLeak(() -> {
            createAllTypes(5_000, "DAY");
            final String sql = """
                    SELECT ts, a_long, lag(a_long, 1, $1) OVER (PARTITION BY a_int % $2 ORDER BY ts) l,
                    rank() OVER (PARTITION BY a_long % $2 ORDER BY a_varchar) r,
                    sum(a_long + $1) OVER (ORDER BY ts ROWS 2 PRECEDING) s
                    FROM all_types WHERE a_long > $3
                    """;
            assertBindingsMatchLegacy(sql, new long[][]{{-1, 3, 0}, {7, 2, 500}, {0, 10, -1_000}, {-1, 3, 0}});
        });
    }

    @Test
    public void testWindowBoundedSumAndAverageOfOneAndOfTwoColumns() throws Exception {
        // legacy subtracts the values that leave a frame, so the sums are exact in any order
        assertMemoryLeak(() -> {
            final int rows = 65_536;
            execute("""
                    CREATE TABLE rings AS (
                        SELECT ts, k, d, d e FROM (
                            SELECT ((x - 1) / 2048)::TIMESTAMP ts, (x % 1024)::INT k,
                                CASE WHEN (x / 1024) % 17 < 4 THEN NULL::DOUBLE
                                    WHEN x % 5 = 0 THEN -1e12 WHEN x % 5 = 2 THEN 1e12 ELSE -0.125 END d
                            FROM long_sequence(65536)
                        )
                    ) TIMESTAMP(ts) PARTITION BY DAY""");
            for (String[] frames : new String[][]{
                    {"ROWS 8 PRECEDING", "ROWS 3 PRECEDING"},
                    {"ROWS BETWEEN 8 PRECEDING AND 2 PRECEDING", "ROWS BETWEEN 8 PRECEDING AND 1 PRECEDING"},
                    {"RANGE 2 MICROSECONDS PRECEDING", "RANGE 2 MILLISECONDS PRECEDING"}
            }) {
                final String from = " FROM rings WHERE k < 2 WINDOW w AS (PARTITION BY k ORDER BY ts " + frames[0]
                        + "), v AS (PARTITION BY k ORDER BY ts " + frames[1] + ")";
                assertWindowKernelMatchesLegacy("SELECT ts, sum(d) OVER w, avg(d) OVER v" + from);
            }
            final long[] expected = new long[2 * rows];
            for (String frame : new String[]{
                    "ROWS 15 PRECEDING", "ROWS BETWEEN 15 PRECEDING AND 3 PRECEDING", "ROWS BETWEEN UNBOUNDED PRECEDING AND 3 PRECEDING",
                    "RANGE BETWEEN 6 MICROSECONDS PRECEDING AND CURRENT ROW",
                    "RANGE BETWEEN 18 MICROSECONDS PRECEDING AND 3 MICROSECONDS PRECEDING",
                    "RANGE BETWEEN UNBOUNDED PRECEDING AND 3 MICROSECONDS PRECEDING"
            }) {
                final String window = " WINDOW w AS (PARTITION BY k ORDER BY ts " + frame + ")";
                assertWindowKernelMatchesLegacy("SELECT ts, sum(d) OVER w, avg(d) OVER w FROM rings WHERE k < 2" + window);
                final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
                sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
                try {
                    for (int pass = 0; pass < 2; pass++) {
                        final String arg = pass == 0 ? "e" : "d";
                        final String query = "SELECT sum(d) OVER w s, avg(" + arg + ") OVER w a FROM rings" + window;
                        try (RecordCursorFactory factory = select(query)) {
                            try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                                final Record record = cursor.getRecord();
                                int index = 0;
                                while (cursor.hasNext()) {
                                    for (int column = 0; column < 2; column++) {
                                        final long bits = Double.doubleToRawLongBits(record.getDouble(column));
                                        if (pass == 0) {
                                            expected[index++] = bits;
                                        } else {
                                            Assert.assertEquals(expected[index++], bits);
                                        }
                                    }
                                }
                                Assert.assertEquals(expected.length, index);
                            }
                        }
                    }
                } finally {
                    sqlExecutionContext.setQueryEngine(previousEngine);
                }
            }
        });
    }

    @Test
    public void testWindowCancellation() throws Exception {
        // the test trips each check in turn by its count, to which the owner adds a check each time it waits for a driver
        // that waits for an asynchronous read
        readOnTheDriver();
        assertMemoryLeak(() -> {
            createAllTypes(10_000, "DAY");
            // the sums of values of so few digits are exact, in whatever order an engine adds them
            execute("UPDATE all_types SET a_double = floor(a_double * 1_024) / 1_024");
            for (String sql : new String[]{
                    "SELECT a_int, a_varchar, rank() OVER (PARTITION BY a_symbol ORDER BY a_varchar) r, max(a_double) OVER (PARTITION BY a_int % 10) m FROM all_types",
                    "SELECT a_int, row_number() OVER (PARTITION BY a_symbol ORDER BY ts) rn, sum(a_double) OVER (ORDER BY ts ROWS 10 PRECEDING) s FROM all_types"
            }) {
                final StringSink expected = new StringSink();
                printSql(sql, expected);
                final SqlExecutionCircuitBreaker previous = sqlExecutionContext.getCircuitBreaker();
                final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
                sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
                try (RecordCursorFactory factory = select(sql)) {
                    long cancelledEmissions = 0;
                    boolean isEndCancelled = false;
                    // trips at each check in turn: in the scan, while the window computes, while it emits and before the end
                    for (int cancelAt = 1; ; cancelAt++) {
                        final int[] checkCount = {0};
                        final int checkToCancel = cancelAt;
                        ((SqlExecutionContextImpl) sqlExecutionContext).with(new AtomicBooleanCircuitBreaker(engine) {
                            @Override
                            public void statefulThrowExceptionIfTrippedNoThrottle() {
                                if (++checkCount[0] == checkToCancel) {
                                    cancel();
                                }
                                super.statefulThrowExceptionIfTrippedNoThrottle();
                            }
                        });
                        long rowCount = 0;
                        try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                            while (cursor.hasNext()) {
                                rowCount++;
                            }
                            Assert.assertEquals(10_000, rowCount);
                            break;
                        } catch (CairoException e) {
                            Assert.assertTrue(e.isInterruption());
                            // no check follows those between the last row and the end
                            Assert.assertTrue(!isEndCancelled || rowCount == 10_000);
                            isEndCancelled = rowCount == 10_000;
                            if (rowCount > 0 && !isEndCancelled) {
                                cancelledEmissions++;
                            }
                        }
                    }
                    Assert.assertTrue(cancelledEmissions > 0);
                    Assert.assertTrue(isEndCancelled);
                    ((SqlExecutionContextImpl) sqlExecutionContext).with(previous);
                    assertFactory(expected, factory);
                } finally {
                    ((SqlExecutionContextImpl) sqlExecutionContext).with(previous);
                    sqlExecutionContext.setQueryEngine(previousEngine);
                }
            }
        });
    }

    @Test
    public void testWindowColumnTopsAndParquetMatchLegacy() throws Exception {
        assertMemoryLeak(() -> {
            createAllTypes(3_000, "HOUR");
            // the sums of values of so few digits are exact, in whatever order an engine adds them
            execute("UPDATE all_types SET a_double = floor(a_double * 1_024) / 1_024");
            execute("CREATE TABLE tops AS (SELECT ts, a_int FROM all_types WHERE ts < '2024-01-01T03') TIMESTAMP(ts) PARTITION BY HOUR");
            execute("ALTER TABLE tops ADD COLUMN a_varchar VARCHAR");
            execute("ALTER TABLE tops ADD COLUMN a_symbol SYMBOL");
            execute("ALTER TABLE tops ADD COLUMN a_double DOUBLE");
            execute("ALTER TABLE tops ADD COLUMN a_long LONG");
            execute("INSERT INTO tops SELECT ts, a_int, a_varchar, a_symbol, a_double, a_long FROM all_types WHERE ts >= '2024-01-01T03'");
            execute("ALTER TABLE tops CONVERT PARTITION TO PARQUET WHERE ts < '2024-01-01T02' OR ts IN '2024-01-01T04' OR ts IN '2024-01-01T06'");
            assertParquetPartitions("tops", 4);
            final String[] queries = {
                    """
                    SELECT ts, a_int, a_symbol, a_double, row_number() OVER (PARTITION BY a_symbol ORDER BY ts) rn,
                    sum(a_double) OVER (PARTITION BY a_symbol ORDER BY ts ROWS 5 PRECEDING) s, lag(a_long) OVER (ORDER BY ts) l,
                    lag(a_symbol) OVER (PARTITION BY a_int % 3 ORDER BY ts) ls
                    FROM tops
                    """,
                    """
                    SELECT ts, a_varchar, rank() OVER (PARTITION BY a_symbol ORDER BY a_varchar DESC) r,
                    count(a_varchar) OVER (PARTITION BY a_int % 5) c, first_value(a_long) OVER (ORDER BY a_double) f
                    FROM tops
                    """
            };
            for (String sql : queries) {
                assertBatchMatchesLegacy(sql, "ts");
            }
            execute("ALTER TABLE all_types CONVERT PARTITION TO PARQUET WHERE ts < '2024-01-01T05'");
            assertParquetPartitions("all_types", 5);
            assertBatchMatchesLegacy("""
                    SELECT ts, a_varchar, a_array, a_binary, a_long256, dense_rank() OVER (PARTITION BY a_symbol ORDER BY a_string) dr,
                    avg(a_double) OVER (ORDER BY ts RANGE BETWEEN 30 MINUTE PRECEDING AND CURRENT ROW) a
                    FROM all_types
                    """, "ts");
        });
    }

    @Test
    public void testWindowDeliveredFromSortCastProjectionAndSubsampleDescEdges() throws Exception {
        runParallel(4, (engine, compiler, context) -> {
            engine.execute("""
                    CREATE TABLE t AS (
                        SELECT
                            x id,
                            (x % 5)::INT sym,
                            (x / 3.0)::DOUBLE d_trunc,
                            (((x - 1) / 4) * 1_000_000L)::TIMESTAMP ts
                        FROM long_sequence(200)
                    ) TIMESTAMP(ts) PARTITION BY HOUR""", context);
            engine.execute("CREATE TABLE empty_s (sym SYMBOL, d DOUBLE, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY", context);
            engine.execute("""
                    CREATE TABLE edge_s AS (
                        SELECT
                            CASE WHEN x <= 50 THEN 'a' WHEN x <= 51 THEN 'single' ELSE 'b' END::SYMBOL sym,
                            CASE WHEN x <= 50 THEN NULL ELSE (x % 17)::DOUBLE END d,
                            (((x - 1) / 3) * 1_800_000_000L)::TIMESTAMP ts
                        FROM long_sequence(150)
                    ) TIMESTAMP(ts) PARTITION BY HOUR""", context);

            // Group 7a: WindowStep.deliveredFromSort() MUST NOT treat type-changing CAST projections above SortPlan as preserving sort order.
            // INT 2 < 10, but STRING '10' < '2'!
            assertParallelMatchesLegacy(compiler, context, """
                    SELECT id, k_str,
                        row_number() OVER (ORDER BY k_str) rn,
                        rank() OVER (ORDER BY k_str) rk
                    FROM (
                        SELECT id, id::STRING k_str
                        FROM (SELECT id FROM t ORDER BY id)
                    )""");
            assertParallelMatchesLegacy(compiler, context, """
                    SELECT id, d_int,
                        row_number() OVER (ORDER BY d_int, id DESC) rn
                    FROM (
                        SELECT id, d_trunc::INT d_int
                        FROM (SELECT id, d_trunc FROM t ORDER BY d_trunc)
                    )""");

            // Group 7b: SUBSAMPLE ... ORDER BY ts DESC edge cases: empty table, all-NULL slice, single-row slice, ties, multi-partition storage.
            for (String method : new String[]{"minmax(d, 10)", "lttb(d, 10)", "sdt(d, 0.5)", "m4(d, 12)", "uniform(10)", "cadence(3)"}) {
                assertParallelMatchesLegacy(compiler, context,
                        "SELECT ts, d FROM (SELECT ts, d FROM empty_s ORDER BY ts DESC) SUBSAMPLE " + method);
                assertParallelMatchesLegacy(compiler, context,
                        "SELECT ts, d FROM (SELECT ts, d FROM edge_s WHERE sym = 'a' ORDER BY ts DESC) SUBSAMPLE " + method);
                assertParallelMatchesLegacy(compiler, context,
                        "SELECT ts, d FROM (SELECT ts, d FROM edge_s WHERE sym = 'single' ORDER BY ts DESC) SUBSAMPLE " + method);
                assertParallelMatchesLegacy(compiler, context,
                        "SELECT sym, ts, d FROM (SELECT sym, ts, d FROM edge_s ORDER BY ts DESC) SUBSAMPLE " + method);
            }
        });
    }

    @Test
    public void testWindowEmptyTableAndSingleRow() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE w (ts TIMESTAMP, g SYMBOL, x LONG, v VARCHAR) TIMESTAMP(ts) PARTITION BY DAY");
            final String streaming = "SELECT ts, x, row_number() OVER (PARTITION BY g ORDER BY ts) rn, lag(x) OVER (ORDER BY ts) l, sum(x) OVER (ORDER BY ts ROWS 1 PRECEDING) s FROM w";
            final String cached = "SELECT ts, x, rank() OVER (ORDER BY v DESC) r, lead(x) OVER (ORDER BY x) ld, count(*) OVER (PARTITION BY g) c FROM w";
            assertBatch(streaming, "ts\tx\trn\tl\ts\n", "ts");
            assertBatch(cached, "ts\tx\tr\tld\tc\n", "ts");
            execute("INSERT INTO w VALUES ('2024-01-01T00:00:00.000000Z', 'a', 7, 'p')");
            assertBatch(streaming, "ts\tx\trn\tl\ts\n2024-01-01T00:00:00.000000Z\t7\t1\tnull\t7.0\n", "ts");
            assertBatch(cached, "ts\tx\tr\tld\tc\n2024-01-01T00:00:00.000000Z\t7\t1\tnull\t1\n", "ts");
            assertBatch(streaming + " WHERE x > 7", "ts\tx\trn\tl\ts\n", "ts");
            assertBatch(cached + " WHERE x > 7", "ts\tx\tr\tld\tc\n", "ts");
        });
    }

    @Test
    public void testWindowFailuresReleaseEverything() throws Exception {
        assertMemoryLeak(() -> {
            createAllTypes(5_000, "DAY");
            // the second window fails to build after the first one and its partition keys are built
            final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
            try {
                sqlExecutionContext.setQueryEngine(QueryEngine.LEGACY);
                assertException(
                        "SELECT row_number() OVER (PARTITION BY a_symbol ORDER BY ts), sum(a_int) OVER (PARTITION BY a_symbol ORDER BY a_int RANGE BETWEEN 1 PRECEDING AND CURRENT ROW) FROM all_types",
                        110,
                        "RANGE is supported only for queries ordered by designated timestamp"
                );
                assertException(
                        "SELECT rank() OVER (ORDER BY a_int), avg(a_double) OVER (ORDER BY ts RANGE BETWEEN 1 HOUR PRECEDING AND 1 HOUR FOLLOWING) FROM all_types",
                        111,
                        "frame end supports _number_ PRECEDING and CURRENT ROW only"
                );
                sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
                final String badRangeType = "SELECT row_number() OVER (PARTITION BY a_symbol ORDER BY ts), sum(a_int) OVER (PARTITION BY a_symbol ORDER BY a_string RANGE BETWEEN 1 PRECEDING AND CURRENT ROW) FROM all_types";
                assertException(
                        badRangeType,
                        badRangeType.indexOf("a_string"),
                        "RANGE with offset PRECEDING/FOLLOWING is not supported for ORDER BY type: STRING"
                );
                final String badPercentileFrame = "SELECT rank() OVER (ORDER BY a_int), percentile_cont(a_double, 0.5) OVER (ORDER BY ts ROWS BETWEEN 1 PRECEDING AND 1 FOLLOWING) FROM all_types";
                assertException(
                        badPercentileFrame,
                        badPercentileFrame.indexOf("FOLLOWING"),
                        "frame end supports _number_ PRECEDING and CURRENT ROW only"
                );
            } finally {
                sqlExecutionContext.setQueryEngine(previousEngine);
            }
            // a sum over DECIMAL(76, 6) overflows at execution, while streaming and while computing retained rows
            final QueryEngine previousEngine2 = sqlExecutionContext.getQueryEngine();
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            try {
                for (String sql : new String[]{
                        "SELECT ts, sum(a_decimal256) OVER (ORDER BY ts) s FROM all_types",
                        "SELECT ts, sum(a_decimal256) OVER (ORDER BY a_int) s FROM all_types"
                }) {
                    try (RecordCursorFactory factory = select(sql)) {
                        for (int execution = 0; execution < 2; execution++) {
                            // the sum of a retained row fails when it is read
                            final CairoException failure = Assert.assertThrows(sql, CairoException.class, () -> print(factory));
                            TestUtils.assertContains(failure.getFlyweightMessage(), "sum aggregation failed: an overflow occurred");
                        }
                    }
                }
            } finally {
                sqlExecutionContext.setQueryEngine(previousEngine2);
            }
            assertBatchMatchesLegacy("SELECT ts, sum(a_decimal64) OVER (ORDER BY a_int) s FROM all_types", "ts");
        });
    }

    @Test
    public void testWindowFiniteCountBesideRunningAggregates() throws Exception {
        assertMemoryLeak(() -> {
            final int partitions = 32_768;
            execute("""
                    CREATE TABLE counts AS (
                        SELECT (i % 32768)::INT k, CASE WHEN i / 32768 = 2 THEN 1.7976931348623157e308 * (i + 1)
                            WHEN (i / 32768) % 2 = 1 THEN (i % 32768)::DOUBLE + 0.25 END d,
                            CASE WHEN (i / 32768) % 3 = 0 THEN 1.0 END e, i::TIMESTAMP ts
                        FROM (SELECT x - 1 i FROM long_sequence(131072))
                    ) TIMESTAMP(ts) PARTITION BY DAY""");
            final String window = " FROM counts WINDOW w AS (PARTITION BY k ORDER BY ts)";
            final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            try {
                for (String aggregate : new String[]{"sum", "ksum", "var_pop"}) {
                    final String wider = aggregate + "(d) OVER w";
                    final boolean variance = aggregate.equals("var_pop");
                    for (boolean countFirst : new boolean[]{true, false}) {
                        final String calls = countFirst ? "count(d) OVER w, " + wider : wider + ", count(d) OVER w";
                        try (RecordCursorFactory factory = select("SELECT k, " + calls + window)) {
                            try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                                final Record record = cursor.getRecord();
                                int rows = 0;
                                while (cursor.hasNext()) {
                                    final long count = (1 + rows++ / partitions) / 2;
                                    final double value = variance ? 0 : count * (record.getInt(0) + 0.25);
                                    final double projected = count == 0 ? Double.NaN : value;
                                    Assert.assertEquals(count, record.getLong(countFirst ? 1 : 2));
                                    Assert.assertEquals(Double.doubleToRawLongBits(projected), Double.doubleToRawLongBits(record.getDouble(countFirst ? 2 : 1)));
                                }
                                Assert.assertEquals(4 * partitions, rows);
                            }
                        }
                    }
                }
            } finally {
                sqlExecutionContext.setQueryEngine(previousEngine);
            }
            // A bivariate state counts jointly finite pairs. A second column and a different frame need their own counters.
            assertWindowKernelMatchesLegacy("SELECT ts, count(d) OVER w, avg(d) OVER w, stddev_samp(d) OVER w, corr(d,e) OVER w, count(e) OVER w,"
                    + " count(d) OVER (PARTITION BY k ORDER BY ts DESC ROWS BETWEEN 1 PRECEDING AND CURRENT ROW)"
                    + " FROM counts WHERE k < 8 WINDOW w AS (PARTITION BY k ORDER BY ts DESC)");
        });
    }

    @Test
    public void testWindowFollowupDecimalFamiliesMatchLegacy() throws Exception {
        // sum(), avg(), avg(x, scale), min() and max() over DECIMAL values of each width, with NULL, zero, the extremes
        // of each width and one step inside them, and over a column of NULLs alone, in every frame shape, partitioned or
        // not, streamed and over sorted rows, run on kernels and return legacy's rows; the shapes where legacy returns
        // wrong rows follow PostgreSQL, see testWindowFollowupDecimalWrongResultShapesFollowPostgres
        assertMemoryLeak(() -> {
            createWindowFollowupDecimalTable("dw", 3_000);
            final String[] windows = {"", "PARTITION BY k", "ORDER BY ts", "PARTITION BY k ORDER BY ts", "ORDER BY g, id DESC", "PARTITION BY g ORDER BY ts DESC"};
            final String[] rows = {
                    "", "ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW", "ROWS BETWEEN 3 PRECEDING AND CURRENT ROW",
                    "ROWS BETWEEN 5 PRECEDING AND 2 PRECEDING", "ROWS BETWEEN UNBOUNDED PRECEDING AND 1 PRECEDING",
                    "ROWS BETWEEN UNBOUNDED PRECEDING AND 3 PRECEDING", "ROWS BETWEEN 2 PRECEDING AND 3 FOLLOWING",
                    "ROWS BETWEEN CURRENT ROW AND 2 FOLLOWING", "ROWS BETWEEN UNBOUNDED PRECEDING AND 4 FOLLOWING",
                    "ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING", "ROWS BETWEEN CURRENT ROW AND CURRENT ROW",
                    "ROWS BETWEEN 3 PRECEDING AND CURRENT ROW EXCLUDE CURRENT ROW", "ROWS BETWEEN 1 PRECEDING AND 3 PRECEDING",
                    "ROWS BETWEEN 2_147_483_000 PRECEDING AND 1_000 FOLLOWING"
            };
            final String[] ranges = {
                    "RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW", "RANGE BETWEEN 3 SECOND PRECEDING AND CURRENT ROW",
                    "RANGE BETWEEN 10 SECOND PRECEDING AND 2 SECOND PRECEDING", "RANGE BETWEEN UNBOUNDED PRECEDING AND 2 SECOND PRECEDING",
                    "RANGE BETWEEN 5 SECOND PRECEDING AND CURRENT ROW EXCLUDE CURRENT ROW"
            };
            for (String window : windows) {
                final boolean isOrdered = window.contains("ORDER BY");
                for (String frame : rows) {
                    assertWindowFollowupDecimalCallsMatchLegacy("dw", window, frame);
                }
                if (window.endsWith("ORDER BY ts") || window.endsWith("ORDER BY ts DESC")) {
                    for (String frame : ranges) {
                        assertWindowFollowupDecimalCallsMatchLegacy("dw", window, frame);
                    }
                }
                if (!isOrdered) {
                    assertWindowFollowupDecimalCallsMatchLegacy("dw", window, "RANGE BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING");
                }
            }
            // batches of one to seven rows put every partition and frame edge at a batch edge, and rings wrap
            sqlExecutionContext.changePageFrameSizes(1, 7);
            try {
                for (String frame : new String[]{"ROWS BETWEEN 5 PRECEDING AND 2 PRECEDING", "RANGE BETWEEN 6 SECOND PRECEDING AND 2 SECOND PRECEDING",
                        "RANGE BETWEEN UNBOUNDED PRECEDING AND 2 SECOND PRECEDING"}) {
                    assertWindowFollowupDecimalCallsMatchLegacy("dw", "PARTITION BY k ORDER BY ts", frame);
                }
            } finally {
                sqlExecutionContext.restoreToDefaultPageFrameSizes();
            }
            // an empty table, and one row
            createWindowFollowupDecimalTable("dw_one", 1);
            assertWindowFollowupDecimalCallsMatchLegacy("dw_one", "ORDER BY ts", "ROWS BETWEEN 2 PRECEDING AND CURRENT ROW");
            assertWindowFollowupDecimalCallsMatchLegacy("dw_one", "", "");
            execute("CREATE TABLE dw_empty AS (SELECT * FROM dw WHERE id < 0) TIMESTAMP(ts) PARTITION BY HOUR");
            assertWindowFollowupDecimalCallsMatchLegacy("dw_empty", "PARTITION BY k ORDER BY ts", "RANGE BETWEEN 3 SECOND PRECEDING AND CURRENT ROW");
            assertWindowFollowupDecimalCallsMatchLegacy("dw_empty", "PARTITION BY k", "");
        });
    }

    @Test
    public void testWindowFollowupDecimalOverflowFailsLikeLegacy() throws Exception {
        // a sum of DECIMAL256 values past 76 digits fails with legacy's error at the call's argument: as a value adds to
        // a running, sliding or whole frame and to a time range, and as a sliding sum that a leaving value took past the
        // limit is written; a streamed window delivers the rows before the failing one and runs again after the failure;
        // avg() fails as its sum does, but divides a sliding sum that a leaving value took past the limit, and avg(x,
        // scale) fails as legacy's division fails
        assertMemoryLeak(() -> {
            final String big = "9" + "0".repeat(75) + "m";
            execute("CREATE TABLE ov (id INT, v DECIMAL(76, 0), f DECIMAL(6, 6), ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("INSERT INTO ov VALUES (1, " + big + ", 0.5m, '2024-01-01T00:00:01'), (2, " + big + ", NULL, '2024-01-01T00:00:02'), "
                    + "(3, -" + big + ", 0.25m, '2024-01-01T00:00:03'), (4, NULL, NULL, '2024-01-01T00:00:04')");
            final String sumOverflow = "sum aggregation failed: an overflow occurred";
            final String avgOverflow = "avg aggregation failed: an overflow occurred";
            final String[][] failures = {
                    {"SELECT id, sum(v) OVER (ORDER BY ts) s FROM ov", sumOverflow},
                    {"SELECT id, sum(v) OVER () s FROM ov WHERE id < 3", sumOverflow},
                    {"SELECT id, sum(v) OVER (ORDER BY ts ROWS 1 PRECEDING) s FROM ov", sumOverflow},
                    {"SELECT id, sum(v) OVER (ORDER BY ts RANGE 10 SECOND PRECEDING) s FROM ov", sumOverflow},
                    {"SELECT id, sum(v) OVER (ORDER BY ts ROWS BETWEEN CURRENT ROW AND 1 FOLLOWING) s FROM ov", sumOverflow},
                    {"SELECT id, sum(v) OVER (ORDER BY id) s FROM ov", sumOverflow},
                    {"SELECT id, avg(v) OVER (ORDER BY ts) a FROM ov", avgOverflow},
                    {"SELECT id, avg(v, 0) OVER (ORDER BY ts) a FROM ov", avgOverflow},
                    {"SELECT id, avg(f, 76) OVER (ORDER BY ts) a FROM ov", "avg aggregation failed: "}
            };
            for (String[] failure : failures) {
                final String sql = failure[0];
                final String expected = failure(sql);
                TestUtils.assertContains(sql, expected, failure[1]);
                final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
                sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
                try {
                    TestUtils.assertEquals(sql, expected, failure(sql));
                } finally {
                    sqlExecutionContext.setQueryEngine(previousEngine);
                }
            }
            // the streamed window delivers the first row, fails at the argument at the second, and fails alike again
            final QueryEngine previousEngine2 = sqlExecutionContext.getQueryEngine();
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            try (RecordCursorFactory factory = select("SELECT id, sum(v) OVER (ORDER BY ts) s FROM ov")) {
                for (int execution = 0; execution < 2; execution++) {
                    try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                        Assert.assertTrue(cursor.hasNext());
                        Assert.assertEquals(1, cursor.getRecord().getInt(0));
                        try {
                            cursor.hasNext();
                            Assert.fail();
                        } catch (CairoException e) {
                            TestUtils.assertContains(e.getFlyweightMessage(), sumOverflow);
                            Assert.assertEquals(15, e.getPosition());
                        }
                    }
                }
            } finally {
                sqlExecutionContext.setQueryEngine(previousEngine2);
            }
            // the sum of all rows is 9e75: only a sum that has no 76 digits itself fails, not one of some of its values, on
            // which the order of the rows decides; legacy fails here
            assertBatch("SELECT id, sum(v) OVER () s FROM ov", "id\ts\n1\t" + big.substring(0, 76) + "\n2\t" + big.substring(0, 76)
                    + "\n3\t" + big.substring(0, 76) + "\n4\t" + big.substring(0, 76) + "\n", null);
            // a sliding frame of 9e75 and 9e75 has the average 9e75 also as its second value joins, where legacy fails
            assertBatch("SELECT id, avg(v, 0) OVER (ORDER BY ts ROWS 2 PRECEDING) a FROM ov", "id\ta\n1\t" + big.substring(0, 76) + "\n2\t"
                    + big.substring(0, 76) + "\n3\t3" + "0".repeat(75) + "\n4\t0\n", null);
            // in the order of id descending, the running sums are NULL, -9e75, 0 and 9e75, within 76 digits
            assertWindowKernelMatchesLegacy("SELECT id, sum(v) OVER (ORDER BY id DESC) s, avg(v) OVER (ORDER BY id DESC) a FROM ov");
            // the frame of rows 2 to 4 sums 9e75 + 9e75 once row 1's -9e75 left it: the sum fails as it is written, the
            // average of the two values is 9e75
            execute("CREATE TABLE ov2 (id INT, v DECIMAL(76, 0), ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("INSERT INTO ov2 VALUES (1, -" + big + ", '2024-01-01T00:00:01'), (2, " + big + ", '2024-01-01T00:00:02'), "
                    + "(3, " + big + ", '2024-01-01T00:00:03'), (4, NULL, '2024-01-01T00:00:04')");
            final String sliding = "SELECT id, sum(v) OVER (ORDER BY ts ROWS 2 PRECEDING) s FROM ov2";
            final String legacyFailure = failure(sliding);
            TestUtils.assertContains(legacyFailure, sumOverflow);
            final QueryEngine previousEngine3 = sqlExecutionContext.getQueryEngine();
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            try {
                TestUtils.assertEquals(legacyFailure, failure(sliding));
            } finally {
                sqlExecutionContext.setQueryEngine(previousEngine3);
            }
            assertBatch("SELECT id, avg(v) OVER (ORDER BY ts ROWS 2 PRECEDING) a FROM ov2", "id\ta\n1\t-" + big.substring(0, 76) + "\n2\t0\n3\t3"
                    + "0".repeat(75) + "\n4\t" + big.substring(0, 76) + "\n", null);
            assertWindowKernelMatchesLegacy("SELECT id, avg(v) OVER (ORDER BY ts ROWS 2 PRECEDING) a FROM ov2");
        });
    }

    @Test
    public void testWindowFollowupDecimalRescaleToNarrowerTypeStreams() throws Exception {
        // avg(x, scale) into a narrower DECIMAL than its values', DECIMAL8 of DECIMAL16 values and DECIMAL64 of DECIMAL128
        // ones, streams its rows on the batch engine; legacy's streamed function has no getter of the narrower width (it
        // fails reading the first row), while its function over sorted rows writes the rows, which the streamed batch
        // window returns: HALF_EVEN averages of scale 0
        assertMemoryLeak(() -> {
            execute("CREATE TABLE dn (id INT, v DECIMAL(4, 2), w DECIMAL(20, 2), ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("""
                    INSERT INTO dn VALUES (1, 12.34m, 123.45m, '2024-01-01T00:00:01'), (2, NULL, -0.05m, '2024-01-01T00:00:02'),
                    (3, -0.50m, 99999999999999999.99m, '2024-01-01T00:00:03'), (4, 99.99m, NULL, '2024-01-01T00:00:04')""");
            final StringSink expected = new StringSink();
            printSql("SELECT id, avg(v, 0) OVER (ORDER BY id ROWS 1 PRECEDING) a, avg(w, 0) OVER (ORDER BY id) b FROM dn", expected);
            final String sql = "SELECT id, avg(v, 0) OVER (ORDER BY ts ROWS 1 PRECEDING) a, avg(w, 0) OVER (ORDER BY ts) b FROM dn";
            assertBatch(sql, expected.toString(), null);
            Assert.assertEquals(0, windowKernelCachedWindows(sql, QueryEngine.BATCH));
            TestUtils.assertEquals("""
                    id\ta\tb
                    1\t12\t123
                    2\t12\t62
                    3\t0\t33333333333333374
                    4\t50\t33333333333333374
                    """, expected);
        });
    }

    @Test
    public void testWindowFollowupDecimalWrongResultShapesFollowPostgres() throws Exception {
        // design D4: where legacy returns wrong rows (Appendix A, W1 and W3), the DECIMAL frame aggregates return
        // PostgreSQL's rows, computed here by hand: sums keep the scale, averages round HALF_EVEN, and avg(w, 2)
        // divides into scale 2
        assertMemoryLeak(() -> {
            execute("CREATE TABLE dd (id INT, p SYMBOL, v DECIMAL(10, 2), w DECIMAL(40, 3), ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("""
                    INSERT INTO dd VALUES
                    (1, 'a', 1.50m, NULL, '2024-01-01T00:00:01'), (2, 'b', NULL, 2.000m, '2024-01-01T00:00:02'),
                    (3, 'a', 3.25m, -1.500m, '2024-01-01T00:00:03'), (4, 'a', NULL, NULL, '2024-01-01T00:00:04'),
                    (5, 'b', 5.00m, 4.250m, '2024-01-01T00:00:05'), (6, 'a', -6.75m, 0.000m, '2024-01-01T00:00:06')""");
            // W1: an unpartitioned RANGE frame over the whole result set holds every row (both engines now match PostgreSQL)
            final StringSink rows = new StringSink();
            rows.put("id\ts\ta\tmi\tma\tsw\taw\n");
            for (int id = 1; id <= 6; id++) {
                rows.put(id).put("\t3.00\t0.75\t-6.75\t5.00\t4.750\t1.19\n");
            }
            final String w1 = """
                    SELECT id, sum(v) OVER w s, avg(v) OVER w a, min(v) OVER w mi, max(v) OVER w ma, sum(w) OVER w sw, avg(w, 2) OVER w aw
                    FROM dd WINDOW w AS (ORDER BY ts RANGE BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING)""";
            assertBatch(w1, rows.toString(), null);
            assertWindowKernelMatchesLegacy(w1);
            // W3: without ORDER BY every row of a partition is a peer, so the frame holds the partition but the current row
            assertWindowKernelFollowsPostgres("""
                    SELECT id, sum(v) OVER w s, avg(v) OVER w a, min(v) OVER w mi, max(v) OVER w ma, sum(w) OVER w sw, avg(w, 2) OVER w aw
                    FROM dd WINDOW w AS (PARTITION BY p RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW EXCLUDE CURRENT ROW)""", """
                    id\ts\ta\tmi\tma\tsw\taw
                    1\t-3.50\t-1.75\t-6.75\t3.25\t-1.500\t-0.75
                    2\t5.00\t5.00\t5.00\t5.00\t4.250\t4.25
                    3\t-5.25\t-2.62\t-6.75\t1.50\t0.000\t0.00
                    4\t-2.00\t-0.67\t-6.75\t3.25\t-1.500\t-0.75
                    5\t\t\t\t\t2.000\t2.00
                    6\t4.75\t2.38\t1.50\t3.25\t-1.500\t-1.50
                    """);
        });
    }

    @Test
    public void testWindowFollowupEmaKeepsUnselectedDesignatedTimestamp() throws Exception {
        // a moving average that decays over time reads the designated timestamps of its rows, which the window's input
        // keeps whether or not the query reads them otherwise: in a window over sorted rows, after a filter, beside a
        // computed column, under a sub-query that drops the timestamp and in a streamed window, both engines return the
        // rows the alpha of each timestamp distance gives
        assertMemoryLeak(() -> {
            execute("CREATE TABLE ema (x INT, g INT, d DOUBLE, v DOUBLE, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("INSERT INTO ema VALUES (1, 2, 10.0, 1.0, '2024-01-01T00:00:01'), (2, 1, 20.0, 2.0, '2024-01-01T00:00:03'), "
                    + "(3, 3, 40.0, 4.0, '2024-01-01T00:00:06')");
            // in the order of g: 20.0 sets the average, 10.0 comes 2 seconds earlier and takes the full weight, then 40.0
            // comes 5 seconds after it, at the weight 1 - exp(-5) of a time constant of one second; the volume-weighted
            // average weighs the numerator and the denominator alike
            final String alpha = "(1 - exp(-5.0))";
            final StringSink expected = new StringSink();
            printSql("SELECT x, CASE x WHEN 1 THEN 10.0 WHEN 2 THEN 20.0 ELSE " + alpha + " * 40 + (1 - " + alpha + ") * 10 END e, "
                    + "CASE x WHEN 1 THEN 10.0 WHEN 2 THEN 20.0 ELSE (" + alpha + " * 40 * 4 + (1 - " + alpha + ") * 10) / (" + alpha + " * 4 + (1 - "
                    + alpha + ") * 1) END w FROM ema", expected);
            final String calls = "avg(d, 'second', 1) OVER (ORDER BY g) e, avg(d, 'second', 1, v) OVER (ORDER BY g) w";
            for (String sql : new String[]{
                    "SELECT x, " + calls + " FROM ema",
                    "SELECT x, " + calls + " FROM ema WHERE d > 0",
                    "SELECT x, e, w FROM (SELECT x, ts, " + calls + " FROM ema)",
                    "SELECT x, e, w FROM (SELECT x, " + calls + " FROM ema) ORDER BY x"
            }) {
                assertBatch(sql, expected.toString(), null);
                assertWindowKernelMatchesLegacy(sql);
            }
            // a computed column evaluates under the window with the columns it reads, also one named as the timestamp
            for (String name : new String[]{"y", "ts"}) {
                printSql("SELECT x + 1 " + name + ", e FROM (SELECT x, CASE x WHEN 1 THEN 10.0 WHEN 2 THEN 20.0 ELSE " + alpha + " * 40 + (1 - " + alpha
                        + ") * 10 END e FROM ema)", expected);
                final String computed = "SELECT x + 1 " + name + ", avg(d, 'second', 1) OVER (ORDER BY g) e FROM ema";
                assertBatch(computed, expected.toString(), null);
                assertWindowKernelMatchesLegacy(computed);
            }
            // partitioned, and streamed in the timestamp's order, the distances follow each partition's rows
            printSql("SELECT x, CASE x WHEN 3 THEN " + alpha + " * 40 + (1 - " + alpha + ") * 10 ELSE d END e FROM ema", expected);
            for (String sql : new String[]{
                    "SELECT x, avg(d, 'second', 1) OVER (PARTITION BY x % 2 ORDER BY g) e FROM ema",
                    "SELECT x, avg(d, 'second', 1) OVER (PARTITION BY x % 2 ORDER BY ts) e FROM ema"
            }) {
                assertBatch(sql, expected.toString(), null);
                assertWindowKernelMatchesLegacy(sql);
            }
        });
    }

    @Test
    public void testWindowFollowupEmaWithoutDesignatedTimestampFailsAtItsKind() throws Exception {
        // a moving average that decays over time is defined over the distances of the designated timestamps of its rows,
        // as a RANGE frame of a time is: over rows without a designated timestamp the batch engine fails the call at
        // its kind, whether the table has none, the query names none or a sub-query drops it (legacy's function fails
        // reading the column at index -1, design Appendix A, W6)
        assertMemoryLeak(() -> {
            execute("CREATE TABLE plain (x INT, g INT, d DOUBLE, ts TIMESTAMP)");
            execute("INSERT INTO plain VALUES (1, 2, 10.0, '2024-01-01T00:00:01'), (2, 1, 20.0, '2024-01-01T00:00:03')");
            execute("CREATE TABLE ema (x INT, g INT, d DOUBLE, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            try {
                assertException("SELECT x, avg(d, 'second', 1) OVER (ORDER BY ts) e FROM plain", 17,
                        "a moving average that decays over time requires a designated timestamp");
                assertException("SELECT x, avg(d, 'minute', 2, d) OVER (PARTITION BY g ORDER BY x) e FROM plain", 17,
                        "a moving average that decays over time requires a designated timestamp");
                assertException("SELECT x, avg(x::DOUBLE, 'hour', 1) OVER (ORDER BY x) FROM long_sequence(3)", 25,
                        "a moving average that decays over time requires a designated timestamp");
                assertException("SELECT x, avg(d, 'day', 1) OVER (ORDER BY g) e FROM (SELECT x, g, d FROM ema)", 17,
                        "a moving average that decays over time requires a designated timestamp");
            } finally {
                sqlExecutionContext.setQueryEngine(previousEngine);
            }
            // a fixed alpha reads no timestamp: in the order of g, 20.0 sets the average, then 10.0 halves the distance
            assertBatch("SELECT x, avg(d, 'alpha', 0.5) OVER (ORDER BY g) e FROM plain", """
                    x\te
                    1\t15.0
                    2\t20.0
                    """, null);
        });
    }

    @Test
    public void testWindowFollowupMultiPercentileMatchesLegacy() throws Exception {
        // percentile_cont(), percentile_disc() and their quantile_ aliases of a list of percentiles return a DOUBLE[] of a
        // value per percentile of each partition's finite values on kernels: over infinities, ties of -0.0 and 0.0,
        // NULLs, a partition without finite values, which is NULL, repeated percentiles and the bounds 0 and 1, in a CTE
        // and under a filter; a NULL list and a percentile out of range fail once a partition holds a value
        assertMemoryLeak(() -> {
            createWindowKernelTable(5_000);
            final String special = "CASE id % 17 WHEN 0 THEN id * 1e308 * 10 WHEN 1 THEN 1.7976931348623157e308 WHEN 2 THEN -0.0 WHEN 3 THEN 0.0 ELSE d END";
            for (String window : new String[]{"", "PARTITION BY k", "PARTITION BY y", "PARTITION BY s, k % 3"}) {
                // + 0.0: legacy's sort takes -0.0 and 0.0 for the same value, and leaves either in front
                final String over = " OVER (" + window + ") + 0.0 ";
                assertWindowKernelMatchesLegacy("SELECT id, percentile_cont(d, ARRAY[0.0, 0.25, 0.5, 0.999, 1.0])" + over + "pc, percentile_disc(" + special
                        + ", ARRAY[1.0, 0.0, 0.07])" + over + "pd, quantile_cont(f, ARRAY[0.5])" + over + "qc, quantile_disc(d, ARRAY[0.3, 0.3])" + over
                        + "qd, percentile_cont(CASE WHEN k = 3 THEN NULL ELSE " + special + " END, ARRAY[0.5, 0.75])" + over + "sparse, "
                        + "percentile_disc(v, ARRAY[0.5])" + over + "pv FROM wk");
            }
            assertWindowKernelMatchesLegacy("WITH c AS (SELECT id, k, percentile_cont(d, ARRAY[0.5, 0.1]) OVER (PARTITION BY k) p FROM wk WHERE id % 3 = 0) "
                    + "SELECT id, p FROM c WHERE k > 2");
            for (String sql : new String[]{"SELECT id, percentile_cont(d, NULL::DOUBLE[]) OVER (PARTITION BY k) FROM wk",
                    "SELECT id, percentile_disc(d, ARRAY[0.5, 1.5]) OVER () FROM wk", "SELECT id, quantile_cont(d, ARRAY[-0.1]) OVER (PARTITION BY y) FROM wk"}) {
                final String expected = failure(sql);
                final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
                sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
                try {
                    TestUtils.assertEquals(sql, expected, failure(sql));
                } finally {
                    sqlExecutionContext.setQueryEngine(previousEngine);
                }
                assertWindowKernelMatchesLegacy(sql + " WHERE id < 0");
            }
            TestUtils.assertContains(failure("SELECT id, percentile_cont(d, NULL::DOUBLE[]) OVER (PARTITION BY k) FROM wk"), "percentile array must not be NULL");
            TestUtils.assertContains(failure("SELECT id, percentile_disc(d, ARRAY[0.5, 1.5]) OVER () FROM wk"),
                    "invalid percentile [expected=range(0.0, 1.0), actual=1.5]");
        });
    }

    @Test
    public void testWindowFollowupSubsampleFailsLikeLegacy() throws Exception {
        // a keep flag over a window ordered descending fails as it compiles, over timestamps that do not ascend in the
        // window's order as it runs, over a target or a stride that a bind variable sets out of range or a seed it leaves
        // unset at the argument, and a SUBSAMPLE over more rows than the configured maximum fails; the window runs again
        assertMemoryLeak(() -> {
            setProperty(PropertyKey.CAIRO_SQL_SUBSAMPLE_MAX_ROWS, 5L);
            execute("CREATE TABLE sf AS (SELECT x id, rnd_double() d, timestamp_sequence(0, 1_000_000) ts FROM long_sequence(6)) TIMESTAMP(ts) PARTITION BY HOUR");
            assertBatchFailsLikeLegacy("SELECT id, m4(ts, d, 4) OVER (ORDER BY id DESC) FROM sf", "m4() requires ascending ORDER BY");
            assertBatchFailsLikeLegacy("SELECT id, sdt(ts, d, 0.1) OVER (ORDER BY id, d DESC) FROM sf", "sdt() requires ascending ORDER BY");
            assertBatchFailsLikeLegacy("SELECT id, lttb(ts, d, 3) OVER (ORDER BY d) FROM sf", "lttb() requires the timestamp argument in ascending ORDER BY order");
            assertBatchFailsLikeLegacy("SELECT sdt(CASE WHEN id=4 THEN 'bad_keep_timestamp' ELSE ts::STRING END, d, 0.5)"
                    + " OVER (ORDER BY ts) FROM sf WHERE id<6 LIMIT 2", "bad_keep_timestamp");
            assertBatchFailsLikeLegacy("SELECT ts, d FROM sf SUBSAMPLE uniform(2)", "SUBSAMPLE input exceeds maximum of 5 rows (raise cairo.sql.subsample.max.rows)");
            assertBatchFailsLikeLegacy("SELECT ts, d FROM sf SUBSAMPLE minmax(d, 2)", "SUBSAMPLE input exceeds maximum of 5 rows (raise cairo.sql.subsample.max.rows)");
            bindVariableService.clear();
            bindVariableService.setLong(0, 1);
            assertBatchFailsLikeLegacy("SELECT id, uniform($1) OVER (ORDER BY ts) FROM sf", "target points must be at least 2");
            bindVariableService.setLong(0, 0);
            assertBatchFailsLikeLegacy("SELECT id, cadence($1, 7) OVER (ORDER BY ts) FROM sf", "stride must be at least 1");
            bindVariableService.setLong(0, 3);
            bindVariableService.setLong(1, Numbers.LONG_NULL);
            assertBatchFailsLikeLegacy("SELECT id, cadence($1, $2) OVER (ORDER BY ts) FROM sf", "seed must be set");
            assertWindowKernelMatchesLegacy("SELECT id, cadence($1, 7) OVER (ORDER BY ts) c FROM sf WHERE id < 6");
        });
    }

    @Test
    public void testWindowFollowupSubsampleMatchesLegacy() throws Exception {
        // the keep flags of SUBSAMPLE run on kernels and return legacy's rows: m4, minmax, lttb with and without a gap,
        // uniform, cadence with and without a seed and sdt, as SUBSAMPLE clauses and as window calls, over NULL values,
        // infinities and integral values, a series of no more points than the target, sdt partitioned and with IGNORE
        // NULLS, timestamp arguments of other types, and targets, strides and seeds that bind variables change between
        // executions of one factory
        assertMemoryLeak(() -> {
            execute("CREATE TABLE ss AS (SELECT x id, (x % 3)::INT k, CASE WHEN x % 13 = 0 THEN NULL ELSE rnd_double() * 100 END d, "
                    + "CASE WHEN x % 11 = 0 THEN NULL ELSE rnd_long(-1_000, 1_000, 0) END l, CASE WHEN x % 17 = 0 THEN x * 1e308 * 10 ELSE rnd_double() END f, "
                    + "timestamp_sequence(0, 1_000_000) ts FROM long_sequence(5_000)) TIMESTAMP(ts) PARTITION BY HOUR");
            for (String sql : new String[]{
                    "SELECT ts, d FROM ss SUBSAMPLE m4(d, 100)", "SELECT ts, l FROM ss SUBSAMPLE minmax(l, 50)", "SELECT ts, f FROM ss SUBSAMPLE lttb(f, 200)",
                    "SELECT ts, d FROM ss SUBSAMPLE lttb(d, 30, '30m')", "SELECT ts, d FROM ss SUBSAMPLE uniform(333)", "SELECT ts, d FROM ss SUBSAMPLE cadence(7)",
                    "SELECT ts, d FROM ss SUBSAMPLE cadence(7, 42)", "SELECT ts, d FROM ss SUBSAMPLE sdt(d, 5.0)", "SELECT ts, l FROM ss SUBSAMPLE sdt(l, 0)",
                    "SELECT ts, d FROM ss WHERE k = 1 SUBSAMPLE m4(d, 10_000)", "SELECT ts, d FROM ss WHERE id < 0 SUBSAMPLE lttb(d, 3)",
                    "SELECT id, sdt(ts, d, 2.0) OVER (PARTITION BY k ORDER BY ts) a, sdt(ts, d, 2.0) IGNORE NULLS OVER (ORDER BY ts) b, "
                            + "m4(ts, f, 20) OVER (ORDER BY ts) c, uniform(3) OVER (ORDER BY ts) u FROM ss",
                    "SELECT id, lttb(CASE WHEN id>0 THEN ts::STRING END, d, 10) OVER (ORDER BY ts) a,"
                            + " m4(CASE WHEN id>0 THEN ts::VARCHAR END, f, 7) OVER (ORDER BY ts) b,"
                            + " minmax((CASE WHEN id>0 THEN ts::STRING END)::SYMBOL, l, 9) OVER (ORDER BY ts) c,"
                            + " sdt(CASE WHEN id>0 THEN ts::VARCHAR END, d, 0.5) OVER (ORDER BY ts) e FROM ss WHERE id<2_000",
                    // a timestamp argument of another type, which the keep flag reads as a TIMESTAMP
                    "SELECT id, lttb(ts::LONG, d, 10, '30m') OVER (ORDER BY ts) a, m4(ts::LONG::INT, d, 7) OVER (ORDER BY ts) b, "
                            + "minmax(ts::DATE, l, 9) OVER (ORDER BY ts) c, sdt(ts::LONG, d, 1.5) OVER (ORDER BY ts) e FROM ss WHERE id < 2_000"
            }) {
                assertWindowFollowupSubsampleMatchesLegacy(sql);
            }
            // one factory per engine, executed with bind values that change between executions
            final String sql = "SELECT id, uniform($1) OVER (ORDER BY ts) u, cadence($2, $3) OVER (ORDER BY ts) c, lttb(ts, d, $1) OVER (ORDER BY ts) t FROM ss";
            final long[][] values = {{10, 7, 42}, {2, 1, 0}, {4_999, 6, -1}, {100, 7_000, 3}};
            try (RecordCursorFactory legacy = select(sql)) {
                final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
                sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
                try (RecordCursorFactory batch = select(sql)) {
                    for (long[] value : values) {
                        bindVariableService.setLong(0, value[0]);
                        bindVariableService.setLong(1, value[1]);
                        bindVariableService.setLong(2, value[2]);
                        TestUtils.assertEquals(print(legacy), print(batch));
                    }
                } finally {
                    sqlExecutionContext.setQueryEngine(previousEngine);
                }
            }
            // cadence(stride, NULL) draws its offset from the execution's random sequence, once per execution, which reading the
            // rows from the top again keeps
            final String random = "SELECT id, cadence(9, NULL) OVER (ORDER BY ts) c FROM ss";
            sqlExecutionContext.setRandom(new Rnd(1, 2));
            final StringSink expected = new StringSink();
            printSql(random, expected);
            final QueryEngine previousEngine2 = sqlExecutionContext.getQueryEngine();
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            try (RecordCursorFactory batch = select(random)) {
                sqlExecutionContext.setRandom(new Rnd(1, 2));
                try (RecordCursor cursor = batch.getCursor(sqlExecutionContext)) {
                    // the rows read again from the top keep the offset of the execution
                    for (int pass = 0; pass < 2; pass++) {
                        final StringSink actual = new StringSink();
                        CursorPrinter.println(cursor, batch.getMetadata(), actual, true, false);
                        TestUtils.assertEquals(expected, actual);
                        cursor.toTop();
                    }
                }
            } finally {
                sqlExecutionContext.setQueryEngine(previousEngine2);
            }
        });
    }

    @Test
    public void testWindowFrameCellErrorsFailLikeLegacy() throws Exception {
        // an argument that fails at a row fails the window with legacy's error, streamed after the rows before it, and
        // the window runs again after the failure; an invalid percentile fails a partition of values only
        assertMemoryLeak(() -> {
            createWindowKernelTable(20_000);
            final String failsAt1000 = "CASE WHEN id = 1_000 THEN 'x' ELSE '1' END::INT";
            final String[] failures = {
                    "SELECT sum(" + failsAt1000 + ") OVER (ORDER BY ts ROWS 3 PRECEDING) FROM wk",
                    "SELECT max(" + failsAt1000 + ") OVER (PARTITION BY k ORDER BY ts RANGE 5 SECOND PRECEDING) FROM wk",
                    "SELECT stddev(d) OVER (PARTITION BY k ORDER BY g ROWS BETWEEN 2 PRECEDING AND 2 FOLLOWING), corr(d, " + failsAt1000 + ") OVER (PARTITION BY k) FROM wk",
                    "SELECT avg(" + failsAt1000 + ", 'alpha', 0.5) OVER (ORDER BY ts) FROM wk",
                    "SELECT percentile_disc(" + failsAt1000 + ", 0.5) OVER (PARTITION BY k) FROM wk"
            };
            for (String sql : failures) {
                final String expected = failure(sql);
                TestUtils.assertContains(sql, expected, "inconvertible value: x [CHAR -> INT]");
                final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
                sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
                try {
                    TestUtils.assertEquals(sql, expected, failure(sql));
                } finally {
                    sqlExecutionContext.setQueryEngine(previousEngine);
                }
            }
            // a streamed window delivers the rows before the failing one
            final QueryEngine previousEngine2 = sqlExecutionContext.getQueryEngine();
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            try (RecordCursorFactory factory = select("SELECT id, sum(" + failsAt1000 + ") OVER (ORDER BY ts ROWS 3 PRECEDING) s FROM wk");
                 RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                long rows = 0;
                try {
                    while (cursor.hasNext()) {
                        Assert.assertEquals(++rows, cursor.getRecord().getLong(0));
                    }
                    Assert.fail();
                } catch (CairoException | ImplicitCastException e) {
                    TestUtils.assertContains(e.getFlyweightMessage(), "inconvertible value: x [CHAR -> INT]");
                }
                Assert.assertEquals(999, rows);
            } finally {
                sqlExecutionContext.setQueryEngine(previousEngine2);
            }
            // a percentile out of range fails at its position once a partition holds a value, and not over no values
            for (String sql : new String[]{"SELECT percentile_cont(d, 1.5) OVER (PARTITION BY k) FROM wk", "SELECT percentile_disc(v, -0.5) OVER () FROM wk"}) {
                final String expected = failure(sql);
                TestUtils.assertContains(sql, expected, "invalid percentile [expected=range(0.0, 1.0)");
                final QueryEngine previousEngine3 = sqlExecutionContext.getQueryEngine();
                sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
                try {
                    TestUtils.assertEquals(sql, expected, failure(sql));
                } finally {
                    sqlExecutionContext.setQueryEngine(previousEngine3);
                }
            }
            assertWindowKernelMatchesLegacy("SELECT id, percentile_cont(d, 1.5) OVER (PARTITION BY k) p FROM wk WHERE id < 0");
            assertWindowKernelMatchesLegacy("SELECT id, sum(d) OVER (ORDER BY ts ROWS 3 PRECEDING) s, max(v) OVER (PARTITION BY k) m FROM wk");
        });
    }

    @Test
    public void testWindowFrameContextsMatchLegacy() throws Exception {
        assertMemoryLeak(() -> {
            createWindowKernelTable(5_000);
            bindVariableService.clear();
            bindVariableService.setLong(0, 3);
            for (String sql : new String[]{
                    "SELECT * FROM (SELECT id, sum(d) OVER (ORDER BY ts ROWS 5 PRECEDING) s, max(v) OVER (PARTITION BY k ORDER BY ts) m FROM wk) WHERE m > 0",
                    "WITH w AS (SELECT id, k, avg(d) OVER (PARTITION BY k ORDER BY g DESC ROWS BETWEEN 2 PRECEDING AND 2 FOLLOWING) a FROM wk) SELECT * FROM w WHERE a > 0",
                    "SELECT id, count(*) OVER (ORDER BY ts RANGE 3 SECOND PRECEDING) c FROM wk ORDER BY c DESC, id LIMIT 10",
                    "SELECT id, stddev(d) OVER (ORDER BY g, id ROWS 7 PRECEDING) sd FROM wk LIMIT -7",
                    "SELECT id, min(v) OVER (PARTITION BY s ORDER BY ts ROWS 2 PRECEDING) mi FROM wk WHERE s = 'a' AND id > $1",
                    "SELECT id, ksum(d) OVER (PARTITION BY s ORDER BY d) ks FROM wk WHERE id < 100 UNION ALL SELECT id, var_pop(d) OVER (ORDER BY v) FROM wk WHERE id > 4_990",
                    "SELECT a.id, a.s, b.v FROM (SELECT id, sum(v) OVER (PARTITION BY k ORDER BY ts) s FROM wk) a JOIN wk b ON a.id = b.id WHERE a.s > 0",
                    "SELECT k, max(c) m, count() n FROM (SELECT k, covar_samp(d, v) OVER (PARTITION BY k ORDER BY ts) c FROM wk) ORDER BY k",
                    "SELECT id, avg(d, 'period', 7) OVER (PARTITION BY k ORDER BY ts) e, percentile_disc(d, 0.9) OVER (PARTITION BY y) p FROM wk WHERE id % 3 = 0",
                    "SELECT id, sum(d) OVER () s, count() OVER () c, max(d) OVER () m, avg(d, 'alpha', 0.5) OVER (ORDER BY ts) e FROM wk WHERE id < 0"
            }) {
                assertWindowKernelMatchesLegacy(sql);
            }
            // the empty table and a single row
            execute("CREATE TABLE wf_one AS (SELECT * FROM wk WHERE id = 1) TIMESTAMP(ts) PARTITION BY HOUR");
            execute("CREATE TABLE wf_none AS (SELECT * FROM wk WHERE id < 0) TIMESTAMP(ts) PARTITION BY HOUR");
            for (String table : new String[]{"wf_one", "wf_none"}) {
                assertWindowKernelMatchesLegacy("SELECT id, sum(d) OVER (ORDER BY ts ROWS 3 PRECEDING) a, avg(v) OVER (ORDER BY g) b, count(*) OVER () c, "
                        + "max(d) OVER (ORDER BY ts RANGE 2 SECOND PRECEDING) d1, stddev_pop(d) OVER (ORDER BY ts) e, min(v) OVER (ORDER BY g ROWS BETWEEN 1 PRECEDING AND 3 FOLLOWING) f, "
                        + "corr(d, v) OVER () h, percentile_cont(d, 0.5) OVER () i, avg(d, 'alpha', 0.5) OVER (ORDER BY ts) j FROM " + table);
            }
        });
    }

    @Test
    public void testWindowFrameEmaDecaysOverDesignatedTimestamps() throws Exception {
        // a moving average that decays over time reads the designated timestamps in the window's order, also of a
        // window over sorted rows; over rows without a designated timestamp, legacy's function fails reading one (design
        // Appendix A, W6), and the batch engine rejects the call at its kind, see
        // testWindowFollowupEmaWithoutDesignatedTimestampFailsAtItsKind
        assertMemoryLeak(() -> {
            execute("CREATE TABLE ema (x INT, g INT, d DOUBLE, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("INSERT INTO ema VALUES (1, 2, 10.0, '2024-01-01T00:00:01'), (2, 1, 20.0, '2024-01-01T00:00:03'), (3, 3, 40.0, '2024-01-01T00:00:06')");
            // in the order of g: 20.0 sets the average, 10.0 comes 2 seconds earlier and takes the full weight, then
            // 40.0 comes 5 seconds after it, at the weight 1 - exp(-5) of a time constant of one second
            final StringSink expected = new StringSink();
            printSql("SELECT x, ts, CASE x WHEN 1 THEN 10.0 WHEN 2 THEN 20.0 ELSE (1 - exp(-5.0)) * 40 + (1 - (1 - exp(-5.0))) * 10 END e FROM ema", expected);
            final String sql = "SELECT x, ts, avg(d, 'second', 1) OVER (ORDER BY g) e FROM ema";
            assertBatch(sql, expected.toString(), "ts");
            assertWindowKernelMatchesLegacy(sql);
            Assert.assertEquals(1, windowKernelCachedWindows(sql, QueryEngine.BATCH));
            final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            try {
                assertException("SELECT x, avg(x::DOUBLE, 'second', 1) OVER (ORDER BY x) FROM long_sequence(3)", 25,
                        "a moving average that decays over time requires a designated timestamp");
            } finally {
                sqlExecutionContext.setQueryEngine(previousEngine);
            }
        });
    }

    @Test
    public void testWindowFrameFamiliesRunOnKernelsAndMatchLegacy() throws Exception {
        // every frame aggregate over every frame shape and argument type it reads runs no legacy window function on the
        // batch engine and returns legacy's rows, streamed where legacy streams; the shapes where legacy returns wrong
        // rows have their own test
        assertMemoryLeak(() -> {
            createWindowKernelTable(5_000);
            final String[] windows = {
                    "", "PARTITION BY k", "ORDER BY ts", "PARTITION BY k ORDER BY ts", "ORDER BY g, id DESC", "PARTITION BY s ORDER BY g",
                    "PARTITION BY s, k % 3 ORDER BY d DESC", "ORDER BY ts DESC", "PARTITION BY y ORDER BY ts DESC"
            };
            final String[] rows = {
                    "", "ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW", "ROWS BETWEEN 3 PRECEDING AND CURRENT ROW",
                    "ROWS BETWEEN 5 PRECEDING AND 2 PRECEDING", "ROWS BETWEEN UNBOUNDED PRECEDING AND 1 PRECEDING",
                    "ROWS BETWEEN UNBOUNDED PRECEDING AND 3 PRECEDING", "ROWS BETWEEN 2 PRECEDING AND 3 FOLLOWING",
                    "ROWS BETWEEN CURRENT ROW AND 2 FOLLOWING", "ROWS BETWEEN UNBOUNDED PRECEDING AND 4 FOLLOWING",
                    "ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING", "ROWS BETWEEN CURRENT ROW AND CURRENT ROW",
                    "ROWS BETWEEN 3 PRECEDING AND CURRENT ROW EXCLUDE CURRENT ROW", "ROWS BETWEEN 2 PRECEDING AND 1 PRECEDING",
                    "ROWS BETWEEN 1 PRECEDING AND 3 PRECEDING", "ROWS BETWEEN 10_000 PRECEDING AND 5_000 FOLLOWING",
                    "ROWS BETWEEN 2_147_483_000 PRECEDING AND 1_000 FOLLOWING", "ROWS BETWEEN CURRENT ROW AND CURRENT ROW EXCLUDE CURRENT ROW"
            };
            final String[] ranges = {
                    "RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW", "RANGE BETWEEN 3 SECOND PRECEDING AND CURRENT ROW",
                    "RANGE BETWEEN 10 SECOND PRECEDING AND 2 SECOND PRECEDING", "RANGE BETWEEN UNBOUNDED PRECEDING AND 2 SECOND PRECEDING",
                    "RANGE BETWEEN 5 SECOND PRECEDING AND CURRENT ROW EXCLUDE CURRENT ROW", "RANGE BETWEEN CURRENT ROW AND CURRENT ROW",
                    "RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW EXCLUDE CURRENT ROW", "RANGE BETWEEN 1 SECOND PRECEDING AND 1 SECOND PRECEDING"
            };
            for (String window : windows) {
                final boolean isPartitioned = window.startsWith("PARTITION");
                final boolean isOrdered = window.contains("ORDER BY");
                for (String frame : rows) {
                    assertWindowFrameCallsMatchLegacy(window, frame);
                }
                if (window.endsWith("ORDER BY ts") || window.endsWith("ORDER BY ts DESC")) {
                    for (String frame : ranges) {
                        assertWindowFrameCallsMatchLegacy(window, frame);
                    }
                    // legacy returns wrong rows for the unpartitioned frame, see testWindowFrameWrongResultShapesFollowPostgres
                    if (isPartitioned) {
                        assertWindowFrameCallsMatchLegacy(window, "RANGE BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING");
                    }
                }
                if (!isOrdered) {
                    assertWindowFrameCallsMatchLegacy(window, "RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW");
                    assertWindowFrameCallsMatchLegacy(window, "RANGE BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING");
                }
            }
            // batches of one to seven rows put every partition and frame edge at a batch edge, and rings wrap
            sqlExecutionContext.changePageFrameSizes(1, 7);
            try {
                for (String frame : new String[]{"ROWS BETWEEN 5 PRECEDING AND 2 PRECEDING", "RANGE BETWEEN 6 SECOND PRECEDING AND 2 SECOND PRECEDING",
                        "ROWS BETWEEN UNBOUNDED PRECEDING AND 1 PRECEDING", "RANGE BETWEEN UNBOUNDED PRECEDING AND 2 SECOND PRECEDING",
                        "ROWS BETWEEN 9 PRECEDING AND CURRENT ROW"}) {
                    assertWindowFrameCallsMatchLegacy("PARTITION BY k ORDER BY ts", frame);
                    assertWindowFrameCallsMatchLegacy("ORDER BY ts", frame);
                }
            } finally {
                sqlExecutionContext.restoreToDefaultPageFrameSizes();
            }
        });
    }

    @Test
    public void testWindowFrameParallelPartitionsMatchLegacy() throws Exception {
        // the drivers evaluate partitions of a materialized window's rows, each with kernels of its own, into the
        // window's result columns
        runParallel(4, (engine, compiler, context) -> {
            engine.execute("""
                    CREATE TABLE wk AS (SELECT x id, (x % 97)::INT k, (x % 5)::INT g, rnd_long() v,
                    CASE WHEN x % 13 = 0 THEN NULL ELSE rnd_double() END d, timestamp_sequence(0, 1_000_000) ts
                    FROM long_sequence(40_000)) TIMESTAMP(ts) PARTITION BY HOUR""", context);
            for (String sql : new String[]{
                    "SELECT id,var_pop(d) OVER w a,stddev_samp(d) OVER w b,var_samp(d) OVER w c,stddev_pop(d) OVER w sd, "
                            + "corr(d,d) OVER w r,covar_pop(d,d) OVER w cp,covar_samp(d,d) OVER w cs FROM wk WHERE id % 3 > 0 "
                            + "WINDOW w AS (PARTITION BY k ORDER BY g,id DESC ROWS UNBOUNDED PRECEDING)",
                    "SELECT id, avg(d) OVER w a, sum(d) OVER w s FROM wk WHERE id % 3 > 0 "
                            + "WINDOW w AS (PARTITION BY k ORDER BY g, id DESC ROWS UNBOUNDED PRECEDING)",
                    "SELECT id, avg(d) OVER w a, sum(d) OVER w s FROM wk WHERE id % 3 > 0 "
                            + "WINDOW w AS (PARTITION BY k ORDER BY g, id DESC ROWS BETWEEN 7 PRECEDING AND 2 PRECEDING)",
                    "SELECT id, sum(d) OVER (PARTITION BY k ORDER BY g ROWS 5 PRECEDING) s, max(v) OVER (PARTITION BY k ORDER BY g DESC ROWS BETWEEN 3 PRECEDING AND 2 FOLLOWING) m, "
                            + "stddev(d) OVER (PARTITION BY k) sd, count(*) OVER (PARTITION BY k ORDER BY d) c FROM wk",
                    "SELECT id, avg(d) OVER (PARTITION BY k ORDER BY id DESC RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) a, corr(d, v) OVER (PARTITION BY k ORDER BY g) co, "
                            + "percentile_cont(d, 0.25) OVER (PARTITION BY k) p, avg(d, 'period', 4) OVER (PARTITION BY k ORDER BY v) e FROM wk WHERE id % 3 > 0"
            }) {
                assertParallelMatchesLegacy(compiler, context, sql);
                TestUtils.assertContains(sql, explainBatch(compiler, context, sql), "Cached Window");
            }
            // design D4, W3: the frame of the partition but the current row, over the drivers' partitions of the rows,
            // against the aggregates of the other rows of each partition that a self-join computes; the values are
            // integers, whose sums are exact in any order
            final String excluding = "SELECT * FROM (SELECT id, sum(e) OVER w s, count(*) OVER w c, max(e) OVER w m, min(e) OVER w mi, avg(e) OVER w a "
                    + "FROM (SELECT id, k, (id % 1_000)::DOUBLE e FROM wk) WINDOW w AS (PARTITION BY k RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW "
                    + "EXCLUDE CURRENT ROW)) ORDER BY id";
            final String reference = "SELECT a.id, sum(b.id % 1_000)::DOUBLE s, count(*) c, max(b.id % 1_000)::DOUBLE m, min(b.id % 1_000)::DOUBLE mi, "
                    + "avg(b.id % 1_000) a FROM wk a JOIN wk b ON a.k = b.k AND a.id <> b.id ORDER BY a.id";
            final StringSink expected = new StringSink();
            final StringSink actual = new StringSink();
            final QueryEngine previousEngine = context.getQueryEngine();
            context.setQueryEngine(QueryEngine.LEGACY);
            TestUtils.printSql(compiler, context, reference, expected);
            context.setQueryEngine(QueryEngine.BATCH);
            try {
                TestUtils.printSql(compiler, context, excluding, actual);
                TestUtils.assertContains(excluding, explainBatch(compiler, context, excluding), "Cached Window");
            } finally {
                context.setQueryEngine(previousEngine);
            }
            TestUtils.assertEquals(expected, actual);
        });
    }

    @Test
    public void testWindowFrameRangeBoundsOfDifferentUnitsMatchLegacy() throws Exception {
        // the shape of a RANGE frame follows its bounds in the designated timestamp's units: 10 MINUTE PRECEDING AND 30
        // SECOND PRECEDING holds rows, which read the timestamps, and 30 SECOND PRECEDING AND 1 MINUTE PRECEDING holds
        // none; streamed, and sorted backward
        assertMemoryLeak(() -> {
            createWindowKernelTable(5_000);
            for (String window : new String[]{"PARTITION BY k ORDER BY ts", "ORDER BY ts", "PARTITION BY s ORDER BY ts DESC"}) {
                for (String frame : new String[]{"RANGE BETWEEN 10 MINUTE PRECEDING AND 30 SECOND PRECEDING",
                        "RANGE BETWEEN UNBOUNDED PRECEDING AND 30 SECOND PRECEDING", "RANGE BETWEEN 30 SECOND PRECEDING AND 1 MINUTE PRECEDING",
                        "RANGE BETWEEN 1 MINUTE PRECEDING AND CURRENT ROW EXCLUDE CURRENT ROW"}) {
                    final String over = " OVER (" + window + ' ' + frame + ")";
                    assertWindowKernelMatchesLegacy("SELECT id, first_value(v)" + over + " f, last_value(d) IGNORE NULLS" + over + " l, nth_value(v, 2)" + over
                            + " n, sum(d)" + over + " s, count(*)" + over + " c, max(v)" + over + " m, stddev(d)" + over + " sd FROM wk");
                }
            }
        });
    }

    @Test
    public void testWindowFrameSpecialFamiliesMatchLegacy() throws Exception {
        // the moving averages over every kind of alpha, streamed and over sorted rows, and the percentiles over whole
        // partitions of every type they read, with ties of -0.0 and 0.0, return legacy's rows on kernels
        assertMemoryLeak(() -> {
            createWindowKernelTable(5_000);
            final String special = "CASE id % 17 WHEN 0 THEN id * 1e308 * 10 WHEN 1 THEN 1.7976931348623157e308 WHEN 2 THEN -0.0 WHEN 3 THEN 0.0 ELSE d END";
            for (String window : new String[]{"ORDER BY ts", "PARTITION BY k ORDER BY ts", "PARTITION BY y ORDER BY g, id", "ORDER BY ts DESC"}) {
                final String over = " OVER (" + window + ") ";
                final StringSink calls = new StringSink();
                calls.put("avg(d, 'alpha', 0.25)").put(over).put("ea, avg(").put(special).put(", 'period', 9)").put(over).put("ep, avg(f, 'alpha', 1)").put(over)
                        .put("e1, avg(d, 'alpha', 0.5, f)").put(over).put("va, avg(").put(special).put(", 'period', 3, v::DOUBLE)").put(over)
                        .put("vp, avg(d, 'period', 0.5)").put(over).put("eh");
                // a decaying alpha reads the designated timestamp, which the window's input holds once the query selects it
                for (String unit : new String[]{"'microsecond', 500_000", "'second', 3", "'minute', 1", "'hour', 2"}) {
                    calls.put(", avg(d, ").put(unit).put(')').put(over).put("et_").put(unit.substring(1, 4));
                    calls.put(", avg(").put(special).put(", ").put(unit).put(", f)").put(over).put("vt_").put(unit.substring(1, 4));
                }
                assertWindowKernelMatchesLegacy("SELECT id, ts, " + calls + " FROM wk");
            }
            for (String window : new String[]{"", "PARTITION BY k", "PARTITION BY y", "PARTITION BY s, k % 3"}) {
                final String over = " OVER (" + window + ") ";
                final StringSink calls = new StringSink();
                // + 0.0: legacy's sort takes -0.0 and 0.0 for the same value, and leaves either in front
                for (String p : new String[]{"0.0", "0.3", "0.5", "0.999", "1.0"}) {
                    final String name = p.replace('.', '_');
                    calls.put("percentile_cont(d, ").put(p).put(')').put(over).put("+ 0.0 pc").put(name).put(", percentile_disc(").put(special).put(", ").put(p).put(')').put(over)
                            .put("+ 0.0 pd").put(name).put(", percentile_disc(v, ").put(p).put(')').put(over).put("pl").put(name).put(", quantile_cont(f, ").put(p).put(')')
                            .put(over).put("qc").put(name).put(", quantile_disc(i, ").put(p).put(')').put(over).put("qd").put(name).put(", ");
                }
                calls.put("percentile_cont(CASE WHEN id % 4 = 0 THEN d END, 0.5)").put(over).put("+ 0.0 sparse, percentile_cont(d, 0.5) OVER (").put(window)
                        .put(" ROWS BETWEEN 1 PRECEDING AND 2 PRECEDING) empty");
                assertWindowKernelMatchesLegacy("SELECT id, " + calls + " FROM wk");
            }
            // batches of one to seven rows end batches at every row of a streamed average
            sqlExecutionContext.changePageFrameSizes(1, 7);
            try {
                assertWindowKernelMatchesLegacy("SELECT id, ts, avg(d, 'alpha', 0.3) OVER (PARTITION BY k ORDER BY ts) a, avg(d, 'second', 2, f) OVER (ORDER BY ts) b FROM wk");
            } finally {
                sqlExecutionContext.restoreToDefaultPageFrameSizes();
            }
        });
    }

    @Test
    public void testWindowFrameWholePartitionKeepsNoValues() throws Exception {
        // an aggregate of whole partitions keeps a state for each partition, and of a row the number of its partition, 4
        // bytes, while any other frame keeps the key and the value of each row, 12 bytes, and more to sort the rows
        assertMemoryLeak(() -> {
            setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 1L << 33);
            try {
                for (String function : new String[]{"count(d)", "max(d)", "sum(d)", "stddev(d)"}) {
                    final long[] whole = new long[2];
                    final long[] runs = new long[2];
                    for (int t = 0; t < 2; t++) {
                        final int rows = 40_000 * (t + 1);
                        execute("CREATE TABLE IF NOT EXISTS wl" + rows + " AS (SELECT x id, (x % 16)::INT k, rnd_double() d FROM long_sequence(" + rows + "))");
                        whole[t] = windowFrameHeldBytes("SELECT " + function + " OVER (PARTITION BY k) FROM wl" + rows);
                        runs[t] = windowFrameHeldBytes("SELECT " + function + " OVER (PARTITION BY k ROWS BETWEEN 1 PRECEDING AND 1 FOLLOWING) FROM wl" + rows);
                    }
                    Assert.assertTrue(function + ": " + (whole[1] - whole[0]), whole[1] - whole[0] <= 4 * 40_000);
                    Assert.assertTrue(function + ": " + (runs[1] - runs[0]), runs[1] - runs[0] >= 12 * 40_000);
                }
            } finally {
                setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 0);
            }
        });
    }

    @Test
    public void testWindowFrameWrongResultShapesFollowPostgres() throws Exception {
        // design D4: where legacy returns wrong rows (Appendix A, W1, W3 and W4), the frame aggregates return PostgreSQL's
        // rows, computed here by hand; legacy's rows differ on each shape
        assertMemoryLeak(() -> {
            execute("CREATE TABLE d4 (id INT, p SYMBOL, v LONG, d DOUBLE, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("""
                    INSERT INTO d4 VALUES
                    (1, 'a', 10, NULL, '2024-01-01T00:00:01'), (2, 'b', NULL, 1.0, '2024-01-01T00:00:02'),
                    (3, 'a', 30, 3.0, '2024-01-01T00:00:03'), (4, 'a', NULL, NULL, '2024-01-01T00:00:04'),
                    (5, 'b', 50, 5.0, '2024-01-01T00:00:05'), (6, 'a', 60, NULL, '2024-01-01T00:00:06')""");
            // W1: an unpartitioned RANGE frame over the whole result set holds every row; both engines retain the rows
            final String w1 = """
                    SELECT id, sum(d) OVER w s, avg(d) OVER w a, ksum(d) OVER w ks, count(d) OVER w cd, count(*) OVER w c, min(v) OVER w mi,
                    max(v) OVER w ma, var_samp(d) OVER w vs, var_pop(d) OVER w vp, stddev_samp(d) OVER w sd, covar_pop(d, v) OVER w cp, corr(d, v) OVER w co
                    FROM d4 WINDOW w AS (ORDER BY ts RANGE BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING)""";
            final StringSink rows = new StringSink();
            rows.put("id\ts\ta\tks\tcd\tc\tmi\tma\tvs\tvp\tsd\tcp\tco\n");
            for (int id = 1; id <= 6; id++) {
                rows.put(id).put("\t9.0\t3.0\t9.0\t3\t6\t10\t60\t4.0\t2.6666666666666665\t2.0\t10.0\t1.0\n");
            }
            assertBatch(w1, rows.toString(), null);
            assertWindowKernelMatchesLegacy(w1);
            Assert.assertEquals(1, windowKernelCachedWindows(w1, QueryEngine.LEGACY));
            Assert.assertEquals(1, windowKernelCachedWindows(w1, QueryEngine.BATCH));
            // W3: without ORDER BY every row of a partition is a peer, so the frame holds the partition but the current row
            assertWindowKernelFollowsPostgres("""
                    SELECT id, sum(d) OVER w s, ksum(d) OVER w ks, avg(v) OVER w a, count(*) OVER w c, count(v) OVER w cv, min(v) OVER w mi,
                    max(v) OVER w ma, var_samp(v) OVER w vs
                    FROM d4 WINDOW w AS (PARTITION BY p RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW EXCLUDE CURRENT ROW)""", """
                    id\ts\tks\ta\tc\tcv\tmi\tma\tvs
                    1\t3.0\t3.0\t45.0\t3\t2\t30\t60\t450.0
                    2\t5.0\t5.0\t50.0\t1\t1\t50\t50\tnull
                    3\tnull\tnull\t35.0\t3\t2\t10\t60\t1250.0
                    4\t3.0\t3.0\t33.333333333333336\t3\t3\t10\t60\t633.3333333333333
                    5\t1.0\t1.0\tnull\t1\t0\tnull\tnull\tnull
                    6\t3.0\t3.0\t20.0\t3\t2\t10\t30\t200.0
                    """);
            // a sliding sum forgets the values that left the frame: one whose sum with another has no DOUBLE, and one next to
            // which smaller values round away
            assertWindowKernelFollowsPostgres("""
                    SELECT x, sum(d) OVER w s, ksum(d) OVER w ks, avg(d) OVER w a, var_pop(d) OVER w vp
                    FROM (
                        SELECT x, x::TIMESTAMP ts, CASE x WHEN 1 THEN 1.0 WHEN 2 THEN 1.7976931348623157e308 WHEN 3 THEN 1.7976931348623157e308
                            WHEN 4 THEN 2.0 WHEN 5 THEN 1e17 WHEN 6 THEN 3.0 ELSE 4.0 END d
                        FROM long_sequence(7)
                    ) TIMESTAMP(ts) WINDOW w AS (ORDER BY ts ROWS 1 PRECEDING)""", """
                    x\ts\tks\ta\tvp
                    1\t1.0\t1.0\t1.0\t0.0
                    2\t1.7976931348623157E308\t1.7976931348623157E308\t8.988465674311579E307\tnull
                    3\tnull\tnull\tnull\tnull
                    4\t1.7976931348623157E308\t1.7976931348623157E308\t8.988465674311579E307\tnull
                    5\t1.0E17\t1.0E17\t5.0E16\t2.5E33
                    6\t1.0E17\t1.0E17\t5.0E16\t2.5E33
                    7\t7.0\t7.0\t3.5\t0.25
                    """);
            // W4: of a sliding max(), the -0.0 that 0.0 pushed out of the deque does not take the 0.0 with it when it
            // leaves the frame, streamed and sorted
            assertWindowKernelFollowsPostgres("""
                    SELECT x, max(CASE x WHEN 1 THEN -0.0 WHEN 2 THEN 0.0 ELSE -1.0 END) OVER (ORDER BY ts ROWS BETWEEN 1 PRECEDING AND CURRENT ROW) m
                    FROM (SELECT x, x::TIMESTAMP ts FROM long_sequence(3)) TIMESTAMP(ts)""", """
                    x\tm
                    1\t-0.0
                    2\t0.0
                    3\t0.0
                    """);
            assertWindowKernelFollowsPostgres("""
                    SELECT x, max(CASE x WHEN 3 THEN -0.0 WHEN 2 THEN 0.0 ELSE -1.0 END) OVER (ORDER BY x DESC ROWS BETWEEN 1 PRECEDING AND CURRENT ROW) m
                    FROM (SELECT x, x::TIMESTAMP ts FROM long_sequence(3)) TIMESTAMP(ts) ORDER BY x""", """
                    x\tm
                    1\t0.0
                    2\t0.0
                    3\t-0.0
                    """);
        });
    }

    @Test
    public void testWindowFramesMatchLegacy() throws Exception {
        assertMemoryLeak(() -> {
            createAllTypes(10_000, "DAY");
            // sums that are exact in whatever order an engine adds the values
            execute("UPDATE all_types SET a_double = floor(a_double * 1_024) / 1_024");
            final String[] frames = {
                    "ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW", "ROWS BETWEEN 3 PRECEDING AND CURRENT ROW",
                    "ROWS BETWEEN 5 PRECEDING AND 2 PRECEDING", "ROWS BETWEEN UNBOUNDED PRECEDING AND 1 PRECEDING",
                    "ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING", "ROWS BETWEEN CURRENT ROW AND CURRENT ROW",
                    "ROWS 4 PRECEDING", "ROWS BETWEEN 2 PRECEDING AND CURRENT ROW EXCLUDE CURRENT ROW",
                    "ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW EXCLUDE CURRENT ROW",
                    "ROWS BETWEEN 3 PRECEDING AND CURRENT ROW EXCLUDE NO OTHERS"
            };
            final String[] rangeFrames = {
                    "RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW", "RANGE BETWEEN 1 HOUR PRECEDING AND CURRENT ROW",
                    "RANGE BETWEEN 2 HOUR PRECEDING AND 30 MINUTE PRECEDING", "RANGE BETWEEN UNBOUNDED PRECEDING AND 10 MINUTE PRECEDING",
                    "RANGE BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING", "RANGE 90 SECOND PRECEDING",
                    "RANGE BETWEEN 1 HOUR PRECEDING AND CURRENT ROW EXCLUDE CURRENT ROW", "RANGE BETWEEN CURRENT ROW AND CURRENT ROW"
            };
            final String functions = "sum(a_double) OVER w s, avg(a_long) OVER w a, count(a_int) OVER w c, count(*) OVER w cs, "
                    + "min(a_double) OVER w mi, max(a_long) OVER w ma, first_value(a_double) OVER w f, last_value(a_long) OVER w l, "
                    + "first_value(a_double) IGNORE NULLS OVER w fi, last_value(a_long) IGNORE NULLS OVER w li, nth_value(a_int, 3) OVER w n";
            for (String frame : frames) {
                assertBatchMatchesLegacy("SELECT ts, " + functions + " FROM all_types WINDOW w AS (PARTITION BY a_symbol ORDER BY ts " + frame + ")", "ts");
                assertBatchMatchesLegacy("SELECT ts, " + functions + " FROM all_types WINDOW w AS (ORDER BY a_int DESC, a_long " + frame + ")", "ts");
                assertBatchMatchesLegacy("SELECT ts, " + functions + " FROM all_types WINDOW w AS (PARTITION BY a_byte ORDER BY a_varchar " + frame + ")", "ts");
            }
            for (String frame : rangeFrames) {
                assertBatchMatchesLegacy("SELECT ts, " + functions + " FROM all_types WINDOW w AS (PARTITION BY a_symbol ORDER BY ts " + frame + ")", "ts");
                // legacy returns wrong rows for an unpartitioned RANGE frame UNBOUNDED on both sides (design D4, W1), see
                // testWindowFrameWrongResultShapesFollowPostgres
                if (!frame.endsWith("UNBOUNDED FOLLOWING")) {
                    assertBatchMatchesLegacy("SELECT ts, " + functions + " FROM all_types WINDOW w AS (ORDER BY ts " + frame + ")", "ts");
                }
            }
            // partitions of one or two rows put every frame against both of their edges
            assertBatchMatchesLegacy("SELECT ts, a_int, " + functions + " FROM all_types WINDOW w AS (PARTITION BY a_int ORDER BY ts ROWS BETWEEN 2 PRECEDING AND 1 PRECEDING)", "ts");
            assertBatchMatchesLegacy("SELECT ts, a_int, " + functions + " FROM all_types WINDOW w AS (PARTITION BY a_int ORDER BY a_double RANGE BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING)", "ts");
            assertBatchMatchesLegacy("SELECT ts, a_int, " + functions + " FROM all_types WINDOW w AS (PARTITION BY a_int, a_boolean)", "ts");
        });
    }

    @Test
    public void testWindowFramesOverALongStreamWithoutPartitions() throws Exception {
        // a stream lets the rows go that no later frame reads, over more rows than a frame loads at once
        assertMemoryLeak(() -> {
            final int rows = 30_000;
            final int nullRow = 25_000;
            final String functions = "sum(x::DOUBLE) OVER w s, sum(CASE WHEN x = " + nullRow + " THEN NULL ELSE x::DOUBLE END) OVER w sn, avg(x) OVER w a, "
                    + "ksum(x::DOUBLE) OVER w k, min(x) OVER w mi, max(x) OVER w ma, count(x) OVER w c, sum(x::DECIMAL(18, 0)) OVER w sd";
            final String header = "x\ts\tsn\ta\tk\tmi\tma\tc\tsd\n";
            final String regular = "(SELECT x, x::TIMESTAMP ts FROM long_sequence(" + rows + ")) TIMESTAMP(ts)";
            // by frame: how far its first and its last row are before the current one
            final Object[][] frames = {
                    {"UNBOUNDED PRECEDING AND 1 PRECEDING", rows, 1},
                    {"UNBOUNDED PRECEDING AND CURRENT ROW EXCLUDE CURRENT ROW", rows, 1},
                    {"UNBOUNDED PRECEDING AND 3_000 PRECEDING", rows, 3_000},
                    {"3_000 PRECEDING AND CURRENT ROW", 3_000, 0},
                    {"9_000 PRECEDING AND 1_000 PRECEDING", 9_000, 1_000},
                    {"17_000 PRECEDING AND CURRENT ROW", 17_000, 0}
            };
            for (Object[] frame : frames) {
                final int farthest = (int) frame[1];
                final int nearest = (int) frame[2];
                final StringSink expected = new StringSink();
                expected.put(header);
                for (int x = 1; x <= rows; x++) {
                    putNumbersOfFrame(expected, x, Math.max(1, x - farthest), x - nearest, nullRow);
                }
                for (String unit : new String[]{"ROWS", "RANGE"}) {
                    final String window = " WINDOW w AS (ORDER BY ts " + unit + " BETWEEN " + frame[0] + ")";
                    assertBatch("SELECT x, " + functions + " FROM " + regular + window, expected.toString(), null);
                }
            }
            // a second apart, then a microsecond, and an hour before the last one: many rows join its frame at once
            final int sparse = 5_000;
            final String jumping = "(SELECT x, (CASE WHEN x <= " + sparse + " THEN x * 1_000_000 WHEN x < " + rows + " THEN " + (sparse * 1_000_000L) + " + x ELSE 9_000_000_000 END)::TIMESTAMP ts "
                    + "FROM long_sequence(" + rows + ")) TIMESTAMP(ts)";
            final StringSink expected = new StringSink();
            expected.put(header);
            for (int x = 1; x <= rows; x++) {
                putNumbersOfFrame(expected, x, 1, x == rows ? rows - 1 : Math.min(x, sparse) - 60, nullRow);
            }
            assertBatch("SELECT x, " + functions + " FROM " + jumping + " WINDOW w AS (ORDER BY ts RANGE BETWEEN UNBOUNDED PRECEDING AND 1 MINUTE PRECEDING)", expected.toString(), null);
        });
    }

    @Test
    public void testWindowFunctionsOfEveryFamilyMatchLegacy() throws Exception {
        assertMemoryLeak(() -> {
            createAllTypes(10_000, "DAY");
            // the sums of values of so few digits are exact, in whatever order an engine adds them
            execute("UPDATE all_types SET a_double = floor(a_double * 1_024) / 1_024");
            assertBatchMatchesLegacy("""
                    SELECT ts, row_number() OVER () rn, row_number() OVER (PARTITION BY a_symbol) rnp, rank() OVER (ORDER BY a_int) r,
                    rank() OVER (PARTITION BY a_boolean ORDER BY a_varchar DESC, a_long) rp, dense_rank() OVER (ORDER BY a_double DESC) dr,
                    dense_rank() OVER (PARTITION BY a_symbol ORDER BY ts) drp, percent_rank() OVER (ORDER BY a_short) pr,
                    percent_rank() OVER (PARTITION BY a_byte ORDER BY a_int DESC) prp, cume_dist() OVER (ORDER BY a_long) cd,
                    cume_dist() OVER (PARTITION BY a_symbol ORDER BY a_float) cdp, ntile(7) OVER (ORDER BY a_string) nt,
                    ntile(3) OVER (PARTITION BY a_boolean ORDER BY ts) ntp, rank() OVER () rc, dense_rank() OVER (PARTITION BY a_byte) drc,
                    rank() OVER (PARTITION BY a_symbol ORDER BY ts) rs
                    FROM all_types
                    """, "ts");
            assertBatchMatchesLegacy("""
                    SELECT ts, lag(a_long) OVER (ORDER BY ts) l1, lag(a_long, 3, -1) OVER (PARTITION BY a_symbol ORDER BY ts) l2,
                    lag(a_double, 2) IGNORE NULLS OVER (ORDER BY a_int) l3, lead(a_long) OVER (ORDER BY ts) d1,
                    lead(a_long, 2, 0) OVER (PARTITION BY a_symbol ORDER BY ts DESC) d2, lead(a_double) IGNORE NULLS OVER (PARTITION BY a_boolean ORDER BY ts) d3,
                    lag(a_double, 0) OVER (ORDER BY ts) l0, lead(a_symbol, 2) OVER (ORDER BY a_varchar) ds, lag(a_symbol) IGNORE NULLS OVER (PARTITION BY a_byte ORDER BY ts) ls,
                    first_value(a_long) OVER (PARTITION BY a_symbol ORDER BY ts) f1, first_value(a_double) IGNORE NULLS OVER (ORDER BY a_int DESC) f2,
                    last_value(a_long) OVER (PARTITION BY a_symbol) la1, last_value(a_double) IGNORE NULLS OVER (ORDER BY ts) la2,
                    nth_value(a_long, 2) OVER (PARTITION BY a_symbol ORDER BY ts) n1, nth_value(a_double, 4) OVER (ORDER BY a_int) n2
                    FROM all_types
                    """, "ts");
            assertWindowStatisticsMatchLegacy("""
                    SELECT ts, sum(a_double) OVER (PARTITION BY a_symbol) s, avg(a_long) OVER (ORDER BY ts) a, count(*) OVER () c,
                    count(a_int) OVER (PARTITION BY a_boolean ORDER BY a_long) ci, min(a_int) OVER (ORDER BY a_varchar) mi,
                    max(a_double) OVER (PARTITION BY a_byte ORDER BY ts) ma, ksum(a_double) OVER (PARTITION BY a_symbol ORDER BY ts) ks,
                    stddev(a_double) OVER (PARTITION BY a_symbol) sd, stddev_samp(a_double) OVER (ORDER BY ts ROWS 20 PRECEDING) sds,
                    stddev_pop(a_double) OVER (PARTITION BY a_boolean ORDER BY ts) sdp, variance(a_double) OVER (ORDER BY a_int) va,
                    var_samp(a_double) OVER (PARTITION BY a_symbol ORDER BY ts ROWS 7 PRECEDING) vs, var_pop(a_float) OVER () vp,
                    corr(a_double, a_long) OVER (PARTITION BY a_symbol) co, covar_pop(a_double, a_int) OVER (ORDER BY ts ROWS 50 PRECEDING) cp,
                    covar_samp(a_float, a_long) OVER (PARTITION BY a_boolean ORDER BY a_varchar) cs
                    FROM all_types
                    """, "sd", "va", "vs", "vp", "co", "cp", "cs");
            assertBatchMatchesLegacy("""
                    SELECT ts, percentile_cont(a_double, 0.5) OVER (PARTITION BY a_symbol) pc, percentile_disc(a_double, 0.3) OVER () pd,
                    quantile_cont(a_double, 0.9) OVER (PARTITION BY a_boolean) qc, quantile_disc(a_long, 0.5) OVER (PARTITION BY a_symbol) qd,
                    percentile_cont(a_double, ARRAY[0.25, 0.75]) OVER (PARTITION BY a_symbol) pca, percentile_disc(a_double, ARRAY[0.1, 0.5, 0.9]) OVER () pda,
                    avg(a_double, 'alpha', 0.5) OVER (ORDER BY ts) ea, avg(a_double, 'period', 10) OVER (PARTITION BY a_symbol ORDER BY ts) ep,
                    avg(a_double, 'minute', 5) OVER (ORDER BY ts) et, avg(a_double, 'alpha', 0.2, a_float) OVER (PARTITION BY a_boolean ORDER BY ts) vw
                    FROM all_types
                    """, "ts");
            assertBatchMatchesLegacy("""
                    SELECT ts, lttb(ts, a_double, 100) OVER (ORDER BY ts) lt, m4(ts, a_double, 50) OVER (ORDER BY ts) m4,
                    minmax(ts, a_double, 50) OVER (ORDER BY ts) mm, sdt(ts, a_double, 0.5) OVER (ORDER BY ts) sd,
                    cadence(10) OVER (ORDER BY ts) ca, cadence(10, 3) OVER (ORDER BY ts) cs, uniform(100) OVER (ORDER BY ts) u
                    FROM all_types
                    """, "ts");
        });
    }

    @Test
    public void testWindowIsRejectedUnlessEveryCallHasAKernel() throws Exception {
        // the batch engine refuses a window with a call that has no kernel, such as test_count(), whose test factory
        // declares no family, as every production factory does
        assertMemoryLeak(() -> {
            createWindowKernelTable(5_000);
            final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            try {
                assertException("SELECT id, row_number() OVER (ORDER BY ts) rn, test_count(d) OVER (PARTITION BY k) c, lag(v) OVER (ORDER BY g) l FROM wk", 47,
                        "the batch engine has no kernel for the window function test_count(D)");
            } finally {
                sqlExecutionContext.setQueryEngine(previousEngine);
            }
        });
    }

    @Test
    public void testWindowKernelAbsentColumnsReadNull() throws Exception {
        // the partitions written before a column was added hold no values of it, and their rows read NULL, as legacy
        // reads them
        assertMemoryLeak(() -> {
            execute("CREATE TABLE wa (id LONG, k INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("INSERT INTO wa SELECT x, (x % 3)::INT, (x * 3_600_000_000)::TIMESTAMP FROM long_sequence(60)");
            execute("ALTER TABLE wa ADD COLUMN y SYMBOL");
            execute("ALTER TABLE wa ADD COLUMN e128 DECIMAL(38, 5)");
            execute("ALTER TABLE wa ADD COLUMN e256 DECIMAL(76, 6)");
            execute("ALTER TABLE wa ADD COLUMN v LONG");
            execute("""
                    INSERT INTO wa SELECT 60 + x, (x % 3)::INT, ((60 + x) * 3_600_000_000)::TIMESTAMP, rnd_symbol('p', 'q', NULL),
                    rnd_decimal(38, 5, 5), rnd_decimal(76, 6, 5), rnd_long(-9, 9, 2) FROM long_sequence(60)""");
            // the first window streams, the others sort their rows
            for (String window : new String[]{"ORDER BY ts", "PARTITION BY k ORDER BY ts", "PARTITION BY k ORDER BY id DESC"}) {
                assertWindowKernelMatchesLegacy("SELECT id, lag(y) OVER (" + window + ") ly, lag(y, 2) IGNORE NULLS OVER (" + window + ") lyi, "
                        + "lag(e128, 1, e128) OVER (" + window + ") le, first_value(e256) IGNORE NULLS OVER (" + window + " ROWS 3 PRECEDING) fe, "
                        + "last_value(v) OVER (" + window + " ROWS 2 PRECEDING) lv, row_number() OVER (" + window + ") rn FROM wa");
            }
            assertWindowKernelMatchesLegacy("SELECT id, lead(y, 3) OVER (ORDER BY ts) ly, nth_value(e128, 2) OVER (PARTITION BY k) ne, "
                    + "lead(v, 1, -1) IGNORE NULLS OVER (PARTITION BY y ORDER BY ts) lv FROM wa");
        });
    }

    @Test
    public void testWindowKernelBoundedDecimalSiblingsReadOperandsOncePerRow() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE draws AS (SELECT x,((x-1)/3)::TIMESTAMP ts,(x%2)::INT k FROM long_sequence(27)) TIMESTAMP(ts)");
            final QueryEngine original = sqlExecutionContext.getQueryEngine();
            final Rnd random = new Rnd();
            sqlExecutionContext.setRandom(random);
            try {
                final String value = "{rnd_long(-8,9,2)::DECIMAL(30,4)}";
                final String total = "sum(" + value + ") OVER w s";
                final String average = "avg(" + value + ",2) OVER r a";
                final String order = "PARTITION BY k ORDER BY ts ";
                for (String bounded : new String[]{"ROWS BETWEEN CURRENT ROW AND CURRENT ROW",
                        "ROWS BETWEEN 5 PRECEDING AND CURRENT ROW", "RANGE BETWEEN 5 PRECEDING AND 2 PRECEDING"}) {
                    final String windows = " FROM draws WINDOW w AS (" + order + "ROWS BETWEEN 2 PRECEDING AND 3 FOLLOWING), r AS ("
                            + order + bounded + ") ORDER BY x";
                    assertWindowValuesOncePerRow("SELECT x," + total + "," + average + windows, random);
                    assertWindowValuesOncePerRow("SELECT x," + average + "," + total + windows, random);
                }
            } finally {
                sqlExecutionContext.setRandom(null);
                sqlExecutionContext.setQueryEngine(original);
            }
        });
    }

    @Test
    public void testWindowKernelCaptureAndOffsetDefaultsReadTypedInputs() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE winarg AS (SELECT x, x::TIMESTAMP ts, (x%17)::INT k, x::DATE dt,"
                    + " (1000*x+7)::TIMESTAMP_NS ns, (x-15)::DECIMAL(28,3) d128, (x+101)::DECIMAL(69,8) d256,"
                    + " (x+2)::INT i, (x+5)::DOUBLE dbl, (CASE WHEN x%3=0 THEN NULL ELSE (x+9)::STRING END) txt"
                    + " FROM long_sequence(4_111)) TIMESTAMP(ts)");
            final String calls = "lag(x,2,x*3+11) OVER w a, lag(dbl,2,i) OVER w b, lead(dbl,2,txt) OVER w c,"
                    + " lag(dt,2,i) OVER w d, lead(ns,2,ts) OVER w e, lag(ts,2,ns) OVER w f,"
                    + " lag(ns,2,dt) OVER w g, lag(ns,2,i) OVER w h, lag(d256,2,(x*7)::DECIMAL(69,8)) OVER w j,"
                    + " lead(d128,2,(x*5)::DECIMAL(28,3)) OVER w l, lag(d128,1,NULL) OVER w m,"
                    + " first_value(CASE WHEN x%5=0 THEN NULL ELSE (x/2)::DECIMAL(28,3) END) OVER w n,"
                    + " nth_value(CASE WHEN x%3=0 THEN NULL ELSE (x*9)::DECIMAL(69,8) END,2) OVER w p";
            for (String order : new String[]{"ts", "x DESC"}) {
                assertWindowKernelMatchesLegacy("SELECT x," + calls + " FROM winarg WINDOW w AS (PARTITION BY k ORDER BY "
                        + order + " ROWS UNBOUNDED PRECEDING) ORDER BY x");
                for (String function : new String[]{"lag", "lead"}) {
                    // Offset zero always reads this row. LIMIT zero never reads a missing neighbor's default.
                    final String select = "SELECT x," + function + "(dbl,";
                    final String window = ",'unused') OVER (ORDER BY " + order + ") v FROM winarg LIMIT ";
                    assertBatchMatchesLegacy(select + "0" + window + "4");
                    assertBatchMatchesLegacy(select + "1" + window + "0");
                }
            }
        });
    }

    @Test
    public void testWindowKernelCellErrorsFailLikeLegacy() throws Exception {
        // an argument or a partition key that fails at a row fails the window with legacy's error; a streamed window
        // delivers the rows before the failing one first, and a lag() default fails only on the rows that read it
        assertMemoryLeak(() -> {
            createWindowKernelTable(20_000);
            final String failsAt1000 = "CASE WHEN id = 1_000 THEN 'x' ELSE '1' END::INT";
            final String failsAt500 = "CASE WHEN id = 500 THEN 'y' ELSE '1' END::INT";
            final String[][] failures = {
                    {"SELECT lag(" + failsAt1000 + ") OVER (ORDER BY ts) FROM wk", "x"},
                    {"SELECT row_number() OVER (PARTITION BY " + failsAt1000 + " ORDER BY ts) FROM wk", "x"},
                    {"SELECT first_value(" + failsAt1000 + ") OVER (PARTITION BY k ORDER BY ts), lag(" + failsAt500 + ") OVER (ORDER BY ts) FROM wk", "y"},
                    {"SELECT lead(" + failsAt1000 + ") OVER (ORDER BY g) FROM wk", "x"},
                    {"SELECT rank() OVER (PARTITION BY " + failsAt500 + " ORDER BY g) FROM wk", "y"},
                    {"SELECT lag(v, 2, " + failsAt1000 + "::LONG) OVER (PARTITION BY id ORDER BY ts) FROM wk", "x"},
                    {"SELECT lead(v, 1, " + failsAt500 + "::LONG) OVER (PARTITION BY id ORDER BY g) FROM wk", "y"}
            };
            for (String[] failure : failures) {
                final String expected = failure(failure[0]);
                TestUtils.assertContains(failure[0], expected, "inconvertible value: " + failure[1] + " [CHAR -> INT]");
                final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
                sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
                try {
                    TestUtils.assertEquals(failure[0], expected, failure(failure[0]));
                } finally {
                    sqlExecutionContext.setQueryEngine(previousEngine);
                }
            }
            // a default nothing reads fails nothing: every partition of one row has a row before the second
            assertWindowKernelMatchesLegacy("SELECT id, lag(v, 1, " + failsAt1000 + "::LONG) OVER (ORDER BY ts) l FROM wk WHERE id > 1_000 OR id < 1_000");
            // a streamed window delivers the rows before the failing one
            final QueryEngine previousEngine2 = sqlExecutionContext.getQueryEngine();
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            try (RecordCursorFactory factory = select("SELECT id, lag(" + failsAt1000 + ") OVER (ORDER BY ts) l FROM wk");
                 RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                long rows = 0;
                try {
                    while (cursor.hasNext()) {
                        Assert.assertEquals(++rows, cursor.getRecord().getLong(0));
                    }
                    Assert.fail();
                } catch (CairoException | ImplicitCastException e) {
                    TestUtils.assertContains(e.getFlyweightMessage(), "inconvertible value: x [CHAR -> INT]");
                }
                Assert.assertEquals(999, rows);
            } finally {
                sqlExecutionContext.setQueryEngine(previousEngine2);
            }
            // the window runs again after a failure
            assertWindowKernelMatchesLegacy("SELECT id, lag(v) OVER (ORDER BY ts) l, rank() OVER (ORDER BY g) r FROM wk");
        });
    }

    @Test
    public void testWindowKernelComputedSymbolDictionarySurvivesBatchesAndReopen() throws Exception {
        assertMemoryLeak(() -> {
            execute("""
                    CREATE TABLE symwin AS (
                        SELECT x id, x::TIMESTAMP ts, CASE WHEN x % 29 = 0 THEN NULL::STRING ELSE concat('key-', x)::STRING END s
                        FROM long_sequence(5200)
                    ) TIMESTAMP(ts) PARTITION BY DAY""");
            for (String over : new String[]{"lag(s::SYMBOL) OVER (ORDER BY ts)", "lead(s::SYMBOL) OVER (ORDER BY id DESC)"}) {
                final String sql = "SELECT id," + over + " previous FROM symwin";
                for (QueryEngine queryEngine : new QueryEngine[]{QueryEngine.LEGACY, QueryEngine.BATCH}) {
                    final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
                    sqlExecutionContext.setQueryEngine(queryEngine);
                    try (RecordCursorFactory factory = select(sql)) {
                        Assert.assertFalse(factory.getMetadata().isSymbolTableStatic(1));
                        for (int attempt = 0; attempt < 2; attempt++) {
                            try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                                final SymbolTable held = cursor.newSymbolTable(1);
                                try {
                                    final Record record = cursor.getRecord();
                                    int rows = 0;
                                    while (cursor.hasNext()) {
                                        final long preceding = record.getLong(0) - 1;
                                        final String expected = preceding == 0 || preceding % 29 == 0 ? null : "key-" + preceding;
                                        final int key = record.getInt(1);
                                        TestUtils.assertEquals(expected, record.getSymA(1));
                                        TestUtils.assertEquals(expected, held.valueOf(key));
                                        TestUtils.assertEquals(expected, cursor.getSymbolTable(1).valueBOf(key));
                                        rows++;
                                    }
                                    Assert.assertEquals(5200, rows);
                                } finally {
                                    Misc.freeIfCloseable(held);
                                }
                            }
                        }
                    } finally {
                        sqlExecutionContext.setQueryEngine(previousEngine);
                    }
                }
            }
        });
    }

    @Test
    public void testWindowKernelContextsMatchLegacy() throws Exception {
        assertMemoryLeak(() -> {
            createWindowKernelTable(5_000);
            bindVariableService.clear();
            bindVariableService.setLong(0, 3);
            for (String sql : new String[]{
                    "SELECT * FROM (SELECT id, rank() OVER (ORDER BY g) r, lag(v) OVER (PARTITION BY k ORDER BY ts) l FROM wk) WHERE r > 2_000",
                    "WITH w AS (SELECT id, k, dense_rank() OVER (PARTITION BY k ORDER BY g DESC) dr FROM wk) SELECT * FROM w WHERE dr = 1",
                    "SELECT id, row_number() OVER (ORDER BY ts) rn FROM wk ORDER BY rn DESC LIMIT 10",
                    "SELECT id, lead(d, 2) OVER (ORDER BY g, id) ld FROM wk LIMIT -7",
                    "SELECT id, first_value(v) OVER (PARTITION BY s ORDER BY ts ROWS 2 PRECEDING) f FROM wk WHERE s = 'a' AND id > $1",
                    "SELECT id, ntile(3) OVER (PARTITION BY s ORDER BY d) n FROM wk WHERE id < 100 UNION ALL SELECT id, ntile(5) OVER (ORDER BY v) FROM wk WHERE id > 4_990",
                    "SELECT a.id, a.rn, b.v FROM (SELECT id, row_number() OVER (PARTITION BY k ORDER BY ts) rn FROM wk) a JOIN wk b ON a.id = b.id WHERE a.rn < 3",
                    "SELECT k, max(rn) m, count() c FROM (SELECT k, row_number() OVER (PARTITION BY k ORDER BY ts) rn FROM wk) ORDER BY k",
                    "SELECT id, cume_dist() OVER (ORDER BY g) c, percent_rank() OVER (PARTITION BY k ORDER BY g) p FROM wk WHERE id % 3 = 0",
                    "SELECT id, lag(y) OVER (PARTITION BY k ORDER BY ts) ly, lead(y, 2) IGNORE NULLS OVER (ORDER BY g) ny FROM wk",
                    "SELECT id, last_value(nn) OVER (PARTITION BY k) l, nth_value(e128, 5) OVER (ORDER BY ts ROWS BETWEEN 9 PRECEDING AND 3 FOLLOWING) n FROM wk",
                    // a call of the current row alone goes with any order, and row_number() OVER () with that of the table
                    "SELECT id, last_value(v) OVER w c, row_number() OVER w rn FROM wk WINDOW w AS (PARTITION BY k ORDER BY ts DESC) ORDER BY ts DESC",
                    "SELECT id, last_value(v) OVER (ORDER BY ts DESC ROWS BETWEEN CURRENT ROW AND CURRENT ROW) c, row_number() OVER () rn FROM wk WHERE id % 3 = 0 ORDER BY ts DESC",
                    "SELECT id, row_number() OVER () rn, rank() OVER () r, cume_dist() OVER () c, ntile(7) OVER () n FROM wk WHERE id < 0"
            }) {
                assertWindowKernelMatchesLegacy(sql);
            }
            // the empty table and a single row
            execute("CREATE TABLE wk_one AS (SELECT * FROM wk WHERE id = 1) TIMESTAMP(ts) PARTITION BY HOUR");
            execute("CREATE TABLE wk_none AS (SELECT * FROM wk WHERE id < 0) TIMESTAMP(ts) PARTITION BY HOUR");
            for (String table : new String[]{"wk_one", "wk_none"}) {
                assertWindowKernelMatchesLegacy("SELECT id, row_number() OVER (ORDER BY ts) a, rank() OVER (ORDER BY g) b, percent_rank() OVER () c, "
                        + "cume_dist() OVER (ORDER BY g) d, ntile(3) OVER (ORDER BY g) e, lag(v, 1, -1) OVER (ORDER BY ts) f, lead(d) OVER (ORDER BY g) h, "
                        + "first_value(v) OVER (ORDER BY ts ROWS 3 PRECEDING) i, last_value(d) OVER () j, nth_value(v, 1) OVER (ORDER BY g) l FROM " + table);
            }
        });
    }

    @Test
    public void testWindowKernelFamiliesRunOnKernelsAndMatchLegacy() throws Exception {
        // every routed family over every window shape and argument type it reads runs no legacy window function on the
        // batch engine and returns legacy's rows; the shapes where legacy returns wrong rows have their own test
        assertMemoryLeak(() -> {
            createWindowKernelTable(5_000);
            final String[] windows = {
                    "", "PARTITION BY k", "ORDER BY ts", "PARTITION BY k ORDER BY ts", "ORDER BY g, id DESC", "PARTITION BY s ORDER BY g",
                    "PARTITION BY s, k % 3 ORDER BY d DESC", "ORDER BY ts DESC", "PARTITION BY y ORDER BY ts DESC"
            };
            final String[] types = {"v", "i", "d", "f", "m", "n", "nn", "e8", "e16", "e32", "e64", "e128", "e256"};
            final String[] rows = {
                    "", "ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW", "ROWS BETWEEN 3 PRECEDING AND CURRENT ROW",
                    "ROWS BETWEEN 5 PRECEDING AND 2 PRECEDING", "ROWS BETWEEN UNBOUNDED PRECEDING AND 1 PRECEDING",
                    "ROWS BETWEEN 2 PRECEDING AND 3 FOLLOWING", "ROWS BETWEEN CURRENT ROW AND 2 FOLLOWING",
                    "ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING", "ROWS BETWEEN CURRENT ROW AND CURRENT ROW",
                    "ROWS BETWEEN 3 PRECEDING AND CURRENT ROW EXCLUDE CURRENT ROW", "ROWS BETWEEN 2 PRECEDING AND 1 PRECEDING",
                    "ROWS BETWEEN 1 PRECEDING AND 3 PRECEDING", "ROWS BETWEEN 10_000 PRECEDING AND 5_000 FOLLOWING"
            };
            final String[] ranges = {
                    "RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW", "RANGE BETWEEN 3 SECOND PRECEDING AND CURRENT ROW",
                    "RANGE BETWEEN 10 SECOND PRECEDING AND 2 SECOND PRECEDING", "RANGE BETWEEN UNBOUNDED PRECEDING AND 2 SECOND PRECEDING",
                    "RANGE BETWEEN 5 SECOND PRECEDING AND CURRENT ROW EXCLUDE CURRENT ROW", "RANGE BETWEEN CURRENT ROW AND CURRENT ROW",
                    "RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW EXCLUDE CURRENT ROW"
            };
            for (String window : windows) {
                final boolean isPartitioned = window.startsWith("PARTITION");
                final boolean isOrdered = window.contains("ORDER BY");
                final StringSink calls = new StringSink();
                calls.put("row_number() OVER (").put(window).put(") rn, rank() OVER (").put(window).put(") r, dense_rank() OVER (").put(window)
                        .put(") dr, percent_rank() OVER (").put(window).put(") pr, cume_dist() OVER (").put(window).put(") cd, ntile(1) OVER (")
                        .put(window).put(") n1, ntile(4) OVER (").put(window).put(") n4, ntile(10_000) OVER (").put(window).put(") nm");
                assertWindowKernelMatchesLegacy("SELECT id, " + calls + " FROM wk");
                calls.clear();
                for (String type : types) {
                    for (String name : new String[]{"lag", "lead"}) {
                        calls.put(name).put('(').put(type).put(") OVER (").put(window).put(") ").put(name).put('_').put(type).put("_1, ");
                        calls.put(name).put('(').put(type).put(", 3, ").put(type).put(") OVER (").put(window).put(") ").put(name).put('_').put(type).put("_3, ");
                        calls.put(name).put('(').put(type).put(", 0) OVER (").put(window).put(") ").put(name).put('_').put(type).put("_0, ");
                        calls.put(name).put('(').put(type).put(", 2) IGNORE NULLS OVER (").put(window).put(") ").put(name).put('_').put(type).put("_i, ");
                    }
                }
                calls.put("lag(v, 2, id) OVER (").put(window).put(") lag_id, lead(d, 1, -1.5) IGNORE NULLS OVER (").put(window).put(") lead_c, ");
                calls.put("lag(nn, 1, '2000-01-01'::TIMESTAMP) OVER (").put(window).put(") lag_nn, lead(y) OVER (").put(window).put(") lead_y, ");
                calls.put("lag(y, 2) IGNORE NULLS OVER (").put(window).put(") lag_y, lag(d * 2, 4_000) OVER (").put(window).put(") lag_far");
                assertWindowKernelMatchesLegacy("SELECT id, " + calls + " FROM wk");
                for (String frame : rows) {
                    // legacy reads the default frame of an ORDER BY as a RANGE frame, which most of its value functions
                    // accept over the designated timestamp only
                    if (frame.isEmpty() && isOrdered && !window.endsWith("ORDER BY ts")) {
                        assertWindowKernelMatchesLegacy("SELECT id, first_value(v) OVER (" + window + ") f FROM wk");
                        continue;
                    }
                    assertWindowKernelValueCallsMatchLegacy(window, frame, types);
                }
                // legacy returns wrong rows for an unpartitioned frame that starts unbounded and ends two or more rows
                // back, see testWindowKernelWrongResultShapesFollowPostgres
                if (isPartitioned) {
                    assertWindowKernelValueCallsMatchLegacy(window, "ROWS BETWEEN UNBOUNDED PRECEDING AND 3 PRECEDING", types);
                }
                if (window.endsWith("ORDER BY ts")) {
                    for (String frame : ranges) {
                        assertWindowKernelValueCallsMatchLegacy(window, frame, types);
                    }
                    if (isPartitioned) {
                        assertWindowKernelValueCallsMatchLegacy(window, "RANGE BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING", types);
                    }
                }
                if (!isOrdered) {
                    assertWindowKernelValueCallsMatchLegacy(window, "RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW", types);
                    assertWindowKernelValueCallsMatchLegacy(window, "RANGE BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING", types);
                }
            }
            // batches of one to seven rows put every partition and frame edge at a batch edge
            sqlExecutionContext.changePageFrameSizes(1, 7);
            try {
                assertWindowKernelMatchesLegacy("SELECT id, row_number() OVER (PARTITION BY k ORDER BY ts) rn, rank() OVER (ORDER BY ts) r, "
                        + "lag(v, 3, -1) OVER (PARTITION BY k ORDER BY ts) l, lag(d) IGNORE NULLS OVER (ORDER BY ts) li, "
                        + "first_value(v) IGNORE NULLS OVER (PARTITION BY k ORDER BY ts ROWS 4 PRECEDING) f, "
                        + "last_value(d) OVER (PARTITION BY s ORDER BY ts RANGE BETWEEN 6 SECOND PRECEDING AND 2 SECOND PRECEDING) la, "
                        + "nth_value(v, 3) OVER (ORDER BY ts ROWS BETWEEN 7 PRECEDING AND CURRENT ROW) nv FROM wk");
            } finally {
                sqlExecutionContext.restoreToDefaultPageFrameSizes();
            }
        });
    }

    @Test
    public void testWindowKernelFollowingReadsPreparedWalArgumentsAndKeys() throws Exception {
        readOnTheDriver();
        assertMemoryLeak(() -> {
            execute("CREATE TABLE waiting (ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("CREATE TABLE wal_input AS (SELECT x,x::TIMESTAMP ts,(x%7)::INT k,"
                    + "CASE WHEN x%11=0 THEN NULL ELSE (x+7)::DOUBLE END v FROM long_sequence(4103)) TIMESTAMP(ts)");
            final String wait = "x <> 2049 OR wait_wal_table('waiting')";
            for (String order : new String[]{"ts", "x DESC"}) {
                for (boolean waitOnKey : new boolean[]{false, true}) {
                    final String key = waitOnKey ? "CASE WHEN $ready THEN k END" : "k";
                    final String value = waitOnKey ? "v" : "CASE WHEN $ready THEN v END";
                    final String sql = "SELECT x,avg(" + value + ") OVER w a,count(" + value + ") OVER w n FROM wal_input"
                            + " WINDOW w AS (PARTITION BY " + key + " ORDER BY " + order + " ROWS BETWEEN 1 PRECEDING AND 2 FOLLOWING)";
                    final StringSink expected = new StringSink();
                    printSql(sql.replace("$ready", "true"), expected);
                    final String waiting = sql.replace("$ready", wait);
                    execute("INSERT INTO waiting VALUES (1)");
                    final IntList batches = new IntList();
                    final StringSink actual = new StringSink();
                    Assert.assertEquals(waiting, 1, pollFilterBatches(waiting, batches, actual));
                    TestUtils.assertEquals(waiting, expected, actual);
                    Assert.assertTrue(batches.size() > 1);
                    Assert.assertFalse(batches.toString(), batches.contains(1));
                }
            }
        });
    }

    @Test
    public void testWindowKernelIgnoreNullsSkipsNonFiniteDoubles() throws Exception {
        // IGNORE NULLS skips a DOUBLE that is not finite, as legacy's functions do (doc 13); a stored DOUBLE is never
        // infinite, so the argument computes the infinities: +Infinity where x % 3 = 0, -Infinity where x % 3 = 2
        assertMemoryLeak(() -> {
            final String value = "CASE x % 3 WHEN 0 THEN x * 1e308 * 10 WHEN 1 THEN x::DOUBLE ELSE -x * 1e308 * 10 END";
            // the first window sorts its rows, the second streams them but lead()
            for (String order : new String[]{"x", "ts"}) {
                final String rows = " FROM (SELECT x, x::TIMESTAMP ts FROM long_sequence(7)) TIMESTAMP(ts)";
                final String sql = "SELECT x, lag(" + value + ") IGNORE NULLS OVER (ORDER BY " + order + ") l, first_value(" + value
                        + ") IGNORE NULLS OVER (ORDER BY " + order + " ROWS 2 PRECEDING) f, last_value(" + value + ") IGNORE NULLS OVER (ORDER BY "
                        + order + " ROWS 2 PRECEDING) lv" + rows;
                assertWindowKernelMatchesLegacy(sql);
                assertBatch(sql, """
                        x\tl\tf\tlv
                        1\tnull\t1.0\t1.0
                        2\t1.0\t1.0\t1.0
                        3\t1.0\t1.0\t1.0
                        4\t1.0\t4.0\t4.0
                        5\t4.0\t4.0\t4.0
                        6\t4.0\t4.0\t4.0
                        7\t4.0\t7.0\t7.0
                        """, null);
                final String lead = "SELECT x, lead(" + value + ") IGNORE NULLS OVER (ORDER BY " + order + ") ld" + rows;
                assertWindowKernelMatchesLegacy(lead);
                assertBatch(lead, """
                        x\tld
                        1\t4.0
                        2\t4.0
                        3\t4.0
                        4\t7.0
                        5\t7.0
                        6\t7.0
                        7\tnull
                        """, null);
                // RESPECT NULLS passes the infinities on
                assertWindowKernelMatchesLegacy("SELECT x, lag(" + value + ") OVER (ORDER BY " + order + ") l, first_value(" + value + ") OVER (ORDER BY "
                        + order + " ROWS 1 PRECEDING) f" + rows);
            }
        });
    }

    @Test
    public void testWindowKernelIndexedSymbolPeersAcrossBatchesAndReopen() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE indexed_peers(ts TIMESTAMP,k INT,s SYMBOL INDEX) TIMESTAMP(ts) PARTITION BY DAY");
            execute("""
                    INSERT INTO indexed_peers SELECT x::TIMESTAMP,(x % 3)::INT,
                        CASE WHEN x <= 2400 THEN 'z' WHEN x <= 4700 THEN '単語' WHEN x <= 5400 THEN NULL
                             WHEN x <= 6000 THEN '' ELSE 'a' END FROM long_sequence(6509)
                    """);
            final QueryEngine initial = sqlExecutionContext.getQueryEngine();
            try {
                for (String order : new String[]{"s ASC", "s DESC", "s,ts"}) {
                    final boolean uniqueTimestamp = order.endsWith("ts");
                    final String sql = "SELECT k,s,rank() OVER (ORDER BY " + order + ") r,"
                            + "dense_rank() OVER (PARTITION BY k ORDER BY " + order + ") d "
                            + "FROM indexed_peers WHERE ts IN '1970-01-01' ORDER BY " + order;
                    for (QueryEngine mode : new QueryEngine[]{QueryEngine.LEGACY, QueryEngine.BATCH}) {
                        Assert.assertEquals(sql, 0, windowKernelCachedWindows(sql, mode));
                        sqlExecutionContext.setQueryEngine(mode);
                        try (RecordCursorFactory factory = select(sql)) {
                            for (int attempt = 0; attempt < 2; attempt++) {
                                try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                                    final Record record = cursor.getRecord();
                                    final String[] previous = new String[3];
                                    final int[] dense = new int[3];
                                    String last = null;
                                    int rank = 0;
                                    int row = 0;
                                    while (cursor.hasNext()) {
                                        row++;
                                        final int key = record.getInt(0);
                                        final String symbol = Chars.toString(record.getSymA(1));
                                        if (rank == 0 || uniqueTimestamp || !Objects.equals(last, symbol)) {
                                            rank = row;
                                            last = symbol;
                                        }
                                        if (dense[key] == 0 || uniqueTimestamp || !Objects.equals(previous[key], symbol)) {
                                            dense[key]++;
                                            previous[key] = symbol;
                                        }
                                        Assert.assertEquals(rank, record.getLong(2));
                                        Assert.assertEquals(dense[key], record.getLong(3));
                                    }
                                    Assert.assertEquals(6509, row);
                                }
                            }
                        }
                    }
                }
            } finally {
                sqlExecutionContext.setQueryEngine(initial);
            }
        });
    }

    @Test
    public void testWindowKernelLeadAtOffsetZeroStreams() throws Exception {
        // lead() at offset 0 reads the current row, so legacy streams it, and the kernel streams it too, with either
        // NULLS clause and a default that it never reads
        assertMemoryLeak(() -> {
            createWindowKernelTable(3_000);
            final String[] types = {"v", "i", "d", "f", "m", "n", "nn", "y", "e8", "e16", "e32", "e64", "e128", "e256"};
            for (String window : new String[]{"ORDER BY ts", "PARTITION BY k ORDER BY ts", ""}) {
                final StringSink calls = new StringSink();
                for (String type : types) {
                    calls.put(", lead(").put(type).put(", 0) OVER (").put(window).put(") l_").put(type);
                    calls.put(", lead(").put(type).put(", 0) IGNORE NULLS OVER (").put(window).put(") li_").put(type);
                }
                calls.put(", lead(v, 0, -1) OVER (").put(window).put(") ld, lag(v, 0) OVER (").put(window).put(") lg");
                final String sql = "SELECT id" + calls + " FROM wk";
                assertWindowKernelMatchesLegacy(sql);
                Assert.assertEquals(sql, 0, windowKernelCachedWindows(sql, QueryEngine.BATCH));
            }
            // page frames of one to seven rows end batches at every row
            sqlExecutionContext.changePageFrameSizes(1, 7);
            try {
                assertWindowKernelMatchesLegacy("SELECT id, lead(y, 0) OVER (PARTITION BY k ORDER BY ts) ly, lead(e256, 0) OVER (ORDER BY ts) le FROM wk");
            } finally {
                sqlExecutionContext.restoreToDefaultPageFrameSizes();
            }
        });
    }

    @Test
    public void testWindowKernelLiveViewKeepsItsWindowFunctions() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE base (ts TIMESTAMP, g SYMBOL, x LONG) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("INSERT INTO base VALUES (1, 'a', 10), (2, 'b', 20), (3, 'a', 30)");
            drainWalQueue();
            final String sql = "SELECT ts, row_number() OVER (PARTITION BY g ORDER BY ts) rn, lag(x) OVER (PARTITION BY g ORDER BY ts) l, "
                    + "first_value(x) OVER (PARTITION BY g ORDER BY ts) f FROM base";
            final String liveViewSql = "SELECT ts, row_number() OVER w rn, lag(x) OVER w l, first_value(x) OVER w f FROM base "
                    + "WINDOW w AS (PARTITION BY g ORDER BY ts ANCHOR EXPRESSION timestamp_floor('1d', ts))";
            assertBatch(sql, """
                    ts\trn\tl\tf
                    1970-01-01T00:00:00.000001Z\t1\tnull\t10
                    1970-01-01T00:00:00.000002Z\t1\tnull\t20
                    1970-01-01T00:00:00.000003Z\t2\t10\t10
                    """, "ts");
            try (SqlExecutionContextImpl context = new SqlExecutionContextImpl(engine, 0).with(AllowAllSecurityContext.INSTANCE)) {
                context.setLiveViewCompileMode(LiveViewCompileMode.EXPLAIN);
                context.setQueryEngine(QueryEngine.LEGACY);
                try (RecordCursorFactory legacy = engine.select(liveViewSql, context)) {
                    final ObjList<WindowFunction> expected = LiveViewCompiledPlan.of(legacy, 0).getWindowFactory().getWindowFunctions();
                    context.setQueryEngine(QueryEngine.BATCH);
                    try (RecordCursorFactory batch = engine.select(liveViewSql, context)) {
                        final var window = LiveViewCompiledPlan.of(batch, 0).getWindowFactory();
                        Assert.assertNotNull(window.getBatchWindow());
                        final ObjList<WindowFunction> functions = window.getWindowFunctions();
                        Assert.assertEquals(3, functions.size());
                        Assert.assertEquals(expected.size(), functions.size());
                        for (int i = 0; i < functions.size(); i++) {
                            final WindowFunction bound = expected.getQuick(i);
                            final WindowFunction call = functions.getQuick(i);
                            Assert.assertNotEquals(bound.getClass(), call.getClass());
                            Assert.assertTrue(call.supportsCheckpointState());
                            Assert.assertEquals(bound.checkpointStateFormatVersion(), call.checkpointStateFormatVersion());
                            Assert.assertArrayEquals(bound.checkpointFunctionIdentity().getEncoded(), call.checkpointFunctionIdentity().getEncoded());
                        }
                    }
                }
            }
        });
    }

    @Test
    public void testWindowKernelMissingOffsetDefaultReadsInPartitionOrder() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE txoffset AS (SELECT x,x::TIMESTAMP ts,(x%3)::INT k FROM long_sequence(9)) TIMESTAMP(ts)");
            final QueryEngine original = sqlExecutionContext.getQueryEngine();
            try {
                for (boolean keyed : new boolean[]{false, true}) {
                    final String partition = keyed ? "PARTITION BY k " : "";
                    for (boolean lead : new boolean[]{false, true}) {
                        for (boolean descending : new boolean[]{false, true}) {
                            final String order = descending ? "x DESC" : "ts";
                            final String template = "SELECT x," + (lead ? "lead" : "lag")
                                    + "({txid_current()},1,{pg_catalog.txid_current()}) OVER (" + partition + "ORDER BY " + order
                                    + ") v FROM txoffset ORDER BY x";
                            final String sql = template.replaceAll("[{}]", "");
                            sqlExecutionContext.setQueryEngine(QueryEngine.LEGACY);
                            try (RecordCursorFactory factory = select(sql)) {
                                for (int open = 0; open < 2; open++) {
                                    final long base = TxIDCurrentFunctionFactory.getTxID();
                                    try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                                        final Record row = cursor.getRecord();
                                        for (int x = 1; x <= 9; x++) {
                                            final int visit = lead == descending ? x - 1 : 9 - x;
                                            final int part = visit % 3;
                                            // On legacy a keyless offset reads the default first. Each keyed offset reads the current row first.
                                            final long value = keyed ? switch (visit / 3) {
                                                case 0 -> 2 + 2L * part;
                                                case 1 -> 1 + 2L * part;
                                                default -> 7 + part;
                                            } : visit + 1;
                                            Assert.assertTrue(sql, cursor.hasNext());
                                            Assert.assertEquals(sql, x, row.getLong(0));
                                            Assert.assertEquals(sql, base + value, row.getLong(1));
                                        }
                                        Assert.assertFalse(sql, cursor.hasNext());
                                    }
                                    Assert.assertEquals(sql, keyed ? 12 : 10, TxIDCurrentFunctionFactory.getTxID() - base);
                                }
                            }
                            assertWindowValuesOncePerRow(template, null);
                        }
                    }
                }
            } finally {
                sqlExecutionContext.setQueryEngine(original);
            }
        });
    }

    @Test
    public void testWindowKernelParallelPartitionsMatchLegacy() throws Exception {
        // the drivers evaluate partitions of a materialized window's rows, each with kernels of its own, into the
        // window's result columns
        runParallel(4, (engine, compiler, context) -> {
            engine.execute("""
                    CREATE TABLE wk AS (SELECT x id, (x % 97)::INT k, (x % 5)::INT g, rnd_long() v,
                    CASE WHEN x % 13 = 0 THEN NULL ELSE rnd_double() END d, rnd_decimal(38, 5, 5) e128,
                    timestamp_sequence(0, 1_000_000) ts FROM long_sequence(40_000)) TIMESTAMP(ts) PARTITION BY HOUR""", context);
            for (String sql : new String[]{
                    "SELECT id, rank() OVER (PARTITION BY k ORDER BY g) r, lead(v, 2, 0) OVER (PARTITION BY k ORDER BY g) l, "
                            + "cume_dist() OVER (PARTITION BY k ORDER BY d) c, ntile(3) OVER (PARTITION BY k) n FROM wk",
                    "SELECT id, first_value(d) IGNORE NULLS OVER (PARTITION BY k ORDER BY g ROWS BETWEEN 2 PRECEDING AND 4 FOLLOWING) f, "
                            + "last_value(e128) OVER (PARTITION BY k) la, nth_value(v, 3) OVER (PARTITION BY k ORDER BY d DESC) nv, "
                            + "percent_rank() OVER (PARTITION BY k ORDER BY v) p FROM wk WHERE id % 3 > 0"
            }) {
                assertParallelMatchesLegacy(compiler, context, sql);
                TestUtils.assertContains(sql, explainBatch(compiler, context, sql), "Cached Window");
            }
        });
    }

    @Test
    public void testWindowKernelPeersFollowLegacyComparators() throws Exception {
        // rank() and its family compare ORDER BY keys as legacy compares them on each path: doubles within 1e-10 and
        // the non-finite values are peers on the comparator legacy compiles, and an unpartitioned streamed window
        // compares their bits, so -0.0 and 0.0 are not peers there
        assertMemoryLeak(() -> {
            execute("CREATE TABLE wp (id INT, p SYMBOL, d DOUBLE, f FLOAT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("""
                    INSERT INTO wp VALUES
                    (1, 'a', -0.0, -0.0, 0), (2, 'a', 0.0, 0.0, 1), (3, 'b', 0.75e-10, 0.75e-10, 2), (4, 'a', 1.5e-10, 1.5e-10, 3),
                    (5, 'b', 1.5e-10, 1.5e-10, 4), (6, 'a', NULL, NULL, 5), (7, 'a', 'Infinity', 'Infinity', 6),
                    (8, 'b', '-Infinity', '-Infinity', 7), (9, 'a', 1.0, 1.0, 8), (10, 'a', 1.00000000005, 1.00000000005, 9)""");
            for (String key : new String[]{"d", "f"}) {
                final String ranks = "rank() OVER (ORDER BY " + key + ") r, dense_rank() OVER (PARTITION BY p ORDER BY " + key + ") dr, "
                        + "percent_rank() OVER (ORDER BY " + key + " DESC) pr, cume_dist() OVER (PARTITION BY p ORDER BY " + key + ") cd";
                assertWindowKernelMatchesLegacy("SELECT id, " + ranks + " FROM wp");
                // the input arrives in the windows' order, so they stream
                final String streamed = "SELECT id, rank() OVER (ORDER BY " + key + ") r, dense_rank() OVER (ORDER BY " + key + ") dr, "
                        + "rank() OVER (PARTITION BY p ORDER BY " + key + ") rp, dense_rank() OVER (PARTITION BY p ORDER BY " + key + ") drp "
                        + "FROM (SELECT * FROM wp ORDER BY " + key + ")";
                assertWindowKernelMatchesLegacy(streamed);
            }
        });
    }

    @Test
    public void testWindowKernelRandomArgumentsKeepTheDrawOrderOnReopen() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE draw AS (SELECT x, x::TIMESTAMP ts, (x%3)::INT k FROM long_sequence(27)) TIMESTAMP(ts)");
            final Rnd rnd = new Rnd();
            final QueryEngine original = sqlExecutionContext.getQueryEngine();
            final String first = "first_value({rnd_long(1,99,2)}) OVER w f";
            final String nth = "nth_value({rnd_long(101,500,0)},2) OVER w n";
            final String lag = "lag({rnd_long(501,1000,2)},1,{rnd_long(1001,2000,0)}) OVER w p";
            final String lead = "lead({rnd_long(201,800,2)},1,{rnd_long(801,900,0)}) OVER w l";
            final String rank = "rank() OVER w r";
            final String sum = "sum({rnd_long(1,20,2)}) OVER w s";
            final String randomKey = "row_number() OVER (PARTITION BY {rnd_long(1,3,0)} ORDER BY ts) rn";
            sqlExecutionContext.setRandom(rnd);
            try {
                for (String order : new String[]{"ts", "x DESC"}) {
                    for (String items : new String[]{first + "," + nth, nth + "," + first, lag + "," + sum, sum + "," + lag,
                            lead + "," + rank, rank + "," + lag, randomKey}) {
                        final String sql = "SELECT x," + items + " FROM draw WINDOW w AS (PARTITION BY k ORDER BY " + order
                                + " ROWS UNBOUNDED PRECEDING) ORDER BY x";
                        assertWindowValuesOncePerRow(sql, rnd);
                    }
                    final String following = " FROM draw WINDOW w AS (PARTITION BY k ORDER BY " + order
                            + " ROWS BETWEEN UNBOUNDED PRECEDING AND 2 FOLLOWING) ORDER BY x";
                    for (String values : new String[]{
                            nth + "," + sum,
                            sum + ",first_value({rnd_long(1,99,2)}) IGNORE NULLS OVER w f",
                            "nth_value({rnd_long(1,99,0)},37) OVER w missing," + sum
                    }) {
                        assertWindowValuesOncePerRow("SELECT x," + values + following, rnd);
                    }
                    for (String frame : new String[]{"ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING",
                            "ROWS BETWEEN 1 PRECEDING AND 2 FOLLOWING"}) {
                        final String pair = sum + ",sum({rnd_long(101,200,0)}) OVER w b";
                        final String sql = "SELECT x," + pair + " FROM draw WINDOW w AS (PARTITION BY k ORDER BY " + order + " " + frame + ") ORDER BY x";
                        assertWindowValuesOncePerRow(sql, rnd);
                    }
                }
            } finally {
                sqlExecutionContext.setQueryEngine(original);
                sqlExecutionContext.setRandom(null);
            }
        });
    }

    @Test
    public void testWindowKernelReadsRetainedAggregateAndOffsetArgumentsInOrder() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE draw AS (SELECT x,x::TIMESTAMP ts,(x%3)::INT k FROM long_sequence(27)) TIMESTAMP(ts)");
            final QueryEngine original = sqlExecutionContext.getQueryEngine();
            final Rnd rnd = new Rnd();
            sqlExecutionContext.setRandom(rnd);
            try {
                final String a = "{rnd_long(1,100,2)}";
                final String b = "{rnd_long(101,500,4)}";
                final String avg = "avg(" + a + ") OVER w a";
                final String lag = "lag(" + a + ",1," + b + ") OVER w lagged";
                final String lead = "lead(" + b + ",1," + a + ") OVER w led";
                for (String order : new String[]{"ts", "x DESC"}) {
                    for (String frame : new String[]{"ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING",
                            "ROWS BETWEEN 1 PRECEDING AND 2 FOLLOWING"}) {
                        for (String values : new String[]{
                                "count({rnd_varchar(2,16,3)}) OVER w n," + avg,
                                "corr(" + a + "," + b + ") OVER w r,covar_pop(" + b + ",x) OVER w c",
                                "count((" + a + ")::DECIMAL(15,2)) OVER w n," + avg,
                                lag + "," + lead + "," + avg,
                                avg + "," + lead + "," + lag,
                                "min(" + a + ") OVER w lo,max(" + b + ") OVER w hi",
                                "last_value(" + a + ") IGNORE NULLS OVER w v," + lead + "," + avg
                        }) {
                            assertWindowValuesOncePerRow("SELECT x," + values + " FROM draw WINDOW w AS (PARTITION BY k ORDER BY "
                                    + order + " " + frame + ") ORDER BY x", rnd, values.startsWith("corr") ? new String[]{"r", "c"} : new String[0]);
                        }
                    }
                }
            } finally {
                sqlExecutionContext.setQueryEngine(original);
                sqlExecutionContext.setRandom(null);
            }
        });
    }

    @Test
    public void testWindowKernelRetainedDecimalOverflowOrItsInputFails() throws Exception {
        assertMemoryLeak(() -> {
            final String largeValue = "9" + "0".repeat(75) + "m";
            execute("CREATE TABLE amounts AS (SELECT x,x::TIMESTAMP ts,(x%2)::INT k,"
                    + "CASE WHEN x BETWEEN 2 AND 7 THEN " + largeValue + " ELSE 1m END v FROM long_sequence(12)) TIMESTAMP(ts)");
            final QueryEngine original = sqlExecutionContext.getQueryEngine();
            final Rnd random = new Rnd();
            sqlExecutionContext.setRandom(random);
            try {
                for (String partition : new String[]{"", "PARTITION BY k "}) {
                    for (int badRow : new int[]{1, 10}) {
                        final String total = "sum(CASE WHEN rnd_int(1,9,0)>0 THEN v END) OVER w s";
                        final String other = "avg((CASE WHEN x=" + badRow + " THEN 'bad_amount' ELSE '1' END)::DECIMAL(18,0)) OVER w a";
                        for (String items : new String[]{total + "," + other, other + "," + total}) {
                            final String sql = "SELECT x," + items + " FROM amounts WINDOW w AS (" + partition
                                    + "ORDER BY ts ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING) ORDER BY x";
                            String expected = null;
                            for (QueryEngine mode : new QueryEngine[]{QueryEngine.LEGACY, QueryEngine.BATCH}) {
                                sqlExecutionContext.setQueryEngine(mode);
                                try (RecordCursorFactory factory = select(sql)) {
                                    for (int open = 0; open < 2; open++) {
                                        random.reset(63, 97);
                                        final RuntimeException failure = Assert.assertThrows(RuntimeException.class, () -> print(factory));
                                        final FlyweightMessageContainer error = (FlyweightMessageContainer) failure;
                                        final String actual = error.getPosition() + " " + error.getFlyweightMessage();
                                        if (mode == QueryEngine.LEGACY) {
                                            TestUtils.assertContains(actual, badRow == 1 ? "bad_amount" : "sum aggregation failed");
                                        } else if (!actual.contains(badRow == 1 ? "bad_amount" : "sum aggregation failed")) {
                                            // which of the two failures the batch engine reports is open
                                            TestUtils.assertContains(actual, badRow == 1 ? "sum aggregation failed" : "bad_amount");
                                            continue;
                                        }
                                        if (expected == null) {
                                            expected = actual;
                                        } else {
                                            Assert.assertEquals(sql, expected, actual);
                                        }
                                    }
                                }
                            }
                        }
                    }
                }
            } finally {
                sqlExecutionContext.setRandom(null);
                sqlExecutionContext.setQueryEngine(original);
            }
        });
    }

    @Test
    public void testWindowKernelRetainedDecimalSiblingsReportTheFirstOverflow() throws Exception {
        assertMemoryLeak(() -> {
            final String largeValue = "9" + "0".repeat(75) + "m";
            execute("CREATE TABLE decimal_inputs AS (SELECT x,x::TIMESTAMP ts,(x%2)::INT k,"
                    + "CASE WHEN x IN (2,2048,4098) THEN " + largeValue + " ELSE 0m END a,"
                    + "CASE WHEN x IN (4,2050,4096) THEN " + largeValue + " ELSE 0m END b,"
                    + "CASE WHEN x IN (6,2048,4094) THEN " + largeValue + " ELSE 0m END c FROM long_sequence(4103)) TIMESTAMP(ts)");
            final QueryEngine original = sqlExecutionContext.getQueryEngine();
            try {
                for (String partition : new String[]{"", "PARTITION BY k "}) {
                    for (boolean descending : new boolean[]{false, true}) {
                        // A and C overflow on the same row. B overflows on the other side of the batch boundary.
                        for (String items : new String[]{"sum(a) OVER w s,avg(b) OVER w v", "avg(b) OVER w v,sum(a) OVER w s",
                                "sum(a) OVER w s,avg(c) OVER w v", "avg(c) OVER w v,sum(a) OVER w s"}) {
                            final boolean tied = items.contains("avg(c)");
                            final boolean sumFailsFirst = tied ? items.startsWith("sum(") : !descending;
                            final String sql = "SELECT x," + items + " FROM decimal_inputs WINDOW w AS (" + partition
                                    + "ORDER BY " + (descending ? "x DESC" : "ts")
                                    + " ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING) ORDER BY x";
                            for (QueryEngine mode : new QueryEngine[]{QueryEngine.LEGACY, QueryEngine.BATCH}) {
                                sqlExecutionContext.setQueryEngine(mode);
                                // the sum of a partition fails in each of its rows, the first cell of which is read first;
                                // legacy adds the values of both calls row by row
                                final boolean isSumReported = mode == QueryEngine.BATCH ? items.startsWith("sum(") : sumFailsFirst;
                                final String column = isSumReported ? "a)" : tied ? "c)" : "b)";
                                try (RecordCursorFactory factory = select(sql)) {
                                    for (int open = 0; open < 2; open++) {
                                        final CairoException error = Assert.assertThrows(CairoException.class, () -> print(factory));
                                        Assert.assertEquals(sql, sql.indexOf(column), error.getPosition());
                                        TestUtils.assertContains(error.getFlyweightMessage(), isSumReported ? "sum aggregation failed" : "avg aggregation failed");
                                    }
                                }
                            }
                        }
                    }
                }
            } finally {
                sqlExecutionContext.setQueryEngine(original);
            }
        });
    }

    @Test
    public void testWindowKernelRetainedDecimalSumsReadEachRowOnce() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE draws AS (SELECT x,x::TIMESTAMP ts,(x%3)::INT k FROM long_sequence(12)) TIMESTAMP(ts)");
            final QueryEngine original = sqlExecutionContext.getQueryEngine();
            final Rnd random = new Rnd();
            sqlExecutionContext.setRandom(random);
            try {
                for (String type : new String[]{"DECIMAL(2,0)", "DECIMAL(4,1)", "DECIMAL(8,2)", "DECIMAL(16,3)", "DECIMAL(30,4)", "DECIMAL(60,6)"}) {
                    final String value = "{rnd_long(-8,9,2)::" + type + "}";
                    for (String frame : new String[]{"UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING", "2 PRECEDING AND 3 FOLLOWING"}) {
                        final String over = "PARTITION BY k ORDER BY x DESC ROWS ";
                        final String windows = " FROM draws WINDOW w AS (" + over + "BETWEEN " + frame + "), r AS (" + over + "UNBOUNDED PRECEDING) ORDER BY x";
                        for (String averageWindow : new String[]{"w", "r"}) {
                            assertWindowValuesOncePerRow("SELECT x,sum(" + value + ") OVER w s,avg(" + value + ",2) OVER " + averageWindow + " a" + windows, random);
                        }
                    }
                }
            } finally {
                sqlExecutionContext.setRandom(null);
                sqlExecutionContext.setQueryEngine(original);
            }
        });
    }

    @Test
    public void testWindowKernelRetainedSumsReadValuesInFrameOrder() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE txsum AS (SELECT x,x::TIMESTAMP ts,(x%3)::INT k FROM long_sequence(9)) TIMESTAMP(ts)");
            final QueryEngine saved = sqlExecutionContext.getQueryEngine();
            try {
                for (boolean descending : new boolean[]{false, true}) {
                    for (boolean whole : new boolean[]{true, false}) {
                        final String order = descending ? "x DESC" : "ts";
                        final String frame = whole ? "ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING"
                                : "ROWS BETWEEN 1 PRECEDING AND 2 FOLLOWING";
                        final String template = "SELECT x,sum({txid_current()}) OVER w a,sum({pg_catalog.txid_current()+0}) OVER w b FROM txsum"
                                + " WINDOW w AS (PARTITION BY k ORDER BY " + order + " " + frame + ") ORDER BY x";
                        final String sql = template.replaceAll("[{}]", "");
                        sqlExecutionContext.setQueryEngine(QueryEngine.LEGACY);
                        try (RecordCursorFactory factory = select(sql)) {
                            for (int open = 0; open < 2; open++) {
                                final long base = TxIDCurrentFunctionFactory.getTxID();
                                try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                                    final Record record = cursor.getRecord();
                                    for (int x = 1; x <= 9; x++) {
                                        Assert.assertTrue(sql, cursor.hasNext());
                                        Assert.assertEquals(sql, x, record.getLong(0));
                                        final int visit = descending ? 9 - x : x - 1;
                                        final long a;
                                        final long b;
                                        if (whole) {
                                            // Both calls visit this partition on three alternating draws, three input rows apart.
                                            a = 3 * (base + 2 * (visit % 3) + 1) + 18;
                                            b = a + 3;
                                        } else {
                                            // Each partition first reads three values, then rereads its last two for the shorter frame.
                                            final long start = base + 5 * (visit % 3);
                                            final boolean last = visit / 3 == 2;
                                            a = last ? 2 * start + 9 : 3 * start + 6;
                                            b = a + (last ? 2 : 3) * 15;
                                        }
                                        Assert.assertEquals(sql, (double) a, record.getDouble(1), 0);
                                        Assert.assertEquals(sql, (double) b, record.getDouble(2), 0);
                                    }
                                    Assert.assertFalse(sql, cursor.hasNext());
                                }
                                Assert.assertEquals(sql, whole ? 18 : 30, TxIDCurrentFunctionFactory.getTxID() - base);
                            }
                        }
                        assertWindowValuesOncePerRow(template, null);
                    }
                }
            } finally {
                sqlExecutionContext.setQueryEngine(saved);
            }
        });
    }

    @Test
    public void testWindowKernelRunningCaptureIndependentOrdersReportADemandedRow() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE peer_errors(ts TIMESTAMP,k INT,a VARCHAR,b VARCHAR,z INT) TIMESTAMP(ts)");
            final String query = "SELECT first_value(a::DECIMAL(18,0)) OVER f w1,z,ts,sum(b::DECIMAL(18,0)) OVER s w2,k FROM peer_errors "
                    + "WINDOW f AS (PARTITION BY k ORDER BY k DESC,ts ROWS UNBOUNDED PRECEDING),"
                    + "s AS (PARTITION BY k ORDER BY k,ts ROWS UNBOUNDED PRECEDING)";
            final QueryEngine initial = sqlExecutionContext.getQueryEngine();
            try {
                for (int failures = 1; failures <= 3; failures++) {
                    final boolean firstFails = (failures & 1) != 0;
                    final boolean sumFails = (failures & 2) != 0;
                    execute("TRUNCATE TABLE peer_errors");
                    execute("INSERT INTO peer_errors VALUES (1,1,'1','1',2),(2,2,'" + (firstFails ? "a_two" : "2") + "','"
                            + (sumFails ? "b_two" : "2") + "',1),(3,3,'" + (firstFails ? "a_three" : "3") + "','"
                            + (sumFails ? "b_three" : "3") + "',3)");
                    for (QueryEngine queryEngine : new QueryEngine[]{QueryEngine.LEGACY, QueryEngine.BATCH}) {
                        sqlExecutionContext.setQueryEngine(queryEngine);
                        try (RecordCursorFactory factory = select(query)) {
                            int firstPosition = -1;
                            for (int attempt = 0; attempt < 2; attempt++) {
                                final ImplicitCastException error = Assert.assertThrows(ImplicitCastException.class, () -> print(factory));
                                final int position = error.getPosition();
                                final boolean isFirst = position == query.indexOf("a::");
                                Assert.assertTrue(isFirst ? firstFails : sumFails);
                                Assert.assertEquals(query.indexOf(isFirst ? "a::" : "b::"), position);
                                final String two = "inconvertible value: `" + (isFirst ? "a_two" : "b_two") + "` [VARCHAR -> DECIMAL(18,0)]";
                                final String three = "inconvertible value: `" + (isFirst ? "a_three" : "b_three") + "` [VARCHAR -> DECIMAL(18,0)]";
                                final String message = error.getFlyweightMessage().toString();
                                if (queryEngine == QueryEngine.LEGACY) {
                                    Assert.assertEquals(isFirst ? three : two, message);
                                    Assert.assertTrue(attempt == 0 || firstPosition == position);
                                } else {
                                    // which of the values that fail the batch engine reports is open
                                    Assert.assertTrue(message, message.equals(two) || message.equals(three));
                                }
                                firstPosition = position;
                            }
                        }
                    }
                }
            } finally {
                sqlExecutionContext.setQueryEngine(initial);
            }
        });
    }

    @Test
    public void testWindowKernelRunningCaptureMultipleOrdersAcrossWorkers() throws Exception {
        runParallel(4, (engine, compiler, context) -> {
            engine.execute("""
                    CREATE TABLE captures AS (
                        SELECT x id, x::TIMESTAMP ts, ((x - 1) % 97)::INT k, x::DOUBLE d,
                            CASE WHEN x >= 5904 THEN x::VARCHAR ELSE 'skip'::VARCHAR END f,
                            CASE WHEN x BETWEEN 98 AND 194 THEN x::VARCHAR ELSE 'skip'::VARCHAR END n
                        FROM long_sequence(6000)
                    ) TIMESTAMP(ts) PARTITION BY DAY""", context);
            final String sql = "SELECT id,first_value(f::DECIMAL(38,0)) OVER backwards f,"
                    + "nth_value(n::DECIMAL(76,0),2) OVER delivered n,sum(d) OVER sorted s,avg(d) OVER sorted a"
                    + " FROM captures WINDOW backwards AS (PARTITION BY k ORDER BY id DESC ROWS UNBOUNDED PRECEDING),"
                    + "delivered AS (PARTITION BY k ORDER BY ts ROWS UNBOUNDED PRECEDING),"
                    + "sorted AS (PARTITION BY k ORDER BY id ROWS UNBOUNDED PRECEDING) ORDER BY id";
            TestUtils.assertContains(explainBatch(compiler, context, sql), "Cached Window");
            assertParallelMatchesLegacy(compiler, context, sql);
        });
    }

    @Test
    public void testWindowKernelRunningCaptureReadsASequenceOncePerRow() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE seq_win AS (SELECT x id,x::TIMESTAMP ts,CASE WHEN x <= 3 THEN 1 ELSE 2 END k"
                    + " FROM long_sequence(8)) TIMESTAMP(ts) PARTITION BY DAY");
            for (String order : new String[]{"ts", "id DESC"}) {
                final String template = "SELECT id,cast(first_value({timestamp_sequence(0,1)}) OVER w as LONG) f,"
                        + "cast(nth_value({timestamp_sequence(10,1)},2) OVER w as LONG) n"
                        + " FROM seq_win WINDOW w AS (PARTITION BY k ORDER BY " + order + " ROWS UNBOUNDED PRECEDING) ORDER BY id";
                assertWindowValuesOncePerRow(template, null);
            }
        });
    }

    @Test
    public void testWindowKernelRunningCaptureReportsAFailureOfAnySibling() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE lazy_pair(ts TIMESTAMP,k INT,a VARCHAR,b VARCHAR) TIMESTAMP(ts) PARTITION BY DAY");
            execute("INSERT INTO lazy_pair VALUES (1,1,'1','1'),(2,2,'first_input','sum_input'),(3,3,'later_first','3')");
            final String first = "first_value(a::DECIMAL(18,0)) OVER w f";
            final String sum = "sum(b::DECIMAL(18,0)) OVER w s";
            final QueryEngine initial = sqlExecutionContext.getQueryEngine();
            try {
                for (String order : new String[]{"ts", "k DESC, ts"}) {
                    for (String projections : new String[]{first + "," + sum, sum + "," + first}) {
                        final String sql = "SELECT " + projections + " FROM lazy_pair WINDOW w AS (PARTITION BY k ORDER BY " + order + " ROWS UNBOUNDED PRECEDING)";
                        for (QueryEngine queryEngine : new QueryEngine[]{QueryEngine.LEGACY, QueryEngine.BATCH}) {
                            sqlExecutionContext.setQueryEngine(queryEngine);
                            final String message = failure(sql);
                            // which of the values that fail is reported is open
                            Assert.assertTrue(sql + " fails with " + message, Stream.of("first_input", "later_first", "sum_input")
                                    .anyMatch(value -> message.equals("inconvertible value: `" + value + "` [VARCHAR -> DECIMAL(18,0)]")));
                        }
                    }
                }
            } finally {
                sqlExecutionContext.setQueryEngine(initial);
            }
        });
    }

    @Test
    public void testWindowKernelRunningCaptureReportsAFailureOfAnyWindow() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE error_orders(ts TIMESTAMP,k INT,a VARCHAR,b VARCHAR) TIMESTAMP(ts) PARTITION BY DAY");
            execute("INSERT INTO error_orders VALUES (1,1,'1','1'),(2,2,'forward_first','forward_sum'),(3,3,'reverse_first','reverse_sum')");
            final String first = "first_value(a::DECIMAL(18,0)) OVER f w1";
            final String sum = "sum(b::DECIMAL(18,0)) OVER s w2";
            final QueryEngine initial = sqlExecutionContext.getQueryEngine();
            try {
                for (String[] order : new String[][]{{"ts", "k DESC, ts"}, {"k DESC, ts", "ts"}, {"k DESC,ts", "k,ts"}}) {
                    final String windows = " FROM error_orders WINDOW f AS (PARTITION BY k ORDER BY " + order[0] + " ROWS UNBOUNDED PRECEDING),"
                            + "s AS (PARTITION BY k ORDER BY " + order[1] + " ROWS UNBOUNDED PRECEDING)";
                    for (String select : new String[]{first + "," + sum, sum + "," + first}) {
                        final String sql = "SELECT " + select + windows;
                        for (QueryEngine queryEngine : new QueryEngine[]{QueryEngine.LEGACY, QueryEngine.BATCH}) {
                            sqlExecutionContext.setQueryEngine(queryEngine);
                            final String message = failure(sql);
                            // which of the values that fail is reported is open
                            Assert.assertTrue(sql + " fails with " + message, Stream.of("forward_first", "forward_sum", "reverse_first", "reverse_sum")
                                    .anyMatch(value -> message.equals("inconvertible value: `" + value + "` [VARCHAR -> DECIMAL(18,0)]")));
                        }
                    }
                }
            } finally {
                sqlExecutionContext.setQueryEngine(initial);
            }
        });
    }

    @Test
    public void testWindowKernelRunningCaptureReportsOnlyTheDemandedRow() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE lazy_errors(ts TIMESTAMP,k INT,v VARCHAR) TIMESTAMP(ts) PARTITION BY DAY");
            execute("INSERT INTO lazy_errors VALUES (1,1,'ok_to_skip'),(2,1,'41'),(3,1,'also_skipped'),(4,2,'ok_to_skip'),(5,2,'required')");
            final String window = "SELECT nth_value(v::DECIMAL(38,0),2) OVER (PARTITION BY k ORDER BY ts ROWS UNBOUNDED PRECEDING) n FROM lazy_errors";
            final QueryEngine initial = sqlExecutionContext.getQueryEngine();
            try {
                int legacyPosition = -1;
                for (QueryEngine queryEngine : new QueryEngine[]{QueryEngine.LEGACY, QueryEngine.BATCH}) {
                    sqlExecutionContext.setQueryEngine(queryEngine);
                    try (RecordCursorFactory limited = select(window + " LIMIT 4")) {
                        TestUtils.assertEquals("n\n\n41\n41\n\n", print(limited));
                    }
                    try (RecordCursorFactory all = select(window)) {
                        for (int pass = 0; pass < 2; pass++) {
                            final ImplicitCastException error = Assert.assertThrows(ImplicitCastException.class, () -> print(all));
                            TestUtils.assertContains(error.getFlyweightMessage(), "required");
                            if (queryEngine == QueryEngine.LEGACY) {
                                legacyPosition = error.getPosition();
                            } else {
                                Assert.assertEquals(legacyPosition, error.getPosition());
                            }
                        }
                    }
                }
            } finally {
                sqlExecutionContext.setQueryEngine(initial);
            }
        });
    }

    @Test
    public void testWindowKernelRunningFirstReadsOnlyTheCapturedArgument() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE lazy_win(ts TIMESTAMP,k INT,v VARCHAR) TIMESTAMP(ts) PARTITION BY DAY");
            execute("INSERT INTO lazy_win VALUES (1,1,'11'),(2,2,'22'),(3,1,'bad'),(4,2,'bad'),(5,1,'bad')");
            final String sql = "SELECT first_value(v::DECIMAL(38,0)) OVER (PARTITION BY k ORDER BY ts ROWS UNBOUNDED PRECEDING) f FROM lazy_win";
            final String expected = "f\n11\n22\n11\n22\n11\n";
            final QueryEngine initial = sqlExecutionContext.getQueryEngine();
            try {
                for (QueryEngine queryEngine : new QueryEngine[]{QueryEngine.LEGACY, QueryEngine.BATCH}) {
                    sqlExecutionContext.setQueryEngine(queryEngine);
                    try (RecordCursorFactory factory = select(sql)) {
                        for (int pass = 0; pass < 2; pass++) {
                            final StringSink result = new StringSink();
                            try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                                CursorPrinter.println(cursor, factory.getMetadata(), result, true, false);
                            }
                            TestUtils.assertEquals(expected, result);
                        }
                    }
                }
            } finally {
                sqlExecutionContext.setQueryEngine(initial);
            }
        });
    }

    @Test
    public void testWindowKernelRunningOrdinalsReadTheSelectedSortedRow() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE lazy_ord AS (SELECT x id,((x-1)%3)::INT k,x::TIMESTAMP ts,"
                    + "CASE WHEN x BETWEEN 4 AND 6 THEN (100+x)::VARCHAR ELSE 'unused'::VARCHAR END n,"
                    + "CASE WHEN x <= 3 THEN NULL::VARCHAR WHEN x <= 6 THEN (900+x)::VARCHAR ELSE 'unused'::VARCHAR END f "
                    + "FROM long_sequence(5200)) TIMESTAMP(ts) PARTITION BY DAY");
            for (String order : new String[]{"ts", "id"}) {
                final String sql = "SELECT id,nth_value(n::DECIMAL(76,0),2) OVER w n,first_value(f::DECIMAL(38,0)) IGNORE NULLS OVER w f "
                        + "FROM lazy_ord WINDOW w AS (PARTITION BY k ORDER BY " + order + " ROWS UNBOUNDED PRECEDING) ORDER BY id";
                assertWindowKernelMatchesLegacy(sql);
            }
        });
    }

    @Test
    public void testWindowKernelRunningSumAndAverageKeepDistinctInputsAndWindows() throws Exception {
        assertMemoryLeak(() -> {
            execute("""
                    CREATE TABLE sums AS (
                        SELECT (x % 3)::INT k, (x % 5)::INT j, CASE WHEN x % 4 > 0 THEN x::DOUBLE END d,
                            (200 - x)::DOUBLE e, x::TIMESTAMP ts FROM long_sequence(61)
                    ) TIMESTAMP(ts) PARTITION BY DAY""");
            final String from = " FROM sums WINDOW w AS (PARTITION BY k ORDER BY ts ROWS UNBOUNDED PRECEDING)";
            assertWindowKernelMatchesLegacy("SELECT ts, sum(d) OVER w, avg(e) OVER w, avg(abs(d)) OVER w" + from);
            assertWindowKernelMatchesLegacy("SELECT ts, sum(d) OVER w, avg(d) OVER (PARTITION BY j ORDER BY ts ROWS UNBOUNDED PRECEDING)" + from);
            assertWindowKernelMatchesLegacy("SELECT ts, sum(d) OVER w, avg(d) OVER (PARTITION BY k ORDER BY ts ROWS 2 PRECEDING)" + from);
            assertWindowKernelMatchesLegacy("SELECT ts, sum(d) OVER w, avg(d) OVER (PARTITION BY k ORDER BY ts DESC ROWS UNBOUNDED PRECEDING)" + from);
        });
    }

    @Test
    public void testWindowKernelStopsAtTheFirstFailingKeyOrOperand() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE err AS (SELECT x,x::TIMESTAMP ts,CASE WHEN x=3 THEN 'bad_key' ELSE '1' END k,"
                    + "CASE WHEN x=3 THEN 'bad_value' ELSE '7' END v FROM long_sequence(7)) TIMESTAMP(ts)");
            final QueryEngine previous = sqlExecutionContext.getQueryEngine();
            try {
                for (String order : new String[]{"ts", "x DESC"}) {
                    final boolean delivered = order.equals("ts");
                    final int completed = delivered ? 2 : 4;
                    final String failedKey = " OVER (PARTITION BY k::DECIMAL(18,0) ORDER BY " + order + " ROWS UNBOUNDED PRECEDING)";
                    final String validKey = " OVER (PARTITION BY x%2 ORDER BY " + order + " ROWS UNBOUNDED PRECEDING)";
                    final String value = "CASE WHEN x=3 THEN v::DECIMAL(18,0)::LONG ELSE txid_current() END";
                    final String[] calls = {
                            "lag(txid_current(),1,txid_current())" + failedKey,
                            "sum(txid_current())" + failedKey,
                            "covar_pop(" + value + ",txid_current())" + validKey,
                            "covar_samp(txid_current()," + value + ")" + validKey
                    };
                    final int[] draws = {completed + 1, completed, completed * 2, completed * 2 + 1};
                    for (int i = 0; i < calls.length; i++) {
                        final String sql = "SELECT " + calls[i] + " FROM err";
                        sqlExecutionContext.setQueryEngine(QueryEngine.LEGACY);
                        try (RecordCursorFactory factory = select(sql)) {
                            for (int open = 0; open < 2; open++) {
                                final long base = TxIDCurrentFunctionFactory.getTxID();
                                try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                                    for (int row = 0; row < (delivered ? completed : 0); row++) {
                                        Assert.assertTrue(sql, cursor.hasNext());
                                    }
                                    final ImplicitCastException error = Assert.assertThrows(sql, ImplicitCastException.class, cursor::hasNext);
                                    TestUtils.assertContains(error.getFlyweightMessage(), i < 2 ? "bad_key" : "bad_value");
                                }
                                Assert.assertEquals(sql, draws[i], TxIDCurrentFunctionFactory.getTxID() - base);
                            }
                        }
                        sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
                        try (RecordCursorFactory factory = select(sql)) {
                            for (int open = 0; open < 2; open++) {
                                final long base = TxIDCurrentFunctionFactory.getTxID();
                                final ImplicitCastException error = Assert.assertThrows(sql, ImplicitCastException.class, () -> print(factory));
                                TestUtils.assertContains(error.getFlyweightMessage(), i < 2 ? "bad_key" : "bad_value");
                                // no volatile value is computed more than once per input row
                                Assert.assertTrue(sql, TxIDCurrentFunctionFactory.getTxID() - base <= 2 * 7);
                            }
                        }
                    }
                }
            } finally {
                sqlExecutionContext.setQueryEngine(previous);
            }
        });
    }

    @Test
    public void testWindowKernelSymbolResultsResolveThroughTablesOfTheirOwn() throws Exception {
        // the SYMBOL result of lag() or lead() resolves its keys through a table of its own, as legacy's function does,
        // so reading the column it takes, or another call over the column, does not overwrite the value it returned
        assertMemoryLeak(() -> {
            // a NOCACHE dictionary keeps one pair of value buffers per table
            execute("CREATE TABLE wn (ts TIMESTAMP, a SYMBOL NOCACHE) TIMESTAMP(ts) PARTITION BY DAY");
            execute("""
                    INSERT INTO wn VALUES ('2024-01-01T00:00:00', 'a1'), ('2024-01-01T01:00:00', 'b1'),
                    ('2024-01-01T02:00:00', 'a1'), ('2024-01-01T03:00:00', 'a1')""");
            for (String wrapper : new String[]{"trim(x)", "lower(x)", "concat(x, '')", "x::STRING"}) {
                final String sql = "SELECT ts FROM (SELECT ts, a, lag(a) OVER () x FROM wn) WHERE a = " + wrapper;
                assertWindowKernelMatchesLegacy(sql);
                assertBatch(sql, """
                        ts
                        2024-01-01T03:00:00.000000Z
                        """, "ts");
            }
            // a column whose values a function computes hands out no table of its own, so the result copies its values
            final String dynamic = """
                    SELECT ts, l1::VARCHAR l1, l2::VARCHAR l2, l1 = l2 eq, l1 = trim(l2) eq_trim FROM (
                    SELECT ts, lag(s, 1) OVER (ORDER BY ts) l1, lead(s, 2) OVER (ORDER BY ts) l2
                    FROM (SELECT timestamp_sequence(0, 1_000) ts, rnd_symbol(4, 4, 4, 0) s FROM long_sequence(8, 42, 42)))""";
            assertWindowKernelMatchesLegacy(dynamic);
            // the result of a lag() over a cast, which legacy's function evaluates, is a column the outer lag() takes
            execute("CREATE TABLE wv (id LONG, v VARCHAR)");
            execute("INSERT INTO wv VALUES (1, 'x'), (2, 'long value 0123456789'), (3, ' bb'), (4, 'bb'), (5, 'a')");
            assertWindowKernelMatchesLegacy("SELECT id, p, pp FROM (SELECT id, p, lag(p) OVER () pp FROM (SELECT id, lag(v::SYMBOL) OVER () p FROM wv)) "
                    + "WHERE p = trim(pp)");
            // a static table: the NULL that missing neighbors add is among the result's values
            createWindowKernelTable(2_000);
            assertWindowKernelMatchesLegacy("SELECT ly, count() c FROM (SELECT lag(y, 3) OVER (PARTITION BY k ORDER BY ts) ly FROM wk) ORDER BY ly");
            assertWindowKernelMatchesLegacy("SELECT w.id, w.ly, b.id bid FROM (SELECT id, lead(y) OVER (ORDER BY g, id) ly FROM wk WHERE id < 50) w "
                    + "JOIN (SELECT id, y FROM wk WHERE id < 50) b ON w.ly = b.y ORDER BY w.id, bid");
        });
    }

    @Test
    public void testWindowKernelVolatileArgumentsFollowRowAndProjectionOrder() throws Exception {
        runParallel(4, (engine, compiler, context) -> {
            engine.execute("CREATE TABLE txwin AS (SELECT x, x::TIMESTAMP ts, (x%3)::INT k FROM long_sequence(9)) TIMESTAMP(ts)", context);
            final String first = "first_value(txid_current()) OVER w f";
            final String nth = "nth_value(pg_catalog.txid_current(),2) OVER w n";
            final String lag = "lag(txid_current(),1,pg_catalog.txid_current()) OVER w p";
            final long nil = Numbers.LONG_NULL;
            // Transaction IDs relative to the start of the execution, in window order, on legacy. Each partition needs
            // FIRST once, NTH on its second row, and LAG's default once after reading its first current value.
            final long[][] forward = {
                    {1, nil, 3}, {4, nil, 6}, {7, nil, 9},
                    {1, 10, 2}, {4, 12, 5}, {7, 14, 8},
                    {1, 10, 11}, {4, 12, 13}, {7, 14, 15}
            };
            final long[][] reverse = {
                    {2, nil, 3}, {5, nil, 6}, {8, nil, 9},
                    {1, 11, 3}, {4, 13, 6}, {7, 15, 9},
                    {10, 11, 3}, {12, 13, 6}, {14, 15, 9}
            };
            for (boolean descending : new boolean[]{false, true}) {
                for (boolean lagFirst : new boolean[]{false, true}) {
                    final String sql = "SELECT x," + (lagFirst ? lag + "," + nth + "," + first : first + "," + nth + "," + lag)
                            + " FROM txwin WINDOW w AS (PARTITION BY k ORDER BY " + (descending ? "x DESC" : "ts")
                            + " ROWS UNBOUNDED PRECEDING) ORDER BY x";
                    final long[][] expected = lagFirst ? reverse : forward;
                    for (QueryEngine queryEngine : new QueryEngine[]{QueryEngine.LEGACY, QueryEngine.BATCH}) {
                        context.setQueryEngine(queryEngine);
                        final boolean isBatch = queryEngine == QueryEngine.BATCH;
                        try (RecordCursorFactory factory = compiler.compile(sql, context).getRecordCursorFactory()) {
                            for (int open = 0; open < 2; open++) {
                                final long base = TxIDCurrentFunctionFactory.getTxID();
                                try (RecordCursor cursor = factory.getCursor(context)) {
                                    final Record record = cursor.getRecord();
                                    for (int row = 0; row < expected.length; row++) {
                                        Assert.assertTrue(sql, cursor.hasNext());
                                        Assert.assertEquals(sql, row + 1, record.getLong(0));
                                        final int visit = descending ? expected.length - 1 - row : row;
                                        final long[] values = isBatch ? valuesOncePerRow(visit, descending, lagFirst) : expected[visit];
                                        for (int col = 0; col < values.length; col++) {
                                            Assert.assertEquals(sql, values[col] == nil ? nil : base + values[col], record.getLong(col + 1));
                                        }
                                    }
                                    Assert.assertFalse(sql, cursor.hasNext());
                                }
                                Assert.assertEquals(sql, isBatch ? 4 * 9 : 18, TxIDCurrentFunctionFactory.getTxID() - base);
                            }
                        }
                    }
                }
            }
        });
    }

    @Test
    public void testWindowKernelVolatileArgumentsStopAtConsumerAndFailure() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE txlimit AS (SELECT x, x::TIMESTAMP ts, (x%3)::INT k,"
                    + " CASE WHEN x = 2 THEN 'bad' ELSE '1' END v FROM long_sequence(9)) TIMESTAMP(ts)");
            final String lag = "lag(txid_current(),1,pg_catalog.txid_current()) OVER w p";
            final String first = "first_value(v::DECIMAL(18,0)) OVER w f";
            final String window = " FROM txlimit WINDOW w AS (PARTITION BY k ORDER BY ts ROWS UNBOUNDED PRECEDING)";
            final long[] previous = {2, 4, 6, 1, 3, 5, 7, 8, 9};
            final QueryEngine initial = sqlExecutionContext.getQueryEngine();
            try {
                sqlExecutionContext.setQueryEngine(QueryEngine.LEGACY);
                for (int limit : new int[]{0, 1, 4, 9}) {
                    try (RecordCursorFactory factory = select("SELECT " + lag + window + " LIMIT " + limit)) {
                        final long base = TxIDCurrentFunctionFactory.getTxID();
                        try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                            for (int row = 0; row < limit; row++) {
                                Assert.assertTrue(cursor.hasNext());
                                Assert.assertEquals(base + previous[row], cursor.getRecord().getLong(0));
                                Assert.assertEquals(row + 1 + Math.min(row + 1, 3), TxIDCurrentFunctionFactory.getTxID() - base);
                            }
                            Assert.assertFalse(cursor.hasNext());
                        }
                        Assert.assertEquals(limit + Math.min(limit, 3), TxIDCurrentFunctionFactory.getTxID() - base);
                    }
                }
                for (boolean lagFirst : new boolean[]{false, true}) {
                    final String sql = "SELECT " + (lagFirst ? lag + "," + first : first + "," + lag) + window;
                    try (RecordCursorFactory factory = select(sql)) {
                        final long base = TxIDCurrentFunctionFactory.getTxID();
                        try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                            Assert.assertTrue(cursor.hasNext());
                            Assert.assertEquals(2, TxIDCurrentFunctionFactory.getTxID() - base);
                            final ImplicitCastException error = Assert.assertThrows(ImplicitCastException.class, cursor::hasNext);
                            TestUtils.assertContains(error.getFlyweightMessage(), "bad");
                            Assert.assertEquals(lagFirst ? 4 : 2, TxIDCurrentFunctionFactory.getTxID() - base);
                        }
                    }
                }
                // the batch engine computes both values of an input row, of the rows that it reads, ahead of the window
                sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
                for (int limit : new int[]{0, 1, 4, 9}) {
                    try (RecordCursorFactory factory = select("SELECT " + lag + window + " LIMIT " + limit)) {
                        for (int open = 0; open < 2; open++) {
                            final long base = TxIDCurrentFunctionFactory.getTxID();
                            try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                                for (int row = 0; row < limit; row++) {
                                    Assert.assertTrue(cursor.hasNext());
                                    Assert.assertEquals(base + (row < 3 ? 2 * row + 2 : 2 * (row - 3) + 1), cursor.getRecord().getLong(0));
                                }
                                Assert.assertFalse(cursor.hasNext());
                            }
                            final long draws = TxIDCurrentFunctionFactory.getTxID() - base;
                            Assert.assertTrue(String.valueOf(draws), draws % 2 == 0 && draws >= 2 * limit && draws <= 2 * 9);
                        }
                    }
                }
                for (String calls : new String[]{lag + "," + first, first + "," + lag}) {
                    TestUtils.assertContains(failure("SELECT " + calls + window), "bad");
                }
            } finally {
                sqlExecutionContext.setQueryEngine(initial);
            }
        });
    }

    @Test
    public void testWindowKernelVolatileLeadVisitsBackwardAndSortedRows() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE txlead AS (SELECT x,x::TIMESTAMP ts,(x%3)::INT k FROM long_sequence(9)) TIMESTAMP(ts)");
            final QueryEngine initial = sqlExecutionContext.getQueryEngine();
            final String lead = "lead({txid_current()},1,{pg_catalog.txid_current()}) OVER w p";
            final String first = "first_value({txid_current()}) OVER w f";
            try {
                for (boolean descending : new boolean[]{false, true}) {
                    final String template = "SELECT x," + lead + (descending ? "" : "," + first)
                            + " FROM txlead WINDOW w AS (PARTITION BY k ORDER BY " + (descending ? "x DESC" : "ts")
                            + " ROWS UNBOUNDED PRECEDING) ORDER BY x";
                    final String sql = template.replaceAll("[{}]", "");
                    // On legacy, delivered FIRST captures three rows before the backward pass starts. LEAD reads the
                    // current argument before its default on each partition's last row.
                    final long[] sequence = descending ? new long[]{2, 4, 6, 1, 3, 5, 7, 8, 9}
                            : new long[]{12, 11, 10, 8, 6, 4, 9, 7, 5};
                    sqlExecutionContext.setQueryEngine(QueryEngine.LEGACY);
                    try (RecordCursorFactory factory = select(sql)) {
                        for (int open = 0; open < 2; open++) {
                            final long base = TxIDCurrentFunctionFactory.getTxID();
                            try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                                final Record record = cursor.getRecord();
                                for (int row = 0; row < sequence.length; row++) {
                                    Assert.assertTrue(sql, cursor.hasNext());
                                    Assert.assertEquals(sql, row + 1, record.getLong(0));
                                    Assert.assertEquals(sql, base + sequence[row], record.getLong(1));
                                    if (!descending) {
                                        Assert.assertEquals(sql, base + 1 + row % 3, record.getLong(2));
                                    }
                                }
                                Assert.assertFalse(sql, cursor.hasNext());
                            }
                            Assert.assertEquals(sql, descending ? 12 : 15, TxIDCurrentFunctionFactory.getTxID() - base);
                        }
                    }
                    assertWindowValuesOncePerRow(template, null);
                }
            } finally {
                sqlExecutionContext.setQueryEngine(initial);
            }
        });
    }

    @Test
    public void testWindowKernelVolatileOffsetsAndCachedTextPeersAcrossBatches() throws Exception {
        assertMemoryLeak(() -> {
            final int rows = 5503;
            execute("CREATE TABLE txpeers AS (SELECT x,x::TIMESTAMP ts,(x%17)::INT k,(x%3)::INT g,"
                    + " (CASE WHEN x%5=0 THEN null WHEN x%5=1 THEN '' WHEN x%5=2 THEN 'Ω' WHEN x%5=3 THEN '汉' ELSE 'aa' END)::VARCHAR label"
                    + " FROM long_sequence(" + rows + ")) TIMESTAMP(ts)");
            final QueryEngine initial = sqlExecutionContext.getQueryEngine();
            try {
                for (String order : new String[]{"label", "label DESC,g"}) {
                    for (String offset : new String[]{"lag", "lead"}) {
                        final String template = "SELECT x,rank() OVER w r,dense_rank() OVER w d," + offset
                                + "({txid_current()},2,{pg_catalog.txid_current()}) OVER w seq FROM txpeers"
                                + " WINDOW w AS (PARTITION BY k ORDER BY " + order + " ROWS UNBOUNDED PRECEDING) ORDER BY x";
                        final String sql = template.replaceAll("[{}]", "");
                        final long[] expected = new long[rows * 4];
                        sqlExecutionContext.setQueryEngine(QueryEngine.LEGACY);
                        try (RecordCursorFactory factory = select(sql)) {
                            for (int open = 0; open < 2; open++) {
                                final long base = TxIDCurrentFunctionFactory.getTxID();
                                try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                                    final Record record = cursor.getRecord();
                                    for (int row = 0; row < rows; row++) {
                                        Assert.assertTrue(sql, cursor.hasNext());
                                        for (int col = 0; col < 4; col++) {
                                            final long value = record.getLong(col) - (col == 3 ? base : 0);
                                            if (open == 0) {
                                                expected[row * 4 + col] = value;
                                            } else {
                                                Assert.assertEquals(sql, expected[row * 4 + col], value);
                                            }
                                        }
                                    }
                                    Assert.assertFalse(sql, cursor.hasNext());
                                }
                                Assert.assertEquals(sql, rows + 2 * 17, TxIDCurrentFunctionFactory.getTxID() - base);
                            }
                        }
                        assertWindowValuesOncePerRow(template, null);
                    }
                }
            } finally {
                sqlExecutionContext.setQueryEngine(initial);
            }
        });
    }

    @Test
    public void testWindowKernelWholeLastReadsOnlyTheSelectedInput() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE last_rows AS (SELECT x,x::TIMESTAMP ts,(x%3)::INT k FROM long_sequence(12)) TIMESTAMP(ts)");
            final QueryEngine original = sqlExecutionContext.getQueryEngine();
            try {
                for (boolean keyed : new boolean[]{false, true}) {
                    for (boolean descending : new boolean[]{false, true}) {
                        for (boolean ignoreNulls : new boolean[]{false, true}) {
                            final String sql = "SELECT x,last_value((CASE WHEN x IN (1,12) THEN NULL "
                                    + "WHEN x BETWEEN 5 AND 8 THEN 'unused_middle' ELSE x::STRING END)::DECIMAL(18,0)::LONG)"
                                    + (ignoreNulls ? " IGNORE NULLS" : "") + " OVER (" + (keyed ? "PARTITION BY k " : "")
                                    + "ORDER BY " + (descending ? "x DESC" : "ts")
                                    + " ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING) v FROM last_rows ORDER BY x";
                            for (QueryEngine mode : new QueryEngine[]{QueryEngine.LEGACY, QueryEngine.BATCH}) {
                                sqlExecutionContext.setQueryEngine(mode);
                                try (RecordCursorFactory factory = select(sql)) {
                                    for (int open = 0; open < 2; open++) {
                                        try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                                            final Record record = cursor.getRecord();
                                            for (int x = 1; x <= 12; x++) {
                                                final int end = descending ? (keyed ? 1 + (x - 1) % 3 : 1)
                                                        : (keyed ? 10 + (x - 1) % 3 : 12);
                                                long value = end;
                                                if (end == 1 || end == 12) {
                                                    final int step = keyed ? 3 : 1;
                                                    value = ignoreNulls ? (descending ? end + step : end - step) : Numbers.LONG_NULL;
                                                }
                                                Assert.assertTrue(sql, cursor.hasNext());
                                                Assert.assertEquals(sql, x, record.getLong(0));
                                                Assert.assertEquals(sql, value, record.getLong(1));
                                            }
                                            Assert.assertFalse(sql, cursor.hasNext());
                                        }
                                    }
                                }
                            }
                        }
                    }
                }
            } finally {
                sqlExecutionContext.setQueryEngine(original);
            }
        });
    }

    @Test
    public void testWindowKernelWholeOrdinalAndSumShareInputOrder() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE txord AS (SELECT x,x::TIMESTAMP ts,(x%3)::INT k FROM long_sequence(9)) TIMESTAMP(ts)");
            final QueryEngine original = sqlExecutionContext.getQueryEngine();
            try {
                for (boolean descending : new boolean[]{false, true}) {
                    final String order = descending ? "x DESC" : "ts";
                    final String template = "SELECT x,nth_value({txid_current()},2) OVER w v,sum({pg_catalog.txid_current()}) OVER w s"
                            + " FROM txord WINDOW w AS (PARTITION BY k ORDER BY " + order
                            + " ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING) ORDER BY x";
                    final String sql = template.replaceAll("[{}]", "");
                    sqlExecutionContext.setQueryEngine(QueryEngine.LEGACY);
                    try (RecordCursorFactory factory = select(sql)) {
                        for (int open = 0; open < 2; open++) {
                            final long first = TxIDCurrentFunctionFactory.getTxID();
                            try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                                final Record row = cursor.getRecord();
                                for (int x = 1; x <= 9; x++) {
                                    Assert.assertTrue(sql, cursor.hasNext());
                                    final int partition = (descending ? 9 - x : x - 1) % 3;
                                    // On legacy the first three visits feed only SUM. On the second visit NTH reads before SUM.
                                    Assert.assertEquals(sql, x, row.getLong(0));
                                    Assert.assertEquals(sql, first + 4 + 2 * partition, row.getLong(1));
                                    Assert.assertEquals(sql, 3 * first + 16 + 4 * partition, row.getDouble(2), 0);
                                }
                                Assert.assertFalse(sql, cursor.hasNext());
                            }
                            Assert.assertEquals(sql, 12, TxIDCurrentFunctionFactory.getTxID() - first);
                        }
                    }
                    assertWindowValuesOncePerRow(template, null);
                }
            } finally {
                sqlExecutionContext.setQueryEngine(original);
            }
        });
    }

    @Test
    public void testWindowKernelWrongResultShapesFollowPostgres() throws Exception {
        // design D4: where legacy returns wrong rows (Appendix A, W1-W3), the kernels return PostgreSQL's rows, computed
        // here by hand; legacy's rows differ on each shape
        assertMemoryLeak(() -> {
            execute("CREATE TABLE d4 (id INT, p SYMBOL, v LONG, d DOUBLE, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("""
                    INSERT INTO d4 VALUES
                    (1, 'a', 10, NULL, '2024-01-01T00:00:01'), (2, 'b', NULL, 2.0, '2024-01-01T00:00:02'),
                    (3, 'a', 30, 3.0, '2024-01-01T00:00:03'), (4, 'a', NULL, NULL, '2024-01-01T00:00:04'),
                    (5, 'b', 50, 5.0, '2024-01-01T00:00:05'), (6, 'a', 60, NULL, '2024-01-01T00:00:06')""");
            // W1: an unpartitioned RANGE frame over the whole result set holds every row (fixed in legacy as well)
            final String w1 = """
                    SELECT id, first_value(v) IGNORE NULLS OVER w fv, last_value(d) IGNORE NULLS OVER w ld, first_value(d) OVER w f,
                    last_value(v) OVER w l, nth_value(v, 2) OVER w n
                    FROM d4 WINDOW w AS (ORDER BY ts RANGE BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING)""";
            assertBatch(w1, """
                    id\tfv\tld\tf\tl\tn
                    1\t10\t5.0\tnull\t60\tnull
                    2\t10\t5.0\tnull\t60\tnull
                    3\t10\t5.0\tnull\t60\tnull
                    4\t10\t5.0\tnull\t60\tnull
                    5\t10\t5.0\tnull\t60\tnull
                    6\t10\t5.0\tnull\t60\tnull
                    """, null);
            assertWindowKernelMatchesLegacy(w1);
            // W2: an unpartitioned ROWS frame that ends two rows back holds no row for the first two rows
            assertWindowKernelFollowsPostgres("""
                    SELECT id, first_value(v) OVER w fv, first_value(d) OVER w fd, last_value(v) OVER w lv
                    FROM d4 WINDOW w AS (ORDER BY ts ROWS BETWEEN UNBOUNDED PRECEDING AND 2 PRECEDING)""", """
                    id\tfv\tfd\tlv
                    1\tnull\tnull\tnull
                    2\tnull\tnull\tnull
                    3\t10\tnull\t10
                    4\t10\tnull\tnull
                    5\t10\tnull\t30
                    6\t10\tnull\tnull
                    """);
            // W3: without ORDER BY every row of a partition is a peer, so the frame holds the partition but the current row
            assertWindowKernelFollowsPostgres("""
                    SELECT id, first_value(v) OVER w fv, last_value(v) OVER w lv, last_value(v) IGNORE NULLS OVER w li, nth_value(v, 2) OVER w n
                    FROM d4 WINDOW w AS (PARTITION BY p RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW EXCLUDE CURRENT ROW)""", """
                    id\tfv\tlv\tli\tn
                    1\t30\t60\t60\tnull
                    2\t50\t50\t50\tnull
                    3\t10\t60\t60\tnull
                    4\t10\t60\t60\t30
                    5\tnull\tnull\tnull\tnull
                    6\t10\tnull\t30\t30
                    """);
            assertWindowKernelFollowsPostgres("""
                    SELECT id, first_value(v) OVER w fv, last_value(d) OVER w ld, first_value(d) IGNORE NULLS OVER w fi
                    FROM d4 WINDOW w AS (RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW EXCLUDE CURRENT ROW)""", """
                    id\tfv\tld\tfi
                    1\tnull\tnull\t2.0
                    2\t10\tnull\t3.0
                    3\t10\tnull\t2.0
                    4\t10\tnull\t2.0
                    5\t10\tnull\t2.0
                    6\t10\t5.0\t2.0
                    """);
            // legacy now caches whole-partition IGNORE NULLS too, matching PostgreSQL
            final String wholePartitionIgnoreNulls = "SELECT id, last_value(d) IGNORE NULLS OVER (ORDER BY ts RANGE BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING) l FROM d4";
            assertBatch(wholePartitionIgnoreNulls, """
                    id\tl
                    1\t5.0
                    2\t5.0
                    3\t5.0
                    4\t5.0
                    5\t5.0
                    6\t5.0
                    """, null);
            assertWindowKernelMatchesLegacy(wholePartitionIgnoreNulls);
            Assert.assertEquals(wholePartitionIgnoreNulls, 1, windowKernelCachedWindows(wholePartitionIgnoreNulls, QueryEngine.BATCH));
            // legacy streams this shape alone, with wrong rows; its rows read the whole partition, so the batch
            // engine retains the rows
            final String[][] streamed = {
                    {"SELECT id, first_value(v) OVER (PARTITION BY p RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW EXCLUDE CURRENT ROW) f FROM d4", """
                            id\tf
                            1\t30
                            2\t50
                            3\t10
                            4\t10
                            5\tnull
                            6\t10
                            """}
            };
            for (String[] shape : streamed) {
                assertWindowKernelFollowsPostgres(shape[0], shape[1]);
                Assert.assertEquals(shape[0], 0, windowKernelCachedWindows(shape[0], QueryEngine.LEGACY));
                Assert.assertEquals(shape[0], 1, windowKernelCachedWindows(shape[0], QueryEngine.BATCH));
            }
        });
    }

    @Test
    public void testWindowLargeAcrossBatchesAndFramesMatchLegacy() throws Exception {
        assertMemoryLeak(() -> {
            createAllTypes(10_000, "DAY");
            // the sums of values of so few digits are exact, in whatever order an engine adds them
            execute("UPDATE all_types SET a_double = floor(a_double * 1_024) / 1_024");
            final String[] queries = {
                    "SELECT ts, a_int, row_number() OVER (PARTITION BY a_int ORDER BY ts) rn, sum(a_double) OVER (PARTITION BY a_int ORDER BY ts ROWS 3 PRECEDING) s, lag(a_long) OVER (PARTITION BY a_long ORDER BY ts) l FROM all_types",
                    "SELECT ts, a_int, rank() OVER (PARTITION BY a_int ORDER BY a_varchar) r, max(a_double) OVER (PARTITION BY a_long) m, lead(a_long) OVER (ORDER BY a_string, a_int DESC) ld FROM all_types",
                    "SELECT * FROM (SELECT ts, a_int, dense_rank() OVER (ORDER BY a_long DESC) dr, count(*) OVER (PARTITION BY a_symbol ORDER BY ts RANGE BETWEEN 10 MINUTE PRECEDING AND CURRENT ROW) c FROM all_types WHERE a_boolean) WHERE dr % 2 = 0"
            };
            for (String sql : queries) {
                assertBatchMatchesLegacy(sql, "ts");
            }
            sqlExecutionContext.changePageFrameSizes(100, 1_000);
            try {
                for (String sql : queries) {
                    assertBatchMatchesLegacy(sql, "ts");
                }
            } finally {
                sqlExecutionContext.restoreToDefaultPageFrameSizes();
            }
        });
    }

    @Test
    public void testWindowMomentProjectionsEqualThoseOfOtherColumns() throws Exception {
        assertMemoryLeak(() -> {
            final int rows = 65_536;
            execute("""
                    CREATE TABLE moments AS (
                        SELECT ts,k,d,d d2,d d3,d d4,e,e e2,e e3 FROM (
                            SELECT x::TIMESTAMP ts,(x % 8192)::INT k,
                                CASE WHEN (x / 8192) % 5 != 0 THEN 1e12 + (x % 19) * 0.125 END d,
                                CASE WHEN x % 7 != 0 THEN -2e12 + (x % 23) * 0.25 END e FROM long_sequence(65536)
                        )
                    ) TIMESTAMP(ts) PARTITION BY DAY""");
            final String window = " WINDOW w AS (PARTITION BY k ORDER BY ts ROWS UNBOUNDED PRECEDING)";
            final String shared = "SELECT var_pop(d) OVER w m1,stddev_samp(d) OVER w m2,var_samp(d) OVER w m3,stddev_pop(d) OVER w m4, "
                    + "covar_samp(d,e) OVER w m5,corr(d,e) OVER w m6,covar_pop(d,e) OVER w m7 FROM moments";
            final String independent = "SELECT var_pop(d) OVER w m1,stddev_samp(d2) OVER w m2,var_samp(d3) OVER w m3,stddev_pop(d4) OVER w m4, "
                    + "covar_samp(d,e) OVER w m5,corr(d,e2) OVER w m6,covar_pop(d,e3) OVER w m7 FROM moments";
            assertWindowKernelMatchesLegacy(shared + " WHERE k < 3" + window);
            // the pair order selects which columns supply the X and Y moments
            assertWindowKernelMatchesLegacy("SELECT var_pop(d) OVER w v,stddev_samp(e) OVER w sd,ksum(d) OVER w k, "
                    + "covar_pop(d,e) OVER w c,corr(d,d) OVER w r,covar_samp(e,d) OVER w reverse FROM moments WHERE k < 3" + window);
            final long[] bits = new long[7 * rows];
            final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            try {
                for (boolean shares : new boolean[]{false, true}) {
                    try (RecordCursorFactory factory = select((shares ? shared : independent) + window)) {
                        try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                            final Record record = cursor.getRecord();
                            int index = 0;
                            while (cursor.hasNext()) {
                                for (int col = 0; col < 7; col++) {
                                    final long raw = Double.doubleToRawLongBits(record.getDouble(col));
                                    if (shares) {
                                        Assert.assertEquals(bits[index++], raw);
                                    } else {
                                        bits[index++] = raw;
                                    }
                                }
                            }
                            Assert.assertEquals(bits.length, index);
                        }
                    }
                }
            } finally {
                sqlExecutionContext.setQueryEngine(previousEngine);
            }
        });
    }

    @Test
    public void testWindowNullsTiesAndPeers() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE w (ts TIMESTAMP, g SYMBOL, x LONG, d DOUBLE) TIMESTAMP(ts) PARTITION BY DAY");
            execute("""
                    INSERT INTO w VALUES
                    ('2024-01-01T00:00:00.000000Z', 'a', 1, 1.0),
                    ('2024-01-01T00:00:00.000000Z', 'a', NULL, NULL),
                    ('2024-01-01T01:00:00.000000Z', 'b', 2, NULL),
                    ('2024-01-01T01:00:00.000000Z', 'a', 2, 2.0),
                    ('2024-01-01T02:00:00.000000Z', 'a', NULL, 3.0),
                    ('2024-01-03T03:00:00.000000Z', 'b', 5, 5.0)
                    """);
            // a frame that ends at the current row ends at that row, not at its last peer
            assertBatch(
                    """
                            SELECT ts, g, x, row_number() OVER (PARTITION BY g ORDER BY ts) rn, rank() OVER (ORDER BY ts) r,
                            dense_rank() OVER (ORDER BY ts) dr, sum(x) OVER (PARTITION BY g ORDER BY ts) s,
                            lag(x) OVER (PARTITION BY g ORDER BY ts) l
                            FROM w
                            """,
                    """
                            ts\tg\tx\trn\tr\tdr\ts\tl
                            2024-01-01T00:00:00.000000Z\ta\t1\t1\t1\t1\t1.0\tnull
                            2024-01-01T00:00:00.000000Z\ta\tnull\t2\t1\t1\t1.0\t1
                            2024-01-01T01:00:00.000000Z\tb\t2\t1\t3\t2\t2.0\tnull
                            2024-01-01T01:00:00.000000Z\ta\t2\t3\t3\t2\t3.0\tnull
                            2024-01-01T02:00:00.000000Z\ta\tnull\t4\t5\t3\t3.0\t2
                            2024-01-03T03:00:00.000000Z\tb\t5\t2\t6\t4\t7.0\t2
                            """,
                    "ts"
            );
            // NULL ranks first ascending and last descending; ties keep input order
            assertBatch(
                    """
                            SELECT x, rank() OVER (ORDER BY x) r, dense_rank() OVER (ORDER BY x) dr, row_number() OVER (ORDER BY x DESC) rn,
                            rank() OVER (ORDER BY x DESC) rd, count(*) OVER (PARTITION BY x) c
                            FROM w
                            """,
                    """
                            x\tr\tdr\trn\trd\tc
                            1\t3\t2\t4\t4\t1
                            null\t1\t1\t5\t5\t2
                            2\t4\t3\t2\t2\t2
                            2\t4\t3\t3\t2\t2
                            null\t1\t1\t6\t5\t2
                            5\t6\t4\t1\t1\t1
                            """,
                    null
            );
            assertBatch(
                    """
                            SELECT ts, d, avg(d) OVER (ORDER BY ts ROWS BETWEEN 1 PRECEDING AND CURRENT ROW) a,
                            first_value(d) OVER (PARTITION BY g ORDER BY ts) f, first_value(d) IGNORE NULLS OVER (PARTITION BY g ORDER BY ts) fi,
                            max(d) OVER (PARTITION BY g) m, sum(d) OVER (ORDER BY ts RANGE BETWEEN 1 HOUR PRECEDING AND CURRENT ROW) rs
                            FROM w
                            """,
                    """
                            ts\td\ta\tf\tfi\tm\trs
                            2024-01-01T00:00:00.000000Z\t1.0\t1.0\t1.0\t1.0\t3.0\t1.0
                            2024-01-01T00:00:00.000000Z\tnull\t1.0\t1.0\t1.0\t3.0\t1.0
                            2024-01-01T01:00:00.000000Z\tnull\tnull\tnull\tnull\t5.0\t1.0
                            2024-01-01T01:00:00.000000Z\t2.0\t2.0\t1.0\t1.0\t3.0\t3.0
                            2024-01-01T02:00:00.000000Z\t3.0\t2.5\t1.0\t1.0\t3.0\t5.0
                            2024-01-03T03:00:00.000000Z\t5.0\t4.0\tnull\t5.0\t5.0\t5.0
                            """,
                    "ts"
            );
            // a filter that leaves partition b alone, and one that leaves nothing
            assertBatch(
                    "SELECT g, x, sum(x) OVER (PARTITION BY g) s, row_number() OVER (PARTITION BY g ORDER BY x DESC) rn FROM w WHERE g = 'b'",
                    "g\tx\ts\trn\nb\t2\t7.0\t2\nb\t5\t7.0\t1\n",
                    null
            );
        });
    }

    @Test
    public void testWindowOrderExploitationSharedSortAndParallelSubsampleDesc() throws Exception {
        runParallel(4, (engine, compiler, context) -> {
            engine.execute("""
                    CREATE TABLE t AS (
                        SELECT
                            x id,
                            (x % 7)::INT k,
                            ((x - 1) / 4)::INT g,
                            CASE WHEN x % 11 = 0 THEN NULL ELSE ((x * 37) % 100)::INT END v,
                            CASE WHEN x % 13 = 0 THEN NULL ELSE (x % 5)::DOUBLE END d,
                            CASE WHEN x % 9 = 0 THEN NULL ELSE concat('s', (x % 17))::VARCHAR END s,
                            (((x - 1) / 3) * 1_000_000L)::TIMESTAMP ts
                        FROM long_sequence(10_000)
                    ) TIMESTAMP(ts) PARTITION BY HOUR""", context);

            // T213(a): ORDER BY ts DESC over ts ASC without sorting, preserving ties in input order
            assertParallelMatchesLegacy(compiler, context, """
                    SELECT id, ts,
                        row_number() OVER (ORDER BY ts DESC) rn,
                        rank() OVER (ORDER BY ts DESC) rk,
                        dense_rank() OVER (ORDER BY ts DESC) dr,
                        lag(id) OVER (ORDER BY ts DESC) lg,
                        lead(id) OVER (ORDER BY ts DESC) ld,
                        first_value(id) OVER (ORDER BY ts DESC) fv,
                        sum(d) OVER (ORDER BY ts DESC ROWS BETWEEN 3 PRECEDING AND 1 FOLLOWING) s_rows
                    FROM t""");
            assertParallelMatchesLegacy(compiler, context, """
                    SELECT id, k, ts,
                        row_number() OVER (PARTITION BY k ORDER BY ts DESC) rn,
                        rank() OVER (PARTITION BY k ORDER BY ts DESC) rk,
                        sum(d) OVER (PARTITION BY k ORDER BY ts DESC ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) s
                    FROM t""");

            // T213(b): prefix-delivered multi-key orders (forward +1, reverse -1, general +2 and -2 over SortPlan)
            assertParallelMatchesLegacy(compiler, context, """
                    SELECT id, ts, v, s,
                        row_number() OVER (ORDER BY ts, v) rn_asc,
                        rank() OVER (ORDER BY ts, v) rk_asc,
                        row_number() OVER (ORDER BY ts DESC, v DESC) rn_desc,
                        row_number() OVER (ORDER BY ts, s) rn_var,
                        row_number() OVER (PARTITION BY k ORDER BY ts, v) rn_part,
                        row_number() OVER (PARTITION BY k ORDER BY ts DESC, v) rn_part_desc
                    FROM t""");
            assertParallelMatchesLegacy(compiler, context, """
                    SELECT id, g, k, v,
                        row_number() OVER (ORDER BY g, k, v) rn_fwd,
                        rank() OVER (ORDER BY g, k, v) rk_fwd,
                        row_number() OVER (ORDER BY g DESC, k DESC, v) rn_rev
                    FROM (SELECT id, g, k, v FROM t ORDER BY g, k)""");

            // T213(c): shared sort for tie-insensitive guest (v) sharing host (v, id)
            assertParallelMatchesLegacy(compiler, context, """
                    SELECT id, v,
                        rank() OVER (ORDER BY v) rk_v,
                        dense_rank() OVER (ORDER BY v) dr_v,
                        sum(d) OVER (ORDER BY v RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) sr_v,
                        row_number() OVER (ORDER BY v, id DESC) rn_vid
                    FROM t""");
            assertParallelMatchesLegacy(compiler, context, """
                    SELECT id, k, v,
                        rank() OVER (PARTITION BY k ORDER BY v) rk_v,
                        sum(d) OVER (PARTITION BY k ORDER BY v RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) sr_v,
                        row_number() OVER (PARTITION BY k ORDER BY v, id DESC) rn_vid
                    FROM t""");
            // Tie-order-sensitive calls over (v) MUST NOT share (v, id DESC) because ties on v must keep input order
            assertParallelMatchesLegacy(compiler, context, """
                    SELECT id, v,
                        row_number() OVER (ORDER BY v) rn_v,
                        first_value(id) OVER (ORDER BY v) fv_v,
                        lag(id) OVER (ORDER BY v) lg_v,
                        sum(d) OVER (ORDER BY v ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) sr_rows,
                        row_number() OVER (ORDER BY v, id DESC) rn_vid
                    FROM t""");

            // T213 + parallel drivers: SUBSAMPLE over ORDER BY ts DESC executes in parallel and matches LEGACY
            for (String method : new String[]{"minmax(d, 40)", "lttb(d, 40)", "sdt(d, 0.5)"}) {
                final String sub = "SELECT ts, d FROM (SELECT ts, d FROM t ORDER BY ts DESC) SUBSAMPLE " + method;
                assertParallelMatchesLegacy(compiler, context, sub);
            }
            // Verify EXPLAIN shows multi-driver execution on SUBSAMPLE over ORDER BY ts DESC
            final String explain = printRows(compiler, context,
                    "EXPLAIN SELECT ts, d FROM (SELECT ts, d FROM t ORDER BY ts DESC) SUBSAMPLE lttb(d, 40)",
                    QueryEngine.BATCH);
            Assert.assertTrue("expected parallel Cached Window in EXPLAIN:\n" + explain,
                    explain.contains("Cached Window") && explain.contains("|       4 |"));
        });
    }

    @Test
    public void testWindowOrderedSumAndAverageOfOneAndOfTwoColumns() throws Exception {
        assertMemoryLeak(() -> {
            execute("""
                    CREATE TABLE sums AS (
                        SELECT ts, k, d, d e FROM (
                            SELECT x::TIMESTAMP ts, (x % 7)::INT k, CASE x % 5
                                WHEN 0 THEN NULL::DOUBLE WHEN 1 THEN 1e16 WHEN 2 THEN -1e16 ELSE 0.125 END d
                            FROM long_sequence(8193)
                        )
                    ) TIMESTAMP(ts) PARTITION BY DAY""");
            final String prefix = "SELECT ts, d, e, sum(d) OVER w s, avg(";
            final String suffix = ") OVER w a FROM sums WINDOW w AS (PARTITION BY k ORDER BY e, ts DESC ROWS UNBOUNDED PRECEDING)";
            final String shared = prefix + "d" + suffix;
            Assert.assertEquals(1, windowKernelCachedWindows(shared, QueryEngine.BATCH));
            assertWindowKernelMatchesLegacy(shared);
            assertWindowKernelMatchesLegacy(prefix + "e" + suffix);
        });
    }

    @Test
    public void testWindowOrdersUseOriginalOrdinalsAndSeparateCollidingKeys() throws Exception {
        runParallel(4, (engine, compiler, context) -> {
            engine.execute("create table ordinals (id int, x int, k string, t int)", context);
            engine.execute("insert into ordinals values (1,30,'A',1),(2,10,'B',1),(3,20,'A',2)", context);
            final String orders = "select id, row_number() over(order by id) a, row_number() over(order by x) b from ordinals order by id";
            final String partitions = "select id, k, row_number() over(partition by k order by t) a, "
                    + "row_number() over(partition by k order by t desc) b from ordinals order by id limit 3";
            Assert.assertEquals(Hash.hashLong64('A') & 3, Hash.hashLong64('B') & 3);
            final StringSink sink = new StringSink();
            for (QueryEngine queryEngine : QueryEngine.values()) {
                context.setQueryEngine(queryEngine);
                sink.clear();
                TestUtils.printSql(compiler, context, orders, sink);
                TestUtils.assertEquals("id\ta\tb\n1\t1\t3\n2\t2\t1\n3\t3\t2\n", sink);
            }
            for (int round = 0; round < 2; round++) {
                for (QueryEngine queryEngine : QueryEngine.values()) {
                    context.setQueryEngine(queryEngine);
                    sink.clear();
                    TestUtils.printSql(compiler, context, partitions, sink);
                    TestUtils.assertEquals("id\tk\ta\tb\n1\tA\t1\t2\n2\tB\t1\t1\n3\tA\t2\t1\n", sink);
                }
                if (round == 0) {
                    engine.execute("insert into ordinals select (x+3)::int, x::int, 'C', x::int from long_sequence(2048)", context);
                }
            }
        });
    }

    @Test
    public void testWindowOverAndUnderOtherOperatorsMatchLegacy() throws Exception {
        assertMemoryLeak(() -> {
            createAllTypes(10_000, "DAY");
            for (String sql : new String[]{
                    "SELECT * FROM (SELECT ts, a_int, rank() OVER (ORDER BY a_double) r FROM all_types) WHERE r > 9_000",
                    "SELECT ts, a_int, lag(a_int) OVER (ORDER BY ts) l FROM all_types LIMIT 10",
                    "SELECT ts, a_int, lag(a_int) OVER (ORDER BY ts) l FROM all_types LIMIT -10",
                    "SELECT ts, a_int, lag(a_int) OVER (ORDER BY ts) l FROM all_types LIMIT 3_000, 3_010",
                    "SELECT ts, a_int, rank() OVER (ORDER BY a_varchar) r FROM all_types LIMIT -5",
                    "SELECT ts, rn, row_number() OVER (ORDER BY rn DESC, ts) rn2 FROM (SELECT ts, row_number() OVER (PARTITION BY a_boolean ORDER BY a_int) rn FROM all_types)",
                    "WITH r AS (SELECT ts, a_int, a_symbol, dense_rank() OVER (PARTITION BY a_symbol ORDER BY a_int) dr FROM all_types) SELECT * FROM r WHERE dr = 1",
                    "SELECT ts, a_int, row_number() OVER (ORDER BY ts) rn FROM all_types WHERE a_int > 0 ORDER BY ts",
                    "SELECT ts, a_int, sum(a_int) OVER (ORDER BY ts RANGE BETWEEN 1 HOUR PRECEDING AND CURRENT ROW) s FROM all_types WHERE ts IN '2024-01-02'"
            }) {
                assertBatchMatchesLegacy(sql, "ts");
            }
            for (String sql : new String[]{
                    "SELECT a_int + 1 AS b, a_varchar, row_number() OVER (PARTITION BY a_symbol ORDER BY ts) rn FROM all_types WHERE a_long > 0",
                    "SELECT ts, a_int, sum(a_long) OVER (PARTITION BY a_symbol ORDER BY ts ROWS 2 PRECEDING) s FROM all_types ORDER BY s DESC, ts LIMIT 25",
                    "SELECT a_symbol, c, sum(c) OVER (ORDER BY a_symbol) s, rank() OVER (ORDER BY c DESC) r FROM (SELECT a_symbol, count() c FROM all_types ORDER BY a_symbol)",
                    "SELECT ts, a_int, row_number() OVER (ORDER BY ts) rn FROM (SELECT * FROM all_types ORDER BY a_int, ts) WHERE a_boolean"
            }) {
                assertBatchMatchesLegacy(sql, null);
            }
            assertBatchMatchesLegacyUnordered("SELECT a_symbol, max(rn) m, count() c FROM (SELECT a_symbol, row_number() OVER (PARTITION BY a_symbol ORDER BY ts) rn FROM all_types)");
        });
    }

    @Test
    public void testWindowParallelMatchesLegacy() throws Exception {
        runParallel(4, (engine, compiler, context) -> {
            engine.execute(allTypesTable(20_000, "HOUR"), context);
            engine.execute("ALTER TABLE all_types CONVERT PARTITION TO PARQUET WHERE ts < '2024-01-01T10'", context);
            assertParallelMatchesLegacy(compiler, context, "SELECT ts, a_int, row_number() OVER (PARTITION BY a_symbol ORDER BY ts) rn, sum(a_double) OVER (ORDER BY ts ROWS 5 PRECEDING) s FROM all_types WHERE a_long > 0");
            assertParallelMatchesLegacy(compiler, context, "SELECT ts, a_varchar, rank() OVER (PARTITION BY a_symbol ORDER BY a_varchar DESC) r, lead(a_long) OVER (ORDER BY a_int) ld FROM all_types WHERE a_boolean");
            context.changePageFrameSizes(100, 1_000);
            assertParallelMatchesLegacy(compiler, context, "SELECT ts, a_int, max(a_double) OVER (PARTITION BY a_int % 10) m, lag(a_symbol) OVER (ORDER BY ts) l FROM all_types");
        });
    }

    @Test
    public void testWindowPassingScanRowsMatchesLegacyUnderItsConsumers() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE wn AS (SELECT x id, (x % 7)::INT k, x * 3 v, (x * 1_000_000)::TIMESTAMP ts FROM long_sequence(10_000)) TIMESTAMP(ts) PARTITION BY HOUR BYPASS WAL");
            execute("CREATE TABLE wr AS (SELECT * FROM wn) TIMESTAMP(ts) PARTITION BY HOUR BYPASS WAL");
            // the window reads k and v and passes id and ts on, which a scan of mapped pages keeps by its scan row ids, so
            // its batches carry them; the window's rows carry no row id, which no consumer above it reads
            final String window = "(SELECT id, k, ts, sum(v) OVER (PARTITION BY k) w FROM wn)";
            for (String sql : new String[]{
                    "SELECT * FROM " + window + " ORDER BY w DESC, id LIMIT 20",
                    "SELECT k, first(id) f, last(id) l, count() c FROM " + window + " GROUP BY k ORDER BY k",
                    "SELECT id, w, sum(w) OVER (PARTITION BY k ORDER BY id ROWS 2 PRECEDING) s FROM " + window,
                    "SELECT * FROM " + window + " LATEST ON ts PARTITION BY k",
                    "SELECT a.id, b.w FROM wn a JOIN " + window + " b ON a.id = b.id WHERE a.k = 3"
            }) {
                assertBatchMatchesLegacy(sql);
            }
            // an UPDATE reads the row ids of its own table, which a window in its FROM leaves as they are
            final String set = " SET v = s.w FROM (SELECT id, max(v) OVER (PARTITION BY k) w FROM wn) s WHERE {t}.id = s.id AND s.id % 3 = 0";
            final long expected = update("UPDATE wr" + set.replace("{t}", "wr"));
            final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            try {
                Assert.assertEquals(expected, update("UPDATE wn" + set.replace("{t}", "wn")));
            } finally {
                sqlExecutionContext.setQueryEngine(previousEngine);
            }
            Assert.assertEquals(3_333, expected);
            assertQuery("SELECT count() FROM wn JOIN wr ON (id) WHERE wn.v != wr.v").noLeakCheck().expectSize().noRandomAccess().returns("count\n0\n");
        });
    }

    @Test
    public void testWindowPlan() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t (ts TIMESTAMP, a INT, s SYMBOL) TIMESTAMP(ts) PARTITION BY DAY");
            assertExplain("SELECT ts, a, row_number() OVER (PARTITION BY s ORDER BY ts) rn, sum(a) OVER (PARTITION BY s ORDER BY ts) total FROM t WHERE a > 0", """
                    -----------------------------------------
                    | Id | Operation      | Table | Workers |
                    -----------------------------------------
                    |  0 | Projection     |       |       1 |
                    |  1 | └─Window       |       |       1 |
                    |* 2 |   └─Table Scan | t     |       1 |
                    -----------------------------------------
                    
                      0 - columns: [ts, a, rn, total]
                      1 - functions: [row_number() AS rn, sum(a) AS total]
                          partition by: [s]
                          order by: [ts]
                          frame: range between unbounded preceding and current row
                      2 - filter: a > 0
                          read after filter: ts, s
                    
                    Note
                      - output ordered by ts
                    """);
            assertExplain("""
                    SELECT a, lag(a) IGNORE NULLS OVER (ORDER BY ts DESC) l, rank() OVER (ORDER BY a DESC, ts) r,
                    avg(a) OVER (ORDER BY a DESC, ts ROWS BETWEEN 3 PRECEDING AND 1 PRECEDING EXCLUDE CURRENT ROW) av,
                    dense_rank() OVER (PARTITION BY s, a % 2 ORDER BY a DESC, ts) dr, max(a) OVER (PARTITION BY s, a % 2) m
                    FROM t
                    """, """
                    ------------------------------------------
                    | Id | Operation       | Table | Workers |
                    ------------------------------------------
                    |  0 | Projection      |       |       1 |
                    |  1 | └─Cached Window |       |       1 |
                    |  2 |   └─Table Scan  | t     |       1 |
                    ------------------------------------------
                    
                      0 - columns: [a, l, r, av, dr, m]
                      1 - functions: [lag(a) ignore nulls AS l]
                          order by: [ts desc]
                          frame: range between unbounded preceding and current row
                          functions: [rank() AS r]
                          order by: [a desc, ts]
                          frame: range between unbounded preceding and current row
                          functions: [avg(a) AS av]
                          order by: [a desc, ts]
                          frame: rows between 3 preceding and 1 preceding exclude current row
                          functions: [dense_rank() AS dr]
                          partition by: [s, a % 2]
                          order by: [a desc, ts]
                          frame: range between unbounded preceding and current row
                          functions: [max(a) AS m]
                          partition by: [s, a % 2]
                          frame: range between unbounded preceding and current row
                    """);
            // a call of the current row alone reads the rows in any order, here in that of the other call and of the result
            assertExplain("SELECT ts, last_value(a) OVER w c, lag(a) OVER w l FROM t WINDOW w AS (PARTITION BY s ORDER BY ts DESC) ORDER BY ts DESC", """
                    -----------------------------------------
                    | Id | Operation      | Table | Workers |
                    -----------------------------------------
                    |  0 | Projection     |       |       1 |
                    |  1 | └─Window       |       |       1 |
                    |  2 |   └─Table Scan | t     |       1 |
                    -----------------------------------------
                    
                      0 - columns: [ts, c, l]
                      1 - functions: [last_value(a) AS c, lag(a) AS l]
                          partition by: [s]
                          order by: [ts desc]
                          frame: range between unbounded preceding and current row
                      2 - order: ts desc
                    
                    Note
                      - output ordered by ts desc
                    """);
        });
    }

    @Test
    public void testWindowReadsDirectNumericGetterFromBothTextTypes() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE window_text AS (SELECT x id, x::STRING s, x::VARCHAR v, x::TIMESTAMP ts FROM long_sequence(32)) TIMESTAMP(ts)");
            for (String column : new String[]{"s", "v"}) {
                assertBatchMatchesLegacy("SELECT id, avg(" + column + ") OVER (ORDER BY ts ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW)"
                        + " FROM window_text ORDER BY id");
            }
        });
    }

    @Test
    public void testWindowReportsTheRowsOfItsInput() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE ws AS (SELECT x::TIMESTAMP ts, x % 3 k, x v FROM long_sequence(3_000)) TIMESTAMP(ts) PARTITION BY DAY");
            for (String sql : new String[]{
                    "SELECT ts, row_number() OVER (PARTITION BY k ORDER BY ts) rn, sum(v) OVER (ORDER BY ts ROWS 2 PRECEDING) s FROM ws",
                    "SELECT ts, rank() OVER (ORDER BY v DESC) r, avg(v) OVER (PARTITION BY k ORDER BY ts ROWS BETWEEN 1 PRECEDING AND 2 FOLLOWING) a FROM ws"
            }) {
                for (QueryEngine queryEngine : new QueryEngine[]{QueryEngine.LEGACY, QueryEngine.BATCH}) {
                    final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
                    sqlExecutionContext.setQueryEngine(queryEngine);
                    try (RecordCursorFactory factory = select(sql); RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                        // the legacy cursor of a retained window knows its rows once it has read its input
                        if (queryEngine == QueryEngine.BATCH || !sql.contains("rank")) {
                            Assert.assertEquals(sql, 3_000, cursor.size());
                        }
                        long rows = 0;
                        while (cursor.hasNext()) {
                            rows++;
                        }
                        Assert.assertEquals(3_000, rows);
                        Assert.assertEquals(sql, 3_000, cursor.size());
                    } finally {
                        sqlExecutionContext.setQueryEngine(previousEngine);
                    }
                }
            }
        });
    }

    @Test
    public void testWindowResumesAfterWalWaitsWithItsWorkIntact() throws Exception {
        // the test counts the polls that wait, to which the waits of asynchronous reads would add
        readOnTheDriver();
        assertMemoryLeak(() -> {
            execute("CREATE TABLE waiting (ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("CREATE TABLE w AS (SELECT x::TIMESTAMP ts, x v, x % 10 k FROM long_sequence(5_000)) TIMESTAMP(ts) PARTITION BY DAY");
            final String[] windows = {
                    // streamed
                    "sum($value) OVER (ORDER BY ts ROWS 2 PRECEDING) s, lag($value, 2) OVER (ORDER BY ts) l, row_number() OVER (ORDER BY ts) rn",
                    // retained and sorted, a function of one and one of two passes
                    "sum($value) OVER (PARTITION BY k % 3 ORDER BY v DESC ROWS 2 PRECEDING) s, max($value) OVER (PARTITION BY k % 2) m, rank() OVER (ORDER BY k) r",
                    // streamed, the second function of a row waits: lag() reads its default for the first two rows
                    "sum(v) OVER (ORDER BY ts ROWS 2 PRECEDING) s, lag(v, 2, $value) OVER (ORDER BY ts) l"
            };
            // suspends at the first row, inside the first batch, at its last row, at the first row of the next and at the last row
            final int[][] rows = {{1, 1_000, 2_048, 2_049, 5_000}, {1, 1_000, 2_048, 2_049, 5_000}, {1, 2, 1, 2, 1}};
            for (int w = 0; w < windows.length; w++) {
                final String window = windows[w];
                final StringSink expected = new StringSink();
                printSql("SELECT ts, v, " + window.replace("$value", "v") + " FROM w", expected);
                for (int i = 0; i < 10; i++) {
                    final int row = rows[w][i % 5];
                    final String wait = "v <> " + row + " OR wait_wal_table('waiting')";
                    // the window waits, or its input does
                    final String sql = i < 5
                            ? "SELECT ts, v, " + window.replace("$value", "CASE WHEN " + wait + " THEN v END") + " FROM w"
                            : "SELECT ts, v, " + window.replace("$value", "v") + " FROM w WHERE " + wait;
                    execute("INSERT INTO waiting VALUES (" + i + ")");
                    final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
                    sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
                    final AtomicReference<TaskWait> registered = new AtomicReference<>();
                    final TaskWait.Sink previous = TaskWait.enter(registered::set);
                    try (RecordCursorFactory factory = select(sql); RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                        final ResultBatch result = Objects.requireNonNull(ResultBatch.of(cursor));
                        final StringSink actual = new StringSink();
                        CursorPrinter.println(factory.getMetadata(), actual);
                        int waits = 0;
                        int singleRowBatches = 0;
                        for (ResultBatch.Status status; (status = result.poll()) != ResultBatch.Status.END; ) {
                            if (status == ResultBatch.Status.PENDING) {
                                Assert.assertNotNull(registered.getAndSet(null));
                                waits++;
                                drainWalQueue();
                                continue;
                            }
                            Assert.assertEquals(ResultBatch.Status.READY, status);
                            if (result.remaining() == 1) {
                                singleRowBatches++;
                            }
                            while (result.remaining() > 0) {
                                CursorPrinter.println(result.nextRow(), factory.getMetadata(), actual);
                            }
                        }
                        Assert.assertEquals(sql, 1, waits);
                        if (i < 5) {
                            Assert.assertEquals(sql, 0, singleRowBatches);
                        }
                        TestUtils.assertEquals(sql, expected, actual);
                    } finally {
                        TaskWait.enter(previous);
                        sqlExecutionContext.setQueryEngine(previousEngine);
                    }
                }
            }
        });
    }

    @Test
    public void testWindowRetainsOnlyItsInputColumns() throws Exception {
        assertMemoryLeak(() -> {
            final String padding = "z".repeat(1024);
            execute("create table win_payload as (select x id, ((x % 7)::string)::symbol tag,"
                    + " ('" + padding + "' || x)::varchar payload, timestamp_sequence('2024-01-01', 1_000_000) ts"
                    + " from long_sequence(24001)) timestamp(ts) partition by hour");
            final String query = "select id, tag, payload, row_number() over (order by id desc) rn from win_payload where id % 5 != 0";
            if (isExplicitRead()) {
                // the window keeps tag and payload by locator, as it keeps the row ids of mapped rows, where it kept them in
                // the windows it read, which the limit charged: it holds no storage of the scan, and reads each of the
                // 19,201 rows it emits back once
                try (SqlCompiler compiler = engine.getSqlCompiler()) {
                    final PlanAnalysis evidence = decodeEvidence(compiler, sqlExecutionContext, query,
                            printRows(compiler, sqlExecutionContext, query, QueryEngine.LEGACY));
                    Assert.assertEquals(19_201, evidence.getMetric(PlanAnalysis.Metric.REFETCHED_ROWS));
                }
            }
            // explicit reads keep the rows by locator, see above and locatorReadLimit, as mapped pages keep their row ids
            final long limit = locatorReadLimit(engine, 8L << 20, new LocatedRows("win_payload").skipping("tag", "payload").emitting(1, "tag", "payload"));
            keepWideFileValues();
            final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            try {
                for (int pass = 0; pass < 2; pass++) {
                    if (pass == 1) {
                        execute("alter table win_payload convert partition to parquet where ts < '2024-01-01T02'");
                    }
                    // the rows of an emitted batch may lie in two row groups, whose chunks a read back holds at once
                    setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, pass == 1 ? parquetReadLimit(sqlExecutionContext, "win_payload", limit, 2) : limit);
                    try (RecordCursorFactory factory = select(query); RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                        final Record record = cursor.getRecord();
                        long rank = 19201;
                        for (int id = 1; id <= 24001; id++) {
                            if (id % 5 != 0) {
                                Assert.assertTrue(cursor.hasNext());
                                Assert.assertEquals(id, record.getLong(0));
                                TestUtils.assertEquals(Integer.toString(id % 7), record.getSymA(1));
                                Assert.assertTrue(Utf8s.equalsAscii(padding + id, record.getVarcharA(2)));
                                Assert.assertEquals(rank--, record.getLong(3));
                            }
                        }
                        Assert.assertFalse(cursor.hasNext());
                    } finally {
                        setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 0);
                    }
                }
            } finally {
                sqlExecutionContext.setQueryEngine(previousEngine);
            }
        });
    }

    @Test
    public void testWindowReusesFactoryAfterNewDataAndRejectsStaleSchema() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t (ts TIMESTAMP, a INT, s SYMBOL) TIMESTAMP(ts) PARTITION BY DAY");
            execute("INSERT INTO t VALUES ('2024-01-01T00:00:00.000000Z', 1, 'x')");
            final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            try (
                    RecordCursorFactory streaming = select("SELECT a, row_number() OVER (PARTITION BY s ORDER BY ts) rn, lag(s) OVER (ORDER BY ts) l FROM t");
                    RecordCursorFactory cached = select("SELECT a, rank() OVER (ORDER BY a DESC) r, sum(a) OVER (PARTITION BY s) sa FROM t")
            ) {
                assertFactory("a\trn\tl\n1\t1\t\n", streaming);
                assertFactory("a\tr\tsa\n1\t1\t1.0\n", cached);
                execute("INSERT INTO t VALUES ('2024-01-02T00:00:00.000000Z', 2, 'y'), ('2024-01-02T01:00:00.000000Z', 3, 'x')");
                assertFactory("a\trn\tl\n1\t1\t\n2\t1\tx\n3\t2\ty\n", streaming);
                assertFactory("a\tr\tsa\n1\t3\t4.0\n2\t2\t2.0\n3\t1\t4.0\n", cached);
                execute("TRUNCATE TABLE t");
                assertFactory("a\trn\tl\n", streaming);
                assertFactory("a\tr\tsa\n", cached);
                execute("INSERT INTO t VALUES ('2024-01-03T00:00:00.000000Z', 5, 'z')");
                assertFactory("a\trn\tl\n5\t1\t\n", streaming);
                assertFactory("a\tr\tsa\n5\t1\t5.0\n", cached);
                execute("ALTER TABLE t ADD COLUMN b INT");
                try (RecordCursor ignored = cached.getCursor(sqlExecutionContext)) {
                    Assert.fail("expected a stale plan");
                } catch (TableReferenceOutOfDateException e) {
                    TestUtils.assertContains(e.getFlyweightMessage(), "expectedMetadataVersion=0, actualMetadataVersion=1");
                }
            } finally {
                sqlExecutionContext.setQueryEngine(previousEngine);
            }
        });
    }

    @Test
    public void testWindowRowNumberAndCountStarAgree() throws Exception {
        assertMemoryLeak(() -> {
            final int partitions = 32_768;
            execute("""
                    CREATE TABLE counters AS (
                        SELECT (x % 32768)::INT k, (x / 32768)::INT v, x::TIMESTAMP ts
                        FROM long_sequence(98304)
                    ) TIMESTAMP(ts) PARTITION BY DAY""");
            final String window = " FROM counters WINDOW w AS (PARTITION BY k ORDER BY ts)";
            final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            try {
                for (String calls : new String[]{"row_number() OVER w, count(*) OVER w", "count(*) OVER w, row_number() OVER w"}) {
                    try (RecordCursorFactory factory = select("SELECT " + calls + window)) {
                        try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                            final Record record = cursor.getRecord();
                            int rows = 0;
                            while (cursor.hasNext()) {
                                final long expected = 1 + rows++ / partitions;
                                Assert.assertEquals(expected, record.getLong(0));
                                Assert.assertEquals(expected, record.getLong(1));
                            }
                            Assert.assertEquals(3 * partitions, rows);
                        }
                    }
                }
            } finally {
                sqlExecutionContext.setQueryEngine(previousEngine);
            }
            // Sort and scatter peer rows in both projection orders. A finite frame, a nullable input and an
            // unordered whole-partition count each have different semantics from the row's position.
            final String sorted = " FROM (SELECT ts, k, v % 2 peer, CASE WHEN v = 1 THEN NULL::INT ELSE v END d FROM counters WHERE k < 8)"
                    + " WINDOW w AS (PARTITION BY k ORDER BY peer DESC)";
            for (String calls : new String[]{"row_number() OVER w, count(*) OVER w", "count(*) OVER w, row_number() OVER w"}) {
                assertWindowKernelMatchesLegacy("SELECT ts, " + calls + ", count(d) OVER w,"
                        + " count(*) OVER (PARTITION BY k ORDER BY peer DESC ROWS BETWEEN 1 PRECEDING AND CURRENT ROW),"
                        + " count(*) OVER (PARTITION BY k)" + sorted);
            }
        });
    }

    @Test
    public void testWindowRunningSumAndAverageAddTheRowsInOrder() throws Exception {
        assertMemoryLeak(() -> {
            final int partitions = 50_000;
            execute("""
                    CREATE TABLE shared_sums AS (
                        SELECT (x % 50000)::INT k, CASE (x - 1) / 50000
                            WHEN 0 THEN NULL::DOUBLE WHEN 1 THEN 1e16 WHEN 2 THEN -1e16 ELSE 0.1 END d,
                            x::TIMESTAMP ts FROM long_sequence(200000)
                    ) TIMESTAMP(ts) PARTITION BY DAY""");
            final String window = " FROM shared_sums WINDOW w AS (PARTITION BY k ORDER BY ts ROWS UNBOUNDED PRECEDING)";
            final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            try {
                for (boolean sumFirst : new boolean[]{true, false}) {
                    final String calls = sumFirst ? "sum(d) OVER w, avg(d) OVER w" : "avg(d) OVER w, sum(d) OVER w";
                    try (RecordCursorFactory factory = select("SELECT k, d, " + calls + window)) {
                        final double[] sums = new double[partitions];
                        final int[] counts = new int[partitions];
                        try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                            final Record record = cursor.getRecord();
                            int rows = 0;
                            while (cursor.hasNext()) {
                                final int key = record.getInt(0);
                                final double value = record.getDouble(1);
                                if (Double.isFinite(value)) {
                                    sums[key] += value;
                                    counts[key]++;
                                }
                                final double sum = counts[key] == 0 ? Double.NaN : sums[key];
                                Assert.assertEquals(Double.doubleToRawLongBits(sum), Double.doubleToRawLongBits(record.getDouble(sumFirst ? 2 : 3)));
                                Assert.assertEquals(Double.doubleToRawLongBits(counts[key] == 0 ? Double.NaN : sum / counts[key]),
                                        Double.doubleToRawLongBits(record.getDouble(sumFirst ? 3 : 2)));
                                rows++;
                            }
                            Assert.assertEquals(4 * partitions, rows);
                        }
                    }
                }
            } finally {
                sqlExecutionContext.setQueryEngine(previousEngine);
            }
        });
    }

    @Test
    public void testWindowSortDistributesUniqueKeys() throws Exception {
        final TestWorkerPool pool = new TestWorkerPool("batch-window-sort", 4, Metrics.DISABLED, WorkerPoolMode.FIBER_HOST);
        assertMemoryLeak(() -> TestUtils.execute(pool, (engine, compiler, context) -> {
            final Thread owner = Thread.currentThread();
            final SqlExecutionCircuitBreaker previous = context.getCircuitBreaker();
            final AtomicBoolean hasWorker = new AtomicBoolean();
            ((SqlExecutionContextImpl) context).with(new AtomicBooleanCircuitBreaker(engine) {
                @Override
                public int getState(long millis, long fd) {
                    if (Thread.currentThread() != owner) {
                        hasWorker.set(true);
                    }
                    return super.getState(millis, fd);
                }
            });
            final QueryEngine previousEngine = context.getQueryEngine();
            context.setQueryEngine(QueryEngine.BATCH);
            try (RecordCursorFactory factory = select(compiler, "select x, row_number() over (order by x desc) r from long_sequence(300_000)", context);
                 RecordCursor cursor = factory.getCursor(context)) {
                for (int i = 1; i <= 300_000; i++) {
                    Assert.assertTrue(cursor.hasNext());
                    Assert.assertEquals(i, cursor.getRecord().getLong(0));
                    Assert.assertEquals(300_001 - i, cursor.getRecord().getLong(1));
                }
                Assert.assertFalse(cursor.hasNext());
                Assert.assertTrue("window sorting ran entirely on the query owner", hasWorker.get());
            } finally {
                ((SqlExecutionContextImpl) context).with(previous);
                context.setQueryEngine(previousEngine);
            }
        }, configuration, LOG));
    }

    @Test
    public void testWindowSortsLargePartitionInParallel() throws Exception {
        runParallel(4, (engine, compiler, context) -> {
            // a partition of 90_000 rows, more than the 65_536 that one thread takes through all rounds, and nine of 1_111
            final String input = "(SELECT x::TIMESTAMP ts, CASE WHEN x % 10 = 0 THEN x % 9 ELSE 100 END::INT k, (x * 7_919) % 130_011 v "
                    + "FROM long_sequence(100_000))";
            final String partitioned = "SELECT ts, k, sum(v) OVER (PARTITION BY k ORDER BY v DESC ROWS 2 PRECEDING) s, "
                    + "row_number() OVER (PARTITION BY k ORDER BY v) rn FROM " + input;
            final String unpartitioned = "SELECT ts, k, sum(v) OVER (ORDER BY v DESC ROWS 2 PRECEDING) s, row_number() OVER (ORDER BY v) rn FROM "
                    + input + " WHERE k = 100";
            // the rounds that have more than two tasks, as only those of a sort do here
            final AtomicInteger sortRounds = new AtomicInteger();
            engine.getBatchTestHooks().setMergeObserver((_, task, tasks) -> {
                if (task == 0 && tasks > 2) {
                    sortRounds.incrementAndGet();
                }
            });
            try {
                // the whole input of a window sorts in parallel, and so does its only partition, and one beside small ones; how
                // many rounds that takes depends on the rows that each driver happened to read
                for (String sql : new String[]{unpartitioned, partitioned + " WHERE k = 100", partitioned}) {
                    sortRounds.set(0);
                    assertParallelMatchesLegacy(compiler, context, sql);
                    Assert.assertTrue(sql, sortRounds.get() > 0);
                }
            } finally {
                engine.getBatchTestHooks().setMergeObserver(null);
            }
        });
    }

    @Test
    public void testWindowSplitPayloadOfParquetFramesIsFetchedByRowId() throws Exception {
        // a materialized window over the scan of the execution's segment keeps the rows of decoded frames by scan row
        // id and fetches their payload as it emits them, a decode of each of the two Parquet partitions, one row group
        // each, whatever the order of its windows, and over an input that computes other columns too
        keepWideFileValues();
        runParallel(4, (engine, compiler, context) -> {
            engine.execute("""
                    CREATE TABLE t AS (
                        SELECT x id, (x % 5)::INT k, rnd_double() d, rpad((x % 9)::VARCHAR, 600, 'p')::VARCHAR payload,
                            timestamp_sequence('2024-01-01', 2_000_000) ts
                        FROM long_sequence(12_000)
                    ) TIMESTAMP(ts) PARTITION BY HOUR""", context);
            engine.execute("ALTER TABLE t CONVERT PARTITION TO PARQUET LIST '2024-01-01T01', '2024-01-01T04'", context);
            final String[] sqls = {
                    "SELECT id, payload, row_number() OVER (PARTITION BY k ORDER BY d) rn FROM t",
                    "SELECT id, payload, rank() OVER (ORDER BY d DESC) r FROM t",
                    "SELECT id, payload, row_number() OVER (PARTITION BY k ORDER BY d) rn FROM t WHERE id % 3 <> 0",
                    "SELECT id, payload, row_number() OVER (PARTITION BY k ORDER BY d) rn FROM (SELECT id, k, d * 2 d, payload FROM t)"
            };
            for (String sql : sqls) {
                final PlanAnalysis evidence = decodeEvidence(compiler, context, sql, printRows(compiler, context, sql, QueryEngine.LEGACY));
                // a read back from the files decodes the rows of the first batch in a row group alone, and the row group whole
                // for the next one
                final long decodes = evidence.getMetric(PlanAnalysis.Metric.FETCH_DECODES);
                Assert.assertTrue(sql + " decodes " + decodes, decodes >= 2 && decodes <= (isExplicitRead() ? 4 : 2));
            }
        });
    }

    @Test
    public void testWindowSplitSortTiesOverBackwardScanFollowEachPlansFrames() throws Exception {
        // Over a backward scan, rows of equal sort keys come in row-id order on both engines: the frames of the scan in
        // scan order, rows ascending within a frame. How the scan cuts its frames belongs to the plan: legacy's serial
        // scan cuts whole partitions and its parallel filter a frame per worker. So legacy's own tie order changes with a
        // filter that keeps every row, and the batch scan cuts the frames of either as legacy does. The plan's order class
        // compares the runs of equal keys as multisets (doc 03).
        setProperty(PropertyKey.CAIRO_SQL_PAGE_FRAME_RAMP_START_ROWS, 0);
        runParallel(4, (engine, compiler, context) -> {
            engine.execute("""
                    CREATE TABLE t AS (
                        SELECT x id, (x % 7)::INT k, (x * 1_000_000)::TIMESTAMP ts FROM long_sequence(20_000)
                    ) TIMESTAMP(ts) PARTITION BY HOUR""", context);
            final String serial = "SELECT id, k FROM (SELECT * FROM (SELECT * FROM t ORDER BY ts DESC) LIMIT 15_000) ORDER BY k";
            final String parallel = "SELECT id, k FROM (SELECT * FROM (SELECT * FROM t WHERE id > 0 ORDER BY ts DESC) LIMIT 15_000) ORDER BY k";
            final StringSink legacySerial = new StringSink();
            final StringSink legacyParallel = new StringSink();
            final StringSink batchSerial = new StringSink();
            final StringSink batchParallel = new StringSink();
            TestUtils.printSql(compiler, context, serial, legacySerial);
            TestUtils.printSql(compiler, context, parallel, legacyParallel);
            final QueryEngine previousEngine = context.getQueryEngine();
            context.setQueryEngine(QueryEngine.BATCH);
            try {
                TestUtils.printSql(compiler, context, serial, batchSerial);
                TestUtils.printSql(compiler, context, parallel, batchParallel);
            } finally {
                context.setQueryEngine(previousEngine);
            }
            // id 18_004 opens the latest partition's run of k = 0 in whole partitions, 19_005 its last frame of four
            Assert.assertTrue(Chars.startsWith(legacySerial, "id\tk\n18004\t0\n"));
            Assert.assertTrue(Chars.startsWith(legacyParallel, "id\tk\n19005\t0\n"));
            TestUtils.assertEquals(legacySerial, batchSerial);
            TestUtils.assertEquals(legacyParallel, batchParallel);
            final PlanOrderOracle oracle = new PlanOrderOracle(engine, context);
            for (String sql : new String[]{serial, parallel, serial + " LIMIT 40", serial + " LIMIT -40"}) {
                oracle.verify(sql, (query, rows) -> Assert.assertEquals(sql, PlanOrder.Mode.KEYS, query.order.mode));
            }
        });
    }

    @Test
    public void testWindowStepsMultiStepOmittedPassThroughColumns() throws Exception {
        // Multi-step window query (two distinct PARTITION BY specs) whose outer query omits pass-through SYMBOL and
        // VARCHAR columns, exercising WindowSteps.slotsAfter and WindowSteps.lateColumns with omittedOutputs.
        assertMemoryLeak(() -> {
            execute("""
                    CREATE TABLE win_omit (
                        ts TIMESTAMP,
                        k1 INT,
                        k2 INT,
                        sym SYMBOL,
                        payload VARCHAR,
                        x LONG
                    ) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL""");
            execute("""
                    INSERT INTO win_omit
                    SELECT
                        ('2024-01-01'::TIMESTAMP + x * 10_000_000L)::TIMESTAMP,
                        (x % 5)::INT,
                        (x % 7)::INT,
                        'sym_' || (x % 13),
                        'payload_' || rpad(x::VARCHAR, 80, '.'),
                        x
                    FROM long_sequence(4_000)""");
            for (String sql : new String[]{
                    "SELECT count(), sum(w1), sum(w2) FROM (" +
                            "SELECT sym, payload, sum(x) OVER (PARTITION BY k1 ORDER BY ts) w1, " +
                            "sum(x) OVER (PARTITION BY k2 ORDER BY ts) w2 FROM win_omit)",
                    "SELECT k1, sum(w1), max(w2) FROM (" +
                            "SELECT k1, sym, payload, sum(x) OVER (PARTITION BY k1 ORDER BY ts) w1, " +
                            "count() OVER (PARTITION BY k2 ORDER BY ts) w2 FROM win_omit) ORDER BY k1"
            }) {
                assertBatchMatchesLegacy(sql);
            }
        });
    }

    @Test
    public void testWindowStreamHoldsOneStatePerPartition() throws Exception {
        // a streamed window keeps one state per partition, so twice the rows of the same partitions hold no more memory,
        // and four times the partitions do
        assertMemoryLeak(() -> {
            setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 1L << 33);
            try {
                final long[] held = new long[3];
                final int[][] shapes = {{200_000, 50_000}, {400_000, 50_000}, {200_000, 200_000}};
                for (int s = 0; s < shapes.length; s++) {
                    final int rows = shapes[s][0];
                    final int partitions = shapes[s][1];
                    execute("CREATE TABLE wparts" + s + " AS (SELECT x % " + partitions + " h, rnd_double() d, timestamp_sequence(0, 1_000) ts FROM long_sequence(" + rows + ")) "
                            + "TIMESTAMP(ts) PARTITION BY DAY");
                    final String window = " OVER (PARTITION BY h ORDER BY ts)";
                    final String sql = "SELECT h, row_number()" + window + " r, rank()" + window + " k, lag(d)" + window + " l, lag(d, 1, -1.0)" + window + " m FROM wparts" + s;
                    held[s] = windowFrameHeldBytes(sql, rows);
                    final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
                    sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
                    try (
                            RecordCursorFactory factory = select(sql);
                            RecordCursor cursor = factory.getCursor(sqlExecutionContext)
                    ) {
                        final Record record = cursor.getRecord();
                        int row = 0;
                        while (cursor.hasNext()) {
                            Assert.assertEquals(row++ / partitions + 1, record.getLong(1));
                            Assert.assertEquals(record.getLong(1), record.getLong(2));
                            if (record.getLong(1) == 1) {
                                Assert.assertTrue(Double.isNaN(record.getDouble(3)));
                                Assert.assertEquals(-1.0, record.getDouble(4), 0.0);
                            } else {
                                Assert.assertEquals(record.getDouble(3), record.getDouble(4), 0.0);
                            }
                        }
                        Assert.assertEquals(rows, row);
                    } finally {
                        sqlExecutionContext.setQueryEngine(previousEngine);
                    }
                }
                Assert.assertTrue(held[1] - held[0] + " bytes", held[1] - held[0] <= 64 * 1024);
                // a row number, a rank with the number of its row and two values take 40 bytes at least
                Assert.assertTrue(held[2] - held[0] + " bytes", held[2] - held[0] >= 40 * 150_000);
            } finally {
                setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 0);
            }
        });
    }

    @Test
    public void testWindowSymbolResultsMatchLegacy() throws Exception {
        assertMemoryLeak(() -> {
            createAllTypes(5_000, "DAY");
            assertBatchMatchesLegacy("SELECT * FROM (SELECT ts, a_symbol, lag(a_symbol) OVER (ORDER BY ts) l FROM all_types) WHERE l = a_symbol", "ts");
            assertBatchMatchesLegacy("SELECT * FROM (SELECT ts, lead(a_symbol, 2) OVER (ORDER BY a_int, ts) l FROM all_types) WHERE l IN ('a', 'bb') OR l IS NULL", "ts");
            assertBatchMatchesLegacyUnordered("SELECT l, count() c FROM (SELECT lag(a_symbol) OVER (PARTITION BY a_boolean ORDER BY ts) l FROM all_types)");
            assertBatchMatchesLegacyUnordered("SELECT l, count() c FROM (SELECT lead(a_symbol) OVER (ORDER BY a_varchar) l FROM all_types)");
            assertBatchMatchesLegacy("SELECT ts, l FROM (SELECT ts, lag(a_symbol, 3) IGNORE NULLS OVER (ORDER BY ts) l FROM all_types) ORDER BY l, ts", null);
            assertBatchMatchesLegacy("SELECT ts, l, lag(l) OVER (ORDER BY ts) ll FROM (SELECT ts, lag(a_int::symbol) OVER (ORDER BY ts) l FROM all_types)", "ts");
        });
    }

    @Test
    public void testWindowUnderSortByOtherTimestampMatchesLegacy() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t (c1 TIMESTAMP, v LONG, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL");
            execute("""
                    INSERT INTO t VALUES
                    ('2024-02-07', 1, '2024-01-01T00:00'),
                    ('2024-01-03', 2, '2024-01-01T01:00'),
                    (null, 3, '2024-01-02T02:00'),
                    ('2024-01-02', 4, '2024-01-02T03:00')
                    """);
            assertBatchMatchesLegacy("SELECT v, c1, row_number() OVER (ORDER BY ts) rn FROM t ORDER BY c1");
            assertBatchMatchesLegacy("SELECT v, c1, rank() OVER (ORDER BY ts) rn FROM t ORDER BY c1, v LIMIT 2");
            assertBatchMatchesLegacy("SELECT v, c1, ts, row_number() OVER (ORDER BY ts) rn FROM t ORDER BY c1 LIMIT 2");
            assertBatch("SELECT v, c1, row_number() OVER (ORDER BY ts) rn FROM t ORDER BY c1 LIMIT 2", """
                    v	c1	rn
                    3		3
                    4	2024-01-02T00:00:00.000000Z	4
                    """, "c1");
        });
    }
}
