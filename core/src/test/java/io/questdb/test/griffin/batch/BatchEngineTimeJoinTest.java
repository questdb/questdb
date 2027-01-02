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
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.CursorPrinter;
import io.questdb.cairo.GeoHashes;
import io.questdb.cairo.ImplicitCastException;
import io.questdb.cairo.MicrosTimestampDriver;
import io.questdb.cairo.MillisTimestampDriver;
import io.questdb.cairo.NanosTimestampDriver;
import io.questdb.cairo.SymbolMapReaderImpl;
import io.questdb.cairo.TimestampDriver;
import io.questdb.cairo.read.FileReadPool;
import io.questdb.cairo.sql.AtomicBooleanCircuitBreaker;
import io.questdb.cairo.sql.Function;
import io.questdb.cairo.sql.NullIncludingSymbolTable;
import io.questdb.cairo.sql.Record;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.cairo.sql.RecordMetadata;
import io.questdb.cairo.sql.SqlExecutionCircuitBreaker;
import io.questdb.cairo.sql.StaticSymbolTable;
import io.questdb.cairo.sql.SymbolTable;
import io.questdb.cairo.sql.SymbolTableSource;
import io.questdb.griffin.FunctionFactoryDescriptor;
import io.questdb.griffin.QueryEngine;
import io.questdb.griffin.QueryPendingException;
import io.questdb.griffin.SqlCompiler;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.SqlExecutionContextImpl;
import io.questdb.griffin.batch.BatchRuntime;
import io.questdb.griffin.batch.BatchTestHooks;
import io.questdb.griffin.batch.PlanAnalysis;
import io.questdb.griffin.batch.ResultBatch;
import io.questdb.griffin.batch.StageChain;
import io.questdb.griffin.batch.expr.HostFunctionFactory;
import io.questdb.griffin.engine.functions.LongFunction;
import io.questdb.griffin.engine.functions.columns.SymbolColumn;
import io.questdb.griffin.engine.functions.date.AbstractDayIntervalWithTimezoneFunction;
import io.questdb.griffin.engine.functions.date.TimestampAddWithTimezoneFunctionFactory;
import io.questdb.griffin.engine.functions.table.WaitWalFunction;
import io.questdb.griffin.engine.functions.test.TestFaultFunctionFactory;
import io.questdb.griffin.engine.functions.test.TestLatchedCounterFunctionFactory;
import io.questdb.mp.WorkerPoolMode;
import io.questdb.mp.continuation.FiberWaitCoordinator;
import io.questdb.mp.continuation.LaunchResult;
import io.questdb.mp.continuation.TaskWait;
import io.questdb.mp.continuation.TaskWaitRegistration;
import io.questdb.mp.continuation.TaskWalWait;
import io.questdb.std.Chars;
import io.questdb.std.Decimal128;
import io.questdb.std.Decimal256;
import io.questdb.std.Decimals;
import io.questdb.std.FilesFacade;
import io.questdb.std.IntHashSet;
import io.questdb.std.IntList;
import io.questdb.std.Interval;
import io.questdb.std.Long256Impl;
import io.questdb.std.LongHashSet;
import io.questdb.std.Misc;
import io.questdb.std.Numbers;
import io.questdb.std.NumericException;
import io.questdb.std.ObjList;
import io.questdb.std.Rnd;
import io.questdb.std.datetime.CommonUtils;
import io.questdb.std.datetime.DateLocaleFactory;
import io.questdb.std.datetime.TimeZoneRules;
import io.questdb.std.datetime.microtime.Micros;
import io.questdb.std.datetime.millitime.DateFormatUtils;
import io.questdb.std.datetime.millitime.Dates;
import io.questdb.std.histogram.org.HdrHistogram.DoubleHistogram;
import io.questdb.std.str.StringSink;
import io.questdb.test.mp.TestWorkerPool;
import io.questdb.test.std.TestFilesFacadeImpl;
import io.questdb.test.tools.TestUtils;
import io.questdb.test.tools.TripAtCheckCircuitBreaker;
import org.jetbrains.annotations.Nullable;
import org.junit.Assert;
import org.junit.Test;

import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.Comparator;
import java.util.HashMap;
import java.util.IdentityHashMap;
import java.util.List;
import java.util.Objects;
import java.util.TreeMap;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.BiPredicate;
import java.util.function.IntConsumer;
import java.util.function.IntFunction;
import java.util.function.IntPredicate;
import java.util.function.LongUnaryOperator;


public class BatchEngineTimeJoinTest extends AbstractBatchEngineTest {
    @Test
    public void testAggregateKernelReadsConvertedTemporalCharAndNullInputs() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE votes AS (SELECT x, x::INT i, x::TIMESTAMP ts FROM long_sequence(6000)) TIMESTAMP(ts)");
            final ReadProbe probe = new ReadProbe();
            final var factories = engine.getFunctionFactoryCache().getFactories();
            factories.put("count_reads", new ObjList<>(new FunctionFactoryDescriptor(probe)));
            final String[] calls = {"corr(count_reads(i)::DATE, x)", "corr(count_reads(i)::TIMESTAMP, x)",
                    "corr(CASE WHEN count_reads(i) % 2 = 0 THEN '3' ELSE '2' END, i % 2)",
                    "arg_max(CASE WHEN i % 2 = 0 THEN 'A' ELSE 'B' END, count_reads(i)::DATE)"};
            final String[] expected = {"1.0", "1.0", "-1.0", "A"};
            final boolean parallel = sqlExecutionContext.isParallelGroupByEnabled();
            final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
            try {
                sqlExecutionContext.setParallelGroupByEnabled(false);
                sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
                for (int q = 0; q < calls.length; q++) {
                    final String sql = "SELECT " + calls[q] + " v FROM votes";
                    try (RecordCursorFactory factory = select(sql)) {
                        for (int pass = 0; pass < 2; pass++) {
                            probe.reads.set(0);
                            TestUtils.assertEquals(sql, "v\n" + expected[q] + "\n", print(factory));
                            Assert.assertEquals(sql, 6000, probe.reads.get());
                        }
                    }
                }
                final String nulls = "SELECT bool_and(NULL) a, bool_or(NULL) o, sum(NULL) v, count(NULL) c, first(NULL) f, last(NULL) l FROM votes";
                try (RecordCursorFactory factory = select(nulls)) {
                    for (int pass = 0; pass < 2; pass++) {
                        TestUtils.assertEquals(nulls, "a\to\tv\tc\tf\tl\nfalse\tfalse\tnull\t0\t\t\n", print(factory));
                    }
                }
                final String badChar = "corr(CASE WHEN i = 2500 THEN 'x' ELSE '1' END, x)";
                final String early = "sum((CASE WHEN i = 2499 THEN 'v' ELSE '1' END)::INT)";
                String sql = "SELECT " + badChar + ", " + early + " FROM votes";
                final String err = failure(sql);
                Assert.assertTrue(sql + ": " + err,
                        Chars.contains(err, "inconvertible value: v [CHAR -> INT]")
                                || Chars.contains(err, "inconvertible value: x [CHAR -> DOUBLE]"));
                sql = sql.replace("2499", "2500");
                TestUtils.assertContains(sql, failure(sql), "inconvertible value: x [CHAR -> DOUBLE]");
            } finally {
                factories.remove("count_reads");
                sqlExecutionContext.setParallelGroupByEnabled(parallel);
                sqlExecutionContext.setQueryEngine(previousEngine);
            }
        });
    }

    @Test
    public void testAggregateStoreWaitingWindowJoinReusesTheStateOfEachWindow() throws Exception {
        // a WINDOW JOIN whose aggregate argument can wait updates its windows through the resumable update, which
        // computes each window after the first in the value of the window before it, as the aggregates' own updater does
        // without a wait: string_agg() appends every window to one sink, where a sink for each of 100,000 windows would
        // take more memory than the query's limit
        assertMemoryLeak(() -> {
            execute("CREATE TABLE waiting (ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("INSERT INTO waiting VALUES (0)");
            drainWalQueue();
            execute("CREATE TABLE window_master AS (SELECT x::TIMESTAMP ts, x % 3 k FROM long_sequence(100_000)) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE window_slave AS (SELECT x::TIMESTAMP ts, x v, x % 3 k FROM long_sequence(100_000)) TIMESTAMP(ts) PARTITION BY DAY");
            final String sql = "SELECT m.ts, string_agg(CASE WHEN wait_wal_table('waiting') THEN s.v::VARCHAR END, ',') a FROM window_master m"
                    + " WINDOW JOIN window_slave s ON (k) RANGE BETWEEN 6 microsecond PRECEDING AND 6 microsecond FOLLOWING";
            // master row t joins the slave rows of its key from t - 6 to t + 6, a value every third row
            long expectedLength = 0;
            for (long t = 1; t <= 100_000; t++) {
                int values = 0;
                for (long v = t - 6; v <= t + 6; v += 3) {
                    if (v >= 1 && v <= 100_000) {
                        expectedLength += Long.toString(v).length();
                        values++;
                    }
                }
                expectedLength += values - 1;
            }
            final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            // the join takes 1.8 MB, most of it the rows of the slave in its slice and their texts. The windows of explicit
            // reads may take a quarter of the limit beside it, where mapped pages take nothing
            setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, isExplicitRead() ? (2L << 20) * 4 / 3 : 2L << 20);
            try (RecordCursorFactory factory = select(sql)) {
                for (int execution = 0; execution < 2; execution++) {
                    long rows = 0;
                    long length = 0;
                    try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                        final Record record = cursor.getRecord();
                        while (cursor.hasNext()) {
                            rows++;
                            length += record.getVarcharSize(1);
                        }
                    }
                    Assert.assertEquals(100_000, rows);
                    Assert.assertEquals(expectedLength, length);
                }
            } finally {
                setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 0L);
                sqlExecutionContext.setQueryEngine(previousEngine);
            }
        });
    }

    @Test
    public void testAsofAndHorizonOverWideRowsMatchLegacy() throws Exception {
        assertMemoryLeak(() -> {
            execute("""
                    CREATE TABLE m AS (
                        SELECT x::int id, rnd_symbol('a', 'b', NULL) k, rpad(x::VARCHAR, 400, 'm')::VARCHAR p,
                            ('2024-01-01'::timestamp + (x / 2) * 3_000_000)::timestamp ts
                        FROM long_sequence(6_000)
                    ) TIMESTAMP(ts) PARTITION BY HOUR""");
            execute("""
                    CREATE TABLE s AS (
                        SELECT x::int id, rnd_symbol('b', 'a', NULL) k, rpad(x::VARCHAR, 300, 's')::VARCHAR q, ARRAY[x::DOUBLE] a,
                            ('2023-12-31T23:50'::timestamp + (x / 3) * 2_000_000)::timestamp ts
                        FROM long_sequence(8_000)
                    ) TIMESTAMP(ts) PARTITION BY HOUR""");
            // one driver sweeps the rows of a sub-query, whose latest ones it copies, and reads those of a table in place
            final String right = "(SELECT * FROM s LIMIT 8_000) s";
            final String[] sweeps = {
                    "SELECT m.id, s.id, m.p, s.q, s.a FROM m ASOF JOIN " + right,
                    "SELECT m.id, s.id, m.p, s.q, s.a FROM m ASOF JOIN " + right + " ON (k)",
                    "SELECT m.id, s.id, s.q FROM m LT JOIN " + right + " ON (k)",
                    "SELECT m.id, s.id, s.q, s.a FROM m ASOF JOIN " + right + " ON (k) TOLERANCE 5s",
                    "SELECT m.id, s.id, s.q FROM m ASOF JOIN (SELECT * FROM s WHERE id % 3 = 0 AND q IS NOT NULL LIMIT 7_000) s ON (k)",
                    "SELECT m.id, s.id, m.p, s.q, s.a FROM (SELECT id, (k::STRING)::SYMBOL k, p, ts FROM m) m ASOF JOIN " + right + " ON (k)",
                    // a computed column over a non-table sub-query sweeps
                    "SELECT m.id, s.id, s.q FROM m ASOF JOIN (SELECT id, k, q || '' q, ts FROM s LIMIT 8_000) s ON (k) TOLERANCE 5s",
                    "SELECT m.id, s.id, s.q FROM m ASOF JOIN (SELECT id, k, q || '' q, ts FROM s LIMIT 8_000) s"
            };
            final String[] lookups = {
                    "SELECT m.id, s.id, s.q, s.a FROM m ASOF JOIN s ON (k)",
                    "SELECT m.id, s.id, s.q, s.a FROM m ASOF JOIN s ON (k) WHERE s.id % 2 = 0",
                    // a deterministic non-fallible computed projection over a table scan uses Frame Lookup
                    "SELECT m.id, s.id, s.q FROM m ASOF JOIN (SELECT id, k, q || '' q, ts FROM s) s ON (k) TOLERANCE 5s",
                    "SELECT m.id, s.id, s.q FROM m ASOF JOIN (SELECT id, k, q || '' q, ts FROM s) s"
            };
            final String[] horizons = {
                    "SELECT m.id, h.offset, s.id, s.q, s.a FROM m HORIZON JOIN s ON (k) LIST (-2s, 0s, 3s) AS h",
                    "SELECT m.id, h.offset, s.q FROM m HORIZON JOIN s RANGE FROM -4s TO 4s STEP 2s AS h"
            };
            assertSweeps(sweeps);
            assertSerialHorizon(horizons);
            final TableData tm = loadTable("m");
            final TableData ts = loadTable("s");
            final int mId = tm.col("id"), mK = tm.col("k"), mP = tm.col("p");
            final int sId = ts.col("id"), sK = ts.col("k"), sQ = ts.col("q"), sA = ts.col("a");
            final TableData tsFilt = ts.filter(j -> ts.longVals[j][sId] % 3 == 0 && !ts.isNull[j][sQ]);
            final int[] mAsofKeyless = asofJoin(tm, ts, false, Long.MAX_VALUE, null, null);
            final int[] mAsofKeyed = asofJoin(tm, ts, false, Long.MAX_VALUE, i -> tm.key(i, mK), j -> ts.key(j, sK));
            final int[] mLtKeyed = asofJoin(tm, ts, true, Long.MAX_VALUE, i -> tm.key(i, mK), j -> ts.key(j, sK));
            final int[] mAsofKeyed5s = asofJoin(tm, ts, false, 5_000_000L, i -> tm.key(i, mK), j -> ts.key(j, sK));
            final int[] mAsofFilt = asofJoin(tm, tsFilt, false, Long.MAX_VALUE, i -> tm.key(i, mK), j -> tsFilt.key(j, sK));
            final long[] hOffsets0 = {-2_000_000L, 0L, 3_000_000L};
            final long[] hOffsets1 = {-4_000_000L, -2_000_000L, 0L, 2_000_000L, 4_000_000L};
            final int[][] hMatch0 = horizonJoin(tm, ts, hOffsets0, i -> tm.key(i, mK), j -> ts.key(j, sK));
            final int[][] hMatch1 = horizonJoin(tm, ts, hOffsets1, null, null);
            final StringSink sb = new StringSink();
            final String[] sweepExpected = new String[sweeps.length];
            // sweeps[0]: m.id, s.id, m.p, s.q, s.a (keyless)
            sb.put("id\tid1\tp\tq\ta\n");
            for (int i = 0; i < tm.rowCount; i++) {
                final int j = mAsofKeyless[i];
                sb.put(tm.cells[i][mId]).put('\t').put(j >= 0 ? ts.cells[j][sId] : "null").put('\t').put(tm.cells[i][mP]).put('\t')
                        .put(j >= 0 ? ts.cells[j][sQ] : "").put('\t').put(j >= 0 ? ts.cells[j][sA] : "null").put('\n');
            }
            sweepExpected[0] = sb.toString();
            // sweeps[1] & sweeps[5]: m.id, s.id, m.p, s.q, s.a (keyed)
            sb.clear();
            sb.put("id\tid1\tp\tq\ta\n");
            for (int i = 0; i < tm.rowCount; i++) {
                final int j = mAsofKeyed[i];
                sb.put(tm.cells[i][mId]).put('\t').put(j >= 0 ? ts.cells[j][sId] : "null").put('\t').put(tm.cells[i][mP]).put('\t')
                        .put(j >= 0 ? ts.cells[j][sQ] : "").put('\t').put(j >= 0 ? ts.cells[j][sA] : "null").put('\n');
            }
            sweepExpected[1] = sb.toString();
            sweepExpected[5] = sweepExpected[1];
            // sweeps[2]: m.id, s.id, s.q (LT keyed)
            sb.clear();
            sb.put("id\tid1\tq\n");
            for (int i = 0; i < tm.rowCount; i++) {
                final int j = mLtKeyed[i];
                sb.put(tm.cells[i][mId]).put('\t').put(j >= 0 ? ts.cells[j][sId] : "null").put('\t').put(j >= 0 ? ts.cells[j][sQ] : "").put('\n');
            }
            sweepExpected[2] = sb.toString();
            // sweeps[3]: m.id, s.id, s.q, s.a (ASOF keyed 5s)
            sb.clear();
            sb.put("id\tid1\tq\ta\n");
            for (int i = 0; i < tm.rowCount; i++) {
                final int j = mAsofKeyed5s[i];
                sb.put(tm.cells[i][mId]).put('\t').put(j >= 0 ? ts.cells[j][sId] : "null").put('\t')
                        .put(j >= 0 ? ts.cells[j][sQ] : "").put('\t').put(j >= 0 ? ts.cells[j][sA] : "null").put('\n');
            }
            sweepExpected[3] = sb.toString();
            // sweeps[4]: filtered s
            sb.clear();
            sb.put("id\tid1\tq\n");
            for (int i = 0; i < tm.rowCount; i++) {
                final int j = mAsofFilt[i];
                sb.put(tm.cells[i][mId]).put('\t').put(j >= 0 ? tsFilt.cells[j][sId] : "null").put('\t').put(j >= 0 ? tsFilt.cells[j][sQ] : "").put('\n');
            }
            sweepExpected[4] = sb.toString();
            // sweeps[6]: m.id, s.id, s.q (ASOF keyed 5s)
            sb.clear();
            sb.put("id\tid1\tq\n");
            for (int i = 0; i < tm.rowCount; i++) {
                final int j = mAsofKeyed5s[i];
                sb.put(tm.cells[i][mId]).put('\t').put(j >= 0 ? ts.cells[j][sId] : "null").put('\t').put(j >= 0 ? ts.cells[j][sQ] : "").put('\n');
            }
            sweepExpected[6] = sb.toString();
            // sweeps[7]: m.id, s.id, s.q (ASOF keyless)
            sb.clear();
            sb.put("id\tid1\tq\n");
            for (int i = 0; i < tm.rowCount; i++) {
                final int j = mAsofKeyless[i];
                sb.put(tm.cells[i][mId]).put('\t').put(j >= 0 ? ts.cells[j][sId] : "null").put('\t').put(j >= 0 ? ts.cells[j][sQ] : "").put('\n');
            }
            sweepExpected[7] = sb.toString();

            final String[] lookupExpected = new String[lookups.length];
            sb.clear();
            sb.put("id\tid1\tq\ta\n");
            for (int i = 0; i < tm.rowCount; i++) {
                final int j = mAsofKeyed[i];
                sb.put(tm.cells[i][mId]).put('\t').put(j >= 0 ? ts.cells[j][sId] : "null").put('\t')
                        .put(j >= 0 ? ts.cells[j][sQ] : "").put('\t').put(j >= 0 ? ts.cells[j][sA] : "null").put('\n');
            }
            lookupExpected[0] = sb.toString();
            sb.clear();
            sb.put("id\tid1\tq\ta\n");
            for (int i = 0; i < tm.rowCount; i++) {
                final int j = mAsofKeyed[i];
                if (j >= 0 && ts.longVals[j][sId] % 2 == 0) {
                    sb.put(tm.cells[i][mId]).put('\t').put(ts.cells[j][sId]).put('\t').put(ts.cells[j][sQ]).put('\t').put(ts.cells[j][sA]).put('\n');
                }
            }
            lookupExpected[1] = sb.toString();
            lookupExpected[2] = sweepExpected[6];
            lookupExpected[3] = sweepExpected[7];

            final String[] horizonExpected = new String[horizons.length];
            sb.clear();
            sb.put("id\toffset\tid1\tq\ta\n");
            for (int i = 0; i < tm.rowCount; i++) {
                for (int o = 0; o < hOffsets0.length; o++) {
                    final int j = hMatch0[i][o];
                    sb.put(tm.cells[i][mId]).put('\t').put(hOffsets0[o]).put('\t').put(j >= 0 ? ts.cells[j][sId] : "null").put('\t')
                            .put(j >= 0 ? ts.cells[j][sQ] : "").put('\t').put(j >= 0 ? ts.cells[j][sA] : "null").put('\n');
                }
            }
            horizonExpected[0] = sb.toString();
            sb.clear();
            sb.put("id\toffset\tq\n");
            for (int i = 0; i < tm.rowCount; i++) {
                for (int o = 0; o < hOffsets1.length; o++) {
                    final int j = hMatch1[i][o];
                    sb.put(tm.cells[i][mId]).put('\t').put(hOffsets1[o]).put('\t').put(j >= 0 ? ts.cells[j][sQ] : "").put('\n');
                }
            }
            horizonExpected[1] = sb.toString();

            final String[][] allQueries = {sweeps, lookups, horizons};
            final String[][] allExpected = {sweepExpected, lookupExpected, horizonExpected};
            for (int pass = 0; pass < 2; pass++) {
                for (int g = 0; g < allQueries.length; g++) {
                    for (int q = 0; q < allQueries[g].length; q++) {
                        assertBatch(allQueries[g][q], allExpected[g][q], null);
                    }
                }
                if (pass == 0) {
                    execute("ALTER TABLE m CONVERT PARTITION TO PARQUET LIST '2024-01-01T00', '2024-01-01T02'");
                    execute("ALTER TABLE s CONVERT PARTITION TO PARQUET LIST '2023-12-31T23', '2024-01-01T01'");
                }
            }
        });
    }

    @Test
    public void testAsofAndLtDeliverRowsBeforeSlaveProjectionError() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE m AS (SELECT x, (x != 7)::INT k, (x * 10)::TIMESTAMP ts FROM long_sequence(10)) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE s AS (SELECT x, (x != 7)::INT k, (x * 10 - 1)::TIMESTAMP ts FROM long_sequence(10)) TIMESTAMP(ts) PARTITION BY DAY");
            final String first = "1\t1\n2\t2\n3\t3\n4\t4\n5\t5\n6\t6\n";
            final String failure = "error: inconvertible value: 1000 [LONG -> DECIMAL(2,0)]\n";
            final StringSink rows = new StringSink();
            for (String join : new String[]{"ASOF", "LT"}) {
                final String projected = "(SELECT k, ts, (CASE WHEN x = 7 THEN 1000 ELSE x END)::DECIMAL(2,0) v FROM s)";
                final String from = "SELECT m.x, s.v FROM m " + join + " JOIN " + projected + " s";
                final String limited = "SELECT m.x, s.v FROM m " + join + " JOIN (SELECT * FROM " + projected + " LIMIT 10) s ON (k)";
                final String unmatched = "SELECT m.x, s.v FROM (SELECT * FROM m WHERE k = 1) m " + join + " JOIN " + projected + " s ON (k)";
                final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
                sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
                try {
                    for (String[] query : new String[][]{
                            {from + " LIMIT 1", "1\t1\n"},
                            {from + " LIMIT 6", first},
                            {from, first + failure},
                            {limited, first + failure},
                            {unmatched, first + "8\t8\n9\t9\n10\t10\n"}
                    }) {
                        try (RecordCursorFactory factory = select(query[0])) {
                            for (int execution = 0; execution < 2; execution++) {
                                printRowsBeforeError(factory, rows);
                                TestUtils.assertEquals(query[0], query[1], rows);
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
    public void testAsofFrameLookupStopsAtTolerance() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE r AS (SELECT x v, (CASE WHEN x % 2 = 0 THEN 'a' ELSE 'b' END)::SYMBOL k, (x * 1_000)::TIMESTAMP ts "
                    + "FROM long_sequence(100_000)) TIMESTAMP(ts) PARTITION BY HOUR");
            execute("CREATE TABLE l (id INT, k SYMBOL, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY HOUR");
            execute("INSERT INTO l VALUES (1, 'b', 100_000_500::TIMESTAMP), (2, 'c', 100_000_500::TIMESTAMP)");
            // no right row passes the filter, and the search from the left rows evaluates the rows of their second of
            // tolerance, 99.001s to 100s, once each, or those that have a key of theirs, and stops at the row of 99s
            final TestLatchedCounterFunctionFactory.Callback rejectAll = new TestLatchedCounterFunctionFactory.Callback() {
                @Override
                public boolean canReadAhead() {
                    return true;
                }

                @Override
                public boolean onGet(Record rec, int count) {
                    return false;
                }
            };
            TestLatchedCounterFunctionFactory.reset(rejectAll);
            try {
                for (String join : new String[]{"ASOF", "LT"}) {
                    for (String key : new String[]{"", " ON (k)"}) {
                        final String sql = "SELECT l.id, r.v FROM l " + join + " JOIN (r WHERE test_latched_counter()) r" + key + " TOLERANCE 1s";
                        final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
                        sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
                        try (RecordCursorFactory factory = select(sql)) {
                            TestUtils.assertContains(explain(sql), "Frame Lookup");
                            Assert.assertEquals(-1, factory.getMetadata().getTimestampIndex());
                            TestLatchedCounterFunctionFactory.reset(rejectAll);
                            assertFactory("id\tv\n1\tnull\n2\tnull\n", factory);
                            Assert.assertEquals(sql, key.isEmpty() ? 1_000 : 500, TestLatchedCounterFunctionFactory.getCount());
                        } finally {
                            sqlExecutionContext.setQueryEngine(previousEngine);
                        }
                    }
                }
            } finally {
                TestLatchedCounterFunctionFactory.reset(null);
            }
        });
    }

    @Test
    public void testAsofJoinBindVariables() throws Exception {
        assertMemoryLeak(() -> {
            createAsofTables();
            final TableData tl = loadTable("l");
            final TableData tr = loadTable("r");
            final int lId = tl.col("id"), lK = tl.col("k");
            final int rId = tr.col("id"), rK = tr.col("k"), rV = tr.col("v");
            final long[][] b1 = {{3, 2}, {1, 0}, {7, 9}, {2, 11}};
            final long[][] b2 = {{0, 1}, {1_500, 7}, {2_000, 3}, {10, 100_000}};
            final StringSink sb = new StringSink();
            for (String join : new String[]{"ASOF", "LT"}) {
                final boolean isLt = join.equals("LT");
                final int[] fullMatch = asofJoin(tl, tr, isLt, Long.MAX_VALUE, i -> tl.key(i, lK), j -> tr.key(j, rK));
                final String[] exp1 = new String[b1.length];
                for (int bi = 0; bi < b1.length; bi++) {
                    final long mod = b1[bi][0];
                    final double thresh = (double) b1[bi][1] / 10.0;
                    sb.clear();
                    sb.put("id\tid1\n");
                    for (int i = 0; i < tl.rowCount; i++) {
                        final int j = fullMatch[i];
                        if (tl.longVals[i][lId] % mod == 0 && j >= 0 && tr.doubleVals[j][rV] > thresh) {
                            sb.put(tl.cells[i][lId]).put('\t').put(tr.cells[j][rId]).put('\n');
                        }
                    }
                    exp1[bi] = sb.toString();
                }
                assertBatchBindings("SELECT l.id, r.id FROM l " + join + " JOIN r ON (k) WHERE l.id % $1 = 0 AND r.v > $2::double / 10", b1, exp1);
                final String[] exp2 = new String[b2.length];
                for (int bi = 0; bi < b2.length; bi++) {
                    final long minId = b2[bi][0];
                    final long mod = b2[bi][1];
                    final TableData lf = tl.filter(i -> tl.longVals[i][lId] > minId);
                    final TableData rf = tr.filter(j -> tr.longVals[j][rId] % mod == 0);
                    final int[] fm = asofJoin(lf, rf, isLt, Long.MAX_VALUE, i -> lf.key(i, lK), j -> rf.key(j, rK));
                    sb.clear();
                    sb.put("id\tid1\n");
                    for (int i = 0; i < lf.rowCount; i++) {
                        final int j = fm[i];
                        sb.put(lf.cells[i][lId]).put('\t').put(j >= 0 ? rf.cells[j][rId] : "null").put('\n');
                    }
                    exp2[bi] = sb.toString();
                }
                assertBatchBindings("SELECT l.id, r.id FROM (SELECT * FROM l WHERE id > $1) l " + join + " JOIN (SELECT * FROM r WHERE id % $2 = 0) r ON (k)", b2, exp2);
            }
            // a TOLERANCE is a constant
            assertBatchFails("SELECT l.id, r.id FROM l ASOF JOIN r ON (k) TOLERANCE $1", "TOLERANCE");
            // a reused factory reads the rows added since the last execution
            final int[] beforeMatch = asofJoin(tl, tr, false, 60_000_000L, i -> tl.key(i, lK), j -> tr.key(j, rK));
            long beforeMatched = 0;
            for (int j : beforeMatch) {
                if (j >= 0) {
                    beforeMatched++;
                }
            }
            final String expectedBefore = "c\tm\n" + tl.rowCount + "\t" + beforeMatched + "\n";
            // all 5 new l rows ('zz', 02:00:01 + x) match the new r rows ('zz', 02:00:00 + x) within 1m
            final String expectedAfter = "c\tm\n" + (tl.rowCount + 5) + "\t" + (beforeMatched + 5) + "\n";
            final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            try (RecordCursorFactory factory = select("SELECT count() c, count(r.id) m FROM l ASOF JOIN r ON (k) TOLERANCE 1m")) {
                final String before = print(factory);
                TestUtils.assertEquals(expectedBefore, before);
                execute("INSERT INTO r SELECT 7_000 + x, 'zz', 'zz', 'zz', 1.0, 'zz', '2024-01-01T02:00:00'::timestamp + x FROM long_sequence(3)");
                execute("INSERT INTO l SELECT 3_000 + x, 'zz', NULL, 'zz', 'zz', '2024-01-01T02:00:01'::timestamp + x FROM long_sequence(5)");
                Assert.assertNotEquals(before, expectedAfter);
                assertFactory(expectedAfter, factory);
            } finally {
                sqlExecutionContext.setQueryEngine(previousEngine);
            }
        });
    }

    @Test
    public void testAsofJoinCancellation() throws Exception {
        assertMemoryLeak(() -> {
            createAllTypes(10_000, "DAY");
            final SqlExecutionCircuitBreaker previous = sqlExecutionContext.getCircuitBreaker();
            final AtomicBooleanCircuitBreaker breaker = new AtomicBooleanCircuitBreaker(engine);
            ((SqlExecutionContextImpl) sqlExecutionContext).with(breaker);
            final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
            try {
                final String[] sqls = {
                        "SELECT a.a_long, b.a_int, b.a_varchar FROM all_types a ASOF JOIN all_types b ON (a_symbol)",
                        "SELECT a.a_long, b.a_int FROM all_types a LT JOIN all_types b",
                        "SELECT a.a_long, b.a_int FROM all_types a HORIZON JOIN all_types b ON (a_symbol) LIST (-1s, 1s) AS h",
                        "SELECT /*+ markout_horizon(a o) */ a.a_long, a.ts + o.x FROM all_types a CROSS JOIN long_sequence(7) o ORDER BY a.ts + o.x",
                        "SELECT a.a_long, b.a_int FROM all_types a SPLICE JOIN all_types b ON (a_symbol)"
                };
                final long[] expectedCounts = {10_000, 10_000, 20_000, 70_000, 10_000};
                sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
                for (int q = 0; q < sqls.length; q++) {
                    final String sql = sqls[q];
                    try (RecordCursorFactory factory = select(sql)) {
                        try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                            breaker.cancel();
                            cursor.hasNext();
                            Assert.fail("expected cancellation before the first row");
                        } catch (CairoException e) {
                            Assert.assertTrue(e.isInterruption());
                        }
                        breaker.reset();
                        long rowCount = 0;
                        try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                            Assert.assertTrue(cursor.hasNext());
                            breaker.cancel();
                            while (cursor.hasNext()) {
                                rowCount++;
                            }
                            Assert.fail("expected cancellation after the first batch");
                        } catch (CairoException e) {
                            Assert.assertTrue(e.isInterruption());
                            Assert.assertTrue(rowCount < BATCH_ROW_COUNT);
                        }
                        breaker.reset();
                        Assert.assertEquals(sql, expectedCounts[q], count(factory, sqlExecutionContext));
                    }
                }
            } finally {
                ((SqlExecutionContextImpl) sqlExecutionContext).with(previous);
                sqlExecutionContext.setQueryEngine(previousEngine);
            }
        });
    }

    @Test
    public void testAsofJoinColumnAddedAfterDataAndParquet() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE l AS (SELECT x::int id, rnd_symbol('a', 'b', NULL) k, timestamp_sequence('2024-01-01', 3_600_000_000) ts FROM long_sequence(72)) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE r AS (SELECT x::int id, rnd_symbol('b', 'a', 'c') k, timestamp_sequence('2024-01-01T00:30', 5_400_000_000) ts FROM long_sequence(48)) TIMESTAMP(ts) PARTITION BY DAY");
            execute("ALTER TABLE l ADD COLUMN s SYMBOL");
            execute("ALTER TABLE r ADD COLUMN s SYMBOL");
            execute("ALTER TABLE r ADD COLUMN v VARCHAR");
            execute("ALTER TABLE r ADD COLUMN d DOUBLE");
            execute("INSERT INTO l SELECT 100 + x::int, rnd_symbol('a', 'b'), '2024-01-04'::timestamp + x * 600_000_000, rnd_symbol('x', 'y', NULL) FROM long_sequence(30)");
            execute("INSERT INTO r SELECT 100 + x::int, rnd_symbol('a', 'b'), '2024-01-04'::timestamp + x * 900_000_000, rnd_symbol('y', 'x', NULL), rnd_varchar('p', NULL), rnd_double() FROM long_sequence(20)");
            final TableData tl = loadTable("l");
            final TableData tr = loadTable("r");
            final int lId = tl.col("id"), lK = tl.col("k"), lS = tl.col("s"), lTs = tl.tsCol;
            final int rId = tr.col("id"), rK = tr.col("k"), rS = tr.col("s"), rV = tr.col("v"), rD = tr.col("d");
            final String[] queries = {
                    "SELECT l.id, r.id, r.v, r.d, l.ts FROM l ASOF JOIN r ON (k)",
                    "SELECT l.id, r.id, r.v, r.d, l.ts FROM l LT JOIN r ON (k)",
                    // the key columns hold NULL in the partitions before the column was added
                    "SELECT l.id, r.id, r.v, l.ts FROM l ASOF JOIN r ON (s)",
                    "SELECT l.id, r.id, r.v, l.ts FROM l LT JOIN r ON (s) TOLERANCE 2h",
                    "SELECT l.id, r.id, r.d FROM l ASOF JOIN r ON (k, s)",
                    "SELECT l.id, r.id, r.v FROM l ASOF JOIN r"
            };
            final String[] timestamps = {"ts", "ts", "ts", "ts", null, null};
            final int[][] matches = {
                    asofJoin(tl, tr, false, Long.MAX_VALUE, i -> tl.key(i, lK), j -> tr.key(j, rK)),
                    asofJoin(tl, tr, true, Long.MAX_VALUE, i -> tl.key(i, lK), j -> tr.key(j, rK)),
                    asofJoin(tl, tr, false, Long.MAX_VALUE, i -> tl.key(i, lS), j -> tr.key(j, rS)),
                    asofJoin(tl, tr, true, 7_200_000_000L, i -> tl.key(i, lS), j -> tr.key(j, rS)),
                    asofJoin(tl, tr, false, Long.MAX_VALUE, i -> tl.multiKey(i, lK, lS), j -> tr.multiKey(j, rK, rS)),
                    asofJoin(tl, tr, false, Long.MAX_VALUE, null, null)
            };
            final String[] expected = new String[queries.length];
            final StringSink sb = new StringSink();
            for (int q = 0; q < queries.length; q++) {
                sb.clear();
                if (q < 2) {
                    sb.put("id\tid1\tv\td\tts\n");
                    for (int i = 0; i < tl.rowCount; i++) {
                        final int j = matches[q][i];
                        sb.put(tl.cells[i][lId]).put('\t').put(j >= 0 ? tr.cells[j][rId] : "null").put('\t')
                                .put(j >= 0 ? tr.cells[j][rV] : "").put('\t').put(j >= 0 ? tr.cells[j][rD] : "null").put('\t')
                                .put(tl.cells[i][lTs]).put('\n');
                    }
                } else if (q < 4) {
                    sb.put("id\tid1\tv\tts\n");
                    for (int i = 0; i < tl.rowCount; i++) {
                        final int j = matches[q][i];
                        sb.put(tl.cells[i][lId]).put('\t').put(j >= 0 ? tr.cells[j][rId] : "null").put('\t')
                                .put(j >= 0 ? tr.cells[j][rV] : "").put('\t').put(tl.cells[i][lTs]).put('\n');
                    }
                } else if (q == 4) {
                    sb.put("id\tid1\td\n");
                    for (int i = 0; i < tl.rowCount; i++) {
                        final int j = matches[q][i];
                        sb.put(tl.cells[i][lId]).put('\t').put(j >= 0 ? tr.cells[j][rId] : "null").put('\t')
                                .put(j >= 0 ? tr.cells[j][rD] : "null").put('\n');
                    }
                } else {
                    sb.put("id\tid1\tv\n");
                    for (int i = 0; i < tl.rowCount; i++) {
                        final int j = matches[q][i];
                        sb.put(tl.cells[i][lId]).put('\t').put(j >= 0 ? tr.cells[j][rId] : "null").put('\t')
                                .put(j >= 0 ? tr.cells[j][rV] : "").put('\n');
                    }
                }
                expected[q] = sb.toString();
            }
            for (int q = 0; q < queries.length; q++) {
                assertBatch(queries[q], expected[q], timestamps[q]);
            }
            execute("ALTER TABLE l CONVERT PARTITION TO PARQUET LIST '2024-01-01', '2024-01-02'");
            execute("ALTER TABLE r CONVERT PARTITION TO PARQUET LIST '2024-01-01', '2024-01-02', '2024-01-03'");
            assertParquetPartitions("l", 2);
            assertParquetPartitions("r", 3);
            for (int q = 0; q < queries.length; q++) {
                assertBatch(queries[q], expected[q], timestamps[q]);
            }
        });
    }

    @Test
    public void testAsofJoinConformanceCases() throws Exception {
        assertMemoryLeak(() -> {
            // ASOF-BOUNDARY-01, ASOF-TOLERANCE-01 and ASOF-NULL-01 of the design, with timestamps in microseconds
            execute("CREATE TABLE r (k SYMBOL, ts TIMESTAMP, v VARCHAR) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE l (k SYMBOL, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("INSERT INTO r VALUES ('A', 1::timestamp, 'x'), ('B', 2::timestamp, 'b'), ('A', 3::timestamp, 'y'), ('A', 3::timestamp, 'z')");
            execute("INSERT INTO l VALUES ('B', 1::timestamp), ('A', 3::timestamp), ('A', 4::timestamp)");
            assertBatch("SELECT l.k, l.ts, r.v FROM l ASOF JOIN r ON (k)", """
                    k\tts\tv
                    B\t1970-01-01T00:00:00.000001Z\t
                    A\t1970-01-01T00:00:00.000003Z\tz
                    A\t1970-01-01T00:00:00.000004Z\tz
                    """, "ts");
            assertBatch("SELECT l.k, l.ts, r.v FROM l LT JOIN r ON (k)", """
                    k\tts\tv
                    B\t1970-01-01T00:00:00.000001Z\t
                    A\t1970-01-01T00:00:00.000003Z\tx
                    A\t1970-01-01T00:00:00.000004Z\tz
                    """, "ts");
            execute("CREATE TABLE r2 (k SYMBOL, ts TIMESTAMP, v VARCHAR) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE l2 (k SYMBOL, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("INSERT INTO r2 VALUES ('A', 1::timestamp, 'x'), ('A', 3::timestamp, 'z'), (NULL, 1::timestamp, 'n')");
            execute("INSERT INTO l2 VALUES (NULL, 1::timestamp), ('A', 4::timestamp), ('A', 5::timestamp)");
            assertBatch("SELECT l2.k, l2.ts, r2.v FROM l2 ASOF JOIN r2 ON (k) TOLERANCE 1U", """
                    k\tts\tv
                    \t1970-01-01T00:00:00.000001Z\tn
                    A\t1970-01-01T00:00:00.000004Z\tz
                    A\t1970-01-01T00:00:00.000005Z\t
                    """, "ts");
            assertBatch("SELECT l2.k, l2.ts, r2.v FROM l2 LT JOIN r2 ON (k)", """
                    k\tts\tv
                    \t1970-01-01T00:00:00.000001Z\t
                    A\t1970-01-01T00:00:00.000004Z\tz
                    A\t1970-01-01T00:00:00.000005Z\tz
                    """, "ts");
        });
    }

    @Test
    public void testAsofJoinEmptyAndSingleRowInputs() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE l (id INT, k SYMBOL, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE r (v INT, k SYMBOL, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            final String[] queries = {
                    "SELECT l.id, r.v, l.ts FROM l ASOF JOIN r ON (k)",
                    "SELECT l.id, r.v, l.ts FROM l LT JOIN r ON (k)",
                    "SELECT l.id, r.v, l.ts FROM l ASOF JOIN r",
                    "SELECT l.id, r.v, l.ts FROM l LT JOIN r TOLERANCE 1d"
            };
            for (String sql : queries) {
                assertBatch(sql, "id\tv\tts\n", "ts");
            }
            execute("INSERT INTO r VALUES (5, 'a', '2024-01-02')");
            for (String sql : queries) {
                assertBatch(sql, "id\tv\tts\n", "ts");
            }
            execute("INSERT INTO l VALUES (1, 'a', '2024-01-02')");
            assertBatch(queries[0], "id\tv\tts\n1\t5\t2024-01-02T00:00:00.000000Z\n", "ts");
            assertBatch(queries[1], "id\tv\tts\n1\tnull\t2024-01-02T00:00:00.000000Z\n", "ts");
            assertBatch(queries[2], "id\tv\tts\n1\t5\t2024-01-02T00:00:00.000000Z\n", "ts");
            assertBatch(queries[3], "id\tv\tts\n1\tnull\t2024-01-02T00:00:00.000000Z\n", "ts");
            execute("TRUNCATE TABLE r");
            for (String sql : queries) {
                assertBatch(sql, "id\tv\tts\n1\tnull\t2024-01-02T00:00:00.000000Z\n", "ts");
            }
            // the slave starts after the master ends, or ends before it starts
            execute("INSERT INTO r VALUES (6, 'a', '2024-01-03')");
            for (String sql : queries) {
                assertBatch(sql, "id\tv\tts\n1\tnull\t2024-01-02T00:00:00.000000Z\n", "ts");
            }
            execute("INSERT INTO l VALUES (2, 'a', '2024-01-04'), (3, 'b', '2024-01-05')");
            final String keyedExpected = """
                    id\tv\tts
                    1\tnull\t2024-01-02T00:00:00.000000Z
                    2\t6\t2024-01-04T00:00:00.000000Z
                    3\tnull\t2024-01-05T00:00:00.000000Z
                    """;
            assertBatch(queries[0], keyedExpected, "ts");
            assertBatch(queries[1], keyedExpected, "ts");
            assertBatch(queries[2], """
                    id\tv\tts
                    1\tnull\t2024-01-02T00:00:00.000000Z
                    2\t6\t2024-01-04T00:00:00.000000Z
                    3\t6\t2024-01-05T00:00:00.000000Z
                    """, "ts");
            assertBatch(queries[3], keyedExpected, "ts");
        });
    }

    @Test
    public void testAsofJoinExplain() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t (id INT, k SYMBOL, k2 SYMBOL, j INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE u (v INT, k SYMBOL, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE n (w INT, k SYMBOL, ts TIMESTAMP_NS) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE w (c INT, j INT)");
            final String plan = """
                    ---------------------------------------------------
                    | Id | Operation                | Table | Workers |
                    ---------------------------------------------------
                    |  0 | Projection               |       |       1 |
                    |* 1 | └─Asof Join Frame Lookup |       |       1 |
                    |  2 |   ├─Table Scan           | t     |       1 |
                    |  3 |   └─Table Scan           | u     |       1 |
                    ---------------------------------------------------
                    
                      0 - columns: [t.id, u.v]
                      1 - condition: t.k = u.k
                          tolerance: 10s
                    """;
            assertExplain("SELECT t.id, u.v FROM t ASOF JOIN u ON (k) TOLERANCE 10s", plan, 3);
            // hints for unindexed tables or legacy-only searches leave the plan on standard Frame Lookup
            for (String hint : new String[]{"asof_dense", "asof_index", "asof_linear", "asof_memoized", "asof_memoized_driveby"}) {
                assertExplain("SELECT /*+ " + hint + "(t u) */ t.id, u.v FROM t ASOF JOIN u ON (k) TOLERANCE 10s", plan, 3);
            }
            // asof_index on an indexed right SYMBOL column switches to indexed Frame Lookup for both ASOF and LT
            execute("CREATE TABLE ui (v INT, k SYMBOL INDEX TYPE POSTING, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            assertExplain("SELECT /*+ asof_index(t ui) */ t.id, ui.v FROM t ASOF JOIN ui ON (k) TOLERANCE 10s", """
                    -------------------------------------------------------------
                    | Id | Operation                          | Table | Workers |
                    -------------------------------------------------------------
                    |  0 | Projection                         |       |       1 |
                    |* 1 | └─Asof Join Frame Lookup (Indexed) |       |       1 |
                    |  2 |   ├─Table Scan                     | t     |       1 |
                    |  3 |   └─Table Scan                     | ui    |       1 |
                    -------------------------------------------------------------
                    
                      0 - columns: [t.id, ui.v]
                      1 - condition: t.k = ui.k
                          tolerance: 10s
                    """, 3);
            assertExplain("SELECT /*+ asof_index(t ui) */ t.id, ui.v FROM t LT JOIN ui ON (k) TOLERANCE 10s", """
                    -----------------------------------------------------------
                    | Id | Operation                        | Table | Workers |
                    -----------------------------------------------------------
                    |  0 | Projection                       |       |       1 |
                    |* 1 | └─Lt Join Frame Lookup (Indexed) |       |       1 |
                    |  2 |   ├─Table Scan                   | t     |       1 |
                    |  3 |   └─Table Scan                   | ui    |       1 |
                    -----------------------------------------------------------
                    
                      0 - columns: [t.id, ui.v]
                      1 - condition: t.k = ui.k
                          tolerance: 10s
                    """, 3);
            assertExplain("SELECT t.id, u.v FROM t LT JOIN u", """
                    -------------------------------------------------
                    | Id | Operation              | Table | Workers |
                    -------------------------------------------------
                    |  0 | Projection             |       |       1 |
                    |  1 | └─Lt Join Frame Lookup |       |       1 |
                    |  2 |   ├─Table Scan         | t     |       1 |
                    |  3 |   └─Table Scan         | u     |       1 |
                    -------------------------------------------------
                    
                      0 - columns: [t.id, u.v]
                    """, 3);
            // the TOLERANCE is in the units of the more precise timestamp
            assertExplain("SELECT t.id, n.w FROM t ASOF JOIN n TOLERANCE 1500n", """
                    ---------------------------------------------------
                    | Id | Operation                | Table | Workers |
                    ---------------------------------------------------
                    |  0 | Projection               |       |       1 |
                    |* 1 | └─Asof Join Frame Lookup |       |       1 |
                    |  2 |   ├─Table Scan           | t     |       1 |
                    |  3 |   └─Table Scan           | n     |       1 |
                    ---------------------------------------------------
                    
                      0 - columns: [t.id, n.w]
                      1 - tolerance: 1500n
                    """, 3);
            assertExplain("SELECT t.id, u.v FROM t LT JOIN u ON t.k = u.k AND t.k2 = u.k TOLERANCE 90m", """
                    -------------------------------------------------
                    | Id | Operation              | Table | Workers |
                    -------------------------------------------------
                    |  0 | Projection             |       |       1 |
                    |* 1 | └─Lt Join Frame Lookup |       |       1 |
                    |  2 |   ├─Table Scan         | t     |       1 |
                    |  3 |   └─Table Scan         | u     |       1 |
                    -------------------------------------------------
                    
                      0 - columns: [t.id, u.v]
                      1 - condition: t.k = u.k AND t.k2 = u.k
                          tolerance: 90m
                    """, 3);
            assertExplain("SELECT t.id, u.v, w.c FROM t JOIN w ON t.j = w.j ASOF JOIN u ON (k) TOLERANCE 1500T WHERE u.v > t.id", """
                    -----------------------------------------------------
                    | Id | Operation                  | Table | Workers |
                    -----------------------------------------------------
                    |  0 | Projection                 |       |       1 |
                    |* 1 | └─Filter                   |       |       1 |
                    |* 2 |   └─Asof Join Frame Lookup |       |       1 |
                    |* 3 |     ├─Hash Join            |       |       1 |
                    |  4 |     │ ├─Table Scan         | t     |       1 |
                    |  5 |     │ └─Hash Build         |       |       1 |
                    |  6 |     │   └─Table Scan       | w     |       1 |
                    |  7 |     └─Table Scan           | u     |       1 |
                    -----------------------------------------------------
                    
                      0 - columns: [t.id, u.v, w.c]
                      1 - filter: u.v > t.id
                      2 - condition: t.k = u.k
                          tolerance: 1500T
                      3 - condition: t.j = w.j
                    """, 7);
            final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            try (SqlCompiler compiler = engine.getSqlCompiler()) {
                final StringSink sweep = new StringSink();
                TestUtils.printSql(compiler, sqlExecutionContext, "explain select t.id, s.v from t asof join "
                        + "(select ts, k, max(v) v from u sample by 1s) s on (k)", sweep);
                TestUtils.assertContains(sweep, "Asof Join Sweep");
            } finally {
                sqlExecutionContext.setQueryEngine(previousEngine);
            }
        });
    }

    @Test
    public void testAsofJoinKeysOfEveryTypeMatchLegacy() throws Exception {
        assertMemoryLeak(() -> {
            createAllTypes(300, "HOUR");
            execute("""
                    CREATE TABLE b AS (
                        SELECT *, a_symbol::string s_str, a_symbol::varchar s_vc, a_string::varchar str_vc
                        FROM all_types WHERE a_int % 3 = 0
                    ) TIMESTAMP(ts) PARTITION BY HOUR""");
            final TableData a = loadTable("all_types");
            final TableData b = loadTable("b");
            final int aTs = a.tsCol, bTs = b.tsCol, aLong = a.col("a_long"), bLong = b.col("a_long");
            final StringSink sb = new StringSink();
            for (String column : SORT_KEY_COLUMNS) {
                final int ca = a.col(column);
                final int cb = b.col(column);
                final int[] asofM = asofJoin(a, b, false, Long.MAX_VALUE, i -> a.key(i, ca), j -> b.key(j, cb));
                sb.clear();
                sb.put("ts\tts1\ta_long\n");
                for (int i = 0; i < a.rowCount; i++) {
                    final int j = asofM[i];
                    sb.put(a.cells[i][aTs]).put('\t').put(j >= 0 ? b.cells[j][bTs] : "").put('\t')
                            .put(j >= 0 ? b.cells[j][bLong] : "null").put('\n');
                }
                assertBatch("SELECT a.ts, b.ts, b.a_long FROM all_types a ASOF JOIN b ON a." + column + " = b." + column, sb.toString(), "ts");

                final int[] ltM = asofJoin(a, b, true, Long.MAX_VALUE, i -> a.key(i, ca), j -> b.key(j, cb));
                final String unmatchedCol = nullCell(b.colTypes[cb]);
                sb.clear();
                sb.put("ts\tts1\t").put(column).put('\n');
                for (int i = 0; i < a.rowCount; i++) {
                    final int j = ltM[i];
                    sb.put(a.cells[i][aTs]).put('\t').put(j >= 0 ? b.cells[j][bTs] : "").put('\t')
                            .put(j >= 0 ? b.cells[j][cb] : unmatchedCol).put('\n');
                }
                assertBatch("SELECT a.ts, b.ts, b." + column + " FROM all_types a LT JOIN b ON a." + column + " = b." + column, sb.toString(), "ts");
            }
            final String[][] mixed = {
                    {"a_symbol", "s_str"}, {"a_symbol", "s_vc"}, {"a_string", "str_vc"}, {"a_varchar", "str_vc"}, {"a_string", "s_str"}
            };
            for (String[] pair : mixed) {
                final int ca = a.col(pair[0]);
                final int cb = b.col(pair[1]);
                final int[] asofM = asofJoin(a, b, false, Long.MAX_VALUE, i -> a.key(i, ca), j -> b.key(j, cb));
                sb.clear();
                sb.put("ts\tts1\ta_long\n");
                for (int i = 0; i < a.rowCount; i++) {
                    final int j = asofM[i];
                    sb.put(a.cells[i][aTs]).put('\t').put(j >= 0 ? b.cells[j][bTs] : "").put('\t')
                            .put(j >= 0 ? b.cells[j][bLong] : "null").put('\n');
                }
                assertBatch("SELECT a.ts, b.ts, b.a_long FROM all_types a ASOF JOIN b ON a." + pair[0] + " = b." + pair[1], sb.toString(), "ts");

                final int[] ltM = asofJoin(b, a, true, Long.MAX_VALUE, i -> b.key(i, cb), j -> a.key(j, ca));
                sb.clear();
                sb.put("ts\tts1\ta_long\n");
                for (int i = 0; i < b.rowCount; i++) {
                    final int j = ltM[i];
                    sb.put(b.cells[i][bTs]).put('\t').put(j >= 0 ? a.cells[j][aTs] : "").put('\t')
                            .put(j >= 0 ? a.cells[j][aLong] : "null").put('\n');
                }
                assertBatch("SELECT b.ts, a.ts, a.a_long FROM b LT JOIN all_types a ON a." + pair[0] + " = b." + pair[1], sb.toString(), "ts");
            }
            final int aInt = a.col("a_int"), aSym = a.col("a_symbol"), aL256 = a.col("a_long256");
            final int bInt = b.col("a_int"), bSVc = b.col("s_vc"), bL256 = b.col("a_long256");
            final int[] multiAsof = asofJoin(a, b, false, Long.MAX_VALUE, i -> a.multiKey(i, aInt, aSym, aL256), j -> b.multiKey(j, bInt, bSVc, bL256));
            sb.clear();
            sb.put("ts\tts1\n");
            for (int i = 0; i < a.rowCount; i++) {
                final int j = multiAsof[i];
                sb.put(a.cells[i][aTs]).put('\t').put(j >= 0 ? b.cells[j][bTs] : "").put('\n');
            }
            assertBatch("SELECT a.ts, b.ts FROM all_types a ASOF JOIN b ON a.a_int = b.a_int AND a.a_symbol = b.s_vc AND a.a_long256 = b.a_long256", sb.toString(), "ts");

            final int aD256 = a.col("a_decimal256"), aUuid = a.col("a_uuid");
            final int bD256 = b.col("a_decimal256"), bUuid = b.col("a_uuid");
            final int[] multiLt = asofJoin(a, b, true, Long.MAX_VALUE, i -> a.multiKey(i, aD256, aUuid), j -> b.multiKey(j, bD256, bUuid));
            sb.clear();
            sb.put("ts\tts1\n");
            for (int i = 0; i < a.rowCount; i++) {
                final int j = multiLt[i];
                sb.put(a.cells[i][aTs]).put('\t').put(j >= 0 ? b.cells[j][bTs] : "").put('\n');
            }
            assertBatch("SELECT a.ts, b.ts FROM all_types a LT JOIN b ON a.a_decimal256 = b.a_decimal256 AND a.a_uuid = b.a_uuid", sb.toString(), "ts");

            // designated timestamps of different precision compare in nanoseconds, and the TOLERANCE is in nanoseconds
            execute("CREATE TABLE n AS (SELECT a_symbol, a_long, ts::timestamp_ns + 3_000 ts FROM all_types WHERE a_int % 2 = 0) TIMESTAMP(ts) PARTITION BY HOUR");
            final TableData n = loadTable("n");
            final int nSym = n.col("a_symbol"), nLong = n.col("a_long"), nTs = n.tsCol;
            final String[] mixedSqls = {
                    "SELECT a.ts, n.ts, n.a_long FROM all_types a ASOF JOIN n ON (a_symbol)",
                    "SELECT a.ts, n.ts, n.a_long FROM all_types a LT JOIN n ON (a_symbol) TOLERANCE 20s",
                    "SELECT n.ts, a.ts, a.a_long FROM n ASOF JOIN all_types a ON (a_symbol) TOLERANCE 5000n",
                    "SELECT n.ts, a.ts, a.a_long FROM n LT JOIN all_types a",
                    "SELECT n.ts, a.ts, a.a_long FROM n ASOF JOIN all_types a TOLERANCE 2U"
            };
            final int[][] mixedMatches = {
                    asofJoin(a, n, false, Long.MAX_VALUE, i -> a.key(i, aSym), j -> n.key(j, nSym)),
                    asofJoin(a, n, true, 20_000_000_000L, i -> a.key(i, aSym), j -> n.key(j, nSym)),
                    asofJoin(n, a, false, 5_000L, i -> n.key(i, nSym), j -> a.key(j, aSym)),
                    asofJoin(n, a, true, Long.MAX_VALUE, null, null),
                    asofJoin(n, a, false, 2_000L, null, null)
            };
            for (int q = 0; q < mixedSqls.length; q++) {
                final TableData left = q < 2 ? a : n;
                final TableData right = q < 2 ? n : a;
                final int rLong = q < 2 ? nLong : aLong;
                sb.clear();
                sb.put("ts\tts1\ta_long\n");
                for (int i = 0; i < left.rowCount; i++) {
                    final int j = mixedMatches[q][i];
                    sb.put(left.cells[i][left.tsCol]).put('\t').put(j >= 0 ? right.cells[j][right.tsCol] : "").put('\t')
                            .put(j >= 0 ? right.cells[j][rLong] : "null").put('\n');
                }
                assertBatch(mixedSqls[q], sb.toString(), "ts");
            }
        });
    }

    @Test
    public void testAsofJoinLargeInputsMatchLegacy() throws Exception {
        assertMemoryLeak(() -> {
            // more rows than a morsel, and more keys than the copies hold before a compaction
            execute("""
                    CREATE TABLE l AS (
                        SELECT x id, (x % 5_000)::int k, (x % 3)::int k3, timestamp_sequence('2024-01-01', 700_000) ts FROM long_sequence(135_000)
                    ) TIMESTAMP(ts) PARTITION BY HOUR""");
            execute("""
                    CREATE TABLE r AS (
                        SELECT x id, ((x * 7) % 5_000)::int k, rnd_varchar(1, 20, 1) s, ('2023-12-31T23:00'::timestamp + (x / 4) * 1_900_000)::timestamp ts
                        FROM long_sequence(240_000)
                    ) TIMESTAMP(ts) PARTITION BY HOUR""");
            // a dense slave with few keys: copies are due for compaction while the output maps rows
            execute("""
                    CREATE TABLE d AS (
                        SELECT x id, (x % 3)::int k, timestamp_sequence('2024-01-01', 2_000) ts FROM long_sequence(400_000)
                    ) TIMESTAMP(ts) PARTITION BY HOUR""");
            final String[] queries = {
                    "SELECT l.id, r.id, r.s FROM l ASOF JOIN r ON (k)",
                    "SELECT l.id, r.id, r.s FROM l LT JOIN r ON (k) TOLERANCE 30m",
                    "SELECT l.id, r.id FROM l ASOF JOIN r",
                    "SELECT l.id, r.id FROM l LT JOIN r TOLERANCE 1s",
                    "SELECT l.id, d.id FROM l ASOF JOIN d ON l.k3 = d.k",
                    "SELECT l.id, d.id FROM l LT JOIN d",
                    "SELECT count() c, count(r.id) m, sum(r.id) s FROM l ASOF JOIN r ON (k)"
            };
            final int lN = 135_000, rN = 240_000, dN = 400_000;
            final String[] rS = new String[rN];
            final QueryEngine prevEng = sqlExecutionContext.getQueryEngine();
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            try (RecordCursorFactory rf = select("SELECT s FROM r"); RecordCursor rc = rf.getCursor(sqlExecutionContext)) {
                final Record rec = rc.getRecord();
                final StringSink cell = new StringSink();
                int idx = 0;
                while (rc.hasNext()) {
                    cell.clear();
                    CursorPrinter.printColumn(rec, rf.getMetadata(), 0, cell);
                    rS[idx++] = cell.toString();
                }
            } finally {
                sqlExecutionContext.setQueryEngine(prevEng);
            }
            final long base2024 = MicrosTimestampDriver.INSTANCE.parseFloorLiteral("2024-01-01");
            final long baseR = MicrosTimestampDriver.INSTANCE.parseFloorLiteral("2023-12-31T23:00");
            final int[] m0 = new int[lN];
            final int[] m1 = new int[lN];
            final int[] m2 = new int[lN];
            final int[] m3 = new int[lN];
            final int[] m4 = new int[lN];
            final int[] m5 = new int[lN];
            final int[] latestRk = new int[5_000];
            final int[] latestRkLt = new int[5_000];
            Arrays.fill(latestRk, -1);
            Arrays.fill(latestRkLt, -1);
            int rjAsof = 0, rjLt = 0, latestR = -1, latestRLt = -1;
            final int[] latestDk = new int[3];
            Arrays.fill(latestDk, -1);
            int djAsof = 0, djLt = 0, latestDLt = -1;
            for (int i = 0; i < lN; i++) {
                final long lx = i + 1L;
                final long lTs = base2024 + i * 700_000L;
                final int lk = (int) (lx % 5_000);
                final int lk3 = (int) (lx % 3);
                while (rjAsof < rN && baseR + ((rjAsof + 1L) / 4L) * 1_900_000L <= lTs) {
                    latestRk[(int) (((rjAsof + 1L) * 7L) % 5_000)] = rjAsof;
                    latestR = rjAsof++;
                }
                while (rjLt < rN && baseR + ((rjLt + 1L) / 4L) * 1_900_000L < lTs) {
                    latestRkLt[(int) (((rjLt + 1L) * 7L) % 5_000)] = rjLt;
                    latestRLt = rjLt++;
                }
                m0[i] = latestRk[lk];
                int c1 = latestRkLt[lk];
                if (c1 >= 0 && lTs - (baseR + ((c1 + 1L) / 4L) * 1_900_000L) > 1_800_000_000L) {
                    c1 = -1;
                }
                m1[i] = c1;
                m2[i] = latestR;
                int c3 = latestRLt;
                if (c3 >= 0 && lTs - (baseR + ((c3 + 1L) / 4L) * 1_900_000L) > 1_000_000L) {
                    c3 = -1;
                }
                m3[i] = c3;
                while (djAsof < dN && base2024 + djAsof * 2_000L <= lTs) {
                    latestDk[(int) ((djAsof + 1L) % 3)] = djAsof++;
                }
                while (djLt < dN && base2024 + djLt * 2_000L < lTs) {
                    latestDLt = djLt++;
                }
                m4[i] = latestDk[lk3];
                m5[i] = latestDLt;
            }
            final String[] expected = new String[queries.length];
            final StringSink sb = new StringSink();
            sb.put("id\tid1\ts\n");
            long matchedCount = 0, matchedSum = 0;
            for (int i = 0; i < lN; i++) {
                final int j = m0[i];
                sb.put(i + 1L).put('\t').put(j >= 0 ? Long.toString(j + 1L) : "null").put('\t').put(j >= 0 ? rS[j] : "").put('\n');
                if (j >= 0) {
                    matchedCount++;
                    matchedSum += j + 1L;
                }
            }
            expected[0] = sb.toString();
            expected[6] = "c\tm\ts\n" + lN + '\t' + matchedCount + '\t' + matchedSum + '\n';
            sb.clear();
            sb.put("id\tid1\ts\n");
            for (int i = 0; i < lN; i++) {
                final int j = m1[i];
                sb.put(i + 1L).put('\t').put(j >= 0 ? Long.toString(j + 1L) : "null").put('\t').put(j >= 0 ? rS[j] : "").put('\n');
            }
            expected[1] = sb.toString();
            final int[][] idOnly = {null, null, m2, m3, m4, m5};
            for (int q = 2; q <= 5; q++) {
                sb.clear();
                sb.put("id\tid1\n");
                for (int i = 0; i < lN; i++) {
                    final int j = idOnly[q][i];
                    sb.put(i + 1L).put('\t').put(j >= 0 ? Long.toString(j + 1L) : "null").put('\n');
                }
                expected[q] = sb.toString();
            }
            for (int q = 0; q < queries.length; q++) {
                assertBatch(queries[q], expected[q], null, false);
                sqlExecutionContext.changePageFrameSizes(100, 1_000);
                try {
                    assertBatch(queries[q], expected[q], null, false);
                } finally {
                    sqlExecutionContext.restoreToDefaultPageFrameSizes();
                }
            }
        });
    }

    @Test
    public void testAsofJoinMatchesLegacy() throws Exception {
        assertMemoryLeak(() -> {
            createAsofTables();
            final TableData tl = loadTable("l");
            final TableData tr = loadTable("r");
            final int lId = tl.col("id"), lK = tl.col("k"), lK2 = tl.col("k2"), lVk = tl.col("vk"), lSk = tl.col("sk"), lTs = tl.tsCol;
            final int rId = tr.col("id"), rK = tr.col("k"), rVk = tr.col("vk"), rSk = tr.col("sk"), rV = tr.col("v"), rS = tr.col("s"), rTs = tr.tsCol;
            final TableData trGtHalf = tr.filter(j -> tr.doubleVals[j][rV] > 0.5);
            final TableData tlMod5 = tl.filter(i -> tl.longVals[i][lId] % 5 == 0);
            final StringSink sb = new StringSink();
            for (String join : new String[]{"ASOF", "LT"}) {
                final boolean isLt = join.equals("LT");
                final String jClause = join + " JOIN";
                final int[] mK = asofJoin(tl, tr, isLt, Long.MAX_VALUE, i -> tl.key(i, lK), j -> tr.key(j, rK));
                final int[] mVk = asofJoin(tl, tr, isLt, Long.MAX_VALUE, i -> tl.key(i, lVk), j -> tr.key(j, rVk));
                final int[] mSk = asofJoin(tl, tr, isLt, Long.MAX_VALUE, i -> tl.key(i, lSk), j -> tr.key(j, rSk));
                final int[] mKvk = asofJoin(tl, tr, isLt, Long.MAX_VALUE, i -> tl.key(i, lK), j -> tr.key(j, rVk));
                final int[] mSkK = asofJoin(tl, tr, isLt, Long.MAX_VALUE, i -> tl.key(i, lSk), j -> tr.key(j, rK));
                final int[] mMulti = asofJoin(tl, tr, isLt, Long.MAX_VALUE, i -> tl.multiKey(i, lK, lVk), j -> tr.multiKey(j, rK, rVk));
                final int[] mSameSlave = asofJoin(tl, tr, isLt, Long.MAX_VALUE, i -> tl.multiKey(i, lK, lK2), j -> tr.multiKey(j, rK, rK));
                final int[] mKeyless = asofJoin(tl, tr, isLt, Long.MAX_VALUE, null, null);
                final int[] mK10s = asofJoin(tl, tr, isLt, 10_000_000L, i -> tl.key(i, lK), j -> tr.key(j, rK));
                final int[] mKeyless3s = asofJoin(tl, tr, isLt, 3_000_000L, null, null);
                final int[] mPreFilt = asofJoin(tl, trGtHalf, isLt, Long.MAX_VALUE, i -> tl.key(i, lK), j -> trGtHalf.key(j, rK));
                final int[] mSelf = asofJoin(tl, tl, isLt, Long.MAX_VALUE, i -> tl.key(i, lK), j -> tl.key(j, lK));
                final int[] mSelfMod5 = asofJoin(tl, tlMod5, isLt, Long.MAX_VALUE, i -> tl.key(i, lK), j -> tlMod5.key(j, lK));

                // 0: SELECT l.id, l.ts, r.id, r.v, r.s FROM l #J r ON (k)
                sb.clear();
                sb.put("id\tts\tid1\tv\ts\n");
                for (int i = 0; i < tl.rowCount; i++) {
                    final int j = mK[i];
                    sb.put(tl.cells[i][lId]).put('\t').put(tl.cells[i][lTs]).put('\t').put(j >= 0 ? tr.cells[j][rId] : "null").put('\t')
                            .put(j >= 0 ? tr.cells[j][rV] : "null").put('\t').put(j >= 0 ? tr.cells[j][rS] : "").put('\n');
                }
                assertBatch("SELECT l.id, l.ts, r.id, r.v, r.s FROM l " + jClause + " r ON (k)", sb.toString(), "ts");

                // 1, 2: vk, sk
                final int[][] idIdS = {mVk, mSk};
                final String[] idIdSCol = {"vk", "sk"};
                for (int q = 0; q < 2; q++) {
                    sb.clear();
                    sb.put("id\tid1\ts\n");
                    for (int i = 0; i < tl.rowCount; i++) {
                        final int j = idIdS[q][i];
                        sb.put(tl.cells[i][lId]).put('\t').put(j >= 0 ? tr.cells[j][rId] : "null").put('\t').put(j >= 0 ? tr.cells[j][rS] : "").put('\n');
                    }
                    assertBatch("SELECT l.id, r.id, r.s FROM l " + jClause + " r ON (" + idIdSCol[q] + ")", sb.toString(), null);
                }

                // 3, 4, 5, 9, 10, hints (15-18)
                final int[][] pairMatches = {mKvk, mSkK, mMulti, mK10s, mKeyless3s, mK, mK10s, mK, mK};
                final String[] pairSqls = {
                        "SELECT l.id, r.id FROM l " + jClause + " r ON l.k = r.vk",
                        "SELECT l.id, r.id FROM l " + jClause + " r ON l.sk = r.k",
                        "SELECT l.id, r.id FROM l " + jClause + " r ON (k, vk)",
                        "SELECT l.id, r.id FROM l " + jClause + " r ON (k) TOLERANCE 10s",
                        "SELECT l.id, r.id FROM l " + jClause + " r TOLERANCE 3s",
                        "SELECT /*+ asof_dense(l r) */ l.id, r.id FROM l " + jClause + " r ON (k)",
                        "SELECT /*+ asof_linear(l r) */ l.id, r.id FROM l " + jClause + " r ON (k) TOLERANCE 10s",
                        "SELECT /*+ asof_memoized(l r) */ l.id, r.id FROM l " + jClause + " r ON (k)",
                        "SELECT /*+ asof_memoized_driveby(l r) */ l.id, r.id FROM l " + jClause + " r ON (k)"
                };
                for (int q = 0; q < pairSqls.length; q++) {
                    sb.clear();
                    sb.put("id\tid1\n");
                    for (int i = 0; i < tl.rowCount; i++) {
                        final int j = pairMatches[q][i];
                        sb.put(tl.cells[i][lId]).put('\t').put(j >= 0 ? tr.cells[j][rId] : "null").put('\n');
                    }
                    assertBatch(pairSqls[q], sb.toString(), null);
                }

                // 6: one slave column for two master columns
                sb.clear();
                sb.put("id\tk\tk2\tid1\n");
                for (int i = 0; i < tl.rowCount; i++) {
                    final int j = mSameSlave[i];
                    sb.put(tl.cells[i][lId]).put('\t').put(tl.cells[i][lK]).put('\t').put(tl.cells[i][lK2]).put('\t')
                            .put(j >= 0 ? tr.cells[j][rId] : "null").put('\n');
                }
                assertBatch("SELECT l.id, l.k, l.k2, r.id FROM l " + jClause + " r ON l.k = r.k AND l.k2 = r.k", sb.toString(), null);

                // 7, 8: keyless and ON l.ts = r.ts
                sb.clear();
                sb.put("id\tid1\tts\n");
                for (int i = 0; i < tl.rowCount; i++) {
                    final int j = mKeyless[i];
                    sb.put(tl.cells[i][lId]).put('\t').put(j >= 0 ? tr.cells[j][rId] : "null").put('\t').put(j >= 0 ? tr.cells[j][rTs] : "").put('\n');
                }
                assertBatch("SELECT l.id, r.id, r.ts FROM l " + jClause + " r", sb.toString(), null);
                assertBatch("SELECT l.id, r.id, r.ts FROM l " + jClause + " r ON l.ts = r.ts", sb.toString(), null);

                // 11: WHERE l.id % 3 = 0
                sb.clear();
                sb.put("id\tid1\n");
                for (int i = 0; i < tl.rowCount; i++) {
                    if (tl.longVals[i][lId] % 3 == 0) {
                        final int j = mK[i];
                        sb.put(tl.cells[i][lId]).put('\t').put(j >= 0 ? tr.cells[j][rId] : "null").put('\n');
                    }
                }
                assertBatch("SELECT l.id, r.id FROM l " + jClause + " r ON (k) WHERE l.id % 3 = 0", sb.toString(), null);

                // 12: post-filter WHERE r.v > 0.5
                sb.clear();
                sb.put("id\tid1\tv\n");
                for (int i = 0; i < tl.rowCount; i++) {
                    final int j = mK[i];
                    if (j >= 0 && tr.doubleVals[j][rV] > 0.5) {
                        sb.put(tl.cells[i][lId]).put('\t').put(tr.cells[j][rId]).put('\t').put(tr.cells[j][rV]).put('\n');
                    }
                }
                assertBatch("SELECT l.id, r.id, r.v FROM l " + jClause + " r ON (k) WHERE r.v > 0.5", sb.toString(), null);

                // 13: pre-filter (SELECT * FROM r WHERE v > 0.5)
                sb.clear();
                sb.put("id\tid1\tv\n");
                for (int i = 0; i < tl.rowCount; i++) {
                    final int j = mPreFilt[i];
                    sb.put(tl.cells[i][lId]).put('\t').put(j >= 0 ? trGtHalf.cells[j][rId] : "null").put('\t')
                            .put(j >= 0 ? trGtHalf.cells[j][rV] : "null").put('\n');
                }
                assertBatch("SELECT l.id, r.id, r.v FROM l " + jClause + " (SELECT * FROM r WHERE v > 0.5) r ON (k)", sb.toString(), null);

                // 14: WHERE r.id IS NULL OR l.id + r.id > 3_000
                sb.clear();
                sb.put("id\tid1\n");
                for (int i = 0; i < tl.rowCount; i++) {
                    final int j = mK[i];
                    if (j < 0 || tl.longVals[i][lId] + tr.longVals[j][rId] > 3_000) {
                        sb.put(tl.cells[i][lId]).put('\t').put(j >= 0 ? tr.cells[j][rId] : "null").put('\n');
                    }
                }
                assertBatch("SELECT l.id, r.id FROM l " + jClause + " r ON (k) WHERE r.id IS NULL OR l.id + r.id > 3_000", sb.toString(), null);

                // 19, 20: self-joins
                sb.clear();
                sb.put("id\tid1\n");
                for (int i = 0; i < tl.rowCount; i++) {
                    final int j = mSelf[i];
                    sb.put(tl.cells[i][lId]).put('\t').put(j >= 0 ? tl.cells[j][lId] : "null").put('\n');
                }
                assertBatch("SELECT a.id, b.id FROM l a " + jClause + " l b ON (k)", sb.toString(), null);

                sb.clear();
                sb.put("id\tid1\tk\n");
                for (int i = 0; i < tl.rowCount; i++) {
                    final int j = mSelfMod5[i];
                    sb.put(tl.cells[i][lId]).put('\t').put(j >= 0 ? tlMod5.cells[j][lId] : "null").put('\t')
                            .put(j >= 0 ? tlMod5.cells[j][lK] : "").put('\n');
                }
                assertBatch("SELECT a.id, b.id, b.k FROM l a " + jClause + " (SELECT * FROM l WHERE id % 5 = 0) b ON (k)", sb.toString(), null);
            }
            // a filter over the join that fails to compile fails after both inputs are generated
            for (String join : new String[]{"ASOF", "LT", "SPLICE"}) {
                final String sql = "SELECT l.id FROM l " + join + " JOIN r ON (k) WHERE r.s ~ '[' OR l.id > 0";
                assertBatchFails(sql, "[" + sql.indexOf("[") + "] Unclosed character class");
            }
        });
    }

    @Test
    public void testAsofJoinNullTimestampsMatchLegacy() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE l AS (SELECT x id, rnd_symbol('a', 'b') k, timestamp_sequence(0, 1_000) ts FROM long_sequence(10)) TIMESTAMP(ts) PARTITION BY DAY");
            final String nullFirst = "(SELECT * FROM (SELECT x id, CASE WHEN x % 2 = 0 THEN 'a' ELSE 'b' END::varchar k, CASE WHEN x = 1 THEN NULL ELSE (x * 1_000)::timestamp END ts FROM long_sequence(5)) TIMESTAMP(ts))";
            for (String sql : new String[]{
                    "SELECT l.id, r.id FROM l ASOF JOIN " + nullFirst + " r ON (k)",
                    "SELECT l.id, r.id FROM l LT JOIN " + nullFirst + " r",
                    "SELECT l.id, r.id FROM l ASOF JOIN " + nullFirst + " r TOLERANCE 1s"
            }) {
                assertBatchFails(sql, "designated timestamp column cannot be NULL");
            }
            // master rows with a NULL timestamp lead and match nothing
            final TableData tl = loadTable("l");
            final int lId = tl.col("id"), lK = tl.col("k");
            final String[][] mCells = new String[6][3];
            final boolean[][] mNulls = new boolean[6][3];
            final long[][] mLongs = new long[6][3];
            final double[][] mDoubles = new double[6][3];
            final long[] mTs = new long[6];
            for (int i = 0; i < 6; i++) {
                final int x = i + 1;
                mCells[i][0] = Integer.toString(x);
                mCells[i][1] = x % 2 == 0 ? "a" : "b";
                mTs[i] = x <= 2 ? Numbers.LONG_NULL : x * 1_500L;
                mNulls[i][2] = x <= 2;
                mLongs[i][0] = x;
                mLongs[i][2] = mTs[i];
                mCells[i][2] = formatMicros(mTs[i]);
            }
            final TableData tm = new TableData(
                    new String[]{"id", "k", "ts"},
                    new int[]{ColumnType.LONG, ColumnType.VARCHAR, ColumnType.TIMESTAMP_MICRO},
                    2, mCells, mNulls, mLongs, mDoubles, mTs
            );
            final String nullMaster = "(SELECT * FROM (SELECT x id, CASE WHEN x % 2 = 0 THEN 'a' ELSE 'b' END::varchar k, CASE WHEN x <= 2 THEN NULL ELSE (x * 1_500)::timestamp END ts FROM long_sequence(6)) TIMESTAMP(ts))";
            final String[] queries = {
                    "SELECT m.id, l.id FROM " + nullMaster + " m ASOF JOIN l ON (k)",
                    "SELECT m.id, l.id FROM " + nullMaster + " m LT JOIN l TOLERANCE 1s",
                    "SELECT m.id, l.id FROM " + nullMaster + " m ASOF JOIN l TOLERANCE 1s"
            };
            final int[][] matches = {
                    asofJoin(tm, tl, false, Long.MAX_VALUE, i -> tm.key(i, 1), j -> tl.key(j, lK)),
                    asofJoin(tm, tl, true, 1_000_000L, null, null),
                    asofJoin(tm, tl, false, 1_000_000L, null, null)
            };
            final StringSink sb = new StringSink();
            for (int q = 0; q < queries.length; q++) {
                sb.clear();
                sb.put("id\tid1\n");
                for (int i = 0; i < tm.rowCount; i++) {
                    final int j = matches[q][i];
                    sb.put(tm.cells[i][0]).put('\t').put(j >= 0 ? tl.cells[j][lId] : "null").put('\n');
                }
                assertBatch(queries[q], sb.toString(), null);
            }
        });
    }

    @Test
    public void testAsofJoinOfADerivedInputDistributesGroupedSum() throws Exception {
        runParallel(4, (engine, compiler, context) -> {
            engine.execute("create table l as (select (x%31)::int k, x::timestamp ts from long_sequence(26000)) timestamp(ts)", context);
            engine.execute("create table r as (select (x%31)::int k, x v, x::timestamp ts from long_sequence(1000)) timestamp(ts)", context);
            for (boolean union : new boolean[]{true, false}) {
                final String right = union
                        ? "select * from (r union all r) order by ts"
                        : "select k, max(v) v, min(ts) ts from r group by k order by ts";
                final String sql = "select k, sum(v * 2) from (select l.k k, r.v v from l asof join ((" + right + ") timestamp(ts)) r on (k)) group by k";
                final long[] expected = new long[31];
                for (int row = 1; row <= 26000; row++) {
                    final int key = row % expected.length;
                    final int latest = union ? Math.min(row, 1000) : 1000;
                    expected[key] += 2L * (latest - Math.floorMod(latest - key, expected.length));
                }
                context.setQueryEngine(QueryEngine.BATCH);
                sink.clear();
                TestUtils.printSql(compiler, context, "explain " + sql, sink);
                final String plan = sink.toString();
                Assert.assertTrue(plan, plan.lines().anyMatch(line -> line.contains("Asof Join ") && line.endsWith("4 |")));
                Assert.assertTrue(plan, plan.lines().anyMatch(line -> line.contains("Partial Group By") && line.endsWith("4 |")));
                try (RecordCursorFactory factory = compiler.compile(sql, context).getRecordCursorFactory();
                     RecordCursor cursor = factory.getCursor(context)) {
                    final boolean[] seen = new boolean[expected.length];
                    final Record record = cursor.getRecord();
                    int groups = 0;
                    while (cursor.hasNext()) {
                        final int key = record.getInt(0);
                        Assert.assertFalse(seen[key]);
                        seen[key] = true;
                        Assert.assertEquals(expected[key], record.getLong(1));
                        groups++;
                    }
                    Assert.assertEquals(expected.length, groups);
                }
            }
        });
    }

    @Test
    public void testAsofJoinOfSubqueriesUnionsAndFunctions() throws Exception {
        assertMemoryLeak(() -> {
            createAsofTables();
            execute("CREATE TABLE u AS (SELECT CASE x WHEN 1 THEN 'a' WHEN 2 THEN 'b' WHEN 3 THEN 'c' ELSE 'e' END::symbol k, x * 7 w FROM long_sequence(4))");
            execute("CREATE TABLE r2 AS (SELECT x id, rnd_symbol('a', 'b') k, rnd_double() v, timestamp_sequence('2024-01-01T00:50', 3_000_000) ts FROM long_sequence(900)) TIMESTAMP(ts) PARTITION BY HOUR");
            final TableData tl = loadTable("l");
            final TableData tr = loadTable("r");
            final TableData tr2 = loadTable("r2");
            final int lId = tl.col("id"), lK = tl.col("k");
            final int rId = tr.col("id"), rK = tr.col("k"), rV = tr.col("v");
            final int r2Id = tr2.col("id"), r2K = tr2.col("k"), r2V = tr2.col("v");
            final HashMap<String, Integer> uMap = new HashMap<>();
            uMap.put("a", 7);
            uMap.put("b", 14);
            uMap.put("c", 21);
            uMap.put("e", 28);

            // Precompute derived slave/master tables in pure Java
            // 1. SAMPLE BY 1m keyed (ts, k, max(v)) and keyless (ts, max(v))
            final TreeMap<Long, HashMap<Object, Double>> sbKeyedMap = new TreeMap<>();
            final TreeMap<Long, Double> sbKeylessMap = new TreeMap<>();
            double sumRV = 0;
            for (int j = 0; j < tr.rowCount; j++) {
                final long bucket = tr.ts(j) - Math.floorMod(tr.ts(j), 60_000_000L);
                final double v = tr.doubleVals[j][rV];
                sumRV += v;
                sbKeylessMap.merge(bucket, v, Math::max);
                sbKeyedMap.computeIfAbsent(bucket, k -> new HashMap<>()).merge(tr.key(j, rK), v, Math::max);
            }
            final double avgRV = sumRV / tr.rowCount;
            final ArrayList<String[]> sbKCells = new ArrayList<>();
            final ArrayList<boolean[]> sbKNulls = new ArrayList<>();
            final ArrayList<long[]> sbKLongs = new ArrayList<>();
            final ArrayList<double[]> sbKDoubles = new ArrayList<>();
            for (var e : sbKeyedMap.entrySet()) {
                for (var ke : e.getValue().entrySet()) {
                    sbKCells.add(new String[]{formatMicros(e.getKey()), ke.getKey() == null ? "" : ke.getKey().toString(), formatDouble(ke.getValue())});
                    sbKNulls.add(new boolean[]{false, ke.getKey() == null, false});
                    sbKLongs.add(new long[]{e.getKey(), 0, Double.doubleToRawLongBits(ke.getValue())});
                    sbKDoubles.add(new double[]{0, 0, ke.getValue()});
                }
            }
            final long[] sbKTs = new long[sbKCells.size()];
            for (int i = 0; i < sbKTs.length; i++) {
                sbKTs[i] = sbKLongs.get(i)[0];
            }
            final TableData tSbKeyed = new TableData(new String[]{"ts", "k", "v"},
                    new int[]{ColumnType.TIMESTAMP_MICRO, ColumnType.SYMBOL, ColumnType.DOUBLE}, 0,
                    sbKCells.toArray(new String[0][]), sbKNulls.toArray(new boolean[0][]),
                    sbKLongs.toArray(new long[0][]), sbKDoubles.toArray(new double[0][]), sbKTs);

            final int sbN = sbKeylessMap.size();
            final String[][] sbCells = new String[sbN][2];
            final boolean[][] sbNulls = new boolean[sbN][2];
            final long[][] sbLongs = new long[sbN][2];
            final double[][] sbDoubles = new double[sbN][2];
            final long[] sbTs = new long[sbN];
            int idx = 0;
            for (var e : sbKeylessMap.entrySet()) {
                sbTs[idx] = e.getKey();
                sbCells[idx][0] = formatMicros(e.getKey());
                sbCells[idx][1] = formatDouble(e.getValue());
                sbLongs[idx][0] = e.getKey();
                sbDoubles[idx][1] = e.getValue();
                idx++;
            }
            final TableData tSbKeyless = new TableData(new String[]{"ts", "v"},
                    new int[]{ColumnType.TIMESTAMP_MICRO, ColumnType.DOUBLE}, 0, sbCells, sbNulls, sbLongs, sbDoubles, sbTs);

            // 2. wSlave = (SELECT ts, k, v FROM r WHERE id % 2 = 0 UNION ALL SELECT ts, k, v FROM r2 ORDER BY ts)
            record TsKV(long ts, String k, boolean kNull, String v, int ord) {
            }
            final ArrayList<TsKV> wSlaveList = new ArrayList<>();
            int ord = 0;
            for (int j = 0; j < tr.rowCount; j++) {
                if (tr.longVals[j][rId] % 2 == 0) {
                    wSlaveList.add(new TsKV(tr.ts(j), tr.cells[j][rK], tr.isNull[j][rK], tr.cells[j][rV], ord++));
                }
            }
            for (int j = 0; j < tr2.rowCount; j++) {
                wSlaveList.add(new TsKV(tr2.ts(j), tr2.cells[j][r2K], tr2.isNull[j][r2K], tr2.cells[j][r2V], ord++));
            }
            wSlaveList.sort(Comparator.comparingLong(TsKV::ts).thenComparingInt(TsKV::ord));
            final int wsN = wSlaveList.size();
            final String[][] wsCells = new String[wsN][3];
            final boolean[][] wsNulls = new boolean[wsN][3];
            final long[][] wsLongs = new long[wsN][3];
            final double[][] wsDoubles = new double[wsN][3];
            final long[] wsTs = new long[wsN];
            for (int i = 0; i < wsN; i++) {
                final TsKV r = wSlaveList.get(i);
                wsTs[i] = r.ts();
                wsCells[i][0] = formatMicros(r.ts());
                wsCells[i][1] = r.k();
                wsCells[i][2] = r.v();
                wsNulls[i][1] = r.kNull();
                wsLongs[i][0] = r.ts();
            }
            final TableData tWSlave = new TableData(new String[]{"ts", "k", "v"},
                    new int[]{ColumnType.TIMESTAMP_MICRO, ColumnType.SYMBOL, ColumnType.DOUBLE}, 0, wsCells, wsNulls, wsLongs, wsDoubles, wsTs);

            // 3. gSlave: x=1..500, ts = base2024 + x * 13_000_000L
            final long base2024 = MicrosTimestampDriver.INSTANCE.parseFloorLiteral("2024-01-01");
            final String[][] gsCells = new String[500][2];
            final boolean[][] gsNulls = new boolean[500][2];
            final long[][] gsLongs = new long[500][2];
            final double[][] gsDoubles = new double[500][2];
            final long[] gsTs = new long[500];
            for (int i = 0; i < 500; i++) {
                gsTs[i] = base2024 + (i + 1L) * 13_000_000L;
                gsCells[i][0] = Integer.toString(i + 1);
                gsCells[i][1] = formatMicros(gsTs[i]);
                gsLongs[i][0] = i + 1L;
                gsLongs[i][1] = gsTs[i];
            }
            final TableData tGSlave = new TableData(new String[]{"x", "ts"},
                    new int[]{ColumnType.LONG, ColumnType.TIMESTAMP_MICRO}, 1, gsCells, gsNulls, gsLongs, gsDoubles, gsTs);

            // 4. wMaster = (SELECT id, k, ts FROM l WHERE id < 300 UNION ALL SELECT id, k, ts FROM r2 ORDER BY ts)
            record IdKTs(String id, String k, boolean kNull, long ts, int ord) {
            }
            final ArrayList<IdKTs> wMasterList = new ArrayList<>();
            ord = 0;
            for (int i = 0; i < tl.rowCount; i++) {
                if (tl.longVals[i][lId] < 300) {
                    wMasterList.add(new IdKTs(tl.cells[i][lId], tl.cells[i][lK], tl.isNull[i][lK], tl.ts(i), ord++));
                }
            }
            for (int i = 0; i < tr2.rowCount; i++) {
                wMasterList.add(new IdKTs(tr2.cells[i][r2Id], tr2.cells[i][r2K], tr2.isNull[i][r2K], tr2.ts(i), ord++));
            }
            wMasterList.sort(Comparator.comparingLong(IdKTs::ts).thenComparingInt(IdKTs::ord));
            final int wmN = wMasterList.size();
            final String[][] wmCells = new String[wmN][3];
            final boolean[][] wmNulls = new boolean[wmN][3];
            final long[][] wmLongs = new long[wmN][3];
            final double[][] wmDoubles = new double[wmN][3];
            final long[] wmTs = new long[wmN];
            for (int i = 0; i < wmN; i++) {
                final IdKTs r = wMasterList.get(i);
                wmTs[i] = r.ts();
                wmCells[i][0] = r.id();
                wmCells[i][1] = r.k();
                wmCells[i][2] = formatMicros(r.ts());
                wmNulls[i][1] = r.kNull();
                wmLongs[i][2] = r.ts();
            }
            final TableData tWMaster = new TableData(new String[]{"id", "k", "ts"},
                    new int[]{ColumnType.LONG, ColumnType.SYMBOL, ColumnType.TIMESTAMP_MICRO}, 2, wmCells, wmNulls, wmLongs, wmDoubles, wmTs);

            // 5. gMaster: x=1..600, k = (x%3==0 ? "a" : "b"), ts = base2024 + x * 9_000_000L
            final String[][] gmCells = new String[600][3];
            final boolean[][] gmNulls = new boolean[600][3];
            final long[][] gmLongs = new long[600][3];
            final double[][] gmDoubles = new double[600][3];
            final long[] gmTs = new long[600];
            for (int i = 0; i < 600; i++) {
                final int x = i + 1;
                gmTs[i] = base2024 + x * 9_000_000L;
                gmCells[i][0] = Integer.toString(x);
                gmCells[i][1] = x % 3 == 0 ? "a" : "b";
                gmCells[i][2] = formatMicros(gmTs[i]);
                gmLongs[i][0] = x;
                gmLongs[i][2] = gmTs[i];
            }
            final TableData tGMaster = new TableData(new String[]{"x", "k", "ts"},
                    new int[]{ColumnType.LONG, ColumnType.VARCHAR, ColumnType.TIMESTAMP_MICRO}, 2, gmCells, gmNulls, gmLongs, gmDoubles, gmTs);

            final TableData tlJoinU = tl.filter(i -> !tl.isNull[i][lK] && uMap.containsKey(tl.cells[i][lK]));
            final TableData tlMod4 = tl.filter(i -> tl.longVals[i][lId] % 4 == 0);
            final int[] mR2Asof = asofJoin(tl, tr2, false, Long.MAX_VALUE, i -> tl.key(i, lK), j -> tr2.key(j, r2K));
            final int[] mR2Lt1m = asofJoin(tl, tr2, true, 60_000_000L, i -> tl.key(i, lK), j -> tr2.key(j, r2K));
            final StringSink sb = new StringSink();

            for (String join : new String[]{"ASOF", "LT"}) {
                final boolean isLt = join.equals("LT");
                final String jClause = join + " JOIN";
                final int[] mKeyed = asofJoin(tl, tr, isLt, Long.MAX_VALUE, i -> tl.key(i, lK), j -> tr.key(j, rK));
                final int[] mKeyless = asofJoin(tl, tr, isLt, Long.MAX_VALUE, null, null);

                // 0: SAMPLE BY 1m keyed
                final int[] m0 = asofJoin(tl, tSbKeyed, isLt, Long.MAX_VALUE, i -> tl.key(i, lK), j -> tSbKeyed.key(j, 1));
                sb.clear();
                sb.put("id\tv\n");
                for (int i = 0; i < tl.rowCount; i++) {
                    final int j = m0[i];
                    sb.put(tl.cells[i][lId]).put('\t').put(j >= 0 ? tSbKeyed.cells[j][2] : "null").put('\n');
                }
                assertBatch("SELECT l.id, r.v FROM l " + jClause + " (SELECT ts, k, max(v) v FROM r SAMPLE BY 1m) r ON (k)", sb.toString(), null);

                // 1: SAMPLE BY 1m keyless TOLERANCE 30s
                final int[] m1 = asofJoin(tl, tSbKeyless, isLt, 30_000_000L, null, null);
                sb.clear();
                sb.put("id\tv\n");
                for (int i = 0; i < tl.rowCount; i++) {
                    final int j = m1[i];
                    sb.put(tl.cells[i][lId]).put('\t').put(j >= 0 ? tSbKeyless.cells[j][1] : "null").put('\n');
                }
                assertBatch("SELECT l.id, r.v FROM l " + jClause + " (SELECT ts, max(v) v FROM r SAMPLE BY 1m) r TOLERANCE 30s", sb.toString(), null);

                // 2: UNION ALL slave
                final int[] m2 = asofJoin(tl, tWSlave, isLt, Long.MAX_VALUE, i -> tl.key(i, lK), j -> tWSlave.key(j, 1));
                sb.clear();
                sb.put("id\tv\n");
                for (int i = 0; i < tl.rowCount; i++) {
                    final int j = m2[i];
                    sb.put(tl.cells[i][lId]).put('\t').put(j >= 0 ? tWSlave.cells[j][2] : "null").put('\n');
                }
                assertBatch("SELECT l.id, w.v FROM l " + jClause + " (SELECT ts, k, v FROM r WHERE id % 2 = 0 UNION ALL SELECT ts, k, v FROM r2 ORDER BY ts) w ON (k)",
                        sb.toString(), null);

                // 3: table function slave
                final int[] m3 = asofJoin(tl, tGSlave, isLt, Long.MAX_VALUE, null, null);
                sb.clear();
                sb.put("id\tx\n");
                for (int i = 0; i < tl.rowCount; i++) {
                    final int j = m3[i];
                    sb.put(tl.cells[i][lId]).put('\t').put(j >= 0 ? tGSlave.cells[j][0] : "null").put('\n');
                }
                assertBatch("SELECT l.id, g.x FROM l " + jClause + " (SELECT * FROM (SELECT x, '2024-01-01'::timestamp + x * 13_000_000 ts FROM long_sequence(500)) TIMESTAMP(ts)) g",
                        sb.toString(), null);

                // 4: UNION ALL master
                final int[] m4 = asofJoin(tWMaster, tr, isLt, Long.MAX_VALUE, i -> tWMaster.key(i, 1), j -> tr.key(j, rK));
                sb.clear();
                sb.put("id\tid1\n");
                for (int i = 0; i < tWMaster.rowCount; i++) {
                    final int j = m4[i];
                    sb.put(tWMaster.cells[i][0]).put('\t').put(j >= 0 ? tr.cells[j][rId] : "null").put('\n');
                }
                assertBatch("SELECT w.id, r.id FROM (SELECT id, k, ts FROM l WHERE id < 300 UNION ALL SELECT id, k, ts FROM r2 ORDER BY ts) w " + jClause + " r ON (k)",
                        sb.toString(), null);

                // 5: table function master
                final int[] m5 = asofJoin(tGMaster, tr, isLt, Long.MAX_VALUE, i -> tGMaster.key(i, 1), j -> tr.key(j, rK));
                sb.clear();
                sb.put("x\tid\n");
                for (int i = 0; i < tGMaster.rowCount; i++) {
                    final int j = m5[i];
                    sb.put(tGMaster.cells[i][0]).put('\t').put(j >= 0 ? tr.cells[j][rId] : "null").put('\n');
                }
                assertBatch("SELECT g.x, r.id FROM (SELECT * FROM (SELECT x, CASE WHEN x % 3 = 0 THEN 'a' ELSE 'b' END::varchar k, '2024-01-01'::timestamp + x * 9_000_000 ts FROM long_sequence(600)) TIMESTAMP(ts)) g " + jClause + " r ON (k)",
                        sb.toString(), null);

                // 6: l JOIN u ON l.k = u.k #J r ON (k)
                final int[] m6 = asofJoin(tlJoinU, tr, isLt, Long.MAX_VALUE, i -> tlJoinU.key(i, lK), j -> tr.key(j, rK));
                sb.clear();
                sb.put("id\tw\tid1\n");
                for (int i = 0; i < tlJoinU.rowCount; i++) {
                    final int j = m6[i];
                    sb.put(tlJoinU.cells[i][lId]).put('\t').put(uMap.get(tlJoinU.cells[i][lK])).put('\t')
                            .put(j >= 0 ? tr.cells[j][rId] : "null").put('\n');
                }
                assertBatchUnordered("SELECT l.id, u.w, r.id FROM l JOIN u ON l.k = u.k " + jClause + " r ON (k)", sb.toString());

                // 7: l #J r ON (k) LEFT JOIN u ON r.k = u.k
                sb.clear();
                sb.put("id\tid1\tw\n");
                for (int i = 0; i < tl.rowCount; i++) {
                    final int j = mKeyed[i];
                    final Integer w = j >= 0 && !tr.isNull[j][rK] ? uMap.get(tr.cells[j][rK]) : null;
                    sb.put(tl.cells[i][lId]).put('\t').put(j >= 0 ? tr.cells[j][rId] : "null").put('\t')
                            .put(w != null ? w.toString() : "null").put('\n');
                }
                assertBatchUnordered("SELECT l.id, r.id, u.w FROM l " + jClause + " r ON (k) LEFT JOIN u ON r.k = u.k", sb.toString());

                // 8: l #J r ON (k) ASOF JOIN r2 ON l.k = r2.k
                sb.clear();
                sb.put("id\tid1\tid2\n");
                for (int i = 0; i < tl.rowCount; i++) {
                    final int j1 = mKeyed[i], j2 = mR2Asof[i];
                    sb.put(tl.cells[i][lId]).put('\t').put(j1 >= 0 ? tr.cells[j1][rId] : "null").put('\t')
                            .put(j2 >= 0 ? tr2.cells[j2][r2Id] : "null").put('\n');
                }
                assertBatch("SELECT l.id, r.id, r2.id FROM l " + jClause + " r ON (k) ASOF JOIN r2 ON l.k = r2.k", sb.toString(), null);

                // 9: l #J r LT JOIN r2 ON (k) TOLERANCE 1m (shorthand ON (k) binds to l.k = r2.k)
                sb.clear();
                sb.put("id\tid1\tid2\n");
                for (int i = 0; i < tl.rowCount; i++) {
                    final int j1 = mKeyless[i], j2 = mR2Lt1m[i];
                    sb.put(tl.cells[i][lId]).put('\t').put(j1 >= 0 ? tr.cells[j1][rId] : "null").put('\t')
                            .put(j2 >= 0 ? tr2.cells[j2][r2Id] : "null").put('\n');
                }
                assertBatch("SELECT l.id, r.id, r2.id FROM l " + jClause + " r LT JOIN r2 ON (k) TOLERANCE 1m", sb.toString(), null);

                // 10: (SELECT l.id, r.k FROM l #J r ON (k)) x JOIN u ON x.k = u.k
                sb.clear();
                sb.put("id\tw\n");
                for (int i = 0; i < tl.rowCount; i++) {
                    final int j = mKeyed[i];
                    final Integer w = j >= 0 && !tr.isNull[j][rK] ? uMap.get(tr.cells[j][rK]) : null;
                    if (w != null) {
                        sb.put(tl.cells[i][lId]).put('\t').put(w).put('\n');
                    }
                }
                assertBatchUnordered("SELECT x.id, u.w FROM (SELECT l.id, r.k FROM l " + jClause + " r ON (k)) x JOIN u ON x.k = u.k", sb.toString());

                // 11: SELECT r.k, count() c, count(r.id) m, round(sum(r.v), 9) s FROM l #J r ON (k) ORDER BY r.k
                final TreeMap<String, long[]> gCounts = new TreeMap<>(Comparator.nullsFirst(Comparator.naturalOrder()));
                final TreeMap<String, double[]> gSums = new TreeMap<>(Comparator.nullsFirst(Comparator.naturalOrder()));
                for (int i = 0; i < tl.rowCount; i++) {
                    final int j = mKeyed[i];
                    final String gk = (j < 0 || tr.isNull[j][rK]) ? null : tr.cells[j][rK];
                    final long[] cnt = gCounts.computeIfAbsent(gk, k -> new long[2]);
                    cnt[0]++;
                    if (j >= 0) {
                        cnt[1]++;
                        final double[] sm = gSums.computeIfAbsent(gk, k -> new double[]{0.0, 0.0});
                        sm[0] += tr.doubleVals[j][rV];
                        sm[1] = 1.0;
                    }
                }
                sb.clear();
                sb.put("k\tc\tm\ts\n");
                for (var e : gCounts.entrySet()) {
                    final String gk = e.getKey();
                    final long[] cnt = e.getValue();
                    final double[] sm = gSums.get(gk);
                    sb.put(gk == null ? "" : gk).put('\t').put(cnt[0]).put('\t').put(cnt[1]).put('\t')
                            .put(sm != null && sm[1] > 0 ? formatDouble(Math.round(sm[0] * 1e9) / 1e9) : "null").put('\n');
                }
                assertBatchNumeric("SELECT r.k, count() c, count(r.id) m, round(sum(r.v), 9) s FROM l " + jClause + " r ON (k) ORDER BY r.k", sb.toString(), null);

                // 12: ORDER BY r.id DESC, l.id LIMIT 15
                final ArrayList<long[]> topRows = new ArrayList<>(tl.rowCount);
                for (int i = 0; i < tl.rowCount; i++) {
                    final int j = mKeyed[i];
                    topRows.add(new long[]{tl.longVals[i][lId], j >= 0 ? tr.longVals[j][rId] : Numbers.LONG_NULL});
                }
                topRows.sort((a, b) -> {
                    final int c = Long.compare(b[1], a[1]);
                    return c != 0 ? c : Long.compare(a[0], b[0]);
                });
                sb.clear();
                sb.put("id\tid1\n");
                for (int i = 0; i < Math.min(15, topRows.size()); i++) {
                    final long[] row = topRows.get(i);
                    sb.put(row[0]).put('\t').put(row[1] == Numbers.LONG_NULL ? "null" : Long.toString(row[1])).put('\n');
                }
                assertBatch("SELECT l.id, r.id FROM l " + jClause + " r ON (k) ORDER BY r.id DESC, l.id LIMIT 15", sb.toString(), null);

                // 13: LIMIT -7
                sb.clear();
                sb.put("id\tid1\n");
                for (int i = Math.max(0, tl.rowCount - 7); i < tl.rowCount; i++) {
                    final int j = mKeyed[i];
                    sb.put(tl.cells[i][lId]).put('\t').put(j >= 0 ? tr.cells[j][rId] : "null").put('\n');
                }
                assertBatch("SELECT l.id, r.id FROM l " + jClause + " r ON (k) LIMIT -7", sb.toString(), null);

                // 14: CTE q
                final int[] m14 = asofJoin(tlMod4, tr, isLt, Long.MAX_VALUE, i -> tlMod4.key(i, lK), j -> tr.key(j, rK));
                sb.clear();
                sb.put("id\tid1\n");
                for (int i = 0; i < tlMod4.rowCount; i++) {
                    final int j = m14[i];
                    sb.put(tlMod4.cells[i][lId]).put('\t').put(j >= 0 ? tr.cells[j][rId] : "null").put('\n');
                }
                assertBatch("WITH q AS (SELECT id, k, ts FROM l WHERE id % 4 = 0) SELECT q.id, r.id FROM q " + jClause + " r ON (k)", sb.toString(), null);

                // 15: WHERE r.v > (SELECT avg(v) FROM r)
                sb.clear();
                sb.put("id\tid1\n");
                for (int i = 0; i < tl.rowCount; i++) {
                    final int j = mKeyed[i];
                    if (j >= 0 && tr.doubleVals[j][rV] > avgRV) {
                        sb.put(tl.cells[i][lId]).put('\t').put(tr.cells[j][rId]).put('\n');
                    }
                }
                assertBatch("SELECT l.id, r.id FROM l " + jClause + " r ON (k) WHERE r.v > (SELECT avg(v) FROM r)", sb.toString(), null);
            }
        });
    }

    @Test
    public void testAsofJoinTolerance() throws Exception {
        assertMemoryLeak(() -> {
            createAsofTables();
            final TableData tl = loadTable("l");
            final TableData tr = loadTable("r");
            final int lId = tl.col("id"), lK = tl.col("k"), lTs = tl.tsCol;
            final int rId = tr.col("id"), rK = tr.col("k"), rTs = tr.tsCol;
            final String[] tolLabels = {"1U", "3999999U", "4s", "4000T", "1m", "1h", "2d", "1w"};
            final long[] tolMicros = {1L, 3_999_999L, 4_000_000L, 4_000_000L, 60_000_000L, 3_600_000_000L, 172_800_000_000L, 604_800_000_000L};
            final StringSink sb = new StringSink();
            for (String join : new String[]{"ASOF", "LT"}) {
                final boolean isLt = join.equals("LT");
                for (int t = 0; t < tolLabels.length; t++) {
                    final int[] keyed = asofJoin(tl, tr, isLt, tolMicros[t], i -> tl.key(i, lK), j -> tr.key(j, rK));
                    sb.clear();
                    sb.put("id\tts\tid1\tts1\n");
                    for (int i = 0; i < tl.rowCount; i++) {
                        final int j = keyed[i];
                        sb.put(tl.cells[i][lId]).put('\t').put(tl.cells[i][lTs]).put('\t')
                                .put(j >= 0 ? tr.cells[j][rId] : "null").put('\t').put(j >= 0 ? tr.cells[j][rTs] : "").put('\n');
                    }
                    assertBatch("SELECT l.id, l.ts, r.id, r.ts FROM l " + join + " JOIN r ON (k) TOLERANCE " + tolLabels[t], sb.toString(), "ts");

                    final int[] keyless = asofJoin(tl, tr, isLt, tolMicros[t], null, null);
                    sb.clear();
                    sb.put("id\tts\tid1\tts1\n");
                    for (int i = 0; i < tl.rowCount; i++) {
                        final int j = keyless[i];
                        sb.put(tl.cells[i][lId]).put('\t').put(tl.cells[i][lTs]).put('\t')
                                .put(j >= 0 ? tr.cells[j][rId] : "null").put('\t').put(j >= 0 ? tr.cells[j][rTs] : "").put('\n');
                    }
                    assertBatch("SELECT l.id, l.ts, r.id, r.ts FROM l " + join + " JOIN r TOLERANCE " + tolLabels[t], sb.toString(), "ts");
                }
            }
            // l has rows every 6 seconds, r every 4 seconds: half of l's rows share a timestamp with r
            assertBatch("SELECT count() c, count(r.id) m FROM l ASOF JOIN r TOLERANCE 1U", "c\tm\n2000\t1000\n", null);
            assertBatch("SELECT count() c, count(r.id) m FROM l LT JOIN r TOLERANCE 1U", "c\tm\n2000\t0\n", null);
        });
    }

    @Test
    public void testAsofProjectedRandomValuesBelongToSlaveRows() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE m AS (SELECT x, x % 2 k, (x * 10)::TIMESTAMP ts FROM long_sequence(10)) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE s AS (SELECT x, x % 2 k, (x * 10 - 1)::TIMESTAMP ts FROM long_sequence(10)) TIMESTAMP(ts) PARTITION BY DAY");
            final Rnd rnd = new Rnd(42, 7);
            final long[] vMod3 = {rnd.nextLong(), rnd.nextLong(), rnd.nextLong()};
            final String expectedKeyless = "x\tv\n1\tnull\n2\tnull\n3\t" + vMod3[0] + "\n4\t" + vMod3[0] + "\n5\t" + vMod3[0]
                    + "\n6\t" + vMod3[1] + "\n7\t" + vMod3[1] + "\n8\t" + vMod3[1] + "\n9\t" + vMod3[2] + "\n10\t" + vMod3[2] + "\n";
            final String expectedKeyed = "x\tv\n1\tnull\n2\tnull\n3\t" + vMod3[0] + "\n4\tnull\n5\t" + vMod3[0]
                    + "\n6\t" + vMod3[1] + "\n7\t" + vMod3[0] + "\n8\t" + vMod3[1] + "\n9\t" + vMod3[2] + "\n10\t" + vMod3[1] + "\n";
            rnd.reset(42, 7);
            final long[] sKey = new long[10];
            for (int i = 0; i < 10; i++) {
                sKey[i] = rndRangeLong(rnd, 0, 1);
            }
            final StringSink expectedRndKey = new StringSink();
            expectedRndKey.put("x\tv\n");
            final long[] latestVal = {Numbers.LONG_NULL, Numbers.LONG_NULL};
            for (int x = 1; x <= 10; x++) {
                // s row x has ts = 10*x - 1 < m.ts = 10*x, and s.v is original s.k = x % 2
                latestVal[(int) sKey[x - 1]] = x % 2;
                final long mv = latestVal[x % 2];
                expectedRndKey.put(x).put('\t').put(mv == Numbers.LONG_NULL ? "null" : Long.toString(mv)).put('\n');
            }
            for (String join : new String[]{"ASOF", "LT"}) {
                final String from = "SELECT m.x, s.v FROM m " + join + " JOIN ";
                assertSeededBatch(from + "(SELECT ts, k, rnd_long() v FROM s WHERE x % 3 = 0) s", expectedKeyless);
                assertSeededBatch(from + "(SELECT ts, k, rnd_long() v FROM s WHERE x % 3 = 0) s ON (k)", expectedKeyed);
                assertSeededBatch(from + "(SELECT ts, rnd_long(0,1,0) k, k v FROM s) s ON (k)", expectedRndKey.toString());
            }
        });
    }

    @Test
    public void testAsofProjectionAcrossCompaction() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE s AS (SELECT x % 2 k, x v, x::TIMESTAMP ts FROM long_sequence(6_000)) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE m AS (SELECT x % 2 k, x::TIMESTAMP ts FROM long_sequence(6_000)) TIMESTAMP(ts) PARTITION BY DAY");
            for (String join : new String[]{"ASOF", "LT"}) {
                final boolean isLt = join.equals("LT");
                final StringSink expected = new StringSink();
                expected.put("ts\tv\n");
                for (int x = 1; x <= 6_000; x++) {
                    expected.put(formatMicros(x)).put('\t');
                    if (!isLt) {
                        if (x >= 1_001) {
                            expected.put(x + 1);
                        }
                    } else if (x >= 1_003) {
                        expected.put(x - 1);
                    }
                    expected.put('\n');
                }
                assertBatch("SELECT m.ts, r.v FROM m " + join
                        + " JOIN (SELECT k, ts, (v + 1)::STRING v FROM s LIMIT -5_000) r ON (k) TOLERANCE 2U", expected.toString(), "ts");
            }
        });
    }

    @Test
    public void testAsofSweepDropsTheTextsOfPassedRows() throws Exception {
        assertMemoryLeak(() -> {
            // 20 MB of texts, of which a sweep needs the last one of each of 10 keys; a batch of rows has 2 MB of them
            execute("CREATE TABLE l AS (SELECT (x % 10)::INT k, (x * 1_000)::TIMESTAMP ts FROM long_sequence(20_000)) TIMESTAMP(ts) PARTITION BY HOUR");
            execute("CREATE TABLE r AS (SELECT (x % 10)::INT k, rpad(x::VARCHAR, 1_000, 'v')::VARCHAR v, (x * 1_000 - 500)::TIMESTAMP ts "
                    + "FROM long_sequence(20_000)) TIMESTAMP(ts) PARTITION BY HOUR");
            final StringSink spliceExp = new StringSink();
            spliceExp.put("ts\trts\tv\n");
            final StringSink asofExp = new StringSink();
            asofExp.put("ts\trts\tv\n");
            for (int x = 1; x <= 20_000; x++) {
                final String rTs = formatMicros(x * 1_000L - 500L);
                final String lTs = formatMicros(x * 1_000L);
                final String v8 = (x + "vvvvvvvv").substring(0, 8);
                spliceExp.put(x > 10 ? formatMicros((x - 10) * 1_000L) : "").put('\t').put(rTs).put('\t').put(v8).put('\n');
                spliceExp.put(lTs).put('\t').put(rTs).put('\t').put(v8).put('\n');
                asofExp.put(lTs).put('\t').put(rTs).put('\t').put(v8).put('\n');
            }
            setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 12 * 1024 * 1024);
            try {
                assertBatch("SELECT l.ts, r.ts rts, left(r.v, 8) v FROM l SPLICE JOIN r ON (k)", spliceExp.toString(), null);
                assertBatch("SELECT l.ts, r.ts rts, left(r.v, 8) v FROM l ASOF JOIN (SELECT * FROM r LIMIT 20_000) r ON (k)", asofExp.toString(), "ts");
            } finally {
                setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 0);
            }
        });
    }

    @Test
    public void testAsofSweepEvictionAcrossKeyTypes() throws Exception {
        assertMemoryLeak(() -> {
            // 5_000 keys recur every 5s and 1_000 of them fall within the tolerance, so the sweep evicts most keys and
            // takes them back later under new slots; every 97th row has NULL keys
            final String keys = "CASE WHEN x % 97 = 0 THEN NULL ELSE x % 5_000 END kl, "
                    + "CASE WHEN x % 97 = 0 THEN NULL ELSE (x % 5_000)::INT END ki, "
                    + "CASE WHEN x % 97 = 0 THEN NULL ELSE ('s' || (x % 5_000))::SYMBOL END ks, "
                    + "CASE WHEN x % 97 = 0 THEN NULL ELSE ('v' || (x % 5_000))::VARCHAR END kv, "
                    + "CASE WHEN x % 97 = 0 THEN NULL ELSE ('t' || (x % 5_000))::STRING END kt, "
                    + "CASE WHEN x % 97 = 0 THEN NULL ELSE to_uuid(x % 5_000, 7) END ku, "
                    + "CASE WHEN x % 97 = 0 THEN NULL ELSE ((x % 5_000) + 1)::INT::IPv4 END kp";
            execute("CREATE TABLE r1 AS (SELECT x id, " + keys + ", (x * 1_000)::TIMESTAMP ts FROM long_sequence(30_000)) TIMESTAMP(ts) PARTITION BY HOUR");
            execute("CREATE TABLE r2 AS (SELECT x + 30_000 id, " + keys.replace("x %", "(x + 30_000) %") + ", ((x + 30_000) * 1_000)::TIMESTAMP ts "
                    + "FROM long_sequence(30_000)) TIMESTAMP(ts) PARTITION BY HOUR");
            execute("CREATE TABLE l AS (SELECT x id, " + keys.replace("x %", "(x * 7) %") + ", (x * 1_000 + 300)::TIMESTAMP ts "
                    + "FROM long_sequence(60_000)) TIMESTAMP(ts) PARTITION BY HOUR");
            execute("CREATE TABLE l_ns AS (SELECT id, kl, ts::TIMESTAMP_NS ts FROM l) TIMESTAMP(ts) PARTITION BY HOUR");
            final String right = "((SELECT * FROM r1 UNION ALL SELECT * FROM r2) TIMESTAMP(ts))";
            final int[] latest = new int[5_001];
            Arrays.fill(latest, -1);
            final StringSink exp1s = new StringSink();
            exp1s.put("id\tid1\n");
            final StringSink exp200u = new StringSink();
            exp200u.put("id\tid1\n");
            for (int x = 1; x <= 60_000; x++) {
                // r row x has ts = x*1000 < l.ts = x*1000 + 300; all 7 key columns are bijections of (x%97==0 ? NULL : x%5000)
                final int rk = (x % 97 == 0) ? 5_000 : (x % 5_000);
                latest[rk] = x;
                final int lk = ((x * 7L) % 97 == 0) ? 5_000 : (int) ((x * 7L) % 5_000);
                final int m = latest[lk];
                final boolean in1s = m > 0 && (x - m) * 1_000L + 300L <= 1_000_000L;
                exp1s.put(x).put('\t').put(in1s ? Integer.toString(m) : "null").put('\n');
                exp200u.put(x).put("\tnull\n");
            }
            final String expected1s = exp1s.toString();
            final String expected200u = exp200u.toString();
            for (String join : new String[]{"ASOF", "LT"}) {
                for (String key : new String[]{"kl", "ki", "ks", "kv", "kt", "ku", "kp", "kl, ks, kv"}) {
                    assertBatch("SELECT l.id, r.id FROM l " + join + " JOIN " + right + " r ON (" + key + ") TOLERANCE 1s", expected1s, null);
                }
                // nanosecond master rows compare with microsecond slave rows in nanoseconds
                assertBatch("SELECT l.id, r.id FROM l_ns l " + join + " JOIN " + right + " r ON (kl) TOLERANCE 1s", expected1s, null);
                // a tolerance below the gap between the rows evicts every key
                assertBatch("SELECT l.id, r.id FROM l " + join + " JOIN " + right + " r ON (kl) TOLERANCE 200U", expected200u, null);
            }
        });
    }

    @Test
    public void testAsofSweepEvictionKeepsProjectionErrors() throws Exception {
        assertMemoryLeak(() -> {
            // 5_000 keys, one right row each 1ms; the value of the row of 15.007s, the only row of key 99_999, fails to
            // project, and so does the value of the row of 25.007s, of key 7
            execute("CREATE TABLE s AS (SELECT x, CASE WHEN x = 15_007 THEN 99_999 ELSE x % 5_000 END k, (x * 1_000)::TIMESTAMP ts "
                    + "FROM long_sequence(30_000)) TIMESTAMP(ts) PARTITION BY HOUR");
            execute("CREATE TABLE m AS (SELECT x, (x * 7) % 5_000 k, (x * 1_000 + 300)::TIMESTAMP ts FROM long_sequence(30_000)) TIMESTAMP(ts) PARTITION BY HOUR");
            // the first row reads 10s of right rows, whose keys pass the eviction size between their batches; the
            // second has the key of the failing row of 15.007s
            execute("CREATE TABLE late (x LONG, k LONG, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY HOUR");
            execute("INSERT INTO late VALUES (1, 3, 16_000_000::TIMESTAMP), (2, 99_999, 16_500_000::TIMESTAMP)");
            final int[] latest = new int[5_000];
            Arrays.fill(latest, -1);
            final StringSink exp1s = new StringSink();
            exp1s.put("x\tv\n");
            final StringSink exp10s = new StringSink();
            exp10s.put("x\tv\n");
            for (int x = 1; x <= 30_000; x++) {
                if (x != 15_007) {
                    latest[x % 5_000] = x;
                }
                final int mk = (int) ((x * 7L) % 5_000);
                final int m = latest[mk];
                final long delta = m > 0 ? (x - m) * 1_000L + 300L : Long.MAX_VALUE;
                exp1s.put(x).put('\t').put(delta <= 1_000_000L ? Integer.toString(m % 90) : "").put('\n');
                if (mk != 7) {
                    exp10s.put(x).put('\t').put(delta <= 10_000_000L ? Integer.toString(m % 90) : "").put('\n');
                }
            }
            final String expected1s = exp1s.toString();
            final String expected10s = exp10s.toString();
            final String right = "(SELECT k, ts, (CASE WHEN x IN (15_007, 25_007) THEN 1000 ELSE x % 90 END)::DECIMAL(2,0) v FROM s)";
            for (String join : new String[]{"ASOF", "LT"}) {
                // no master row reaches a failing row within the tolerance, and the evictions keep the errors while
                // they are within it and drop them later
                assertBatch("SELECT m.x, s.v FROM m " + join + " JOIN " + right + " s ON (k) TOLERANCE 1s", expected1s, null);
                assertBatch("SELECT m.x, s.v FROM (m WHERE k <> 7) m " + join + " JOIN " + right + " s ON (k) TOLERANCE 10s", expected10s, null);
                final String failing = "SELECT m.x, s.v FROM late m " + join + " JOIN " + right + " s ON (k) TOLERANCE 10s";
                assertBatchFails(failing, "inconvertible value: 1000");
            }
        });
    }

    @Test
    public void testAsofSweepEvictsKeysPastTolerance() throws Exception {
        assertMemoryLeak(() -> {
            // each order has one right row, 1ms after the previous order's, and the left rows probe them in turn
            execute("CREATE TABLE r AS (SELECT x order_id, x v, (x * 1_000)::TIMESTAMP ts FROM long_sequence(400_000)) TIMESTAMP(ts) PARTITION BY HOUR");
            execute("CREATE TABLE l AS (SELECT x order_id, (x * 1_000 + 500)::TIMESTAMP ts FROM long_sequence(400_000)) TIMESTAMP(ts) PARTITION BY HOUR");
            final String right = "(SELECT * FROM r LIMIT 400_000)";
            final StringSink expected1s = new StringSink();
            expected1s.put("order_id\tv\n");
            final StringSink expected3u = new StringSink();
            expected3u.put("order_id\tv\n");
            for (int x = 1; x <= 400_000; x++) {
                expected1s.put(x).put('\t').put(x).put('\n');
                if (x % 997 == 0) {
                    expected3u.put(x).put("\tnull\n");
                }
            }
            final String exp1sStr = expected1s.toString();
            final String exp3uStr = expected3u.toString();
            for (String join : new String[]{"ASOF", "LT"}) {
                final String sql = "SELECT l.order_id, r.v FROM l " + join + " JOIN " + right + " r ON (order_id) TOLERANCE 1s";
                // the join keeps the keys of one second alone
                setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 4 * 1024 * 1024);
                final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
                sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
                try (RecordCursorFactory factory = select(sql)) {
                    TestUtils.assertEquals(sql, exp1sStr, print(factory));
                } finally {
                    sqlExecutionContext.setQueryEngine(previousEngine);
                    setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 0);
                }
                assertBatch("SELECT l.order_id, r.v FROM l " + join + " JOIN " + right + " r ON (order_id) TOLERANCE 3U WHERE l.order_id % 997 = 0",
                        exp3uStr, null);
            }
        });
    }

    @Test
    public void testAsofSweepReturnsPrefixBeforeRightInputWait() throws Exception {
        // each poll expects the sweep's rows or its own wait, not that of a read
        readOnTheDriver();
        assertMemoryLeak(() -> {
            execute("create table waiting(ts timestamp) timestamp(ts) partition by day wal");
            execute("create table l(ts timestamp,id int) timestamp(ts)");
            execute("insert into l values ('1970-01-02',1),('1970-01-03',2),('1970-01-05',3),('1970-01-06',4)");
            execute("create table r(ts timestamp,v int) timestamp(ts) partition by day bypass wal");
            execute("insert into r values ('1970-01-02',10),('1970-01-04',20),('1970-01-06',50)");
            execute("insert into waiting values(0)");
            final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            try (var timer = Executors.newSingleThreadScheduledExecutor();
                 RecordCursorFactory factory = select("select l.id,s.v from l asof join (select ts,v+0 v from r where v<50 or wait_wal_table('waiting')) s");
                 RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                final var watchdog = timer.schedule(() -> drainWalQueue(), 5, TimeUnit.SECONDS);
                final AtomicReference<TaskWait> wait = new AtomicReference<>();
                final TaskWait.Sink previous = TaskWait.enter(wait::set);
                try {
                    final ResultBatch result = Objects.requireNonNull(ResultBatch.of(cursor));
                    final int[] values = {10, 10, 20, 50};
                    for (int i = 0; i < values.length; i++) {
                        if (i == 2) {
                            Assert.assertEquals(ResultBatch.Status.PENDING, result.poll());
                            Assert.assertNotNull(wait.get());
                            Assert.assertEquals(ResultBatch.Status.PENDING, result.poll());
                            drainWalQueue();
                        }
                        Assert.assertEquals(ResultBatch.Status.READY, result.poll());
                        final Record record = result.nextRow();
                        Assert.assertEquals(i + 1, record.getInt(0));
                        Assert.assertEquals(values[i], record.getInt(1));
                    }
                    Assert.assertEquals(ResultBatch.Status.END, result.poll());
                } finally {
                    TaskWait.enter(previous);
                    watchdog.cancel(false);
                }
            } finally {
                sqlExecutionContext.setQueryEngine(previousEngine);
            }
        });
    }

    @Test
    public void testCorrectSpliceKeyedMatchesLegacy() throws Exception {
        assertMemoryLeak(() -> {
            // t numbers k1, k2, k3, k4, k0 from 0 and q numbers k3, k2, k1, k0 from 0; k4 is a key of t only, and the
            // two tables share some timestamps
            execute("""
                    CREATE TABLE t AS (
                        SELECT x::INT id, (CASE WHEN x <= 5 THEN 'k' || (x % 5) ELSE rnd_symbol('k1', 'k2', 'k3', 'k4', 'k0', NULL)::STRING END)::SYMBOL k,
                            (x % 3)::INT n, ('2024-01-01'::TIMESTAMP + (x / 2) * 3_000_000)::TIMESTAMP ts
                        FROM long_sequence(3_000)
                    ) TIMESTAMP(ts) PARTITION BY HOUR""");
            execute("""
                    CREATE TABLE q AS (
                        SELECT x::INT id, (CASE WHEN x <= 4 THEN 'k' || (4 - x) ELSE rnd_symbol('k0', 'k3', 'k1', 'k2', NULL)::STRING END)::SYMBOL k,
                            (x % 3)::INT n, rnd_double() v, ('2023-12-31T23:50'::TIMESTAMP + (x / 3) * 2_000_000)::TIMESTAMP ts
                        FROM long_sequence(4_000)
                    ) TIMESTAMP(ts) PARTITION BY HOUR""");
            execute("ALTER TABLE q ADD COLUMN ks STRING");
            execute("ALTER TABLE q ADD COLUMN kv VARCHAR");
            execute("ALTER TABLE t ADD COLUMN c SYMBOL");
            execute("ALTER TABLE q ADD COLUMN c SYMBOL");
            execute("""
                    INSERT INTO t (id, k, n, ts, c)
                    SELECT 5_000 + x::INT, rnd_symbol('k1', 'k2', NULL), (x % 3)::INT, '2024-01-01T02:30'::TIMESTAMP + x * 3_000_000,
                        rnd_symbol('y', 'x', NULL)
                    FROM long_sequence(500)""");
            execute("""
                    INSERT INTO q (id, k, n, v, ts, ks, kv, c)
                    SELECT 5_000 + x::INT, rnd_symbol('k2', 'k1', NULL) k, (x % 3)::INT, rnd_double(), '2024-01-01T02:31'::TIMESTAMP + x * 2_000_000,
                        rnd_str('k1', 'k2', 'k4', NULL), rnd_varchar('k1', 'k2', 'k4', NULL), rnd_symbol('x', 'y', NULL)
                    FROM long_sequence(700)""");
            final TableData tt = loadTable("t");
            final TableData tq = loadTable("q");
            final int tId = tt.col("id"), tK = tt.col("k"), tN = tt.col("n"), tC = tt.col("c");
            final int qId = tq.col("id"), qK = tq.col("k"), qN = tq.col("n"), qV = tq.col("v"), qKs = tq.col("ks"), qKv = tq.col("kv"), qC = tq.col("c");
            final TableData ttMod3 = tt.filter(i -> tt.longVals[i][tId] % 3 != 0);
            final TableData ttNotK1 = tt.filter(i -> tt.isNull[i][tK] || !"k1".equals(tt.cells[i][tK]));
            final TableData tqGt03 = tq.filter(j -> tq.doubleVals[j][qV] > 0.3);
            final TableData ttEven = tt.filter(i -> tt.longVals[i][tId] % 2 == 0);

            final String[] queries = {
                    "SELECT t.id, t.k, q.id, q.k, q.v FROM t SPLICE JOIN q ON (k)",
                    "SELECT q.id, q.k, t.id, t.k FROM q SPLICE JOIN t ON (k)",
                    "SELECT t.id, q.id FROM (t WHERE id % 3 <> 0) t SPLICE JOIN q ON (k)",
                    "SELECT t.id, q.id FROM (SELECT * FROM t WHERE k <> 'k1') t SPLICE JOIN (q WHERE v > 0.3) q ON (k)",
                    "SELECT t.id, q.id FROM t SPLICE JOIN q ON (k, n)",
                    "SELECT t.id, q.id FROM t SPLICE JOIN q ON q.n = t.n AND t.k = q.k",
                    // a key added after data, NULL in the rows before
                    "SELECT t.id, t.c, q.id, q.c FROM t SPLICE JOIN q ON (c)",
                    "SELECT t.id, q.id FROM t SPLICE JOIN q ON t.k = q.ks",
                    "SELECT t.id, q.id FROM t SPLICE JOIN q ON t.k = q.kv",
                    // two SYMBOL columns of one table
                    "SELECT a.id, b.id FROM t a SPLICE JOIN (SELECT id, c k, ts FROM t) b ON (k)",
                    "SELECT a.id, b.id FROM t a SPLICE JOIN (SELECT id, c k, ts FROM t WHERE id % 2 = 0) b ON (k)",
                    "SELECT t.id, q.id FROM t SPLICE JOIN q"
            };
            final int[][] p0 = spliceJoin(tt, tq, i -> tt.key(i, tK), j -> tq.key(j, qK));
            final int[][] p1 = spliceJoin(tq, tt, i -> tq.key(i, qK), j -> tt.key(j, tK));
            final int[][] p2 = spliceJoin(ttMod3, tq, i -> ttMod3.key(i, tK), j -> tq.key(j, qK));
            final int[][] p3 = spliceJoin(ttNotK1, tqGt03, i -> ttNotK1.key(i, tK), j -> tqGt03.key(j, qK));
            final int[][] p4 = spliceJoin(tt, tq, i -> tt.multiKey(i, tK, tN), j -> tq.multiKey(j, qK, qN));
            final int[][] p6 = spliceJoin(tt, tq, i -> tt.key(i, tC), j -> tq.key(j, qC));
            final int[][] p7 = spliceJoin(tt, tq, i -> tt.key(i, tK), j -> tq.key(j, qKs));
            final int[][] p8 = spliceJoin(tt, tq, i -> tt.key(i, tK), j -> tq.key(j, qKv));
            final int[][] p9 = spliceJoin(tt, tt, i -> tt.key(i, tK), j -> tt.key(j, tC));
            final int[][] p10 = spliceJoin(tt, ttEven, i -> tt.key(i, tK), j -> ttEven.key(j, tC));
            final int[][] p11 = spliceJoin(tt, tq, null, null);

            final String[] expected = new String[queries.length];
            final StringSink sb = new StringSink();
            // q0 + sums
            long sumCt = 0, sumCq = 0;
            double sumSv = 0;
            sb.put("id\tk\tid1\tk1\tv\n");
            for (int i = 0; i < p0[0].length; i++) {
                final int mi = p0[0][i], si = p0[1][i];
                if (mi >= 0) {
                    sumCt++;
                }
                if (si >= 0) {
                    sumCq++;
                    sumSv += tq.doubleVals[si][qV];
                }
                sb.put(mi >= 0 ? tt.cells[mi][tId] : "null").put('\t').put(mi >= 0 ? tt.cells[mi][tK] : "").put('\t')
                        .put(si >= 0 ? tq.cells[si][qId] : "null").put('\t').put(si >= 0 ? tq.cells[si][qK] : "").put('\t')
                        .put(si >= 0 ? tq.cells[si][qV] : "null").put('\n');
            }
            expected[0] = sb.toString();
            final String expectedSums = "c\tct\tcq\tsv\n" + p0[0].length + '\t' + sumCt + '\t' + sumCq + '\t' + formatDouble(sumSv) + '\n';

            sb.clear();
            sb.put("id\tk\tid1\tk1\n");
            for (int i = 0; i < p1[0].length; i++) {
                final int mi = p1[0][i], si = p1[1][i];
                sb.put(mi >= 0 ? tq.cells[mi][qId] : "null").put('\t').put(mi >= 0 ? tq.cells[mi][qK] : "").put('\t')
                        .put(si >= 0 ? tt.cells[si][tId] : "null").put('\t').put(si >= 0 ? tt.cells[si][tK] : "").put('\n');
            }
            expected[1] = sb.toString();

            sb.clear();
            sb.put("id\tc\tid1\tc1\n");
            for (int i = 0; i < p6[0].length; i++) {
                final int mi = p6[0][i], si = p6[1][i];
                sb.put(mi >= 0 ? tt.cells[mi][tId] : "null").put('\t').put(mi >= 0 ? tt.cells[mi][tC] : "").put('\t')
                        .put(si >= 0 ? tq.cells[si][qId] : "null").put('\t').put(si >= 0 ? tq.cells[si][qC] : "").put('\n');
            }
            expected[6] = sb.toString();

            final TableData[] lefts = {null, null, ttMod3, ttNotK1, tt, tt, null, tt, tt, tt, tt, tt};
            final TableData[] rights = {null, null, tq, tqGt03, tq, tq, null, tq, tq, tt, ttEven, tq};
            final int[][][] pairs = {null, null, p2, p3, p4, p4, null, p7, p8, p9, p10, p11};
            for (int q : new int[]{2, 3, 4, 5, 7, 8, 9, 10, 11}) {
                final TableData ld = lefts[q], rd = rights[q];
                final int lCol = ld.col("id"), rCol = rd.col("id");
                sb.clear();
                sb.put("id\tid1\n");
                for (int i = 0; i < pairs[q][0].length; i++) {
                    final int mi = pairs[q][0][i], si = pairs[q][1][i];
                    sb.put(mi >= 0 ? ld.cells[mi][lCol] : "null").put('\t').put(si >= 0 ? rd.cells[si][rCol] : "null").put('\n');
                }
                expected[q] = sb.toString();
            }

            final String sums = "SELECT count() c, count(t.id) ct, count(q.id) cq, sum(q.v) sv FROM t SPLICE JOIN q ON (k)";
            try (SqlCompiler compiler = engine.getSqlCompiler()) {
                for (int q = 0; q < queries.length; q++) {
                    assertPlanLine(compiler, sqlExecutionContext, queries[q], "Splice Join", 1);
                    assertBatch(queries[q], expected[q], null);
                }
                assertPlanLine(compiler, sqlExecutionContext, sums, "Splice Join", 1);
                assertBatchNumeric(sums, expectedSums, null);
            }
            execute("ALTER TABLE t CONVERT PARTITION TO PARQUET LIST '2024-01-01T00', '2024-01-01T02'");
            execute("ALTER TABLE q CONVERT PARTITION TO PARQUET LIST '2023-12-31T23', '2024-01-01T02'");
            for (int q = 0; q < queries.length; q++) {
                assertBatch(queries[q], expected[q], null);
            }
            assertBatchNumeric(sums, expectedSums, null);
        });
    }

    @Test
    public void testFilteredTemporalJoinCompletesLaterMorselFirst() throws Exception {
        runParallel(4, (engine, compiler, context) -> {
            engine.execute("create table m as (select x id, 1 k, timestamp_sequence(0, 1000000) ts from long_sequence(12000)) timestamp(ts) partition by day", context);
            engine.execute("create table s as (select x id, 1 k, timestamp_sequence(0, 1000000) ts from long_sequence(15000)) timestamp(ts) partition by day", context);
            final var factories = engine.getFunctionFactoryCache().getFactories();
            final String name = "observe_temporal_row";
            final StringSink expected = new StringSink();
            expected.put("id\tid1\n");
            for (int x = 1; x <= 12_000; x++) {
                expected.put(x).put('\t').put(x <= 3 ? "1" : "null").put('\n');
            }
            final StringSink actual = new StringSink();
            context.changePageFrameSizes(64, 256);
            final QueryEngine previousEngine = context.getQueryEngine();
            try {
                for (String key : new String[]{"", " on (k)"}) {
                    final CountDownLatch laterProbeDone = new CountDownLatch(1);
                    final AtomicBoolean earlyProbe = new AtomicBoolean();
                    final var descriptors = new ObjList<FunctionFactoryDescriptor>();
                    descriptors.add(new FunctionFactoryDescriptor(new HostFunctionFactory() {
                        @Override
                        public boolean canReadAhead() {
                            return true;
                        }

                        @Override
                        public int getResultType(IntList argTypes) {
                            return ColumnType.LONG;
                        }

                        @Override
                        public String getSignature() {
                            return name + "(L)";
                        }

                        @Override
                        public Function newInstance(int position, ObjList<Function> args, IntList positions, CairoConfiguration configuration, SqlExecutionContext context) {
                            final Function id = args.getQuick(0);
                            final LongUnaryOperator observer = newObserver();
                            return new LongFunction() {
                                @Override
                                public void close() {
                                    id.close();
                                }

                                @Override
                                public long getLong(Record rec) {
                                    return observer.applyAsLong(id.getLong(rec));
                                }

                                @Override
                                public void init(SymbolTableSource symbolTableSource, SqlExecutionContext executionContext) throws SqlException {
                                    id.init(symbolTableSource, executionContext);
                                }

                                @Override
                                public boolean supportsParallelism() {
                                    return true;
                                }
                            };
                        }

                        /**
                         * Observes the rows of one driver: the driver of the first row waits until another one read two
                         * rows past it.
                         */
                        private LongUnaryOperator newObserver() {
                            return new LongUnaryOperator() {
                                private long firstLate;

                                @Override
                                public long applyAsLong(long value) {
                                    if (value == 1 && earlyProbe.compareAndSet(false, true)) {
                                        try {
                                            Assert.assertTrue("another driver did not finish its bounded lookup", laterProbeDone.await(5, TimeUnit.SECONDS));
                                        } catch (InterruptedException e) {
                                            throw new AssertionError(e);
                                        }
                                    } else if (value > 64) {
                                        if (firstLate == 0) {
                                            firstLate = value;
                                        } else if (value > firstLate) {
                                            laterProbeDone.countDown();
                                        }
                                    }
                                    return value;
                                }
                            };
                        }
                    }));
                    factories.put(name, descriptors);
                    final String from = "select m.id, r.id from m asof join (select * from s where ";
                    final String suffix = " = 1) r" + key + " tolerance 2s";
                    context.setQueryEngine(QueryEngine.BATCH);
                    final String sql = from + name + "(id)" + suffix;
                    TestUtils.printSql(compiler, context, "explain " + sql, actual);
                    TestUtils.assertContains(actual, "Frame Lookup");
                    TestUtils.printSql(compiler, context, sql, actual);
                    Assert.assertTrue(earlyProbe.get());
                    Assert.assertEquals(0, laterProbeDone.getCount());
                    TestUtils.assertEquals(sql, expected, actual);
                }
            } finally {
                factories.remove(name);
                context.restoreToDefaultPageFrameSizes();
                context.setQueryEngine(previousEngine);
            }
        });
    }

    @Test
    public void testFrameAdmissionHorizonSlavesBeforeAParquetSlaveEndTheirSteps() throws Exception {
        // a HORIZON JOIN over a native slave and then a Parquet slave: on a driver that is not the head of the ordered
        // gather, the search of the native slave needs no admission, and that of the Parquet slave is refused its frames,
        // so the driver waits with both searches begun. At 16 MiB on 4 workers the join returns legacy's rows
        runParallel(4, (engine, compiler, context) -> {
            for (String ddl : SEGMENT_FRAME_LOOKUP_TABLES) {
                engine.execute(ddl, context);
            }
            engine.execute("CREATE TABLE n AS (SELECT * FROM q) TIMESTAMP(ts) PARTITION BY HOUR", context);
            engine.execute("ALTER TABLE q CONVERT PARTITION TO PARQUET WHERE ts >= 0", context);
            final String sql = "SELECT m.id, h.offset, n.id, q.id FROM m HORIZON JOIN n ON (vk) HORIZON JOIN q ON (vk) LIST (0s) AS h";
            assertPlanLine(compiler, context, sql, "Horizon Join", 4);
            final StringSink expSb = new StringSink();
            expSb.put("id\toffset\tid1\tid2\n");
            for (long x = 1; x <= 100_000; x++) {
                final long maxY = Math.min(1_000_000L, 10L * x + 41L);
                final long k = (x * 7L) % 5_000L;
                final long y = maxY - Math.floorMod(maxY - k, 5_000L);
                final String match = y >= 1 ? Long.toString(y) : "null";
                expSb.put(x).put("\t0\t").put(match).put('\t').put(match).put('\n');
            }
            final String expected = expSb.toString();
            final QueryEngine previousEngine = context.getQueryEngine();
            context.setQueryEngine(QueryEngine.BATCH);
            try (RecordCursorFactory factory = compiler.compile(sql, context).getRecordCursorFactory()) {
                final StringSink rows = new StringSink();
                // Explicit IO charges ReadMemory for master `m` across 5 drivers (~1.1 MiB) on top of the 16 MiB
                // mmap floor; +2 MiB keeps decodePageCap at 9 MiB (head still holds 2 frames, non-head still waits).
                final long limit = isExplicitRead() ? FRAME_ADMISSION_LIMIT + (2L << 20) : FRAME_ADMISSION_LIMIT;
                for (int i = 0; i < 2; i++) {
                    final PlanAnalysis evidence = memoryFloorRows(factory, context, limit, rows);
                    Assert.assertNotNull(sql, evidence);
                    TestUtils.assertEquals(sql, expected, rows);
                    Assert.assertTrue(sql, evidence.getMetric(PlanAnalysis.Metric.PAGE_WAITS) > 0);
                }
            } finally {
                context.setQueryEngine(previousEngine);
            }
        });
    }

    @Test
    public void testFrameKeepHorizonDriversMatchLegacy() throws Exception {
        // the drivers of a HORIZON JOIN carry their windows across the batches of a morsel over a native and a Parquet
        // slave, keyed and by time alone, under a filter of the master or of the slave, with 121 offsets whose window
        // fills before a row completes, and with an offset span that keeps most rows of a batch in the window, and return
        // legacy's rows; and so they do when the driver pipelines pause before every other call of a source read, a
        // stage, a morsel end and a publish, resuming each where it paused
        runParallel(4, (engine, compiler, context) -> {
            for (String ddl : FRAME_KEEP_HORIZON_TABLES) {
                engine.execute(ddl, context);
            }
            engine.execute("CREATE TABLE up AS (SELECT * FROM u) TIMESTAMP(ts) PARTITION BY HOUR", context);
            engine.execute("ALTER TABLE up CONVERT PARTITION TO PARQUET WHERE ts >= 0", context);
            final String[] queries = {
                    FRAME_KEEP_HORIZON_SHAPES[0],
                    FRAME_KEEP_HORIZON_SHAPES[1],
                    "SELECT m.id, h.offset, u.id FROM m HORIZON JOIN up u ON (k) LIST (-1s, 1s) AS h",
                    "SELECT m.id, h.offset, u.id FROM m HORIZON JOIN up u LIST (-1s, 0s, 2s) AS h",
                    "SELECT m.id, h.offset, u.id FROM (m WHERE id % 3 <> 0) m HORIZON JOIN up u ON (k) LIST (-1s, 1s) AS h",
                    "SELECT m.id, h.offset, u.id FROM m HORIZON JOIN (u WHERE id % 3 <> 0) u ON (k) LIST (-1s, 1s) AS h",
                    "SELECT m.id, h.offset, u.id FROM (m WHERE id < 40_000) m HORIZON JOIN up u ON (k) RANGE FROM -1m TO 1m STEP 1s AS h",
                    // a batch of 204.8s completes the rows before the last 201s of the window, and with a span of 401s
                    // the rows of the batch before it bar the first 4s: the batches the steps emit read the copies of
                    // the rows the window carries, which then takes the rows of the next batch
                    "SELECT m.id, h.offset, u.id FROM m HORIZON JOIN up u ON (k) LIST (-1s, 200s) AS h",
                    "SELECT m.id, h.offset, u.id FROM m HORIZON JOIN up u ON (k) LIST (-1s, 400s) AS h"
            };
            final long base2024 = MicrosTimestampDriver.INSTANCE.parseFloorLiteral("2024-01-01");
            final long[] offsets60 = new long[121];
            for (int i = 0; i < 121; i++) {
                offsets60[i] = (i - 60L) * 1_000_000L;
            }
            final long[][] qOffsets = {
                    {-1_000_000L, 1_000_000L},
                    {-1_000_000L, 1_000_000L},
                    {-1_000_000L, 1_000_000L},
                    {-1_000_000L, 0L, 2_000_000L},
                    {-1_000_000L, 1_000_000L},
                    {-1_000_000L, 1_000_000L},
                    offsets60,
                    {-1_000_000L, 200_000_000L},
                    {-1_000_000L, 400_000_000L}
            };
            final String[] expected = new String[queries.length];
            final StringSink sb = new StringSink();
            for (int q = 0; q < queries.length; q++) {
                final boolean isKeyed = q != 1 && q != 3;
                final boolean hasHTs = q == 1;
                final boolean filterM = q == 4;
                final boolean filterU = q == 5;
                final int mLimit = q == 6 ? 39_999 : 216_000;
                sb.clear();
                sb.put(hasHTs ? "id\toffset\ttimestamp\tid1\n" : "id\toffset\tid1\n");
                for (int x = 1; x <= mLimit; x++) {
                    if (filterM && x % 3 == 0) {
                        continue;
                    }
                    final long mRel = (x - 1L) * 100_000L;
                    final int k = x % 100;
                    for (long off : qOffsets[q]) {
                        final long diff = mRel + off + 60_000_000L;
                        long y = -1;
                        if (diff >= 0) {
                            final long maxY = Math.min(31_000L, diff / 700_000L + 1L);
                            if (!isKeyed) {
                                y = maxY >= 1 ? maxY : -1;
                            } else {
                                y = maxY - Math.floorMod(maxY - k, 100L);
                                if (filterU && y >= 1 && y % 3 == 0) {
                                    y -= 100L;
                                }
                                if (y < 1) {
                                    y = -1;
                                }
                            }
                        }
                        sb.put(x).put('\t').put(off).put('\t');
                        if (hasHTs) {
                            sb.put(formatMicros(base2024 + mRel + off)).put('\t');
                        }
                        sb.put(y >= 1 ? Long.toString(y) : "null").put('\n');
                    }
                }
                expected[q] = sb.toString();
            }
            for (int q = 0; q < queries.length; q++) {
                assertBatchOnContext(compiler, context, queries[q], expected[q]);
            }
            // per driver pipeline and stage, whether the last visit paused
            final IdentityHashMap<StageChain, IntHashSet> paused = new IdentityHashMap<>();
            final AtomicLong injected = new AtomicLong();
            engine.getBatchTestHooks().setPendingInjection((pipeline, sink, stage) -> {
                synchronized (paused) {
                    final IntHashSet stages = paused.computeIfAbsent(pipeline, p -> new IntHashSet());
                    // the source read is stage -1, which the set cannot hold
                    if (stages.remove(stage + 1) >= 0) {
                        return;
                    }
                    stages.add(stage + 1);
                }
                injected.incrementAndGet();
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
            });
            try {
                for (int i = 2; i < 5; i++) {
                    assertBatchOnContext(compiler, context, queries[i], expected[i]);
                }
            } finally {
                engine.getBatchTestHooks().setPendingInjection(null);
            }
            Assert.assertTrue(injected.get() > 0);
        });
    }

    @Test
    public void testFrameLookupInputsReopenWithLegacyRows() throws Exception {
        // the frame lookups of each kind over a table whose first two days are Parquet partitions: ASOF on a SYMBOL key,
        // LT on a VARCHAR key with a tolerance and ASOF over a table a filter on a SYMBOL column selects, and HORIZON JOIN,
        // alone, aggregated by a SYMBOL column of the table, and over a table a filter on a SYMBOL column selects, all in the
        // drivers of the master's scan. Each publishes the table's SYMBOL column, and one factory returns legacy's rows
        // twice: the second execution opens the lookups, which share the table's frames, again after the first released them
        runParallel(4, (engine, compiler, context) -> {
            engine.execute("""
                    CREATE TABLE fl_l AS (
                        SELECT x id, (x % 97)::INT k, ('s' || (x % 97))::SYMBOL sk, (x % 97)::VARCHAR vk,
                            timestamp_sequence('2024-01-01', 7_000_000) ts
                        FROM long_sequence(20_000)
                    ) TIMESTAMP(ts) PARTITION BY DAY""", context);
            engine.execute("""
                    CREATE TABLE fl_r AS (
                        SELECT x id, (x % 89)::INT k, ('s' || (x % 89))::SYMBOL sk, (x % 89)::VARCHAR vk, ('v' || (x % 13))::SYMBOL s,
                            timestamp_sequence('2023-12-31T23', 5_000_000) ts
                        FROM long_sequence(40_000)
                    ) TIMESTAMP(ts) PARTITION BY DAY""", context);
            engine.execute("ALTER TABLE fl_r CONVERT PARTITION TO PARQUET LIST '2023-12-31', '2024-01-01'", context);
            final StringSink expSb = new StringSink();
            for (int si = 0; si < FRAME_LOOKUP_SHAPES.length; si++) {
                final String[] shape = FRAME_LOOKUP_SHAPES[si];
                final String sql = shape[0];
                assertPlanLine(compiler, context, sql, shape[1], Integer.parseInt(shape[2]));
                expSb.clear();
                if (si <= 2) {
                    // ASOF/LT frame lookups
                    final boolean isLt = si == 1;
                    final long tol = si == 1 ? 600_000_000L : Long.MAX_VALUE;
                    final int exclMod13 = si == 2 ? 3 : -1;
                    expSb.put("id\tid1\ts\n");
                    for (int x = 1; x <= 20_000; x++) {
                        final int k = x % 97;
                        final long targetRel = (x - 1L) * 7_000_000L + 3_600_000_000L;
                        long y = -1;
                        if (k < 89) {
                            final long diff = isLt ? targetRel - 1L : targetRel;
                            if (diff >= 0) {
                                final long maxY = Math.min(40_000L, diff / 5_000_000L + 1L);
                                y = maxY - Math.floorMod(maxY - k, 89L);
                                if (exclMod13 >= 0 && y >= 1 && y % 13 == exclMod13) {
                                    y -= 89L;
                                }
                                if (y >= 1 && tol < Long.MAX_VALUE && targetRel - (y - 1L) * 5_000_000L > tol) {
                                    y = -1;
                                }
                            }
                        }
                        expSb.put(x).put('\t').put(y >= 1 ? Long.toString(y) : "null").put('\t')
                                .put(y >= 1 ? "v" + (y % 13) : "").put('\n');
                    }
                } else if (si == 3 || si == 6) {
                    final long[] offs = si == 3 ? new long[]{-30_000_000L, 0L, 30_000_000L} : new long[]{0L, 30_000_000L};
                    final int exclMod13 = si == 6 ? 5 : -1;
                    expSb.put("id\toffset\tid1\ts\n");
                    for (int x = 1; x <= 20_000; x++) {
                        final int k = x % 97;
                        final long lRel = (x - 1L) * 7_000_000L + 3_600_000_000L;
                        for (long off : offs) {
                            long y = -1;
                            if (k < 89 && lRel + off >= 0) {
                                final long maxY = Math.min(40_000L, (lRel + off) / 5_000_000L + 1L);
                                y = maxY - Math.floorMod(maxY - k, 89L);
                                if (exclMod13 >= 0 && y >= 1 && y % 13 == exclMod13) {
                                    y -= 89L;
                                }
                            }
                            expSb.put(x).put('\t').put(off).put('\t').put(y >= 1 ? Long.toString(y) : "null").put('\t')
                                    .put(y >= 1 ? "v" + (y % 13) : "").put('\n');
                        }
                    }
                } else if (si == 4) {
                    final long[] offs = {-30_000_000L, 0L};
                    final long[] cnt = new long[2];
                    final long[] sum = new long[2];
                    for (int x = 1; x <= 20_000; x++) {
                        final int k = x % 97;
                        final long lRel = (x - 1L) * 7_000_000L + 3_600_000_000L;
                        for (int o = 0; o < offs.length; o++) {
                            cnt[o]++;
                            if (k < 89 && lRel + offs[o] >= 0) {
                                final long maxY = Math.min(40_000L, (lRel + offs[o]) / 5_000_000L + 1L);
                                final long y = maxY - Math.floorMod(maxY - k, 89L);
                                if (y >= 1) {
                                    sum[o] += y;
                                }
                            }
                        }
                    }
                    expSb.put("offset\tc\tt\n");
                    for (int o = 0; o < offs.length; o++) {
                        expSb.put(offs[o]).put('\t').put(cnt[o]).put('\t').put(sum[o]).put('\n');
                    }
                } else {
                    final long[] offs = {-30_000_000L, 0L};
                    final TreeMap<Long, TreeMap<String, long[]>> groups = new TreeMap<>();
                    for (int x = 1; x <= 20_000; x++) {
                        final int k = x % 97;
                        final long lRel = (x - 1L) * 7_000_000L + 3_600_000_000L;
                        for (long off : offs) {
                            long y = -1;
                            if (k < 89 && lRel + off >= 0) {
                                final long maxY = Math.min(40_000L, (lRel + off) / 5_000_000L + 1L);
                                y = maxY - Math.floorMod(maxY - k, 89L);
                            }
                            final String sVal = y >= 1 ? "v" + (y % 13) : null;
                            final long[] agg = groups.computeIfAbsent(off, v -> new TreeMap<>(Comparator.nullsFirst(Comparator.naturalOrder())))
                                    .computeIfAbsent(sVal, v -> new long[3]);
                            agg[0]++;
                            if (y >= 1) {
                                agg[1] += y;
                                agg[2] = 1;
                            }
                        }
                    }
                    expSb.put("offset\ts\tc\tt\n");
                    for (var oe : groups.entrySet()) {
                        for (var se : oe.getValue().entrySet()) {
                            final long[] agg = se.getValue();
                            expSb.put(oe.getKey()).put('\t').put(se.getKey() == null ? "" : se.getKey()).put('\t')
                                    .put(agg[0]).put('\t').put(agg[2] > 0 ? Long.toString(agg[1]) : "null").put('\n');
                        }
                    }
                }
                final String expected = expSb.toString();
                final QueryEngine previousEngine = context.getQueryEngine();
                context.setQueryEngine(QueryEngine.BATCH);
                try (RecordCursorFactory factory = compiler.compile(sql, context).getRecordCursorFactory()) {
                    final StringSink actual = new StringSink();
                    for (int i = 0; i < 2; i++) {
                        Assert.assertNotNull(sql, memoryFloorRows(factory, context, 0, actual));
                        TestUtils.assertEquals(sql, expected, actual);
                    }
                } finally {
                    context.setQueryEngine(previousEngine);
                }
            }
        });
    }

    @Test
    public void testFuzzFixFrameLookupDriversReadTheirOwnSlaveSymbolTables() throws Exception {
        runParallel(4, (engine, compiler, context) -> {
            engine.execute("CREATE TABLE m AS (SELECT x, timestamp_sequence('2024-01-01', 60_000_000) ts FROM long_sequence(20_000)) "
                    + "TIMESTAMP(ts) PARTITION BY HOUR", context);
            engine.execute("CREATE TABLE s AS (SELECT x, ('s' || (x % 7))::SYMBOL sym, timestamp_sequence('2024-01-01', 45_000_000) ts "
                    + "FROM long_sequence(20_000)) TIMESTAMP(ts) PARTITION BY HOUR", context);
            // the drivers evaluate the slave filter and publish the slave's columns; a driver that reads the values of the
            // slave's SYMBOL through the reader's own table races the other drivers for its one value cache, which then
            // hands later queries a wrong value for a key, so the drivers read through tables of their own
            final String[] queries = {
                    "SELECT m.x, s.x, s.sym FROM m ASOF JOIN (s WHERE upper(sym) <> 'S3') s",
                    "SELECT m.x, s.sym, upper(s.sym) FROM m LT JOIN s",
            };
            final StringSink exp0 = new StringSink();
            exp0.put("x\tx1\tsym\n");
            final StringSink exp1 = new StringSink();
            exp1.put("x\tsym\tupper\n");
            for (int x = 1; x <= 20_000; x++) {
                long y0 = Math.min(20_000L, ((x - 1L) * 4L) / 3L + 1L);
                if (y0 % 7 == 3) {
                    y0--;
                }
                exp0.put(x).put('\t').put(y0).put("\ts").put(y0 % 7).put('\n');
                if (x == 1) {
                    exp1.put("1\t\t\n");
                } else {
                    final long y1 = Math.min(20_000L, ((x - 1L) * 4L - 1L) / 3L + 1L);
                    exp1.put(x).put("\ts").put(y1 % 7).put("\tS").put(y1 % 7).put('\n');
                }
            }
            final String[] expected = {exp0.toString(), exp1.toString()};
            for (int q = 0; q < queries.length; q++) {
                final String sql = queries[q];
                final QueryEngine previousEngine = context.getQueryEngine();
                engine.releaseAllReaders();
                context.setQueryEngine(QueryEngine.BATCH);
                try {
                    final StringSink plan = new StringSink();
                    TestUtils.printSql(compiler, context, "EXPLAIN " + sql, plan);
                    TestUtils.assertContains(plan, "Join Frame Lookup |       |       4 |");
                    final StringSink actual = new StringSink();
                    TestUtils.printSql(compiler, context, sql, actual);
                    TestUtils.assertEquals(sql, expected[q], actual);
                    try (
                            RecordCursorFactory factory = compiler.compile(sql, context).getRecordCursorFactory();
                            RecordCursor cursor = factory.getCursor(context)
                    ) {
                        final int symColumn = factory.getMetadata().getColumnIndex("sym");
                        final ResultBatch batch = ResultBatch.of(cursor);
                        Assert.assertNotNull(sql, batch);
                        int batches = 0;
                        while (batch.poll() == ResultBatch.Status.READY) {
                            SymbolTable batchSymbols = batch.getSymbolTable(symColumn);
                            while (batchSymbols instanceof NullIncludingSymbolTable wrapped) {
                                batchSymbols = wrapped.getDelegate();
                            }
                            Assert.assertNotNull(sql, SymbolMapReaderImpl.getViewedReader(batchSymbols));
                            batches++;
                            batch.skip(batch.remaining());
                        }
                        Assert.assertTrue(sql, batches > 0);
                    }
                } finally {
                    context.setQueryEngine(previousEngine);
                }
            }
        });
    }

    @Test
    public void testHorizonFaultEarlyStopsRaiseErrorsOfRowsTheyRead() throws Exception {
        assertMemoryLeak(() -> {
            try (SqlCompiler compiler = engine.getSqlCompiler()) {
                assertBatchHorizonFaultsOfReadRows(engine, compiler, sqlExecutionContext);
            }
        });
        runParallel(4, (engine, compiler, context) -> {
            context.changePageFrameSizes(500, 500);
            try {
                assertBatchHorizonFaultsOfReadRows(engine, compiler, context);
            } finally {
                context.restoreToDefaultPageFrameSizes();
            }
        });
    }

    @Test
    public void testHorizonFaultEvidenceReportsEarlyStoppedSorts() throws Exception {
        assertMemoryLeak(() -> {
            try (SqlCompiler compiler = engine.getSqlCompiler()) {
                assertHorizonFaultEarlyStoppedSorts(engine, compiler, sqlExecutionContext);
            }
        });
        runParallel(4, (engine, compiler, context) -> {
            context.changePageFrameSizes(500, 500);
            try {
                assertHorizonFaultEarlyStoppedSorts(engine, compiler, context);
            } finally {
                context.restoreToDefaultPageFrameSizes();
            }
        });
    }

    @Test
    public void testHorizonFaultRaisedOnlyBeforeTopKEarlyStop() throws Exception {
        // QueryFuzzTest seeds 534325999155416, 1795714324342: a HORIZON JOIN with WHERE test_fault() ORDER BY ... LIMIT 16
        // returned rows on the batch engine where legacy failed. The HORIZON JOIN emits the order of the master's
        // timestamp, so the Top K over it stops once a row past its LIMIT starts a new timestamp: the three rows of each
        // master row fill its sixteen rows by the sixth master row, and it reads the first row of the seventh to see the
        // timestamp change. The filter evaluates the whole master batch and raises a row's error only where a consumer
        // reads the row. Legacy sorts every row the HORIZON JOIN emits, and fails on the error of any master row.
        setProperty(PropertyKey.DEV_MODE_ENABLED, "true");
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t AS (SELECT (x % 3)::STRING::SYMBOL sym, x c2, timestamp_sequence('2024-01-01', 1_800_000_000) ts "
                    + "FROM long_sequence(72)) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE p AS (SELECT (x % 3)::STRING::SYMBOL sym, x c1, timestamp_sequence('2024-01-01', 1_800_000_000) ts "
                    + "FROM long_sequence(72)) TIMESTAMP(ts) PARTITION BY DAY");
            final String sql = "SELECT h.offset, t.ts, p.c1, t.c2 FROM t HORIZON JOIN p ON (sym) LIST (-2h, -1h, 0h) AS h "
                    + "WHERE test_fault() ORDER BY t.ts, h.offset DESC LIMIT 16";
            // the latest row of p with the master row's key at or before each horizon: offset 0 matches the master row
            // itself, -1h the row three before it and -2h the row six before it
            final String expected = """
                    offset\tts\tc1\tc2
                    0\t2024-01-01T00:00:00.000000Z\t1\t1
                    -3600000000\t2024-01-01T00:00:00.000000Z\tnull\t1
                    -7200000000\t2024-01-01T00:00:00.000000Z\tnull\t1
                    0\t2024-01-01T00:30:00.000000Z\t2\t2
                    -3600000000\t2024-01-01T00:30:00.000000Z\tnull\t2
                    -7200000000\t2024-01-01T00:30:00.000000Z\tnull\t2
                    0\t2024-01-01T01:00:00.000000Z\t3\t3
                    -3600000000\t2024-01-01T01:00:00.000000Z\tnull\t3
                    -7200000000\t2024-01-01T01:00:00.000000Z\tnull\t3
                    0\t2024-01-01T01:30:00.000000Z\t4\t4
                    -3600000000\t2024-01-01T01:30:00.000000Z\t1\t4
                    -7200000000\t2024-01-01T01:30:00.000000Z\tnull\t4
                    0\t2024-01-01T02:00:00.000000Z\t5\t5
                    -3600000000\t2024-01-01T02:00:00.000000Z\t2\t5
                    -7200000000\t2024-01-01T02:00:00.000000Z\tnull\t5
                    0\t2024-01-01T02:30:00.000000Z\t6\t6
                    """;
            final String failed = "offset\tts\tc1\tc2\nerror: test_fault: injected failure\n";
            try (SqlCompiler compiler = engine.getSqlCompiler()) {
                try {
                    // the seventh evaluation fails on the seventh master row, which the Top K reads
                    TestFaultFunctionFactory.armToFailAfter(6);
                    TestUtils.assertEquals(failed, horizonFaultRows(compiler, sqlExecutionContext, sql, QueryEngine.BATCH));
                    // the eighth fails on the eighth master row: the batch filter evaluates it, and nothing reads it
                    TestFaultFunctionFactory.armToFailAfter(7);
                    TestUtils.assertEquals(expected, horizonFaultRows(compiler, sqlExecutionContext, sql, QueryEngine.BATCH));
                    Assert.assertEquals(1, TestFaultFunctionFactory.faultsTriggered());
                } finally {
                    TestFaultFunctionFactory.disarm();
                }
                TestUtils.assertEquals(expected, horizonFaultRows(compiler, sqlExecutionContext, sql, QueryEngine.BATCH));
                TestUtils.assertEquals("count\n72\n", horizonFaultRows(compiler, sqlExecutionContext, "SELECT count() FROM t", QueryEngine.BATCH));
            }
        });
    }

    @Test
    public void testHorizonJoinAppliesOnlyTheResidualWhileMatching() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t AS (SELECT x, x::TIMESTAMP ts FROM long_sequence(6)) TIMESTAMP(ts) PARTITION BY DAY");
            final String join = " FROM t m HORIZON JOIN (SELECT ts, ";
            final String where = " FROM t WHERE ts >= '1970-01-01T00:00:00.000003Z'";
            final String end = ") s LIST (0U) AS h";
            final String start = "SELECT m.x id, s.x matched" + join + "x" + where;
            final String interval = start + end;
            final String remainder = " AND x % 2 = 1" + end;
            final String residual = start + remainder;
            final String renamed = "SELECT m.x id, s.v matched" + join + "x AS v" + where + remainder;
            try (SqlCompiler compiler = engine.getSqlCompiler()) {
                Assert.assertFalse(explainBatch(compiler, sqlExecutionContext, interval).contains("filter: "));
                TestUtils.assertContains(explainBatch(compiler, sqlExecutionContext, residual), "      filter: x % 2 = 1\n");
            }
            assertBatch(interval, "id\tmatched\n1\tnull\n2\tnull\n3\t3\n4\t4\n5\t5\n6\t6\n", null);
            final String matches = "id\tmatched\n1\tnull\n2\tnull\n3\t3\n4\t3\n5\t5\n6\t5\n";
            assertBatch(residual, matches, null);
            assertBatch(renamed, matches, null);
            final String computed = "SELECT m.x id, s.v matched" + join + "x + 1 AS v" + where + remainder;
            assertBatch(computed, "id\tmatched\n1\tnull\n2\tnull\n3\t4\n4\t4\n5\t6\n6\t6\n", null);
        });
    }

    @Test
    public void testHorizonJoinDeliversRowsBeforeMasterError() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE m AS (SELECT x, x::TIMESTAMP ts FROM long_sequence(10)) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE s AS (SELECT x, x::TIMESTAMP ts FROM long_sequence(10)) TIMESTAMP(ts) PARTITION BY DAY");
            final String sql = "SELECT m.v, s.x FROM " +
                    "(SELECT ts, (CASE WHEN x = 7 THEN 1000 ELSE x END)::DECIMAL(2,0) v FROM m) m " +
                    "HORIZON JOIN s s LIST (0U, 20U) AS h";
            final String prefix = "1\t1\n1\t10\n2\t2\n2\t10\n3\t3\n3\t10\n4\t4\n4\t10\n5\t5\n5\t10\n6\t6\n6\t10\n";
            final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            try {
                assertRowsBeforeError(sql, prefix, "inconvertible value: 1000 [LONG -> DECIMAL(2,0)]");
            } finally {
                sqlExecutionContext.setQueryEngine(previousEngine);
            }
        });
    }

    @Test
    public void testHorizonJoinEmptyAndSingleRowInputs() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t (id INT, k SYMBOL, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE p (v INT, k SYMBOL, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            final String[] queries = {
                    "SELECT t.id, h.offset, p.v, t.ts FROM t HORIZON JOIN p ON (k) LIST (-1d, 0s) AS h",
                    "SELECT t.id, h.offset, p.v, t.ts FROM t HORIZON JOIN p RANGE FROM 0s TO 2d STEP 1d AS h"
            };
            for (String sql : queries) {
                assertBatch(sql, "id\toffset\tv\tts\n", "ts");
            }
            assertBatch("SELECT count() c, count(p.v) m FROM t HORIZON JOIN p p LIST (0s) AS h", "c\tm\n0\t0\n", null);
            execute("INSERT INTO p VALUES (5, 'a', '2024-01-02')");
            for (String sql : queries) {
                assertBatch(sql, "id\toffset\tv\tts\n", "ts");
            }
            execute("INSERT INTO t VALUES (1, 'a', '2024-01-02')");
            assertBatch(queries[0], """
                    id\toffset\tv\tts
                    1\t-86400000000\tnull\t2024-01-02T00:00:00.000000Z
                    1\t0\t5\t2024-01-02T00:00:00.000000Z
                    """, "ts");
            assertBatch(queries[1], """
                    id\toffset\tv\tts
                    1\t0\t5\t2024-01-02T00:00:00.000000Z
                    1\t86400000000\t5\t2024-01-02T00:00:00.000000Z
                    1\t172800000000\t5\t2024-01-02T00:00:00.000000Z
                    """, "ts");
            execute("TRUNCATE TABLE p");
            assertBatch(queries[0], """
                    id\toffset\tv\tts
                    1\t-86400000000\tnull\t2024-01-02T00:00:00.000000Z
                    1\t0\tnull\t2024-01-02T00:00:00.000000Z
                    """, "ts");
            // the slave starts after the last horizon, or ends before the first
            execute("INSERT INTO p VALUES (6, 'a', '2024-01-05')");
            execute("INSERT INTO t VALUES (2, 'a', '2024-01-07'), (3, 'b', '2024-01-08')");
            assertBatch(queries[0], """
                    id\toffset\tv\tts
                    1\t-86400000000\tnull\t2024-01-02T00:00:00.000000Z
                    1\t0\tnull\t2024-01-02T00:00:00.000000Z
                    2\t-86400000000\t6\t2024-01-07T00:00:00.000000Z
                    2\t0\t6\t2024-01-07T00:00:00.000000Z
                    3\t-86400000000\tnull\t2024-01-08T00:00:00.000000Z
                    3\t0\tnull\t2024-01-08T00:00:00.000000Z
                    """, "ts");
            assertBatch(queries[1], """
                    id\toffset\tv\tts
                    1\t0\tnull\t2024-01-02T00:00:00.000000Z
                    1\t86400000000\tnull\t2024-01-02T00:00:00.000000Z
                    1\t172800000000\tnull\t2024-01-02T00:00:00.000000Z
                    2\t0\t6\t2024-01-07T00:00:00.000000Z
                    2\t86400000000\t6\t2024-01-07T00:00:00.000000Z
                    2\t172800000000\t6\t2024-01-07T00:00:00.000000Z
                    3\t0\t6\t2024-01-08T00:00:00.000000Z
                    3\t86400000000\t6\t2024-01-08T00:00:00.000000Z
                    3\t172800000000\t6\t2024-01-08T00:00:00.000000Z
                    """, "ts");
        });
    }

    @Test
    public void testHorizonJoinExplain() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE m (id INT, k SYMBOL, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE s (v INT, k SYMBOL, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            assertExplain("SELECT m.id, h.offset, s.v FROM m HORIZON JOIN s ON (k) RANGE FROM -1s TO 1s STEP 1s AS h", """
                    -----------------------------------------
                    | Id | Operation      | Table | Workers |
                    -----------------------------------------
                    |  0 | Projection     |       |       1 |
                    |* 1 | └─Horizon Join |       |       1 |
                    |  2 |   ├─Table Scan | m     |       1 |
                    |  3 |   └─Table Scan | s     |       1 |
                    -----------------------------------------
                    
                      0 - columns: [m.id, h.offset, s.v]
                      1 - offsets: [-1s, 0s, 1s]
                          condition: m.k = s.k
                    """, 3);
            // the sub-query has its value before the drivers begin, so each of them filters the rows that it searches
            assertExplain("SELECT m.id, s.v FROM m HORIZON JOIN (s WHERE v > (SELECT min(id) FROM m)) s ON (k) LIST (0s) AS h", """
                    -----------------------------------------------
                    | Id | Operation            | Table | Workers |
                    -----------------------------------------------
                    |  0 | Projection           |       |       1 |
                    |* 1 | └─Horizon Join       |       |       1 |
                    |  2 |   ├─Table Scan       | m     |       1 |
                    |* 3 |   └─Table Scan       | s     |       1 |
                    |  4 |     └─Subquery #1    |       |       1 |
                    |  5 |       └─Group By     |       |       1 |
                    |  6 |         └─Table Scan | m     |       1 |
                    -----------------------------------------------
                    
                      0 - columns: [m.id, s.v]
                      1 - offsets: [0s]
                          condition: m.k = s.k
                      3 - filter: v > (subquery #1)
                      5 - values: [min(id)]
                    """, 3);
        });
    }

    @Test
    public void testHorizonJoinFilterClosesOncePerCursor() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t AS (SELECT x, x::TIMESTAMP ts FROM long_sequence(10)) TIMESTAMP(ts) PARTITION BY DAY");
            final AtomicInteger closed = new AtomicInteger();
            TestLatchedCounterFunctionFactory.reset(new TestLatchedCounterFunctionFactory.Callback() {
                @Override
                public void onCursorClosed() {
                    closed.incrementAndGet();
                }
            });
            final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            try {
                final String sql = "SELECT s.x FROM t HORIZON JOIN (t WHERE x > 0 AND test_latched_counter()) s LIST (0U) AS h";
                try (RecordCursorFactory factory = select(sql)) {
                    for (int i = 1; i <= 2; i++) {
                        try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                            Assert.assertTrue(cursor.hasNext());
                        }
                        Assert.assertEquals(i, closed.get());
                    }
                }
                Assert.assertEquals(2, closed.get());
            } finally {
                TestLatchedCounterFunctionFactory.reset(null);
                sqlExecutionContext.setQueryEngine(previousEngine);
            }
        });
    }

    @Test
    public void testHorizonJoinFilteredFramesAcrossPartitions() throws Exception {
        assertMemoryLeak(() -> {
            execute("""
                    CREATE TABLE s AS (
                        SELECT x id, (x % 5)::STRING::SYMBOL k,
                            (x / 3 * 10000000000)::TIMESTAMP ts
                        FROM long_sequence(1300)
                    ) TIMESTAMP(ts) PARTITION BY DAY
                    """);
            execute("""
                    CREATE TABLE m AS (
                        SELECT x id, (x % 6)::STRING::SYMBOL k, (x * 40000000000 * 1000 + 1)::TIMESTAMP_NS ts
                        FROM long_sequence(110)
                    ) TIMESTAMP(ts) PARTITION BY DAY
                    """);
            final long[] offsets = {-72_000_000_000_000L, 0L, 36_000_000_000_000L};
            final StringSink exp1 = new StringSink();
            exp1.put("id\toffset\tk\tid1\tts\n");
            final StringSink exp2 = new StringSink();
            exp2.put("id\tid1\tid2\n");
            for (int mx = 1; mx <= 110; mx++) {
                final int mk = mx % 6;
                final long mTsNs = mx * 40_000_000_000_000L + 1L;
                for (long off : offsets) {
                    final long hTsNs = mTsNs + off;
                    int matchS = -1;
                    int matchT = -1;
                    for (int sx = 1; sx <= 1300; sx++) {
                        final long sTsNs = (sx / 3L) * 10_000_000_000_000L;
                        if (sTsNs > hTsNs) {
                            break;
                        }
                        if (sx % 73 == 2 && (sx % 5) == mk) {
                            matchS = sx;
                        }
                        if (sx % 7 == 1) {
                            matchT = sx;
                        }
                    }
                    exp1.put(mx).put('\t').put(off).put('\t')
                            .put(matchS >= 0 ? Integer.toString(matchS % 5) : "").put('\t')
                            .put(matchS >= 0 ? Integer.toString(matchS) : "null").put('\t')
                            .put(matchS >= 0 ? formatMicros((matchS / 3L) * 10_000_000_000L) : "").put('\n');
                    exp2.put(mx).put('\t')
                            .put(matchS >= 0 ? Integer.toString(matchS) : "null").put('\t')
                            .put(matchT >= 0 ? Integer.toString(matchT) : "null").put('\n');
                }
            }
            final String join = "FROM m HORIZON JOIN (SELECT ts, k, id FROM s WHERE id % 73 = 2) s ON (k) ";
            final String sql = "SELECT m.id, h.offset, s.k, s.id, s.ts " + join + "LIST (-20h, 0h, 10h) AS h";
            assertBatch(sql, exp1.toString(), null);
            execute("ALTER TABLE s CONVERT PARTITION TO PARQUET LIST '1970-01-02'");
            assertBatch(sql, exp1.toString(), null);
            assertBatch("SELECT m.id, s.id, t.id " + join
                    + "HORIZON JOIN (s WHERE id % 7 = 1) t LIST (-20h, 0h, 10h) AS h", exp2.toString(), null);
        });
    }

    @Test
    public void testHorizonJoinFirstLastFollowExpandedRowOrder() throws Exception {
        runParallel(4, (engine, compiler, context) -> {
            engine.execute("CREATE TABLE m (k SYMBOL, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY", context);
            engine.execute("CREATE TABLE s (v LONG, label VARCHAR, k SYMBOL, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY", context);
            engine.execute("INSERT INTO m VALUES ('a', 2), ('a', 4), ('b', 5)", context);
            engine.execute("INSERT INTO s VALUES (10, 'one', 'a', 1), (30, 'three', 'a', 3), (40, 'four', 'b', 4),"
                    + " (50, 'five', 'a', 5), (null, null, 'a', 6), (60, 'six', 'b', 6), (70, 'seven', 'b', 7)", context);
            context.changePageFrameSizes(1, 1);
            final QueryEngine previousEngine = context.getQueryEngine();
            try {
                for (boolean parallel : new boolean[]{false, true}) {
                    context.setParallelHorizonJoinEnabled(parallel);
                    for (String join : new String[]{" FROM m HORIZON JOIN s ON (k)",
                            " FROM m HORIZON JOIN s ON (k) HORIZON JOIN s q ON (m.k = q.k)"}) {
                        for (boolean grouped : new boolean[]{false, true}) {
                            final String sql = "SELECT " + (grouped ? "m.k, " : "")
                                    + "first(s.v) f, last(s.v) l, first(s.label) fv, last(s.label) lv"
                                    + join + " LIST (-1U, 0U, 2U) AS h" + (grouped ? " ORDER BY m.k" : "");
                            final String expected = grouped ? "k\tf\tl\tfv\tlv\na\t10\tnull\tone\t\nb\t40\t70\tfour\tseven\n"
                                    : "f\tl\tfv\tlv\n10\t70\tone\tseven\n";
                            context.setQueryEngine(QueryEngine.BATCH);
                            try (RecordCursorFactory factory = compiler.compile(sql, context).getRecordCursorFactory();
                                 RecordCursor cursor = factory.getCursor(context)) {
                                TestUtils.assertCursor(expected, cursor, factory.getMetadata(), true, new StringSink());
                            }
                        }
                    }
                }
            } finally {
                context.restoreToDefaultPageFrameSizes();
                context.setQueryEngine(previousEngine);
            }
        });
    }

    @Test
    public void testHorizonJoinOverlappingOffsets() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE m (id INT, k SYMBOL, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE s (v INT, k SYMBOL, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("INSERT INTO m VALUES (1, 'a', 3), (2, 'b', 4), (3, 'a', 5)");
            execute("INSERT INTO s VALUES (10, 'a', 2), (20, 'b', 3), (30, 'a', 4), (40, 'a', 4)");
            final String join = " FROM m HORIZON JOIN s ON (k) HORIZON JOIN s q LIST (-2U, 0U, 2U) AS h";
            assertBatch("SELECT m.id, h.offset, s.v keyed, q.v latest" + join, """
                    id\toffset\tkeyed\tlatest
                    1\t-2\tnull\tnull
                    1\t0\t10\t20
                    1\t2\t40\t40
                    2\t-2\tnull\t10
                    2\t0\t20\t40
                    2\t2\t20\t40
                    3\t-2\t10\t20
                    3\t0\t40\t40
                    3\t2\t40\t40
                    """, null);
            assertBatch("SELECT count(s.v) c, sum(q.v) v" + join, "c\tv\n7\t250\n", null);
            assertBatch("SELECT m.id, last(q.v) v, count() c" + join + " ORDER BY m.id",
                    "id\tv\tc\n1\t40\t3\n2\t40\t3\n3\t40\t3\n", null);
            final int[] mIds = {1, 2, 3};
            final String[] mKs = {"a", "b", "a"};
            final long[] mTs = {3, 4, 5};
            final int[] sVs = {10, 20, 30, 40};
            final String[] sKs = {"a", "b", "a", "a"};
            final long[] sTs = {2, 3, 4, 4};
            final long[][] bindings = {{0, 0}, {1, 20}, {4, 14}, {0, 0}};
            final String[] bindExpected = new String[bindings.length];
            final StringSink sb = new StringSink();
            for (int b = 0; b < bindings.length; b++) {
                sb.clear();
                sb.put("id\toffset\tv\n");
                for (int i = 0; i < mIds.length; i++) {
                    if (mIds[i] <= bindings[b][0]) {
                        continue;
                    }
                    for (long off : new long[]{-2, 0, 2}) {
                        final long h = mTs[i] + off;
                        int matched = -1;
                        for (int j = 0; j < sVs.length; j++) {
                            if (sVs[j] >= bindings[b][1] && sTs[j] <= h && sKs[j].equals(mKs[i])) {
                                matched = sVs[j];
                            }
                        }
                        sb.put(mIds[i]).put('\t').put(off).put('\t').put(matched >= 0 ? Integer.toString(matched) : "null").put('\n');
                    }
                }
                bindExpected[b] = sb.toString();
            }
            assertBatchBindings("SELECT m.id, h.offset, s.v FROM (m WHERE id > $1) m "
                    + "HORIZON JOIN (s WHERE v >= $2) s ON (k) LIST (-2U, 0U, 2U) AS h", bindings, bindExpected);
            execute("CREATE TABLE n AS (SELECT v, k, ts::timestamp_ns + 1 ts FROM s) TIMESTAMP(ts) PARTITION BY DAY");
            execute("ALTER TABLE n CONVERT PARTITION TO PARQUET LIST '1970-01-01'");
            assertBatch("SELECT m.id, h.timestamp, n.k, n.v FROM m HORIZON JOIN n ON (k) RANGE FROM -1U TO 2U STEP 1U AS h", """
                    id\ttimestamp\tk\tv
                    1\t1970-01-01T00:00:00.000002Z\t\tnull
                    1\t1970-01-01T00:00:00.000003Z\ta\t10
                    1\t1970-01-01T00:00:00.000004Z\ta\t10
                    1\t1970-01-01T00:00:00.000005Z\ta\t40
                    2\t1970-01-01T00:00:00.000003Z\t\tnull
                    2\t1970-01-01T00:00:00.000004Z\tb\t20
                    2\t1970-01-01T00:00:00.000005Z\tb\t20
                    2\t1970-01-01T00:00:00.000006Z\tb\t20
                    3\t1970-01-01T00:00:00.000004Z\ta\t10
                    3\t1970-01-01T00:00:00.000005Z\ta\t40
                    3\t1970-01-01T00:00:00.000006Z\ta\t40
                    3\t1970-01-01T00:00:00.000007Z\ta\t40
                    """, null);
            assertBatch("SELECT n.v, h.timestamp, m.k, m.id FROM n HORIZON JOIN m ON (k) LIST (-1n, 0n, 1n) AS h", """
                    v\ttimestamp\tk\tid
                    10\t1970-01-01T00:00:00.000002000Z\t\tnull
                    10\t1970-01-01T00:00:00.000002001Z\t\tnull
                    10\t1970-01-01T00:00:00.000002002Z\t\tnull
                    20\t1970-01-01T00:00:00.000003000Z\t\tnull
                    20\t1970-01-01T00:00:00.000003001Z\t\tnull
                    20\t1970-01-01T00:00:00.000003002Z\t\tnull
                    30\t1970-01-01T00:00:00.000004000Z\ta\t1
                    30\t1970-01-01T00:00:00.000004001Z\ta\t1
                    30\t1970-01-01T00:00:00.000004002Z\ta\t1
                    40\t1970-01-01T00:00:00.000004000Z\ta\t1
                    40\t1970-01-01T00:00:00.000004001Z\ta\t1
                    40\t1970-01-01T00:00:00.000004002Z\ta\t1
                    """, null);
        });
    }

    @Test
    public void testHorizonJoinParallelMatchesLegacy() throws Exception {
        runParallel(4, (engine, compiler, context) -> {
            engine.execute("""
                    CREATE TABLE t AS (
                        SELECT x id, rnd_symbol('a', 'b', 'c', NULL) k, timestamp_sequence('2024-01-01', 500_000) ts FROM long_sequence(30_000)
                    ) TIMESTAMP(ts) PARTITION BY HOUR""", context);
            engine.execute("""
                    CREATE TABLE u AS (
                        SELECT x id, rnd_symbol('c', 'b', 'a', NULL) k, rnd_double() v, timestamp_sequence('2023-12-31T23:30', 400_000) ts FROM long_sequence(40_000)
                    ) TIMESTAMP(ts) PARTITION BY HOUR""", context);
            final TableData tt = TableData.load(compiler, context, "t");
            final TableData tu = TableData.load(compiler, context, "u");
            final int tId = tt.col("id"), tK = tt.col("k");
            final int uId = tu.col("id"), uK = tu.col("k");
            final long[] offs0 = {-1_000_000L, 0L, 1_000_000L};
            final long[] offs1 = {-2_000_000L, -1_000_000L, 0L, 1_000_000L, 2_000_000L};
            final long[] offs2 = {-60_000_000L, 0L, 60_000_000L};
            final int[][] m0 = horizonJoin(tt, tu, offs0, i -> tt.key(i, tK), j -> tu.key(j, uK));
            final int[][] m1 = horizonJoin(tt, tu, offs1, null, null);
            final int[][] m2 = horizonJoin(tt, tu, offs2, i -> tt.key(i, tK), j -> tu.key(j, uK));
            final StringSink sb = new StringSink();
            sb.put("id\toffset\tid1\n");
            for (int i = 0; i < tt.rowCount; i++) {
                if (tt.longVals[i][tId] % 3 == 0) {
                    for (int o = 0; o < offs0.length; o++) {
                        final int j = m0[i][o];
                        sb.put(tt.cells[i][tId]).put('\t').put(offs0[o]).put('\t').put(j >= 0 ? tu.cells[j][uId] : "null").put('\n');
                    }
                }
            }
            final String exp0 = sb.toString();
            sb.clear();
            sb.put("id\toffset\tid1\n");
            for (int i = 0; i < tt.rowCount; i++) {
                for (int o = 0; o < offs1.length; o++) {
                    final int j = m1[i][o];
                    sb.put(tt.cells[i][tId]).put('\t').put(offs1[o]).put('\t').put(j >= 0 ? tu.cells[j][uId] : "null").put('\n');
                }
            }
            final String exp1 = sb.toString();
            final long[] cnt2 = new long[3], mCnt2 = new long[3], sum2 = new long[3];
            for (int i = 0; i < tt.rowCount; i++) {
                if (tt.longVals[i][tId] % 2 == 0) {
                    for (int o = 0; o < offs2.length; o++) {
                        cnt2[o]++;
                        final int j = m2[i][o];
                        if (j >= 0) {
                            mCnt2[o]++;
                            sum2[o] += tu.longVals[j][uId];
                        }
                    }
                }
            }
            sb.clear();
            sb.put("offset\tc\tm\ts\n");
            for (int o = 0; o < offs2.length; o++) {
                sb.put(offs2[o]).put('\t').put(cnt2[o]).put('\t').put(mCnt2[o]).put('\t').put(sum2[o]).put('\n');
            }
            final String exp2 = sb.toString();
            context.changePageFrameSizes(1_000, 1_000);
            try {
                assertBatchOnContext(compiler, context, "SELECT t.id, h.offset, u.id FROM t HORIZON JOIN u ON (k) LIST (-1s, 0s, 1s) AS h WHERE t.id % 3 = 0", exp0);
                assertBatchOnContext(compiler, context, "SELECT t.id, h.offset, u.id FROM t HORIZON JOIN u RANGE FROM -2s TO 2s STEP 1s AS h", exp1);
                assertBatchOnContext(compiler, context, "SELECT h.offset, count() c, count(u.id) m, sum(u.id) s FROM t HORIZON JOIN u ON (k) LIST (-1m, 0s, 1m) AS h WHERE t.id % 2 = 0 ORDER BY h.offset", exp2);
            } finally {
                context.restoreToDefaultPageFrameSizes();
            }
        });
    }

    @Test
    public void testHorizonJoinParallelStepsAcrossAndWithinBatches() throws Exception {
        runParallel(4, (engine, compiler, context) -> {
            engine.execute("CREATE TABLE t AS (SELECT x id, rnd_symbol('a', 'b', 'c', NULL) k, timestamp_sequence('2024-01-01', 500_000) ts "
                    + "FROM long_sequence(30_000)) TIMESTAMP(ts) PARTITION BY HOUR", context);
            engine.execute("CREATE TABLE u AS (SELECT x id, rnd_symbol('c', 'b', 'a', NULL) k, timestamp_sequence('2023-12-31T23:30', 400_000) ts "
                    + "FROM long_sequence(40_000)) TIMESTAMP(ts) PARTITION BY HOUR", context);
            final TableData tt = TableData.load(compiler, context, "t");
            final TableData tu = TableData.load(compiler, context, "u");
            final int tId = tt.col("id"), tK = tt.col("k");
            final int uId = tu.col("id"), uK = tu.col("k");
            final long[] offs20 = new long[41];
            for (int i = 0; i < 41; i++) {
                offs20[i] = (i - 20L) * 1_000_000L;
            }
            final long[][] allOffs = {{0L}, {-1_000_000L, 0L, 1_000_000L}, offs20};
            final String[] queries = {
                    // a step of each driver batch, the helpers walking on across batches
                    "SELECT t.id, h.offset, u.id FROM t HORIZON JOIN u ON (k) LIST (0s) AS h",
                    "SELECT t.id, h.offset, u.id FROM t HORIZON JOIN u ON (k) LIST (-1s, 0s, 1s) AS h",
                    // 41 offsets fit 1_598 rows into the match buffers, so a batch holds two steps, and the second
                    // resumes the sweep of the first
                    "SELECT t.id, h.offset, u.id FROM t HORIZON JOIN u ON (k) RANGE FROM -20s TO 20s STEP 1s AS h"
            };
            final StringSink sb = new StringSink();
            for (int q = 0; q < queries.length; q++) {
                final String sql = queries[q];
                final StringSink plan = new StringSink();
                final QueryEngine previousEngine = context.getQueryEngine();
                context.setQueryEngine(QueryEngine.BATCH);
                try {
                    TestUtils.printSql(compiler, context, "EXPLAIN " + sql, plan);
                } finally {
                    context.setQueryEngine(previousEngine);
                }
                TestUtils.assertContains(plan, "Ordered Gather");
                final int[][] m = horizonJoin(tt, tu, allOffs[q], i -> tt.key(i, tK), j -> tu.key(j, uK));
                sb.clear();
                sb.put("id\toffset\tid1\n");
                for (int i = 0; i < tt.rowCount; i++) {
                    for (int o = 0; o < allOffs[q].length; o++) {
                        final int j = m[i][o];
                        sb.put(tt.cells[i][tId]).put('\t').put(allOffs[q][o]).put('\t').put(j >= 0 ? tu.cells[j][uId] : "null").put('\n');
                    }
                }
                assertBatchOnContext(compiler, context, sql, sb.toString());
            }
        });
    }

    @Test
    public void testHorizonJoinReleasesPausedStep() throws Exception {
        // the first wait of the consumer must be the step's, not that of a read
        readOnTheDriver();
        assertMemoryLeak(() -> {
            createLiveViewWithLead(9_000);
            execute("CREATE TABLE probe AS (SELECT x id, ('k' || (x % 7))::SYMBOL g, '2026-05-12T00:00:02'::TIMESTAMP + x * 230_000 ts "
                    + "FROM long_sequence(5_000)) TIMESTAMP(ts) PARTITION BY DAY");
            final String sql = "SELECT p.id, h.offset, r.x FROM probe p HORIZON JOIN (lv WHERE x > 0 AND test_latched_counter()) r ON (g) "
                    + "LIST (0s, 1s) AS h";
            final StringSink expected = new StringSink();
            expected.put("id\toffset\tx\n");
            for (long id = 1; id <= 5_000; id++) {
                final long k = id % 7;
                for (long off : new long[]{0L, 1_000_000L}) {
                    final long diff = id * 230_000L + off - 1_000_000L;
                    long matched = -1;
                    if (diff >= 100_000L) {
                        final long maxX = Math.min(9_000L, diff / 100_000L);
                        final long rx = maxX - Math.floorMod(maxX - k, 7L);
                        if (rx >= 1) {
                            matched = rx + 3;
                        }
                    }
                    expected.put(id).put('\t').put(off).put('\t').put(matched >= 0 ? Long.toString(matched) : "null").put('\n');
                }
            }
            final ConcurrentLinkedQueue<Runnable> wakes = new ConcurrentLinkedQueue<>();
            final AtomicBoolean isPausing = new AtomicBoolean(true);
            TestLatchedCounterFunctionFactory.reset(new TestLatchedCounterFunctionFactory.Callback() {
                @Override
                public boolean onGet(Record rec, int count) {
                    if (isPausing.get() && TaskWait.current() != null) {
                        throw deferredWait(wakes);
                    }
                    return true;
                }
            });
            final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            final TaskWait.Sink previous = TaskWait.enter(wait -> {
            });
            try (RecordCursorFactory factory = select(sql)) {
                // the consumer stops while the step waits for a slave read, whose wait never becomes ready, then the
                // plan runs again in full
                try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                    final ResultBatch result = Objects.requireNonNull(ResultBatch.of(cursor));
                    Assert.assertEquals(ResultBatch.Status.PENDING, result.poll());
                    Assert.assertFalse(wakes.isEmpty());
                }
                isPausing.set(false);
                TaskWait.enter(previous);
                assertFactory(expected, factory);
            } finally {
                TaskWait.enter(previous);
                TestLatchedCounterFunctionFactory.reset(null);
                sqlExecutionContext.setQueryEngine(previousEngine);
            }
        });
    }

    @Test
    public void testHorizonJoinResumesStepAfterPendingRead() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE trades AS (SELECT x id, (x % 7)::STRING::SYMBOL sym, x % 20 qty, timestamp_sequence(0, 100_000) ts "
                    + "FROM long_sequence(6_000)) TIMESTAMP(ts) PARTITION BY HOUR");
            execute("CREATE TABLE prices AS (SELECT x id, (x % 5)::STRING::SYMBOL sym, x price, timestamp_sequence(0, 37_000) ts "
                    + "FROM long_sequence(20_000)) TIMESTAMP(ts) PARTITION BY HOUR");
            // the predicate reads id, the LONG first column the paused rows are chosen by, which a window read late
            // would read after it
            final String master = "(trades WHERE qty > 10 AND id > 0 AND test_latched_counter()) t";
            final String[] queries = {
                    // a read of the master pauses the step of the slave sweeps
                    "SELECT t.id, h.offset, p.price FROM " + master + " HORIZON JOIN prices p ON (sym) LIST (0s, 1s) AS h",
                    "SELECT t.id, h.offset, h.timestamp, p.price, q.price FROM " + master + " HORIZON JOIN prices p ON (sym) "
                            + "HORIZON JOIN prices q LIST (-1s, 0s, 3s) AS h",
                    // the master reads id, the LONG first column the paused rows are chosen by
                    "SELECT count(), sum(p.price), sum(t.id) FROM " + master + " HORIZON JOIN prices p ON (sym) LIST (0s, 1s) AS h",
                    // a read of the filtered slave pauses the lookup; the slave reads id, the LONG first column the paused
                    // rows are chosen by
                    "SELECT t.id, h.offset, p.price, p.id FROM trades t HORIZON JOIN (prices WHERE test_latched_counter()) p ON (sym) "
                            + "LIST (0s, 1s) AS h WHERE t.qty > 10"
            };
            final StringSink e0 = new StringSink();
            e0.put("id\toffset\tprice\n");
            final StringSink e1 = new StringSink();
            e1.put("id\toffset\ttimestamp\tprice\tprice1\n");
            final StringSink e3 = new StringSink();
            e3.put("id\toffset\tprice\tid1\n");
            long cnt2 = 0, sumP2 = 0, sumT2 = 0;
            for (long id = 1; id <= 6_000; id++) {
                if (id % 20 <= 10) {
                    continue;
                }
                final long tTs = (id - 1L) * 100_000L;
                final long sym = id % 7;
                for (long off : new long[]{0L, 1_000_000L}) {
                    final long hTs = tTs + off;
                    long py = -1;
                    if (sym < 5 && hTs >= 0) {
                        final long maxY = Math.min(20_000L, hTs / 37_000L + 1L);
                        final long y = maxY - Math.floorMod(maxY - sym, 5L);
                        if (y >= 1) {
                            py = y;
                        }
                    }
                    final String pyStr = py >= 1 ? Long.toString(py) : "null";
                    e0.put(id).put('\t').put(off).put('\t').put(pyStr).put('\n');
                    e3.put(id).put('\t').put(off).put('\t').put(pyStr).put('\t').put(pyStr).put('\n');
                    cnt2++;
                    sumT2 += id;
                    if (py >= 1) {
                        sumP2 += py;
                    }
                }
                for (long off : new long[]{-1_000_000L, 0L, 3_000_000L}) {
                    final long hTs = tTs + off;
                    long py = -1, qy = -1;
                    if (hTs >= 0) {
                        final long maxY = Math.min(20_000L, hTs / 37_000L + 1L);
                        qy = maxY >= 1 ? maxY : -1;
                        if (sym < 5) {
                            final long y = maxY - Math.floorMod(maxY - sym, 5L);
                            if (y >= 1) {
                                py = y;
                            }
                        }
                    }
                    e1.put(id).put('\t').put(off).put('\t').put(formatMicros(hTs)).put('\t')
                            .put(py >= 1 ? Long.toString(py) : "null").put('\t')
                            .put(qy >= 1 ? Long.toString(qy) : "null").put('\n');
                }
            }
            final String[] expected = {
                    e0.toString(),
                    e1.toString(),
                    "count\tsum\tsum1\n" + cnt2 + '\t' + sumP2 + '\t' + sumT2 + '\n',
                    e3.toString()
            };
            for (int q = 0; q < queries.length; q++) {
                for (int period : new int[]{2, 997, 2_049, 4_093}) {
                    assertBatchPending(queries[q], expected[q], period);
                }
            }
        });
    }

    @Test
    public void testHorizonJoinResumesStepAfterPendingSlaveRead() throws Exception {
        assertMemoryLeak(() -> {
            createLiveViewWithLead(9_000);
            execute("CREATE TABLE probe AS (SELECT x id, ('k' || (x % 7))::SYMBOL g, '2026-05-12T00:00:02'::TIMESTAMP + x * 230_000 ts "
                    + "FROM long_sequence(5_000)) TIMESTAMP(ts) PARTITION BY DAY");
            // the filter of a live view stays in the slave pipeline, where it pauses the reads of the step's preparation
            final String slave = "(lv WHERE x > 0 AND test_latched_counter())";
            final String[] queries = {
                    "SELECT p.id, h.offset, r.x FROM probe p HORIZON JOIN " + slave + " r ON (g) LIST (0s, 1s) AS h",
                    "SELECT p.id, h.offset, r.x, q.x FROM probe p HORIZON JOIN " + slave + " r ON (g) HORIZON JOIN " + slave
                            + " q LIST (-1s, 0s, 3s) AS h"
            };
            final long base1 = MicrosTimestampDriver.INSTANCE.parseFloorLiteral("2026-05-12T00:00:01");
            final long base2 = base1 + 1_000_000L;
            final long base3 = base1 + 2_000_000L;
            final long[] lvTs = new long[9_003];
            final int[] lvX = new int[9_003];
            final int[] lvG = new int[9_003];
            lvTs[0] = base1;
            lvX[0] = 1;
            lvG[0] = -1;
            lvTs[1] = base2;
            lvX[1] = 2;
            lvG[1] = -1;
            lvTs[2] = base3;
            lvX[2] = 3;
            lvG[2] = -1;
            for (int k = 1; k <= 9_000; k++) {
                lvTs[k + 2] = base3 + k * 100_000L;
                lvX[k + 2] = k + 3;
                lvG[k + 2] = k % 7;
            }
            final StringSink e0 = new StringSink();
            e0.put("id\toffset\tx\n");
            final StringSink e1 = new StringSink();
            e1.put("id\toffset\tx\tx1\n");
            final long[] o0 = {0L, 1_000_000L};
            final long[] o1 = {-1_000_000L, 0L, 3_000_000L};
            for (int id = 1; id <= 5_000; id++) {
                final long pTs = base2 + id * 230_000L;
                final int pg = id % 7;
                for (long off : o0) {
                    int j = upperBound(lvTs, pTs + off) - 1;
                    while (j >= 3 && lvG[j] != pg) {
                        j--;
                    }
                    e0.put(id).put('\t').put(off).put('\t').put(j >= 3 ? Integer.toString(lvX[j]) : "null").put('\n');
                }
                for (long off : o1) {
                    final int hi = upperBound(lvTs, pTs + off) - 1;
                    int j = hi;
                    while (j >= 3 && lvG[j] != pg) {
                        j--;
                    }
                    e1.put(id).put('\t').put(off).put('\t')
                            .put(j >= 3 ? Integer.toString(lvX[j]) : "null").put('\t')
                            .put(hi >= 0 ? Integer.toString(lvX[hi]) : "null").put('\n');
                }
            }
            final String[] expected = {e0.toString(), e1.toString()};
            for (int q = 0; q < queries.length; q++) {
                for (int period : new int[]{7, 997, 2_049}) {
                    assertBatchPending(queries[q], expected[q], period);
                }
            }
        });
    }

    @Test
    public void testHorizonJoinRightFilterErrorsFollowMatches() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE m AS (SELECT x, (x = 7)::INT k, x::TIMESTAMP ts FROM long_sequence(10)) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE s AS (SELECT x, (x = 7)::INT k, x::TIMESTAMP ts FROM long_sequence(10)) TIMESTAMP(ts) PARTITION BY DAY");
            final String join = " HORIZON JOIN (s WHERE (CASE WHEN x = 7 THEN 1000 ELSE x END)::DECIMAL(2,0) > 0) s";
            final String prefix = "1\t1\n2\t2\n3\t3\n4\t4\n5\t5\n6\t6\n";
            final String error = "inconvertible value: 1000 [LONG -> DECIMAL(2,0)]";
            final String select = "SELECT m.x, s.x FROM m";
            final String keyed = " ON (k) LIST (0U) AS h";
            final String unmatched = "SELECT m.x, s.x FROM (m WHERE k = 0) m" + join + keyed;
            assertBatch(unmatched, "x\tx1\n1\t1\n2\t2\n3\t3\n4\t4\n5\t5\n6\t6\n8\t8\n9\t9\n10\t10\n", null);
            final Rnd rnd = new Rnd(42, 7);
            final int[] latestByK = {-1, -1};
            final StringSink rndExp = new StringSink();
            rndExp.put("x\tx1\n");
            for (int x = 1; x <= 10; x++) {
                final int k = x == 7 ? 1 : 0;
                if (rnd.nextDouble() > 0.4) {
                    latestByK[k] = x;
                }
                rndExp.put(x).put('\t').put(latestByK[k] > 0 ? Integer.toString(latestByK[k]) : "null").put('\n');
            }
            assertSeededBatch(select + " HORIZON JOIN (s WHERE rnd_double() > 0.4) s" + keyed, rndExp.toString());
            final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            try {
                assertRowsBeforeError(select + join + keyed, prefix, error);
                assertRowsBeforeError(select + join + " LIST (0U) AS h", prefix, error);
                assertRowsBeforeError(select + join + " ON (k) LIST (0U, 6U) AS h",
                        "1\t1\n1\t6\n2\t2\n2\t8\n3\t3\n3\t9\n4\t4\n4\t10\n5\t5\n5\t10\n6\t6\n6\t10\n", error);
            } finally {
                sqlExecutionContext.setQueryEngine(previousEngine);
            }
        });
    }

    @Test
    public void testHorizonJoinSharesRightFramesAcrossDrivers() throws Exception {
        runParallel(4, (engine, compiler, context) -> {
            engine.execute("CREATE TABLE m AS (SELECT x id, (x % 3)::STRING::SYMBOL k, timestamp_sequence(0, 1_000_000) ts "
                    + "FROM long_sequence(9000)) TIMESTAMP(ts) PARTITION BY HOUR", context);
            engine.execute("CREATE TABLE s AS (SELECT x id, (x % 5)::STRING::SYMBOL k, x::VARCHAR v, "
                    + "timestamp_sequence(10_000_000, 1_000_000) ts FROM long_sequence(9000)) TIMESTAMP(ts) PARTITION BY HOUR", context);
            context.changePageFrameSizes(512, 512);
            final QueryEngine previousEngine = context.getQueryEngine();
            try {
                final String from = " FROM m HORIZON JOIN s ON (k) HORIZON JOIN s r LIST (-15s, 0s, 45s) AS h";
                final String sql = "SELECT m.id, m.k, s.k, s.v, r.id, h.offset" + from;
                final StringSink sqlExp = new StringSink();
                sqlExp.put("id\tk\tk1\tv\tid1\toffset\n");
                final String[] firstV = new String[3];
                final boolean[] hasFirst = new boolean[3];
                final long[] lastR = {-1, -1, -1};
                final long[] countS = new long[3];
                final int[] offSecs = {-15, 0, 45};
                for (int x = 1; x <= 9_000; x++) {
                    final int mk = x % 3;
                    for (int offSec : offSecs) {
                        final int hSec = (x - 1) + offSec;
                        int sy = -1, ry = -1;
                        if (hSec >= 10) {
                            final int maxY = Math.min(9_000, hSec - 9);
                            ry = maxY;
                            final int cand = maxY - Math.floorMod(maxY - mk, 5);
                            if (cand >= 1) {
                                sy = cand;
                            }
                        }
                        if (!hasFirst[mk]) {
                            hasFirst[mk] = true;
                            firstV[mk] = sy >= 1 ? Integer.toString(sy) : "";
                        }
                        lastR[mk] = ry;
                        if (sy >= 1) {
                            countS[mk]++;
                        }
                        sqlExp.put(x).put('\t').put(mk).put('\t')
                                .put(sy >= 1 ? Integer.toString(sy % 5) : "").put('\t')
                                .put(sy >= 1 ? Integer.toString(sy) : "").put('\t')
                                .put(ry >= 1 ? Integer.toString(ry) : "null").put('\t')
                                .put(offSec * 1_000_000L).put('\n');
                    }
                }
                final String expectedSql = sqlExp.toString();
                final StringSink aggExp = new StringSink();
                aggExp.put("k\tfirst\tlast\tcount\n");
                for (int k = 0; k < 3; k++) {
                    aggExp.put(k).put('\t').put(firstV[k]).put('\t')
                            .put(lastR[k] >= 1 ? Long.toString(lastR[k]) : "null").put('\t')
                            .put(countS[k]).put('\n');
                }
                context.setQueryEngine(QueryEngine.BATCH);
                final StringSink plan = new StringSink();
                TestUtils.printSql(compiler, context, "EXPLAIN " + sql, plan);
                Assert.assertTrue(plan.toString(), plan.toString().lines().anyMatch(line -> line.contains("Horizon Join") && line.endsWith("4 |")));
                assertBatchOnContext(compiler, context, sql, expectedSql);
                engine.execute("ALTER TABLE s CONVERT PARTITION TO PARQUET LIST '1970-01-01T00'", context);
                assertBatchOnContext(compiler, context, sql, expectedSql);
                assertBatchOnContext(compiler, context, "SELECT m.k, first(s.v), last(r.id), count(s.id)" + from + " ORDER BY m.k", aggExp.toString());
            } finally {
                context.restoreToDefaultPageFrameSizes();
                context.setQueryEngine(previousEngine);
            }
        });
    }

    @Test
    public void testHorizonJoinTimestampsAtTheTypeLimits() throws Exception {
        assertMemoryLeak(() -> {
            // the largest table timestamps, 2261-12-31 in nanoseconds and 9999-12-31 in microseconds, with an offset
            // to the largest timestamp of the type
            final String[][] cases = {
                    {"TIMESTAMP_NS", "9_214_646_399_999_999_996", "9_214_646_399_999_999_999", "9_214_646_399_999_999_995",
                            "-1n, 0n, 8_725_636_854_775_808n", "0n, 8_725_636_854_775_809n"},
                    {"TIMESTAMP", "253_402_300_799_999_996", "253_402_300_799_999_999", "253_402_300_799_999_995",
                            "-1U, 0U, 8_969_969_736_054_775_808U", "0U, 8_969_969_736_054_775_809U"}
            };
            for (String[] c : cases) {
                execute("CREATE TABLE m (id INT, ts " + c[0] + ") TIMESTAMP(ts) PARTITION BY YEAR");
                execute("CREATE TABLE s (v INT, ts " + c[0] + ") TIMESTAMP(ts) PARTITION BY YEAR");
                execute("INSERT INTO m VALUES (1, " + c[1] + "::" + c[0] + "), (2, " + c[2] + "::" + c[0] + ")");
                execute("INSERT INTO s VALUES (10, " + c[3] + "::" + c[0] + ")");
                // the last horizon is the largest timestamp
                final boolean isNano = c[0].equals("TIMESTAMP_NS");
                final long[] mTsVals = {Numbers.parseLong(c[1]), Numbers.parseLong(c[2])};
                final long[] offs = isNano
                        ? new long[]{-1L, 0L, 8_725_636_854_775_808L}
                        : new long[]{-1L, 0L, 8_969_969_736_054_775_808L};
                final StringSink expSb = new StringSink();
                expSb.put("id\toffset\ttimestamp\tv\n");
                for (int i = 0; i < mTsVals.length; i++) {
                    for (long off : offs) {
                        final long hTs = mTsVals[i] + off;
                        expSb.put(i + 1).put('\t').put(off).put('\t')
                                .put(isNano ? formatNanos(hTs) : formatMicros(hTs)).put("\t10\n");
                    }
                }
                assertBatch("SELECT m.id, h.offset, h.timestamp, s.v FROM m HORIZON JOIN s s LIST (" + c[4] + ") AS h", expSb.toString(), null);
                // one past it overflows
                final String overflow = "SELECT m.id, h.offset, h.timestamp, s.v FROM m HORIZON JOIN s s LIST (" + c[5] + ") AS h";
                assertBatchFails(overflow, "horizon timestamp overflow");
                execute("DROP TABLE m");
                execute("DROP TABLE s");
            }
        });
    }

    @Test
    public void testHorizonJoinUnderTheAggregatesOfASubQuery() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE m (k SYMBOL, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE s (v LONG, k SYMBOL, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("INSERT INTO m VALUES ('a', 2), ('a', 4), ('b', 5)");
            execute("INSERT INTO s VALUES (10, 'a', 1), (30, 'a', 3), (40, 'b', 4), (null, 'a', 6), (70, 'b', 7)");
            final String rows = "(SELECT m.k AS name, s.v AS value FROM m HORIZON JOIN s ON (k) LIST (-1U, 0U, 2U) AS h)";
            final QueryEngine previous = sqlExecutionContext.getQueryEngine();
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            try {
                assertQuery("SELECT name, count() c, sum(value) t FROM " + rows + " ORDER BY name").noLeakCheck().noRandomAccess().sizeMayVary().returns("""
                        name\tc\tt
                        a\t6\t110
                        b\t3\t150
                        """);
                assertQuery("SELECT name, count() c, sum(value) t FROM " + rows + " GROUP BY ROLLUP(name) ORDER BY name").noLeakCheck().noRandomAccess().sizeMayVary().returns("""
                        name\tc\tt
                        \t9\t260
                        a\t6\t110
                        b\t3\t150
                        """);
                assertQuery("SELECT count() c, sum(value) t FROM " + rows).noLeakCheck().noRandomAccess().sizeMayVary().returns("""
                        c\tt
                        9\t260
                        """);
                // a column of the join under two names
                final String repeated = "(SELECT m.k AS a, m.k AS b, s.v AS value FROM m HORIZON JOIN s ON (k) LIST (-1U, 0U, 2U) AS h)";
                assertQuery("SELECT a, b, count() c, sum(value) t FROM " + repeated + " ORDER BY a").noLeakCheck().noRandomAccess().sizeMayVary().returns("""
                        a\tb\tc\tt
                        a\ta\t6\t110
                        b\tb\t3\t150
                        """);
                assertQuery("SELECT b, count(a) c FROM " + repeated + " ORDER BY b").noLeakCheck().noRandomAccess().sizeMayVary().returns("""
                        b\tc
                        a\t6
                        b\t3
                        """);
                // a value that reads another one by its name
                final String computed = "(SELECT m.k AS name, s.v + 1 AS next, next * 2 AS twice FROM m HORIZON JOIN s ON (k) LIST (-1U, 0U, 2U) AS h)";
                assertQuery("SELECT name, sum(next) n, sum(twice) t FROM " + computed + " ORDER BY name").noLeakCheck().noRandomAccess().sizeMayVary().returns("""
                        name\tn\tt
                        a\t115\t230
                        b\t153\t306
                        """);
            } finally {
                sqlExecutionContext.setQueryEngine(previous);
            }
        });
    }

    @Test
    public void testHorizonParallelDriversJoinOffsetsOfAnySpan() throws Exception {
        // 50_000 rows over 4_999.9s: offsets 1_311s apart span 13_110 of them, more than a batch or a morsel holds, and
        // the drivers join them as those next to each other
        runParallel(4, (engine, compiler, context) -> {
            for (String ddl : HORIZON_PARALLEL_TABLES) {
                engine.execute(ddl, context);
            }
            final long[] range60 = new long[121];
            for (int i = 0; i < 121; i++) {
                range60[i] = (i - 60L) * 1_000_000L;
            }
            final long[][] shapeOffsets = {
                    {0L, 1_000_000L, 2_000_000L, 3_000_000L, 1_310_000_000L},
                    {0L, 1_000_000L, 2_000_000L, 3_000_000L, 1_311_000_000L},
                    range60,
                    {-1_000_000L, 1_000_000L},
                    {0L, 1_000_000L, 2_000_000L, 3_000_000L, 655_000_000L},
                    {0L, 1_000_000L, 2_000_000L, 3_000_000L, 656_000_000L}
            };
            try (SqlExecutionContextImpl serial = new SqlExecutionContextImpl(engine, 0).with(context.getSecurityContext())) {
                final String[][] shapes = {
                        {"LIST (0s, 1s, 2s, 3s, 1310s)", "s s ON (k)", "s s"},
                        {"LIST (0s, 1s, 2s, 3s, 1311s)", "s s ON (k)", "s s"},
                        {"RANGE FROM -1m TO 1m STEP 1s", "s s ON (k)", "s s"},
                        {"LIST (-1s, 1s)", "s s ON (k)", "s s"},
                        {"LIST (0s, 1s, 2s, 3s, 655s)", "s s ON (k) HORIZON JOIN s r"},
                        {"LIST (0s, 1s, 2s, 3s, 656s)", "s s ON (k) HORIZON JOIN s r"}
                };
                final StringSink expSb = new StringSink();
                for (int si = 0; si < shapes.length; si++) {
                    final String[] shape = shapes[si];
                    for (int slaves = 1; slaves < shape.length; slaves++) {
                        final boolean isKeyed = shape[slaves].contains("ON (k)");
                        final String sql = "SELECT m.id, h.offset, s.id FROM m HORIZON JOIN " + shape[slaves] + " " + shape[0] + " AS h";
                        assertPlanLine(compiler, context, sql, "Horizon Join", 4);
                        expSb.clear();
                        expSb.put("id\toffset\tid1\n");
                        for (long x = 1; x <= 50_000; x++) {
                            final long mTs = 5_000_000_000L + x * 100_000L;
                            final boolean isOdd = (x & 1L) != 0;
                            final long hKey = (x % 2_000L) / 2L;
                            for (long off : shapeOffsets[si]) {
                                final long hTs = mTs + off;
                                long y = -1;
                                if (hTs >= 250_000L) {
                                    final long maxY = Math.min(40_000L, hTs / 250_000L);
                                    if (!isKeyed) {
                                        y = maxY;
                                    } else if (!isOdd) {
                                        y = maxY - Math.floorMod(maxY - hKey, 1_000L);
                                        if (y < 1) {
                                            y = -1;
                                        }
                                    }
                                }
                                expSb.put(x).put('\t').put(off).put('\t').put(y >= 1 ? Long.toString(y) : "null").put('\n');
                            }
                        }
                        final String expected = expSb.toString();
                        TestUtils.assertEquals(sql, expected, printRows(compiler, context, sql, QueryEngine.BATCH));
                        TestUtils.assertEquals(sql, expected, printRows(compiler, serial, sql, QueryEngine.BATCH));
                    }
                }
            }
        });
    }

    @Test
    public void testHorizonParallelLookupsSearchKeysTheSlaveLacksOnce() throws Exception {
        // the odd keys of m, half of its 2_000 keys, have no row in s, which starts 20_000 rows before m: the first
        // search of an odd key by a driver reads back to the start of s. The driver then knows the last row of every key
        // it read, so the search of the next odd key does not read them again: a driver reads each row of s about once.
        // A search of each odd key back to the start of s would read about 80 million rows
        runParallel(4, (engine, compiler, context) -> {
            for (String ddl : HORIZON_PARALLEL_TABLES) {
                engine.execute(ddl, context);
            }
            context.changePageFrameSizes(5_000, 5_000);
            try {
                final String[][] shapes = {
                        {"SELECT m.id, h.offset, s.id FROM m HORIZON JOIN s ON (k) LIST (1s) AS h", "Horizon Join"},
                        {"SELECT m.id, s.id FROM m ASOF JOIN s ON (k)", "Asof Join"}
                };
                final StringSink expSb = new StringSink();
                for (int si = 0; si < shapes.length; si++) {
                    final String[] shape = shapes[si];
                    final String sql = shape[0];
                    assertPlanLine(compiler, context, sql, shape[1], 4);
                    expSb.clear();
                    expSb.put(si == 0 ? "id\toffset\tid1\n" : "id\tid1\n");
                    final long off = si == 0 ? 1_000_000L : 0L;
                    for (long x = 1; x <= 50_000; x++) {
                        long y = -1;
                        if ((x & 1L) == 0) {
                            final long hTs = 5_000_000_000L + x * 100_000L + off;
                            final long maxY = Math.min(40_000L, hTs / 250_000L);
                            final long hKey = (x % 2_000L) / 2L;
                            y = maxY - Math.floorMod(maxY - hKey, 1_000L);
                            if (y < 1) {
                                y = -1;
                            }
                        }
                        expSb.put(x).put('\t');
                        if (si == 0) {
                            expSb.put(off).put('\t');
                        }
                        expSb.put(y >= 1 ? Long.toString(y) : "null").put('\n');
                    }
                    final String expected = expSb.toString();
                    final QueryEngine previousEngine = context.getQueryEngine();
                    context.setQueryEngine(QueryEngine.BATCH);
                    try (RecordCursorFactory factory = compiler.compile(sql, context).getRecordCursorFactory()) {
                        final StringSink rows = new StringSink();
                        final PlanAnalysis evidence = memoryFloorRows(factory, context, 0, rows);
                        Assert.assertNotNull(sql, evidence);
                        TestUtils.assertEquals(sql, expected, rows);
                        final long morsels = evidence.getMetric(PlanAnalysis.Metric.MORSELS);
                        Assert.assertTrue(sql + ": " + morsels, morsels > 4);
                        final long searchedRows = evidence.getMetric(PlanAnalysis.Metric.SEARCHED_ROWS);
                        // the first search of an odd key reads at least the 20_000 rows of s before m
                        Assert.assertTrue(sql + ": " + searchedRows, searchedRows >= HORIZON_PARALLEL_SLAVE_ROWS / 2);
                        // each driver, those of 4 workers and that of the query's thread, learns the rows of s once, whichever
                        // morsels it gets; beside that, a batch reads the rows of s among its own, and the block before them
                        Assert.assertTrue(sql + ": " + searchedRows, searchedRows <= (5 + 2) * HORIZON_PARALLEL_SLAVE_ROWS);
                    } finally {
                        context.setQueryEngine(previousEngine);
                    }
                }
            } finally {
                context.restoreToDefaultPageFrameSizes();
            }
        });
    }

    @Test
    public void testHorizonParallelMatchesSerialSweepAndReference() throws Exception {
        // the drivers of a parallel HORIZON JOIN return the rows of the serial sweep, of legacy and of a plain query of
        // an ASOF JOIN per offset, over frames of 1_000 rows, hourly partitions whose boundaries the horizons cross, a
        // native slave and its Parquet copy, keyed with keys the slave lacks and by time alone
        runParallel(4, (engine, compiler, context) -> {
            for (String ddl : HORIZON_PARALLEL_TABLES) {
                engine.execute(ddl, context);
            }
            engine.execute("CREATE TABLE sp AS (SELECT * FROM s) TIMESTAMP(ts) PARTITION BY HOUR", context);
            engine.execute("ALTER TABLE sp CONVERT PARTITION TO PARQUET WHERE ts >= 0", context);
            context.changePageFrameSizes(1_000, 1_000);
            try (SqlExecutionContextImpl serial = new SqlExecutionContextImpl(engine, 0).with(context.getSecurityContext())) {
                serial.changePageFrameSizes(1_000, 1_000);
                final StringSink expSb = new StringSink();
                for (String slave : new String[]{"s", "sp"}) {
                    for (String keys : new String[]{" ON (k)", ""}) {
                        final boolean isKeyed = !keys.isEmpty();
                        final String sql = "SELECT m.id, h.offset h_offset, s.id sid FROM m HORIZON JOIN " + slave + " s" + keys + " LIST (-1s, 0s, 1s) AS h";
                        final StringBuilder reference = new StringBuilder("SELECT * FROM (");
                        for (int offset = -1; offset <= 1; offset++) {
                            if (offset > -1) {
                                reference.append(" UNION ALL ");
                            }
                            reference.append("SELECT t.id, ").append(offset * 1_000_000L).append("L h_offset, s.id sid FROM (SELECT * FROM (SELECT id, k, dateadd('s', ")
                                    .append(offset).append(", ts) ts FROM m) TIMESTAMP(ts)) t ASOF JOIN ").append(slave).append(" s").append(keys);
                        }
                        reference.append(") ORDER BY id, h_offset");
                        assertPlanLine(compiler, context, sql, "Horizon Join", 4);
                        expSb.clear();
                        expSb.put("id\th_offset\tsid\n");
                        for (long x = 1; x <= 50_000; x++) {
                            final long mTs = 5_000_000_000L + x * 100_000L;
                            final boolean isOdd = (x & 1L) != 0;
                            final long hKey = (x % 2_000L) / 2L;
                            for (long off : new long[]{-1_000_000L, 0L, 1_000_000L}) {
                                final long maxY = Math.min(40_000L, (mTs + off) / 250_000L);
                                long y = -1;
                                if (!isKeyed) {
                                    y = maxY;
                                } else if (!isOdd) {
                                    y = maxY - Math.floorMod(maxY - hKey, 1_000L);
                                    if (y < 1) {
                                        y = -1;
                                    }
                                }
                                expSb.put(x).put('\t').put(off).put('\t').put(y >= 1 ? Long.toString(y) : "null").put('\n');
                            }
                        }
                        final String expected = expSb.toString();
                        TestUtils.assertEquals(sql, expected, printRows(compiler, context, reference.toString(), QueryEngine.BATCH));
                        TestUtils.assertEquals(sql, expected, printRows(compiler, serial, sql, QueryEngine.BATCH));
                        TestUtils.assertEquals(sql, expected, printRows(compiler, context, sql, QueryEngine.BATCH));
                    }
                }
            } finally {
                context.restoreToDefaultPageFrameSizes();
            }
        });
    }

    @Test
    public void testHorizonStepCarriesRowsAcrossBatches() throws Exception {
        assertMemoryLeak(() -> {
            // 30_000 master rows 100ms apart over 15 batches, whose window copies VARCHAR, STRING and SYMBOL columns as it
            // moves its rows. Key 4 has no slave row before 1_434.05s: the seventh batch ends at 1_433.5s, where the
            // window keeps its rows from 1_428.6s on, and the horizons at 3s of its rows of key 4 from 1_431.3s on
            // match slave rows of key 4 that the next step reads
            execute("CREATE TABLE m AS (SELECT x id, ('k' || x % 23)::VARCHAR vc, ('s' || x % 7)::STRING st, (x % 5)::STRING::SYMBOL k, "
                    + "timestamp_sequence('2024-01-01', 100_000) ts FROM long_sequence(30_000)) TIMESTAMP(ts) PARTITION BY HOUR");
            execute("CREATE TABLE s AS (SELECT x id, (CASE WHEN x < 38_508 THEN x % 4 ELSE x % 5 END)::STRING::SYMBOL k, "
                    + "x * 3 v, timestamp_sequence('2023-12-31T23:59:50', 37_500) ts FROM long_sequence(80_000)) TIMESTAMP(ts) PARTITION BY HOUR");
            // the latest rows of a slave with Parquet partitions are copies, which compact while matches of the window
            // refer to them
            execute("CREATE TABLE sp AS (SELECT * FROM s) TIMESTAMP(ts) PARTITION BY HOUR");
            execute("ALTER TABLE sp CONVERT PARTITION TO PARQUET WHERE ts >= 0");
            final String copied = "sp";
            final String[] queries = {
                    "SELECT m.id, m.vc, m.st, m.k, h.offset, s.v FROM m HORIZON JOIN " + copied + " s ON (k) LIST (-2s, 0s, 3s) AS h",
                    "SELECT m.id, h.offset, h.timestamp, s.v FROM m HORIZON JOIN " + copied + " s LIST (-2s, 0s, 3s) AS h",
                    // the latest rows of a table scan are its row ids
                    "SELECT m.id, m.k, h.offset, s.v FROM m HORIZON JOIN s ON (k) LIST (-2s, 0s, 3s) AS h",
                    // a pipeline slave and a frame lookup share the window
                    "SELECT m.id, m.vc, h.offset, s.v, q.id FROM (m WHERE id % 7 <> 0) m HORIZON JOIN " + copied + " s ON (k) "
                            + "HORIZON JOIN (s WHERE v % 3 = 0) q ON (k) LIST (-1s, 4s) AS h",
                    // 121 offsets fill the window with 541 rows, 54s of the 120s span: no row completes before the
                    // window is full, so each full window matches all its horizons and the next starts over
                    "SELECT m.id, h.offset, s.v, q.id FROM (m WHERE id < 6_000) m HORIZON JOIN " + copied + " s ON (k) "
                            + "HORIZON JOIN (s WHERE v % 3 = 0) q ON (k) RANGE FROM -1m TO 1m STEP 1s AS h",
                    // 41 offsets fill the window with 799 rows, 80s against the 40s span, so full windows complete rows
                    "SELECT m.id, h.offset, s.v FROM m HORIZON JOIN " + copied + " s ON (k) RANGE FROM -20s TO 20s STEP 1s AS h"
            };
            final long base2024 = MicrosTimestampDriver.INSTANCE.parseFloorLiteral("2024-01-01");
            final int mN = 30_000, sN = 80_000;
            final int[] sK = new int[sN];
            final long[] sTs = new long[sN];
            for (int j = 0; j < sN; j++) {
                final int y = j + 1;
                sK[j] = y < 38_508 ? (y % 4) : (y % 5);
                sTs[j] = base2024 - 10_000_000L + j * 37_500L;
            }
            final long[] offs3 = {-2_000_000L, 0L, 3_000_000L};
            final long[] offs2 = {-1_000_000L, 4_000_000L};
            final long[] offs121 = new long[121];
            for (int i = 0; i < 121; i++) {
                offs121[i] = (i - 60L) * 1_000_000L;
            }
            final long[] offs41 = new long[41];
            for (int i = 0; i < 41; i++) {
                offs41[i] = (i - 20L) * 1_000_000L;
            }
            final StringSink sb = new StringSink();
            final long[][] qOffs = {offs3, offs3, offs3, offs2, offs121, offs41};
            for (int q = 0; q < queries.length; q++) {
                final long[] offs = qOffs[q];
                final int limitM = q == 4 ? 5_999 : mN;
                final boolean isKeyed = q != 1;
                final int[][] matched = new int[limitM][offs.length];
                final int[] latestByK = new int[5];
                for (int o = 0; o < offs.length; o++) {
                    Arrays.fill(latestByK, -1);
                    int latest = -1;
                    int j = 0;
                    final long off = offs[o];
                    for (int i = 0; i < limitM; i++) {
                        final long hTs = base2024 + i * 100_000L + off;
                        while (j < sN && sTs[j] <= hTs) {
                            latestByK[sK[j]] = j;
                            latest = j++;
                        }
                        matched[i][o] = isKeyed ? latestByK[(i + 1) % 5] : latest;
                    }
                }
                sb.clear();
                switch (q) {
                    case 0 -> {
                        sb.put("id\tvc\tst\tk\toffset\tv\n");
                        for (int i = 0; i < limitM; i++) {
                            final int id = i + 1;
                            for (int o = 0; o < offs.length; o++) {
                                final int j = matched[i][o];
                                sb.put(id).put("\tk").put(id % 23).put("\ts").put(id % 7).put('\t').put(id % 5).put('\t')
                                        .put(offs[o]).put('\t').put(j >= 0 ? Long.toString((j + 1L) * 3L) : "null").put('\n');
                            }
                        }
                    }
                    case 1 -> {
                        sb.put("id\toffset\ttimestamp\tv\n");
                        for (int i = 0; i < limitM; i++) {
                            final int id = i + 1;
                            for (int o = 0; o < offs.length; o++) {
                                final int j = matched[i][o];
                                sb.put(id).put('\t').put(offs[o]).put('\t').put(formatMicros(base2024 + i * 100_000L + offs[o])).put('\t')
                                        .put(j >= 0 ? Long.toString((j + 1L) * 3L) : "null").put('\n');
                            }
                        }
                    }
                    case 2 -> {
                        sb.put("id\tk\toffset\tv\n");
                        for (int i = 0; i < limitM; i++) {
                            final int id = i + 1;
                            for (int o = 0; o < offs.length; o++) {
                                final int j = matched[i][o];
                                sb.put(id).put('\t').put(id % 5).put('\t').put(offs[o]).put('\t')
                                        .put(j >= 0 ? Long.toString((j + 1L) * 3L) : "null").put('\n');
                            }
                        }
                    }
                    case 3 -> {
                        sb.put("id\tvc\toffset\tv\tid1\n");
                        for (int i = 0; i < limitM; i++) {
                            final int id = i + 1;
                            if (id % 7 == 0) {
                                continue;
                            }
                            for (int o = 0; o < offs.length; o++) {
                                final int j = matched[i][o];
                                sb.put(id).put("\tk").put(id % 23).put('\t').put(offs[o]).put('\t')
                                        .put(j >= 0 ? Long.toString((j + 1L) * 3L) : "null").put('\t')
                                        .put(j >= 0 ? Integer.toString(j + 1) : "null").put('\n');
                            }
                        }
                    }
                    case 4 -> {
                        sb.put("id\toffset\tv\tid1\n");
                        for (int i = 0; i < limitM; i++) {
                            final int id = i + 1;
                            for (int o = 0; o < offs.length; o++) {
                                final int j = matched[i][o];
                                sb.put(id).put('\t').put(offs[o]).put('\t')
                                        .put(j >= 0 ? Long.toString((j + 1L) * 3L) : "null").put('\t')
                                        .put(j >= 0 ? Integer.toString(j + 1) : "null").put('\n');
                            }
                        }
                    }
                    default -> {
                        sb.put("id\toffset\tv\n");
                        for (int i = 0; i < limitM; i++) {
                            final int id = i + 1;
                            for (int o = 0; o < offs.length; o++) {
                                final int j = matched[i][o];
                                sb.put(id).put('\t').put(offs[o]).put('\t')
                                        .put(j >= 0 ? Long.toString((j + 1L) * 3L) : "null").put('\n');
                            }
                        }
                    }
                }
                assertBatch(queries[q], sb.toString(), null);
            }
        });
    }

    @Test
    public void testHorizonStepDefersSlaveErrorAcrossBatches() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE m AS (SELECT x id, (x % 2)::INT k, (x * 1_000_000)::TIMESTAMP ts FROM long_sequence(20_000)) TIMESTAMP(ts) PARTITION BY HOUR");
            execute("CREATE TABLE s AS (SELECT x id, (x % 2)::INT k, (x * 100_000)::TIMESTAMP ts FROM long_sequence(200_000)) TIMESTAMP(ts) PARTITION BY HOUR");
            // the filter of slave row 35_800, at 3_580s, fails: the match of no row but the horizon at -10s of master
            // row 3_590, the other horizon at 3_580s being that of the missing row 3_570; the rows before it match as
            // without the filter. The second master batch ends at row 3_599, where the window keeps the rows from 3_580
            // on, whose horizons at 10s lie after the bound, and drops the 3_578 rows before them
            final String filter = "(s WHERE (CASE WHEN id = 35_800 THEN 1000 ELSE 1 END)::DECIMAL(2,0) > 0) s";
            for (String condition : new String[]{" ON (k)", ""}) {
                final boolean isKeyed = !condition.isEmpty();
                final String sql = "SELECT m.id, h.offset, s.id FROM (m WHERE id <> 3_570) m HORIZON JOIN " + filter + condition + " LIST (-10s, 10s) AS h";
                final StringSink expSb = new StringSink();
                for (int id = 1; id < 3_590; id++) {
                    if (id == 3_570) {
                        continue;
                    }
                    for (int offSec : new int[]{-10, 10}) {
                        final int hSec = id + offSec;
                        final int sid;
                        if (hSec <= 0) {
                            sid = -1;
                        } else {
                            final int maxY = hSec * 10;
                            sid = isKeyed && (id % 2 != 0) ? maxY - 1 : maxY;
                        }
                        expSb.put(id).put('\t').put(offSec * 1_000_000L).put('\t').put(sid > 0 ? Integer.toString(sid) : "null").put('\n');
                    }
                }
                expSb.put("error: inconvertible value: 1000 [INT -> DECIMAL(2,0)]\n");
                final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
                sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
                try (RecordCursorFactory batch = select(sql)) {
                    final StringSink actual = new StringSink();
                    printRowsBeforeError(batch, actual);
                    TestUtils.assertEquals(sql, expSb, actual);
                } finally {
                    sqlExecutionContext.setQueryEngine(previousEngine);
                }
            }
        });
    }

    @Test
    public void testHorizonStepResumesSearchesAcrossBatches() throws Exception {
        assertMemoryLeak(() -> {
            // the master's 20_000 rows, a second apart, arrive in 12 batches of up to 2_048 rows, two per partition
            execute("CREATE TABLE m AS (SELECT x id, (x % 2)::STRING::SYMBOL k, (x % 1_000)::INT g, (x * 1_000_000)::TIMESTAMP ts "
                    + "FROM long_sequence(20_000)) TIMESTAMP(ts) PARTITION BY HOUR");
            execute("CREATE TABLE s AS (SELECT x id, (x % 2)::STRING::SYMBOL k, (x % 1_000)::INT g, (x * 100_000)::TIMESTAMP ts "
                    + "FROM long_sequence(200_000)) TIMESTAMP(ts) PARTITION BY HOUR");
            final String slave = " HORIZON JOIN (s WHERE test_latched_counter()) s";
            // the walk of an offset goes on from batch to batch and filters no slave row twice, with keys, too: a walk that
            // started over at a batch would filter the rows of the keys that it looks for again
            final String[] sqls = {
                    "SELECT m.id, h.offset, s.id FROM m m" + slave + " LIST (-10s, 10s) AS h",
                    "SELECT m.id, h.offset, s.id FROM m m" + slave + " ON (k) LIST (-10s, 10s) AS h",
                    "SELECT m.id, h.offset, s.id FROM m m" + slave + " ON (g) LIST (-10s, 10s) AS h",
                    "SELECT m.id, h.offset, s.id FROM (m WHERE id % 3 <> 0) m" + slave + " ON (g) LIST (-10s, 10s) AS h"
            };
            final int[] mods = {1, 2, 1_000, 1_000};
            final StringSink expSb = new StringSink();
            for (int q = 0; q < sqls.length; q++) {
                final int mod = mods[q];
                expSb.clear();
                expSb.put("id\toffset\tid1\n");
                for (int x = 1; x <= 20_000; x++) {
                    if (q == 3 && x % 3 == 0) {
                        continue;
                    }
                    for (int offSec : new int[]{-10, 10}) {
                        final int hSec = x + offSec;
                        int y = -1;
                        if (hSec > 0) {
                            final int maxY = Math.min(200_000, hSec * 10);
                            y = mod == 1 ? maxY : maxY - Math.floorMod(maxY - (x % mod), mod);
                            if (y < 1) {
                                y = -1;
                            }
                        }
                        expSb.put(x).put('\t').put(offSec * 1_000_000L).put('\t').put(y >= 1 ? Integer.toString(y) : "null").put('\n');
                    }
                }
                assertBatchHorizonStepFilterCount(sqls[q], expSb.toString(), 200_000);
            }
        });
    }

    @Test
    public void testJoinChainCoverageExplainNamesWhyAMarkoutRunsOnOneDriver() throws Exception {
        // document 22, section 4: where the query has four drivers, a step that keeps its rows on one driver says why:
        // a markout, which merges the offsets of its rows. A RIGHT or FULL step, with keys or without, and the OUTER CROSS
        // step after it, which reads its marks, run in the drivers, and so does the probe of an input that waits for WAL,
        // which one driver builds. An UNNEST of rows with symbols that their input computes keeps its rows in the drivers. The rows
        // equal legacy's
        runParallel(4, (engine, compiler, context) -> {
            engine.execute("CREATE TABLE a (x INT)", context);
            engine.execute("CREATE TABLE b (x INT)", context);
            engine.execute("CREATE TABLE c (x INT)", context);
            engine.execute("INSERT INTO a VALUES (1), (2)", context);
            engine.execute("INSERT INTO b VALUES (1), (3)", context);
            engine.execute("INSERT INTO c VALUES (1), (2), (4)", context);
            engine.execute("CREATE TABLE m AS (SELECT x id, (x * 3)::TIMESTAMP ts FROM long_sequence(6_000)) TIMESTAMP(ts) PARTITION BY DAY", context);
            engine.execute("CREATE TABLE t AS (SELECT x::INT id, timestamp_sequence('2024-01-01', 60_000_000L) ts FROM long_sequence(2_000))"
                    + " TIMESTAMP(ts) PARTITION BY HOUR", context);
            engine.execute("CREATE TABLE u AS (SELECT (x * 10)::INT v FROM long_sequence(10))", context);
            // {query, its rows, then each operation and why it runs on one driver, or null}; the OUTER CROSS step joins b to each row
            // the step before it does not NULL-extend on a's side, and the NULL row of b to each other row
            final String[][] steps = {
                    {"SELECT a.x ax, b.x bx, c.x cx FROM a, b RIGHT JOIN c ON c.x = a.x ORDER BY cx, ax, bx", """
                            ax\tbx\tcx
                            1\t1\t1
                            1\t3\t1
                            2\t1\t2
                            2\t3\t2
                            null\tnull\t4
                            """, "Hash Right Join", null, "Outer Cross Join", null},
                    {"SELECT a.x ax, b.x bx, c.x cx FROM a, b FULL JOIN c ON c.x = a.x + 1 ORDER BY cx, ax, bx", """
                            ax\tbx\tcx
                            2\t1\tnull
                            2\t3\tnull
                            null\tnull\t1
                            1\t1\t2
                            1\t3\t2
                            null\tnull\t4
                            """, "Hash Full Join", null, "Outer Cross Join", null},
                    {"SELECT a.x ax, b.x bx, c.x cx FROM a, b FULL JOIN c ON c.x > a.x + 2 ORDER BY cx, ax, bx", """
                            ax\tbx\tcx
                            2\t1\tnull
                            2\t3\tnull
                            null\tnull\t1
                            null\tnull\t2
                            1\t1\t4
                            1\t3\t4
                            """, "Nested Loop Full Join", null, "Outer Cross Join", null},
                    {"SELECT a.x ax, b.x bx, c.x cx FROM a, b RIGHT JOIN c ON c.x > a.x ORDER BY cx, ax, bx", """
                            ax\tbx\tcx
                            null\tnull\t1
                            1\t1\t2
                            1\t3\t2
                            1\t1\t4
                            1\t3\t4
                            2\t1\t4
                            2\t3\t4
                            """, "Nested Loop Right Join", null, "Outer Cross Join", null},
                    {"SELECT /*+ markout_horizon(m o) */ m.id, o.x, m.ts + o.x ht FROM m CROSS JOIN (SELECT x FROM long_sequence(7)) o ORDER BY m.ts + o.x",
                            null, "Markout Horizon Join", "runs on one driver as it merges the offsets of its rows in timestamp order"},
                    {"SELECT t.id, u.v FROM t CROSS JOIN (SELECT * FROM u WHERE v > 0 OR wait_wal_table('u')) u", null, "Cross Join", null},
                    {"SELECT t.id, u.v FROM t LEFT JOIN (SELECT * FROM u WHERE v > 0 OR wait_wal_table('u')) u ON t.id < u.v", null, "Nested Loop Left Join", null}
            };
            final StringSink markoutExp = new StringSink();
            markoutExp.put("id\tx\tht\n");
            final ArrayList<long[]> markoutRows = new ArrayList<>(6_000 * 7);
            for (long id = 1; id <= 6_000; id++) {
                for (long x = 1; x <= 7; x++) {
                    markoutRows.add(new long[]{id, x, id * 3L + x});
                }
            }
            markoutRows.sort((r1, r2) -> {
                int c = Long.compare(r1[2], r2[2]);
                if (c != 0) {
                    return c;
                }
                c = Long.compare(r1[0], r2[0]);
                return c != 0 ? c : Long.compare(r1[1], r2[1]);
            });
            for (long[] r : markoutRows) {
                markoutExp.put(r[0]).put('\t').put(r[1]).put('\t').put(formatMicros(r[2])).put('\n');
            }
            final StringSink crossExp = new StringSink();
            crossExp.put("id\tv\n");
            final StringSink leftExp = new StringSink();
            leftExp.put("id\tv\n");
            for (int id = 1; id <= 2_000; id++) {
                boolean matched = false;
                for (int v = 10; v <= 100; v += 10) {
                    crossExp.put(id).put('\t').put(v).put('\n');
                    if (id < v) {
                        leftExp.put(id).put('\t').put(v).put('\n');
                        matched = true;
                    }
                }
                if (!matched) {
                    leftExp.put(id).put("\tnull\n");
                }
            }
            final String[] unorderedExp = {null, null, null, null, null, crossExp.toString(), leftExp.toString()};
            for (int si = 0; si < steps.length; si++) {
                final String[] step = steps[si];
                final String plan = explainBatch(compiler, context, step[0]);
                for (int i = 2; i < step.length; i += 2) {
                    if (step[i + 1] != null) {
                        assertJoinChainCoverageNote(plan, step[i], step[i + 1]);
                    } else {
                        Assert.assertEquals(plan, 1, countPlanLines(plan, step[i], 4));
                    }
                }
                if (step[1] != null) {
                    assertBatchOnContext(compiler, context, step[0], step[1]);
                } else if (si == 4) {
                    assertBatchOnContext(compiler, context, step[0], markoutExp.toString());
                } else {
                    assertBatchOnContextUnordered(compiler, context, step[0], unorderedExp[si]);
                }
            }
            final StringSink symExp = new StringSink();
            symExp.put("id\ts\tx\n");
            for (int id = 1; id <= 2_000; id++) {
                final int s = id % 3;
                symExp.put(id).put('\t').put(s).put('\t').put((double) id).put('\n');
                symExp.put(id).put('\t').put(s).put('\t').put((double) -id).put('\n');
            }
            final String symbols = "SELECT t.id, t.s, e.x FROM (SELECT id, (id % 3)::STRING::SYMBOL s FROM t) t, UNNEST(ARRAY[t.id::DOUBLE, -t.id::DOUBLE]) e(x)";
            final String plan = explainBatch(compiler, context, symbols);
            Assert.assertEquals(plan, 1, countPlanLines(plan, "Unnest", 4));
            TestUtils.assertNotContains(plan, "runs on one driver");
            assertBatchOnContext(compiler, context, symbols, symExp.toString());
        });
    }

    @Test
    public void testJoinChainFrameLookupsOverDerivedLeftRowsRunInDrivers() throws Exception {
        // document 22, section 4: the rows an ASOF or LT step reads from a subquery, a filter without parallel support
        // or a SAMPLE BY reach it in timestamp order, as the planner requires of a time series join's left side, and a
        // fan-out hands each of four drivers its batches in that order, so the step looks its matches up by time frame
        // in four drivers behind one gather; the rows come in legacy's order, with the equal timestamps of r. The
        // drivers share the dictionary of a SYMBOL the left rows compute.
        runParallel(4, (engine, compiler, context) -> {
            engine.execute("CREATE TABLE t AS (SELECT x::INT id, (x % 6)::INT k, timestamp_sequence('2024-01-01', 20_000_000L) ts"
                    + " FROM long_sequence(3_000)) TIMESTAMP(ts) PARTITION BY HOUR", context);
            engine.execute("CREATE TABLE r AS (SELECT (x % 7)::INT k, x v, timestamp_sequence('2024-01-01', 33_000_000L) ts FROM long_sequence(1_200)"
                    + " UNION ALL SELECT (x % 7)::INT k, -x v, timestamp_sequence('2024-01-01', 33_000_000L) ts FROM long_sequence(1_200))"
                    + " TIMESTAMP(ts) PARTITION BY HOUR", context);
            final TableData tr = TableData.load(compiler, context, "r");
            final int rK = tr.col("k"), rV = tr.col("v");
            final TableData ttFull = TableData.load(compiler, context, "t");
            final int tId = ttFull.col("id"), tK = ttFull.col("k");
            final TableData tLim2500 = ttFull.filter(i -> i < 2_500);
            final TableData tMod5 = ttFull.filter(i -> ttFull.longVals[i][tId] % 5 != 0);
            final TreeMap<Long, long[]> sampleBuckets = new TreeMap<>();
            for (int i = 0; i < ttFull.rowCount; i++) {
                final long b = ttFull.ts(i) - Math.floorMod(ttFull.ts(i), 600_000_000L);
                final int k = (int) ttFull.longVals[i][tK];
                final long[] sums = sampleBuckets.computeIfAbsent(b, v -> new long[6]);
                sums[k] += ttFull.longVals[i][tId];
            }
            final ArrayList<String[]> sbCells = new ArrayList<>();
            final ArrayList<boolean[]> sbNulls = new ArrayList<>();
            final ArrayList<long[]> sbLongs = new ArrayList<>();
            final ArrayList<double[]> sbDoubles = new ArrayList<>();
            for (var e : sampleBuckets.entrySet()) {
                for (int k = 0; k < 6; k++) {
                    if (e.getValue()[k] > 0) {
                        sbCells.add(new String[]{formatMicros(e.getKey()), Integer.toString(k), Long.toString(e.getValue()[k])});
                        sbNulls.add(new boolean[]{false, false, false});
                        sbLongs.add(new long[]{e.getKey(), k, e.getValue()[k]});
                        sbDoubles.add(new double[]{0, 0, 0});
                    }
                }
            }
            final long[] sbTs = new long[sbCells.size()];
            for (int i = 0; i < sbTs.length; i++) {
                sbTs[i] = sbLongs.get(i)[0];
            }
            final TableData tSample = new TableData(new String[]{"ts", "k", "s"},
                    new int[]{ColumnType.TIMESTAMP_MICRO, ColumnType.INT, ColumnType.LONG}, 0,
                    sbCells.toArray(new String[0][]), sbNulls.toArray(new boolean[0][]),
                    sbLongs.toArray(new long[0][]), sbDoubles.toArray(new double[0][]), sbTs);

            final int[][] matches = {
                    asofJoin(tLim2500, tr, false, Long.MAX_VALUE, i -> tLim2500.key(i, tK), j -> tr.key(j, rK)),
                    asofJoin(tMod5, tr, true, 40_000_000L, i -> tMod5.key(i, tK), j -> tr.key(j, rK)),
                    asofJoin(tSample, tr, false, Long.MAX_VALUE, i -> tSample.key(i, 1), j -> tr.key(j, rK)),
                    asofJoin(ttFull, tr, false, Long.MAX_VALUE, null, null),
                    asofJoin(tLim2500, tr, false, Long.MAX_VALUE, i -> tLim2500.key(i, tK), j -> tr.key(j, rK))
            };
            final String[] fullExp = new String[5];
            final String[] head9Exp = new String[5];
            final String[] tail9Exp = new String[5];
            final StringSink sbFull = new StringSink();
            final StringSink sbHead = new StringSink();
            final StringSink sbTail = new StringSink();
            for (int ci = 0; ci < 5; ci++) {
                final int[] m = matches[ci];
                final int n = m.length;
                final String header = ci == 2 ? "ts\tk\ts\tv\n" : ci == 4 ? "id\tks\tv\n" : "id\tv\n";
                sbFull.clear();
                sbHead.clear();
                sbTail.clear();
                sbFull.put(header);
                sbHead.put(header);
                sbTail.put(header);
                for (int i = 0; i < n; i++) {
                    final int j = m[i];
                    final String rv = j >= 0 ? tr.cells[j][rV] : "null";
                    final String line;
                    if (ci == 2) {
                        line = tSample.cells[i][0] + '\t' + tSample.cells[i][1] + '\t' + tSample.cells[i][2] + '\t' + rv + '\n';
                    } else if (ci == 4) {
                        line = tLim2500.cells[i][tId] + '\t' + (tLim2500.longVals[i][tK] % 3) + '\t' + rv + '\n';
                    } else {
                        final TableData src = ci == 0 ? tLim2500 : ci == 1 ? tMod5 : ttFull;
                        line = src.cells[i][tId] + '\t' + rv + '\n';
                    }
                    sbFull.put(line);
                    if (i < 9) {
                        sbHead.put(line);
                    }
                    if (i >= n - 9) {
                        sbTail.put(line);
                    }
                }
                fullExp[ci] = sbFull.toString();
                head9Exp[ci] = sbHead.toString();
                tail9Exp[ci] = sbTail.toString();
            }
            registerRowObserver(engine, "serial_id", false, v -> v);
            context.changePageFrameSizes(128, 128);
            try {
                // {chain, the lookup in four drivers, the order that the gather restores}
                final String[][] chains = {
                        {"SELECT a.id, r.v FROM (SELECT * FROM t LIMIT 2_500) a ASOF JOIN r ON (k)", "Asof Join Frame Lookup", "input"},
                        {"SELECT a.id, r.v FROM (SELECT * FROM t WHERE serial_id(id) % 5 <> 0) a LT JOIN r ON (k) TOLERANCE 40s", "Lt Join Frame Lookup", "input"},
                        {"SELECT a.ts, a.k, a.s, r.v FROM (SELECT ts, k, sum(id) s FROM t SAMPLE BY 10m ORDER BY ts, k) a ASOF JOIN r ON (k)",
                                "Asof Join Frame Lookup", "sort"},
                        {"SELECT a.id, r.v FROM (SELECT * FROM t WHERE serial_id(id) > 0) a ASOF JOIN r", "Asof Join Frame Lookup", "input"},
                        {"SELECT a.id, a.ks, r.v FROM (SELECT id, k, (k % 3)::STRING::SYMBOL ks, ts FROM t LIMIT 2_500) a ASOF JOIN r ON (k)", "Asof Join Frame Lookup", "input"}
                };
                for (int ci = 0; ci < chains.length; ci++) {
                    final String[] chain = chains[ci];
                    final String sql = chain[0];
                    final String plan = explainBatch(compiler, context, sql);
                    Assert.assertEquals(plan, 1, countPlanLines(plan, chain[1], 4));
                    TestUtils.assertContains(plan, "restores " + chain[2] + " order");
                    TestUtils.assertNotContains(plan, "Sweep");
                    assertBatchOnContext(compiler, context, sql, fullExp[ci]);
                    assertBatchOnContext(compiler, context, sql + " LIMIT 9", head9Exp[ci]);
                    assertBatchOnContext(compiler, context, sql + " LIMIT -9", tail9Exp[ci]);
                }
            } finally {
                context.restoreToDefaultPageFrameSizes();
                engine.getFunctionFactoryCache().getFactories().remove("serial_id");
            }
        });
    }

    @Test
    public void testJoinChainTimeFrameLookupsMatchSymbolKeysOfEitherDictionary() throws Exception {
        // a time-frame lookup in the drivers of t's scan and behind a fan-out after a step on one driver matches SYMBOL
        // keys by their text, r's dictionary holding the keys in another order and a key t lacks, NULL keys included
        runParallel(4, (engine, compiler, context) -> {
            engine.execute("CREATE TABLE t AS (SELECT x::INT id, (x % 6)::INT k, CASE WHEN x % 11 = 0 THEN NULL ELSE 'k' || (x % 5) END::SYMBOL s,"
                    + " timestamp_sequence('2024-01-01', 20_000_000L) ts FROM long_sequence(2_000)) TIMESTAMP(ts) PARTITION BY HOUR", context);
            engine.execute("CREATE TABLE u AS (SELECT (x % 5)::INT k, (x * 10)::INT v FROM long_sequence(10))", context);
            engine.execute("CREATE TABLE r AS (SELECT CASE WHEN x % 13 = 0 THEN NULL ELSE 'k' || (6 - x % 7) END::SYMBOL s, x w,"
                    + " timestamp_sequence('2024-01-01', 33_000_000L) ts FROM long_sequence(900)) TIMESTAMP(ts) PARTITION BY HOUR", context);
            final TableData tt = TableData.load(compiler, context, "t");
            final TableData tr = TableData.load(compiler, context, "r");
            final int tId = tt.col("id"), tK = tt.col("k"), tS = tt.col("s");
            final int rS = tr.col("s"), rW = tr.col("w");
            final int[] mAsof = asofJoin(tt, tr, false, Long.MAX_VALUE, i -> tt.key(i, tS), j -> tr.key(j, rS));
            final int[] mLt2m = asofJoin(tt, tr, true, 120_000_000L, i -> tt.key(i, tS), j -> tr.key(j, rS));
            final StringSink exp0 = new StringSink();
            exp0.put("id\ts\tv\tw\ts1\n");
            final StringSink exp1 = new StringSink();
            exp1.put("id\ts\tv\tw\ts1\n");
            for (int i = 0; i < tt.rowCount; i++) {
                final int k = (int) tt.longVals[i][tK];
                final int j0 = mAsof[i];
                final int j1 = mLt2m[i];
                if (k < 5) {
                    final int v1 = k == 0 ? 50 : k * 10;
                    final int v2 = v1 + 50;
                    for (int v : new int[]{v1, v2}) {
                        exp0.put(tt.cells[i][tId]).put('\t').put(tt.cells[i][tS]).put('\t').put(v).put('\t')
                                .put(j0 >= 0 ? tr.cells[j0][rW] : "null").put('\t').put(j0 >= 0 ? tr.cells[j0][rS] : "").put('\n');
                        exp1.put(tt.cells[i][tId]).put('\t').put(tt.cells[i][tS]).put('\t').put(v).put('\t')
                                .put(j1 >= 0 ? tr.cells[j1][rW] : "null").put('\t').put(j1 >= 0 ? tr.cells[j1][rS] : "").put('\n');
                    }
                } else {
                    exp1.put(tt.cells[i][tId]).put('\t').put(tt.cells[i][tS]).put("\tnull\t")
                            .put(j1 >= 0 ? tr.cells[j1][rW] : "null").put('\t').put(j1 >= 0 ? tr.cells[j1][rS] : "").put('\n');
                }
            }
            final String[] fullExpected = {exp0.toString(), exp1.toString()};
            registerRowObserver(engine, "serial_id", false, v -> v);
            context.changePageFrameSizes(128, 128);
            try {
                final String[][] chains = {
                        {"SELECT t.id, t.s, u.v, r.w, r.s FROM t JOIN u ON t.k = u.k ASOF JOIN r ON (s)", "Asof Join Frame Lookup"},
                        {"SELECT t.id, t.s, u.v, r.w, r.s FROM t LEFT JOIN u ON t.k = u.k AND serial_id(u.v + t.id) > 0 LT JOIN r ON (s) TOLERANCE 2m",
                                "Lt Join Frame Lookup"}
                };
                for (int ci = 0; ci < chains.length; ci++) {
                    final String[] chain = chains[ci];
                    final String sql = chain[0];
                    final String plan = explainBatch(compiler, context, sql);
                    Assert.assertEquals(plan, 1, countPlanLines(plan, chain[1], 4));
                    assertBatchOnContextUnordered(compiler, context, sql, fullExpected[ci]);
                    assertBatchOnContextLimitSubset(compiler, context, sql + " LIMIT -5", fullExpected[ci], 5);
                }
            } finally {
                context.restoreToDefaultPageFrameSizes();
                engine.getFunctionFactoryCache().getFactories().remove("serial_id");
            }
        });
    }

    @Test
    public void testJoinRowsHorizonStepEndsAtABatchWhenItsReadCanPause() throws Exception {
        // a step of a serial HORIZON JOIN ends at the end of its master batch, whether or not the read of the next batch
        // can pause, so its rows reach the consumer before that read starts, and the next step resumes the frame
        // lookup's search. Read explicitly, the scan of the master waits under the task wait for its first read, which the read pool holds
        // until the cursor returns with saved state, and the cursor resumes once the read completes
        final AtomicBoolean isHolding = new AtomicBoolean();
        final CountDownLatch release = new CountDownLatch(1);
        final AtomicBoolean isGuardFired = new AtomicBoolean();
        final FilesFacade ff = new TestFilesFacadeImpl() {
            @Override
            public long read(long fd, long buf, long size, long offset) {
                if (Thread.currentThread().getName().startsWith(FileReadPool.WORKER_NAME_PREFIX) && isHolding.compareAndSet(true, false)) {
                    try {
                        isGuardFired.set(!release.await(60, TimeUnit.SECONDS));
                    } catch (InterruptedException e) {
                        Thread.currentThread().interrupt();
                    }
                }
                return super.read(fd, buf, size, offset);
            }
        };
        assertMemoryLeak(ff, () -> {
            // the read pool starts again with the files facade of the test
            engine.clear();
            execute("CREATE TABLE m AS (SELECT x id, (x * 1_000_000)::TIMESTAMP ts FROM long_sequence(3_000)) TIMESTAMP(ts) PARTITION BY HOUR");
            execute("CREATE TABLE s AS (SELECT x id, (x * 100_000)::TIMESTAMP ts FROM long_sequence(30_000)) TIMESTAMP(ts) PARTITION BY HOUR");
            final String sql = "SELECT m.id, h.offset, r.id FROM (m WHERE test_latched_counter()) m HORIZON JOIN (s WHERE id > 0) r LIST (-1s, 1s) AS h";
            for (boolean canPause : new boolean[]{true, false}) {
                final long[] delivered = new long[1];
                final long[] deliveredAtRead = {-1};
                TestLatchedCounterFunctionFactory.reset(new TestLatchedCounterFunctionFactory.Callback() {
                    @Override
                    public boolean onGet(Record rec, int count) {
                        // the filter of the first row of the master's second batch
                        if (count == BatchRuntime.BATCH_ROW_COUNT + 1) {
                            deliveredAtRead[0] = delivered[0];
                        }
                        return true;
                    }
                });
                final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
                sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
                final AtomicReference<TaskWait> registered = new AtomicReference<>();
                final TaskWait.Sink previous = canPause ? TaskWait.enter(registered::set) : null;
                isHolding.set(canPause);
                int readWaits = 0;
                try (RecordCursorFactory factory = select(sql); RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                    try {
                        while (true) {
                            try {
                                if (!cursor.hasNext()) {
                                    break;
                                }
                            } catch (QueryPendingException e) {
                                final TaskWait wait = registered.getAndSet(null);
                                Assert.assertNotNull(wait);
                                Assert.assertFalse(wait instanceof TaskWalWait);
                                readWaits++;
                                final CountDownLatch fired = new CountDownLatch(1);
                                wait.arm(fired::countDown);
                                release.countDown();
                                Assert.assertTrue(fired.await(60, TimeUnit.SECONDS));
                                continue;
                            }
                            delivered[0]++;
                        }
                    } finally {
                        // the cursor's close waits for the held read
                        isHolding.set(false);
                        release.countDown();
                    }
                } finally {
                    if (canPause) {
                        TaskWait.enter(previous);
                    }
                    TestLatchedCounterFunctionFactory.reset(null);
                    sqlExecutionContext.setQueryEngine(previousEngine);
                }
                Assert.assertEquals(6_000, delivered[0]);
                // the two horizons of each row of the first batch
                Assert.assertEquals(2 * BatchRuntime.BATCH_ROW_COUNT, deliveredAtRead[0]);
                // the cursor waited for the held read
                Assert.assertEquals(canPause && isExplicitRead(), readWaits > 0);
            }
            Assert.assertFalse(isGuardFired.get());
        });
    }

    @Test
    public void testLocatorAsofSlaveRowErrorReachesTheMasterRowsItJoins() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE m AS (SELECT x, (x * 10)::TIMESTAMP ts FROM long_sequence(10)) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE s AS (SELECT x, (x * 10 - 1)::TIMESTAMP ts FROM long_sequence(10)) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE sk AS (SELECT x, (x % 3)::DECIMAL(2,0) k, rpad(x::VARCHAR, 40, 'q')::VARCHAR q, (x * 10 - 1)::TIMESTAMP ts "
                    + "FROM long_sequence(10)) TIMESTAMP(ts) PARTITION BY DAY");
            // the first slave row fails to project and is the one the first master row joins: the sweep keeps its error,
            // which ends the output at its first row, as legacy fails when it reads the value
            final String projected = "(SELECT ts, (CASE WHEN x = 1 THEN 1000 ELSE x END)::DECIMAL(2,0) v FROM s)";
            // the key of the first master row fails, which ends the output before its first row while the latest rows
            // read the slave's pages
            final String keyed = "SELECT m.x, s.q FROM (SELECT x, ts, (CASE WHEN x = 1 THEN 1000 ELSE x % 3 END)::DECIMAL(2,0) k FROM m) m "
                    + "ASOF JOIN (SELECT * FROM sk LIMIT 10) s ON (k)";
            final String[][] queries = {
                    {"SELECT m.x, s.v FROM m ASOF JOIN " + projected + " s", "error: inconvertible value: 1000 [LONG -> DECIMAL(2,0)]\n"},
                    {keyed, "error: inconvertible value: 1000 [LONG -> DECIMAL(2,0)]\n"},
                    // the master rows after the first join the rows after the failed one
                    {"SELECT m.x, s.v FROM (SELECT * FROM m WHERE x > 1) m ASOF JOIN " + projected + " s",
                            "2\t2\n3\t3\n4\t4\n5\t5\n6\t6\n7\t7\n8\t8\n9\t9\n10\t10\n"}
            };
            final StringSink rows = new StringSink();
            final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            try {
                for (String[] query : queries) {
                    try (RecordCursorFactory factory = select(query[0])) {
                        for (int execution = 0; execution < 2; execution++) {
                            printRowsBeforeError(factory, rows);
                            TestUtils.assertEquals(query[0], query[1], rows);
                        }
                    }
                }
            } finally {
                sqlExecutionContext.setQueryEngine(previousEngine);
            }
        });
    }

    @Test
    public void testMarkoutEmptyOffsetsAndZeroLimit() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE m (id LONG, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("INSERT INTO m VALUES (1, 0)");
            final String join = "SELECT /*+ markout_horizon(t o) */ t.id, o.x, t.ts + o.x ht "
                    + "FROM (m WHERE (id * 10000)::DECIMAL(2,0) > 0) t CROSS JOIN "
                    + "(SELECT x FROM long_sequence(%s)) o ORDER BY t.ts + o.x";
            final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            try {
                assertRowsOnly(join.formatted(0), "id\tx\tht\n");
                final String tooManyOffsets = join.formatted(2147483648L);
                final StringSink plan = new StringSink();
                printSql("EXPLAIN " + tooManyOffsets, plan);
                TestUtils.assertContains(plan, "Markout Horizon Join");
                assertRowsOnly(tooManyOffsets + " LIMIT 0", "id\tx\tht\n");
                TestUtils.assertContains(failure(tooManyOffsets), "markout horizon offset count too large");
            } finally {
                sqlExecutionContext.setQueryEngine(previousEngine);
            }
        });
    }

    @Test
    public void testMarkoutJoinMergesOffsetStreams() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE m AS (SELECT x id, (x * 3)::timestamp ts FROM long_sequence(6_000)) TIMESTAMP(ts) PARTITION BY DAY");
            final String sql = "SELECT /*+ markout_horizon(m o) */ m.id, o.x, m.ts + o.x ht FROM m "
                    + "CROSS JOIN (SELECT x FROM long_sequence(7)) o ORDER BY m.ts + o.x";
            final ArrayList<long[]> rows = new ArrayList<>(6_000 * 7);
            for (long id = 1; id <= 6_000; id++) {
                for (long x = 1; x <= 7; x++) {
                    rows.add(new long[]{id, x, id * 3L + x});
                }
            }
            rows.sort((a, b) -> {
                int c = Long.compare(a[2], b[2]);
                if (c != 0) {
                    return c;
                }
                c = Long.compare(a[0], b[0]);
                return c != 0 ? c : Long.compare(a[1], b[1]);
            });
            final StringSink fullExp = new StringSink();
            fullExp.put("id\tx\tht\n");
            final StringSink tailExp = new StringSink();
            tailExp.put("id\tx\tht\n");
            final int total = rows.size();
            for (int i = 0; i < total; i++) {
                final long[] r = rows.get(i);
                final String line = r[0] + "\t" + r[1] + "\t" + formatMicros(r[2]) + '\n';
                fullExp.put(line);
                if (i >= total - 10) {
                    tailExp.put(line);
                }
            }
            assertBatch(sql, fullExp.toString(), null);
            assertBatch(sql + " LIMIT -10", tailExp.toString(), null);
        });
    }

    @Test
    public void testMarkoutKeepsOffsetsReadBeforePendingRead() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE m AS (SELECT x id, (x * 1_000)::TIMESTAMP ts FROM long_sequence(3)) TIMESTAMP(ts) PARTITION BY DAY");
            final String sql = "SELECT /*+ markout_horizon(m o) */ m.id, o.x, m.ts + o.x ht FROM m "
                    + "CROSS JOIN (SELECT x FROM long_sequence(5_000) WHERE test_latched_counter()) o ORDER BY m.ts + o.x";
            final ArrayList<long[]> rows = new ArrayList<>(3 * 5_000);
            for (long id = 1; id <= 3; id++) {
                for (long x = 1; x <= 5_000; x++) {
                    rows.add(new long[]{id, x, id * 1_000L + x});
                }
            }
            rows.sort((a, b) -> {
                int c = Long.compare(a[2], b[2]);
                if (c != 0) {
                    return c;
                }
                c = Long.compare(a[0], b[0]);
                return c != 0 ? c : Long.compare(a[1], b[1]);
            });
            final StringSink expSb = new StringSink();
            expSb.put("id\tx\tht\n");
            for (long[] r : rows) {
                expSb.put(r[0]).put('\t').put(r[1]).put('\t').put(formatMicros(r[2])).put('\n');
            }
            final String expected = expSb.toString();
            for (int period : new int[]{2, 997, 2_049, 4_093}) {
                assertBatchPending(sql, expected, period);
            }
        });
    }

    @Test
    public void testMarkoutLimitStopsAtMasterBatchBoundary() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE trades (id LONG, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("INSERT INTO trades VALUES (1, 0), (2, 86400000000)");
            final String join = "SELECT /*+ markout_horizon(m o) */ m.id, o.x, m.ts + o.x ht "
                    + "FROM (trades WHERE id = 1 OR (id * 10000)::DECIMAL(2,0) > 0) m "
                    + "CROSS JOIN (SELECT x FROM long_sequence(1)) o ORDER BY m.ts + o.x";
            final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            try {
                final StringSink plan = new StringSink();
                printSql("EXPLAIN " + join, plan);
                TestUtils.assertContains(plan, "Markout Horizon Join");
                assertRowsOnly(join + " LIMIT 1", "id\tx\tht\n1\t1\t1970-01-01T00:00:00.000001Z\n");
                TestUtils.assertContains(failure(join), "inconvertible value");
            } finally {
                sqlExecutionContext.setQueryEngine(previousEngine);
            }
        });
    }

    @Test
    public void testMarkoutTiesAndTailAcrossBatches() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE m (id INT, name VARCHAR, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("INSERT INTO m VALUES (1, 'first', 0), (2, null, 0)");
            final String sql = "SELECT /*+ markout_horizon(m o) */ id, name, o.x, m.ts + o.x ht FROM m "
                    + "CROSS JOIN (SELECT x FROM long_sequence(2051)) o ORDER BY m.ts + o.x";
            final String expected = "id\tname\tx\tht\n"
                    + "1\tfirst\t2049\t1970-01-01T00:00:00.002049Z\n2\t\t2049\t1970-01-01T00:00:00.002049Z\n"
                    + "1\tfirst\t2050\t1970-01-01T00:00:00.002050Z\n2\t\t2050\t1970-01-01T00:00:00.002050Z\n"
                    + "1\tfirst\t2051\t1970-01-01T00:00:00.002051Z\n2\t\t2051\t1970-01-01T00:00:00.002051Z\n";
            final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            try {
                assertRowsOnly(sql + " LIMIT -6", expected);
            } finally {
                sqlExecutionContext.setQueryEngine(previousEngine);
            }
        });
    }

    @Test
    public void testRowAccessWindowJoinReadsEachSlaveLikeLegacy() throws Exception {
        // slave frames of up to 3_000 rows, so a window crosses the ranges of a frame and the frames of an hour; three
        // slave rows share each timestamp, so a bound falls inside a run of equal timestamps that ranges split
        setProperty(PropertyKey.CAIRO_SQL_PAGE_FRAME_MAX_ROWS, 3_000);
        assertMemoryLeak(() -> {
            execute("CREATE TABLE m AS (SELECT x id, ('s' || (x % 4))::SYMBOL sym, (x % 3)::INT radius, timestamp_sequence(0, 7_000_000) ts "
                    + "FROM long_sequence(1_500)) TIMESTAMP(ts) PARTITION BY HOUR");
            execute("CREATE TABLE s AS (SELECT (x % 9)::INT v, ('s' || (x % 4))::SYMBOL sym, (x / 3 * 1_000_000)::TIMESTAMP ts "
                    + "FROM long_sequence(30_000)) TIMESTAMP(ts) PARTITION BY HOUR");
            execute("ALTER TABLE s CONVERT PARTITION TO PARQUET WHERE ts < '1970-01-01T01'");
            // the frames of the table, and copies of the rows of interval scans, of all of them and of one hour
            final String[] slaves = {"s", "(SELECT * FROM s WHERE ts IN '1970-01-01')", "(SELECT * FROM s WHERE ts IN '1970-01-01T01')"};
            final StringSink sb = new StringSink();
            for (int si = 0; si < slaves.length; si++) {
                final String slave = slaves[si];
                final boolean onlyHour1 = si == 2;
                final IntList sIds = new IntList();
                for (int y = 1; y <= 30_000; y++) {
                    final long ts = (y / 3L) * 1_000_000L;
                    if (!onlyHour1 || (ts >= 3_600_000_000L && ts < 7_200_000_000L)) {
                        sIds.add(y);
                    }
                }
                final int sn = sIds.size();
                final long[] sTs = new long[sn];
                final int[] sV = new int[sn];
                final int[] sSym = new int[sn];
                for (int j = 0; j < sn; j++) {
                    final int y = sIds.getQuick(j);
                    sTs[j] = (y / 3L) * 1_000_000L;
                    sV[j] = y % 9;
                    sSym[j] = y % 4;
                }
                // Q0: RANGE BETWEEN 10s PRECEDING AND m.radius s FOLLOWING EXCLUDE PREVAILING
                sb.clear();
                sb.put("id\tc\tv\tsym\n");
                for (int x = 1; x <= 1_500; x++) {
                    final long mTs = (x - 1L) * 7_000_000L;
                    final long lo = mTs - 10_000_000L;
                    final long hi = mTs + (x % 3) * 1_000_000L;
                    final long[] cnt = {0}, sum = {0};
                    final int[] lastSym = {-1};
                    windowJoinForMaster(sTs, lo, hi, false, j -> true, j -> {
                        cnt[0]++;
                        sum[0] += sV[j];
                        lastSym[0] = sSym[j];
                    });
                    sb.put(x).put('\t').put(cnt[0]).put('\t')
                            .put(cnt[0] > 0 ? Long.toString(sum[0]) : "null").put('\t')
                            .put(lastSym[0] >= 0 ? "s" + lastSym[0] : "").put('\n');
                }
                assertBatch("SELECT m.id, count() c, sum(r.v) v, last(r.sym) sym FROM m WINDOW JOIN " + slave
                        + " r RANGE BETWEEN 10 seconds PRECEDING AND m.radius seconds FOLLOWING EXCLUDE PREVAILING", sb.toString(), null);

                // Q1: ON (r.sym = m.sym) RANGE BETWEEN 30s PRECEDING AND CURRENT ROW INCLUDE PREVAILING
                sb.clear();
                sb.put("id\tc\tv\n");
                for (int x = 1; x <= 1_500; x++) {
                    final long mTs = (x - 1L) * 7_000_000L;
                    final int mSym = x % 4;
                    final long[] cnt = {0}, sum = {0};
                    windowJoinForMaster(sTs, mTs - 30_000_000L, mTs, true, j -> sSym[j] == mSym, j -> {
                        cnt[0]++;
                        sum[0] += sV[j];
                    });
                    sb.put(x).put('\t').put(cnt[0]).put('\t').put(cnt[0] > 0 ? Long.toString(sum[0]) : "null").put('\n');
                }
                assertBatch("SELECT m.id, count() c, sum(r.v) v FROM m WINDOW JOIN " + slave
                        + " r ON (r.sym = m.sym) RANGE BETWEEN 30 seconds PRECEDING AND CURRENT ROW INCLUDE PREVAILING", sb.toString(), null);

                // Q2: ON (r.v > m.radius) RANGE BETWEEN 2s PRECEDING AND 2s FOLLOWING INCLUDE PREVAILING
                sb.clear();
                sb.put("id\tf\tc\n");
                for (int x = 1; x <= 1_500; x++) {
                    final long mTs = (x - 1L) * 7_000_000L;
                    final int mRad = x % 3;
                    final long[] cnt = {0};
                    final int[] firstV = {-1};
                    windowJoinForMaster(sTs, mTs - 2_000_000L, mTs + 2_000_000L, true, j -> sV[j] > mRad, j -> {
                        if (firstV[0] < 0) {
                            firstV[0] = sV[j];
                        }
                        cnt[0]++;
                    });
                    sb.put(x).put('\t').put(firstV[0] >= 0 ? Integer.toString(firstV[0]) : "null").put('\t').put(cnt[0]).put('\n');
                }
                assertBatch("SELECT m.id, first(r.v) f, count() c FROM m WINDOW JOIN " + slave
                        + " r ON (r.v > m.radius) RANGE BETWEEN 2 seconds PRECEDING AND 2 seconds FOLLOWING INCLUDE PREVAILING", sb.toString(), null);
            }
        });
    }

    @Test
    public void testRowAccessWindowJoinSharedFramesMatchLegacy() throws Exception {
        setProperty(PropertyKey.CAIRO_SQL_PAGE_FRAME_MAX_ROWS, 3_000);
        runParallel(4, (engine, compiler, context) -> {
            // a master of 9_000 rows, which four drivers read
            engine.execute("CREATE TABLE m AS (SELECT x id, ('s' || (x % 4))::SYMBOL sym, timestamp_sequence(0, 1_100_000) ts "
                    + "FROM long_sequence(9_000)) TIMESTAMP(ts) PARTITION BY HOUR", context);
            engine.execute("CREATE TABLE s AS (SELECT (x % 9)::INT v, ('s' || (x % 4))::SYMBOL sym, (x / 3 * 1_000_000)::TIMESTAMP ts "
                    + "FROM long_sequence(30_000)) TIMESTAMP(ts) PARTITION BY HOUR", context);
            engine.execute("ALTER TABLE s CONVERT PARTITION TO PARQUET WHERE ts < '1970-01-01T01'", context);
            final String sql = "SELECT m.id, count() c, sum(s.v) v, last(s.sym) sym FROM m WINDOW JOIN s ON (s.sym = m.sym) "
                    + "RANGE BETWEEN 10 seconds PRECEDING AND 2 seconds FOLLOWING INCLUDE PREVAILING";
            final long[] sTs = new long[30_000];
            final int[] sV = new int[30_000];
            final int[] sSym = new int[30_000];
            for (int j = 0; j < 30_000; j++) {
                final int y = j + 1;
                sTs[j] = (y / 3L) * 1_000_000L;
                sV[j] = y % 9;
                sSym[j] = y % 4;
            }
            final StringSink expected = new StringSink();
            expected.put("id\tc\tv\tsym\n");
            for (int x = 1; x <= 9_000; x++) {
                final long mTs = (x - 1L) * 1_100_000L;
                final int mSym = x % 4;
                final long[] cnt = {0}, sum = {0};
                final int[] lastSym = {-1};
                windowJoinForMaster(sTs, mTs - 10_000_000L, mTs + 2_000_000L, true, j -> sSym[j] == mSym, j -> {
                    cnt[0]++;
                    sum[0] += sV[j];
                    lastSym[0] = sSym[j];
                });
                expected.put(x).put('\t').put(cnt[0]).put('\t')
                        .put(cnt[0] > 0 ? Long.toString(sum[0]) : "null").put('\t')
                        .put(lastSym[0] >= 0 ? "s" + lastSym[0] : "").put('\n');
            }
            context.setQueryEngine(QueryEngine.BATCH);
            final StringSink plan = new StringSink();
            TestUtils.printSql(compiler, context, "EXPLAIN " + sql, plan);
            // the drivers of the master scan share the frames of the slave
            Assert.assertTrue(plan.toString(), plan.toString().lines().anyMatch(line -> line.contains("Window Join") && line.endsWith("4 |")));
            assertBatchOnContext(compiler, context, sql, expected.toString());
        });
    }

    @Test
    public void testSampleAndWindowJoinAggregateArgumentKernels() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table t (ts timestamp, v long) timestamp(ts)");
            execute("insert into t values (0,-3),(1000000,-5)");
            bindVariableService.setLong("factor", 1);
            final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            final AtomicInteger getterCalls = new AtomicInteger();
            TestLatchedCounterFunctionFactory.reset(new TestLatchedCounterFunctionFactory.Callback() {
                @Override
                public void onScalarGet() {
                    getterCalls.incrementAndGet();
                }
            });
            final String argument = "sum(case when test_latched_counter() then abs(s.v * :factor) else 0L end) total";
            try (
                    RecordCursorFactory sample = select("select " + argument + ", count() n from t s sample by 1s fill(linear) align to first observation");
                    RecordCursorFactory window = select("select " + argument + ", count() n from t m window join t s "
                            + "range between 2 seconds preceding and current row exclude prevailing")
            ) {
                Assert.assertEquals("total\tn\n3\t1\n5\t1\n", print(sample));
                Assert.assertEquals("total\tn\n3\t1\n8\t2\n", print(window));
                bindVariableService.setLong("factor", -2);
                Assert.assertEquals("total\tn\n6\t1\n10\t1\n", print(sample));
                Assert.assertEquals("total\tn\n6\t1\n16\t2\n", print(window));
                Assert.assertEquals(10, TestLatchedCounterFunctionFactory.getCount());
                // an engine without a kernel of the counter calls its getter once for each row
                Assert.assertTrue("aggregate called a scalar getter", getterCalls.get() == 0 || getterCalls.get() == 10);
            } finally {
                TestLatchedCounterFunctionFactory.reset(null);
                sqlExecutionContext.setQueryEngine(previousEngine);
            }
        });
    }

    @Test
    public void testSpliceJoinCapsRangesOnManyPartitionsAndHighWorkers() throws Exception {
        setProperty(PropertyKey.CAIRO_SQL_PAGE_FRAME_MAX_ROWS, 500);
        runParallel(4, (engine, compiler, context) -> {
            // 200 small hourly partitions (50 rows each = 10,000 rows per table): adjacent small
            // partitions must merge instead of spawning 200+ ranges.
            engine.execute("""
                    CREATE TABLE pm AS (
                        SELECT x id, (x % 32)::INT k,
                            ('2024-01-01'::TIMESTAMP + ((x - 1) / 50) * 3_600_000_000L + ((x - 1) % 50) * 1_000L)::TIMESTAMP ts
                        FROM long_sequence(10_000)
                    ) TIMESTAMP(ts) PARTITION BY HOUR""", context);
            engine.execute("""
                    CREATE TABLE ps AS (
                        SELECT x id, (x % 32)::INT k,
                            ('2024-01-01'::TIMESTAMP + ((x - 1) / 50) * 3_600_000_000L + ((x - 1) % 50) * 1_000L + 500L)::TIMESTAMP ts
                        FROM long_sequence(10_000)
                    ) TIMESTAMP(ts) PARTITION BY HOUR""", context);
            final String aggSql = "SELECT count() c, sum(m.id) sm, sum(s.id) ss FROM pm m SPLICE JOIN ps s ON (k)";
            final String orderedSql = "SELECT m.id, s.id FROM pm m SPLICE JOIN ps s ON (k)";
            final StringSink ordSb = new StringSink();
            ordSb.put("id\tid1\n");
            long sumM = 0, sumS = 0;
            for (int x = 1; x <= 10_000; x++) {
                // pm(x) at ts, ps(x) at ts + 500; strictly alternating
                ordSb.put(x).put('\t').put(x > 32 ? Integer.toString(x - 32) : "null").put('\n');
                sumM += x;
                if (x > 32) {
                    sumS += x - 32;
                }
                ordSb.put(x).put('\t').put(x).put('\n');
                sumM += x;
                sumS += x;
            }
            final String expectedAgg = "c\tsm\tss\n20000\t" + sumM + '\t' + sumS + '\n';
            final String expectedOrdered = ordSb.toString();

            for (boolean isParquet : new boolean[]{false, true}) {
                if (isParquet) {
                    engine.execute("ALTER TABLE pm CONVERT PARTITION TO PARQUET WHERE ts >= 0", context);
                    engine.execute("ALTER TABLE ps CONVERT PARTITION TO PARQUET WHERE ts >= 0", context);
                }
                for (String sql : new String[]{aggSql, orderedSql}) {
                    final String expected = sql.equals(aggSql) ? expectedAgg : expectedOrdered;
                    final StringSink actual = new StringSink();
                    final QueryEngine previousEngine = context.getQueryEngine();
                    context.setQueryEngine(QueryEngine.BATCH);
                    try (RecordCursorFactory factory = compiler.compile(sql, context).getRecordCursorFactory()) {
                        final PlanAnalysis evidence;
                        try (BatchMetrics metrics = BatchMetrics.open(); RecordCursor cursor = factory.getCursor(context)) {
                            CursorPrinter.println(factory.getMetadata(), actual);
                            while (cursor.hasNext()) {
                                CursorPrinter.println(cursor.getRecord(), factory.getMetadata(), actual);
                            }
                            evidence = metrics.metrics();
                        }
                        TestUtils.assertEquals("parquet=" + isParquet + " " + sql, expected, actual);
                        // 200 partitions per side (400 total) must merge into bounded ranges, not 200+.
                        final long morsels = evidence.getMetric(PlanAnalysis.Metric.MORSELS);
                        Assert.assertTrue("parquet=" + isParquet + " expected bounded morsels <= 128, actual=" + morsels,
                                morsels > 1 && morsels <= 128);
                    } finally {
                        context.setQueryEngine(previousEngine);
                    }
                }
            }

            // High planned driver count (64) in ordered mode must stay capped and return the expected rows.
            engine.getBatchTestHooks().setPlannedDrivers(64);
            try {
                assertBatchOnContext(compiler, context, orderedSql, expectedOrdered);
            } finally {
                engine.getBatchTestHooks().setPlannedDrivers(0);
            }
        });
    }

    @Test
    public void testSpliceJoinDeliversRowsBeforePayloadError() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE m AS (SELECT x, 1 k, (10 * x)::TIMESTAMP ts FROM long_sequence(10)) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE s AS (SELECT x, (10 * x - 1)::TIMESTAMP ts FROM long_sequence(10)) TIMESTAMP(ts) PARTITION BY DAY");
            final String cast = "x + (CASE WHEN x = 3 THEN '2300-01-01' ELSE '1970-01-01' END)::TIMESTAMP::TIMESTAMP_NS::LONG";
            final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            try {
                assertSpliceErrorPrefix("SELECT m.x, s.v FROM m SPLICE JOIN (SELECT ts, " + cast + " v FROM s) s",
                        "null\t1\n1\t1\n1\t2\n2\t2\n");
                assertSpliceErrorPrefix("SELECT m.v, s.x FROM (SELECT ts, " + cast + " v FROM m) m SPLICE JOIN s",
                        "null\t1\n1\t1\n1\t2\n2\t2\n2\t3\n");
                assertSpliceErrorPrefix("SELECT m.x, s.v FROM m SPLICE JOIN (SELECT ts, 2 k, " + cast + " v FROM m) s ON (k)",
                        "null\t1\n1\tnull\nnull\t2\n2\tnull\n");
            } finally {
                sqlExecutionContext.setQueryEngine(previousEngine);
            }
        });
    }

    @Test
    public void testSpliceJoinExplain() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t (id INT, k SYMBOL, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE u (v INT, k SYMBOL, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            assertExplain("SELECT t.id, u.v FROM t SPLICE JOIN u ON (k) WHERE u.v > 1", """
                    -------------------------------------------
                    | Id | Operation        | Table | Workers |
                    -------------------------------------------
                    |  0 | Projection       |       |       1 |
                    |* 1 | └─Filter         |       |       1 |
                    |* 2 |   └─Splice Join  |       |       1 |
                    |  3 |     ├─Table Scan | t     |       1 |
                    |  4 |     └─Table Scan | u     |       1 |
                    -------------------------------------------
                    
                      0 - columns: [t.id, u.v]
                      1 - filter: u.v > 1
                      2 - condition: t.k = u.k
                    """);
            assertExplain("(FORMAT BASIC) SELECT t.id, u.v FROM t SPLICE JOIN u", """
                    -----------------------------------------
                    | Id | Operation      | Table | Workers |
                    -----------------------------------------
                    |  0 | Projection     |       |       1 |
                    |  1 | └─Splice Join  |       |       1 |
                    |  2 |   ├─Table Scan | t     |       1 |
                    |  3 |   └─Table Scan | u     |       1 |
                    -----------------------------------------
                    """);
        });
    }

    @Test
    public void testSpliceJoinInDriversCancellation() throws Exception {
        // test_timestamp_counter() counts in dev mode only
        setProperty(PropertyKey.DEV_MODE_ENABLED, "true");
        setProperty(PropertyKey.CAIRO_SQL_PAGE_FRAME_MAX_ROWS, 50);
        setProperty(PropertyKey.CAIRO_SQL_PAGE_FRAME_MIN_ROWS, 10);
        runParallel(4, (engine, compiler, context) -> {
            for (String table : new String[]{"m", "s"}) {
                engine.execute("CREATE TABLE " + table + " AS (SELECT x, (x % 7)::VARCHAR k, (10 * x)::TIMESTAMP ts FROM long_sequence(5_000)) TIMESTAMP(ts) PARTITION BY HOUR", context);
            }
            // rounds have ranges that wait for the next one, and pairs that do
            final CounterCanceller canceller = new CounterCanceller(engine, 2_500);
            for (String order : new String[]{"", " ORDER BY sx"}) {
                final String sql = "SELECT m.x, s.x sx, s.k FROM m SPLICE JOIN (SELECT * FROM s WHERE test_timestamp_counter(ts) > 0) s ON (k)" + order;
                assertPlanLine(compiler, context, sql, "Splice Join", 4);
                final QueryEngine previousEngine = context.getQueryEngine();
                context.setQueryEngine(QueryEngine.BATCH);
                try (RecordCursorFactory factory = compiler.compile(sql, context).getRecordCursorFactory()) {
                    canceller.assertCancels(context, factory);
                    Assert.assertEquals(5_000, count(factory, context));
                } finally {
                    context.setQueryEngine(previousEngine);
                }
            }
        });
    }

    @Test
    public void testSpliceJoinInDriversMatchesLegacy() throws Exception {
        // ranges of time with at most 50 rows of either side, which the drivers join: the latest row of a rare key lies many
        // ranges before the row that pairs with it
        setProperty(PropertyKey.CAIRO_SQL_PAGE_FRAME_MAX_ROWS, 50);
        setProperty(PropertyKey.CAIRO_SQL_PAGE_FRAME_MIN_ROWS, 10);
        final String[] queries = {
                "SELECT m.id, m.k, m.v, s.id, s.k, s.v FROM m SPLICE JOIN s ON (k)",
                "SELECT m.id, s.id, s.v FROM m SPLICE JOIN s ON (r)",
                "SELECT m.id, s.id FROM m SPLICE JOIN s ON (k, r)",
                "SELECT m.id, m.ts, s.id, s.ts, s.v FROM m SPLICE JOIN s",
                // times of two precisions, and keys of two types
                "SELECT m.id, m.ts, n.id, n.ts FROM m SPLICE JOIN n ON (k)",
                "SELECT n.id, m.id FROM n SPLICE JOIN m ON (r)",
                "SELECT m.id, s.id, s.v FROM m SPLICE JOIN s ON m.k = s.v",
                // sides that their drivers filter, rename and compute
                "SELECT m.id, s.id, s.v FROM (SELECT id, k, ts FROM m WHERE id % 3 <> 0) m SPLICE JOIN (SELECT id, k, v, ts FROM s WHERE k <> 'k1') s ON (k)",
                "SELECT m.id, s.id FROM (SELECT * FROM m WHERE id > 2_990) m SPLICE JOIN s ON (k)",
                "SELECT m.id, s.id FROM m SPLICE JOIN (SELECT * FROM s WHERE id < 0) s ON (k)",
                "SELECT m.id, s.id FROM (SELECT * FROM m WHERE ts IN '2024-01-01T01') m SPLICE JOIN (SELECT * FROM s WHERE ts > '2024-01-01T00:40') s ON (k)",
                // consumers that read the order of the rows, and some that do not
                "SELECT m.id, s.id FROM m SPLICE JOIN s ON (k) WHERE s.id IS NULL OR m.id % 7 = 0",
                "SELECT m.id, s.id FROM m SPLICE JOIN s ON (k) LIMIT 70",
                "SELECT m.id, s.id FROM m SPLICE JOIN s ON (k) LIMIT -70",
                "SELECT m.id, s.id, u.w FROM m SPLICE JOIN s ON (k) JOIN u ON m.k = u.k",
                "SELECT s.k, count() c, count(m.id) cm, sum(s.id) si, max(m.v) mv FROM m SPLICE JOIN s ON (r) GROUP BY s.k ORDER BY s.k",
                "SELECT count() c, sum(m.id) mi, sum(s.id) si FROM m SPLICE JOIN s",
                "SELECT s.k, first(m.id) f, last(s.id) l FROM m SPLICE JOIN s ON (k) GROUP BY s.k ORDER BY s.k",
                "SELECT m.id, s.id, row_number() OVER (PARTITION BY s.k) rn FROM m SPLICE JOIN s ON (r)",
                // the join as one input of others, whose phases come before and behind its rounds
                "SELECT m.id FROM m UNION ALL SELECT m.id FROM m SPLICE JOIN s ON (r) UNION ALL SELECT s.id FROM m SPLICE JOIN s ON (k)",
                "SELECT count() c, sum(x.i) i, sum(y.j) j FROM (SELECT m.r, m.id i FROM m SPLICE JOIN s ON (k)) x"
                        + " JOIN (SELECT s.r, s.id j FROM m SPLICE JOIN s ON (r) WHERE s.id % 50 = 0) y ON (r)"
        };
        runParallel(4, (engine, compiler, context) -> {
            engine.execute("CREATE TABLE m AS (SELECT x::INT id, rnd_symbol('k1', 'k2', 'k3', NULL) k, rnd_int(0, 900, 4) r, rnd_varchar(1, 40, 5) v,"
                    + " ('2024-01-01'::TIMESTAMP + (x / 3) * 4_000_000)::TIMESTAMP ts FROM long_sequence(3_000)) TIMESTAMP(ts) PARTITION BY HOUR", context);
            engine.execute("CREATE TABLE s AS (SELECT x::INT id, rnd_symbol('k3', 'k4', 'k1', NULL) k, rnd_int(0, 900, 4) r,"
                    + " rnd_varchar('k1', 'k2', 'a text that is longer than a view holds', NULL) v,"
                    + " ('2023-12-31T23:50'::TIMESTAMP + (x / 2) * 2_000_000)::TIMESTAMP ts FROM long_sequence(6_000)) TIMESTAMP(ts) PARTITION BY HOUR", context);
            engine.execute("CREATE TABLE n AS (SELECT id, k, r, ts::TIMESTAMP_NS + 1 ts FROM s) TIMESTAMP(ts) PARTITION BY HOUR", context);
            engine.execute("CREATE TABLE u AS (SELECT ('k' || x)::SYMBOL k, x * 7 w FROM long_sequence(4))", context);
            final TableData tm = TableData.load(compiler, context, "m");
            final TableData ts = TableData.load(compiler, context, "s");
            final TableData tn = TableData.load(compiler, context, "n");
            final int mId = tm.col("id"), mK = tm.col("k"), mR = tm.col("r"), mV = tm.col("v"), mTs = tm.tsCol;
            final int sId = ts.col("id"), sK = ts.col("k"), sR = ts.col("r"), sV = ts.col("v"), sTs = ts.tsCol;
            final int nId = tn.col("id"), nK = tn.col("k"), nR = tn.col("r"), nTs = tn.tsCol;
            final HashMap<String, Integer> uMap = new HashMap<>();
            uMap.put("k1", 7);
            uMap.put("k2", 14);
            uMap.put("k3", 21);
            uMap.put("k4", 28);

            final int[][] pK = spliceJoin(tm, ts, i -> tm.key(i, mK), j -> ts.key(j, sK));
            final int[][] pR = spliceJoin(tm, ts, i -> tm.key(i, mR), j -> ts.key(j, sR));
            final int[][] pKR = spliceJoin(tm, ts, i -> tm.multiKey(i, mK, mR), j -> ts.multiKey(j, sK, sR));
            final int[][] pKeyless = spliceJoin(tm, ts, null, null);
            final int[][] pMnK = spliceJoin(tm, tn, i -> tm.key(i, mK), j -> tn.key(j, nK));
            final int[][] pNmR = spliceJoin(tn, tm, i -> tn.key(i, nR), j -> tm.key(j, mR));
            final int[][] pMkSv = spliceJoin(tm, ts, i -> tm.key(i, mK), j -> ts.key(j, sV));
            final TableData tmMod3 = tm.filter(i -> tm.longVals[i][mId] % 3 != 0);
            final TableData tsNotK1 = ts.filter(j -> ts.isNull[j][sK] || !"k1".equals(ts.cells[j][sK]));
            final int[][] p7 = spliceJoin(tmMod3, tsNotK1, i -> tmMod3.key(i, mK), j -> tsNotK1.key(j, sK));
            final TableData tmGt2990 = tm.filter(i -> tm.longVals[i][mId] > 2_990);
            final int[][] p8 = spliceJoin(tmGt2990, ts, i -> tmGt2990.key(i, mK), j -> ts.key(j, sK));
            final TableData tsEmpty = ts.filter(j -> false);
            final int[][] p9 = spliceJoin(tm, tsEmpty, i -> tm.key(i, mK), j -> tsEmpty.key(j, sK));
            final long h01 = MicrosTimestampDriver.INSTANCE.parseFloorLiteral("2024-01-01T01");
            final long h02 = MicrosTimestampDriver.INSTANCE.parseFloorLiteral("2024-01-01T02");
            final long h0040 = MicrosTimestampDriver.INSTANCE.parseFloorLiteral("2024-01-01T00:40");
            final TableData tmH01 = tm.filter(i -> tm.ts(i) >= h01 && tm.ts(i) < h02);
            final TableData tsGt0040 = ts.filter(j -> ts.ts(j) > h0040);
            final int[][] p10 = spliceJoin(tmH01, tsGt0040, i -> tmH01.key(i, mK), j -> tsGt0040.key(j, sK));

            final String[] expected = new String[queries.length];
            final StringSink sb = new StringSink();
            // 0
            sb.put("id\tk\tv\tid1\tk1\tv1\n");
            for (int i = 0; i < pK[0].length; i++) {
                final int mi = pK[0][i], si = pK[1][i];
                sb.put(mi >= 0 ? tm.cells[mi][mId] : "null").put('\t').put(mi >= 0 ? tm.cells[mi][mK] : "").put('\t')
                        .put(mi >= 0 ? tm.cells[mi][mV] : "").put('\t').put(si >= 0 ? ts.cells[si][sId] : "null").put('\t')
                        .put(si >= 0 ? ts.cells[si][sK] : "").put('\t').put(si >= 0 ? ts.cells[si][sV] : "").put('\n');
            }
            expected[0] = sb.toString();
            // 1
            sb.clear();
            sb.put("id\tid1\tv\n");
            for (int i = 0; i < pR[0].length; i++) {
                final int mi = pR[0][i], si = pR[1][i];
                sb.put(mi >= 0 ? tm.cells[mi][mId] : "null").put('\t').put(si >= 0 ? ts.cells[si][sId] : "null").put('\t')
                        .put(si >= 0 ? ts.cells[si][sV] : "").put('\n');
            }
            expected[1] = sb.toString();
            // 2
            sb.clear();
            sb.put("id\tid1\n");
            for (int i = 0; i < pKR[0].length; i++) {
                final int mi = pKR[0][i], si = pKR[1][i];
                sb.put(mi >= 0 ? tm.cells[mi][mId] : "null").put('\t').put(si >= 0 ? ts.cells[si][sId] : "null").put('\n');
            }
            expected[2] = sb.toString();
            // 3 & 16
            sb.clear();
            sb.put("id\tts\tid1\tts1\tv\n");
            long sumMi16 = 0, sumSi16 = 0;
            for (int i = 0; i < pKeyless[0].length; i++) {
                final int mi = pKeyless[0][i], si = pKeyless[1][i];
                if (mi >= 0) {
                    sumMi16 += tm.longVals[mi][mId];
                }
                if (si >= 0) {
                    sumSi16 += ts.longVals[si][sId];
                }
                sb.put(mi >= 0 ? tm.cells[mi][mId] : "null").put('\t').put(mi >= 0 ? tm.cells[mi][mTs] : "").put('\t')
                        .put(si >= 0 ? ts.cells[si][sId] : "null").put('\t').put(si >= 0 ? ts.cells[si][sTs] : "").put('\t')
                        .put(si >= 0 ? ts.cells[si][sV] : "").put('\n');
            }
            expected[3] = sb.toString();
            expected[16] = "c\tmi\tsi\n" + pKeyless[0].length + '\t' + sumMi16 + '\t' + sumSi16 + '\n';
            // 4
            sb.clear();
            sb.put("id\tts\tid1\tts1\n");
            for (int i = 0; i < pMnK[0].length; i++) {
                final int mi = pMnK[0][i], si = pMnK[1][i];
                sb.put(mi >= 0 ? tm.cells[mi][mId] : "null").put('\t').put(mi >= 0 ? tm.cells[mi][mTs] : "").put('\t')
                        .put(si >= 0 ? tn.cells[si][nId] : "null").put('\t').put(si >= 0 ? tn.cells[si][nTs] : "").put('\n');
            }
            expected[4] = sb.toString();
            // 5
            sb.clear();
            sb.put("id\tid1\n");
            for (int i = 0; i < pNmR[0].length; i++) {
                final int mi = pNmR[0][i], si = pNmR[1][i];
                sb.put(mi >= 0 ? tn.cells[mi][nId] : "null").put('\t').put(si >= 0 ? tm.cells[si][mId] : "null").put('\n');
            }
            expected[5] = sb.toString();
            // 6
            sb.clear();
            sb.put("id\tid1\tv\n");
            for (int i = 0; i < pMkSv[0].length; i++) {
                final int mi = pMkSv[0][i], si = pMkSv[1][i];
                sb.put(mi >= 0 ? tm.cells[mi][mId] : "null").put('\t').put(si >= 0 ? ts.cells[si][sId] : "null").put('\t')
                        .put(si >= 0 ? ts.cells[si][sV] : "").put('\n');
            }
            expected[6] = sb.toString();
            // 7
            sb.clear();
            sb.put("id\tid1\tv\n");
            for (int i = 0; i < p7[0].length; i++) {
                final int mi = p7[0][i], si = p7[1][i];
                sb.put(mi >= 0 ? tmMod3.cells[mi][mId] : "null").put('\t').put(si >= 0 ? tsNotK1.cells[si][sId] : "null").put('\t')
                        .put(si >= 0 ? tsNotK1.cells[si][sV] : "").put('\n');
            }
            expected[7] = sb.toString();
            // 8, 9, 10
            final TableData[] d810M = {tmGt2990, tm, tmH01};
            final TableData[] d810S = {ts, tsEmpty, tsGt0040};
            final int[][][] p810 = {p8, p9, p10};
            for (int idx = 0; idx < 3; idx++) {
                sb.clear();
                sb.put("id\tid1\n");
                for (int i = 0; i < p810[idx][0].length; i++) {
                    final int mi = p810[idx][0][i], si = p810[idx][1][i];
                    sb.put(mi >= 0 ? d810M[idx].cells[mi][mId] : "null").put('\t')
                            .put(si >= 0 ? d810S[idx].cells[si][sId] : "null").put('\n');
                }
                expected[8 + idx] = sb.toString();
            }
            // 11
            sb.clear();
            sb.put("id\tid1\n");
            for (int i = 0; i < pK[0].length; i++) {
                final int mi = pK[0][i], si = pK[1][i];
                if (si < 0 || (mi >= 0 && tm.longVals[mi][mId] % 7 == 0)) {
                    sb.put(mi >= 0 ? tm.cells[mi][mId] : "null").put('\t').put(si >= 0 ? ts.cells[si][sId] : "null").put('\n');
                }
            }
            expected[11] = sb.toString();
            // 12 (LIMIT 70) & 13 (LIMIT -70)
            sb.clear();
            sb.put("id\tid1\n");
            for (int i = 0; i < Math.min(70, pK[0].length); i++) {
                final int mi = pK[0][i], si = pK[1][i];
                sb.put(mi >= 0 ? tm.cells[mi][mId] : "null").put('\t').put(si >= 0 ? ts.cells[si][sId] : "null").put('\n');
            }
            expected[12] = sb.toString();
            sb.clear();
            sb.put("id\tid1\n");
            for (int i = Math.max(0, pK[0].length - 70); i < pK[0].length; i++) {
                final int mi = pK[0][i], si = pK[1][i];
                sb.put(mi >= 0 ? tm.cells[mi][mId] : "null").put('\t').put(si >= 0 ? ts.cells[si][sId] : "null").put('\n');
            }
            expected[13] = sb.toString();
            // 14: m SPLICE JOIN s ON (k) JOIN u ON m.k = u.k
            sb.clear();
            sb.put("id\tid1\tw\n");
            for (int i = 0; i < pK[0].length; i++) {
                final int mi = pK[0][i], si = pK[1][i];
                if (mi >= 0 && !tm.isNull[mi][mK]) {
                    final Integer w = uMap.get(tm.cells[mi][mK]);
                    if (w != null) {
                        sb.put(tm.cells[mi][mId]).put('\t').put(si >= 0 ? ts.cells[si][sId] : "null").put('\t').put(w).put('\n');
                    }
                }
            }
            expected[14] = sb.toString();
            // 15: GROUP BY s.k ORDER BY s.k over pR
            final TreeMap<String, long[]> g15 = new TreeMap<>(Comparator.nullsFirst(Comparator.naturalOrder()));
            final HashMap<String, String> g15Max = new HashMap<>();
            for (int i = 0; i < pR[0].length; i++) {
                final int mi = pR[0][i], si = pR[1][i];
                final String gk = (si >= 0 && !ts.isNull[si][sK]) ? ts.cells[si][sK] : null;
                final long[] agg = g15.computeIfAbsent(gk, k -> new long[4]);
                agg[0]++;
                if (mi >= 0) {
                    agg[1]++;
                    if (!tm.isNull[mi][mV]) {
                        final String mv = tm.cells[mi][mV];
                        final String cur = g15Max.get(gk);
                        if (cur == null || Arrays.compareUnsigned(mv.getBytes(StandardCharsets.UTF_8), cur.getBytes(StandardCharsets.UTF_8)) > 0) {
                            g15Max.put(gk, mv);
                        }
                    }
                }
                if (si >= 0) {
                    agg[2] += ts.longVals[si][sId];
                    agg[3] = 1;
                }
            }
            sb.clear();
            sb.put("k\tc\tcm\tsi\tmv\n");
            for (var e : g15.entrySet()) {
                final String gk = e.getKey();
                final long[] agg = e.getValue();
                final String mv = g15Max.get(gk);
                sb.put(gk == null ? "" : gk).put('\t').put(agg[0]).put('\t').put(agg[1]).put('\t')
                        .put(agg[3] > 0 ? Long.toString(agg[2]) : "null").put('\t').put(mv != null ? mv : "").put('\n');
            }
            expected[15] = sb.toString();
            // 17: first(m.id) f, last(s.id) l GROUP BY s.k ORDER BY s.k over pK
            final TreeMap<String, String[]> g17 = new TreeMap<>(Comparator.nullsFirst(Comparator.naturalOrder()));
            for (int i = 0; i < pK[0].length; i++) {
                final int mi = pK[0][i], si = pK[1][i];
                final String gk = (si >= 0 && !ts.isNull[si][sK]) ? ts.cells[si][sK] : null;
                final String mStr = mi >= 0 ? tm.cells[mi][mId] : "null";
                final String sStr = si >= 0 ? ts.cells[si][sId] : "null";
                final String[] fl = g17.get(gk);
                if (fl == null) {
                    g17.put(gk, new String[]{mStr, sStr});
                } else {
                    fl[1] = sStr;
                }
            }
            sb.clear();
            sb.put("k\tf\tl\n");
            for (var e : g17.entrySet()) {
                sb.put(e.getKey() == null ? "" : e.getKey()).put('\t').put(e.getValue()[0]).put('\t').put(e.getValue()[1]).put('\n');
            }
            expected[17] = sb.toString();
            // 18: row_number() OVER (PARTITION BY s.k) over pR
            final HashMap<String, Long> rnMap = new HashMap<>();
            sb.clear();
            sb.put("id\tid1\trn\n");
            for (int i = 0; i < pR[0].length; i++) {
                final int mi = pR[0][i], si = pR[1][i];
                final String gk = (si >= 0 && !ts.isNull[si][sK]) ? ts.cells[si][sK] : null;
                final long rn = rnMap.merge(gk, 1L, Long::sum);
                sb.put(mi >= 0 ? tm.cells[mi][mId] : "null").put('\t').put(si >= 0 ? ts.cells[si][sId] : "null").put('\t').put(rn).put('\n');
            }
            expected[18] = sb.toString();
            // 19: UNION ALL
            sb.clear();
            sb.put("id\n");
            for (int i = 0; i < tm.rowCount; i++) {
                sb.put(tm.cells[i][mId]).put('\n');
            }
            for (int i = 0; i < pR[0].length; i++) {
                final int mi = pR[0][i];
                sb.put(mi >= 0 ? tm.cells[mi][mId] : "null").put('\n');
            }
            for (int i = 0; i < pK[0].length; i++) {
                final int si = pK[1][i];
                sb.put(si >= 0 ? ts.cells[si][sId] : "null").put('\n');
            }
            expected[19] = sb.toString();
            // 20: x JOIN y ON (r)
            final HashMap<Object, long[]> yAgg = new HashMap<>();
            for (int i = 0; i < pR[0].length; i++) {
                final int si = pR[1][i];
                if (si >= 0 && ts.longVals[si][sId] % 50 == 0) {
                    final Object rKey = ts.key(si, sR);
                    final long[] ya = yAgg.computeIfAbsent(rKey, k -> new long[2]);
                    ya[0]++;
                    ya[1] += ts.longVals[si][sId];
                }
            }
            long c20 = 0, sumI20 = 0, sumJ20 = 0;
            boolean hasI20 = false, hasJ20 = false;
            for (int i = 0; i < pK[0].length; i++) {
                final int mi = pK[0][i];
                final Object rKey = mi >= 0 ? tm.key(mi, mR) : null;
                final long[] ya = yAgg.get(rKey);
                if (ya != null) {
                    c20 += ya[0];
                    if (mi >= 0) {
                        sumI20 += tm.longVals[mi][mId] * ya[0];
                        hasI20 = true;
                    }
                    sumJ20 += ya[1];
                    hasJ20 = true;
                }
            }
            expected[20] = "c\ti\tj\n" + c20 + '\t' + (hasI20 ? Long.toString(sumI20) : "null") + '\t'
                    + (hasJ20 ? Long.toString(sumJ20) : "null") + '\n';

            for (int q = 0; q < queries.length; q++) {
                assertPlanLine(compiler, context, queries[q], "Splice Join", 4);
                if (q == 14) {
                    assertBatchOnContextUnordered(compiler, context, queries[q], expected[q]);
                } else {
                    assertBatchOnContext(compiler, context, queries[q], expected[q]);
                }
            }
            engine.execute("ALTER TABLE m CONVERT PARTITION TO PARQUET LIST '2024-01-01T00'", context);
            engine.execute("ALTER TABLE s CONVERT PARTITION TO PARQUET LIST '2023-12-31T23', '2024-01-01T01'", context);
            for (int q = 0; q < queries.length; q++) {
                if (q == 14) {
                    assertBatchOnContextUnordered(compiler, context, queries[q], expected[q]);
                } else {
                    assertBatchOnContext(compiler, context, queries[q], expected[q]);
                }
            }
        });
    }

    @Test
    public void testSpliceJoinInDriversPutsOutTheRowsBeforeAnError() throws Exception {
        // the tasks of a round read ranges whose rows go out in the next one, so an error of a side waits for the rows before it
        setProperty(PropertyKey.CAIRO_SQL_PAGE_FRAME_MAX_ROWS, 50);
        setProperty(PropertyKey.CAIRO_SQL_PAGE_FRAME_MIN_ROWS, 10);
        runParallel(4, (engine, compiler, context) -> {
            for (String table : new String[]{"m", "s"}) {
                engine.execute("CREATE TABLE " + table + " (x LONG, k LONG, v INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY HOUR", context);
            }
            final String[] rows = {
                    "INSERT INTO m SELECT x, x % 7, 1, (10 * x)::TIMESTAMP FROM long_sequence(3_000)",
                    "INSERT INTO s SELECT x, x % 7, 1, (10 * x - 1)::TIMESTAMP FROM long_sequence(3_000)"
            };
            engine.execute(rows[0], context);
            engine.execute(rows[1], context);
            for (String key : new String[]{"", " ON (k)"}) {
                final boolean isKeyed = !key.isEmpty();
                final StringSink expSb = new StringSink();
                expSb.put("x\tx1\n");
                for (int x = 1; x <= 3_000; x++) {
                    // s(x) at 10*x - 1, m(x) at 10*x; strictly alternating
                    final int prevM = isKeyed ? x - 7 : x - 1;
                    expSb.put(prevM >= 1 ? Integer.toString(prevM) : "null").put('\t').put(x).put('\n');
                    expSb.put(x).put('\t').put(x).put('\n');
                }
                final String expected = expSb.toString();
                final String header = "x\tx1\n";
                for (int side = 0; side < 2; side++) {
                    final String filtered = "(SELECT * FROM " + (side == 0 ? "m" : "s") + " WHERE v::DECIMAL(2,0) > 0) ";
                    final String sql = "SELECT m.x, s.x FROM " + (side == 0 ? filtered : "") + "m SPLICE JOIN " + (side == 1 ? filtered : "") + "s" + key;
                    assertPlanLine(compiler, context, sql, "Splice Join", 4);
                    final QueryEngine previousEngine = context.getQueryEngine();
                    context.setQueryEngine(QueryEngine.BATCH);
                    try (RecordCursorFactory factory = compiler.compile(sql, context).getRecordCursorFactory()) {
                        // one factory: no row fails, one in the middle, the last one, one of the first range, and none again
                        for (int failing : new int[]{0, 900, 3_000, 3, 0}) {
                            engine.execute("TRUNCATE TABLE " + (side == 0 ? "m" : "s"), context);
                            engine.execute(rows[side].replace("x % 7, 1", "x % 7, CASE WHEN x = " + failing + " THEN 1_000 ELSE 1 END"), context);
                            final StringSink actual = new StringSink();
                            actual.put(header);
                            String error = null;
                            try (RecordCursor cursor = factory.getCursor(context)) {
                                while (cursor.hasNext()) {
                                    CursorPrinter.println(cursor.getRecord(), factory.getMetadata(), actual);
                                }
                            } catch (ImplicitCastException e) {
                                error = e.getFlyweightMessage().toString();
                            }
                            Assert.assertEquals(sql, failing == 0 ? null : "inconvertible value: 1000 [INT -> DECIMAL(2,0)]", error);
                            if (failing == 0) {
                                TestUtils.assertEquals(sql, expected, actual);
                                continue;
                            }
                            // each row of a side pairs with one of the other, and the pairs before the time of the last row that
                            // does not fail are complete
                            final long count = actual.toString().lines().count() - 1;
                            Assert.assertTrue(sql + ", failing=" + failing + ", rows=" + count, expected.startsWith(actual.toString()));
                            Assert.assertTrue(sql + ", failing=" + failing + ", rows=" + count, count >= 2L * (failing - 2) && count <= 2L * failing);
                        }
                    } finally {
                        context.setQueryEngine(previousEngine);
                    }
                }
            }
        });
    }

    @Test
    public void testSpliceJoinMatchesLegacy() throws Exception {
        assertMemoryLeak(() -> {
            // pairings without keys, of keys on both sides, of one key, and of keys present on one side
            execute("""
                    CREATE TABLE m AS (
                        SELECT x::int id, rnd_symbol('a', 'b', NULL) k, rnd_varchar('p', 'q', NULL) s,
                            ('2024-01-01'::timestamp + (x / 2) * 3_000_000)::timestamp ts
                        FROM long_sequence(3_000)
                    ) TIMESTAMP(ts) PARTITION BY HOUR""");
            execute("""
                    CREATE TABLE s AS (
                        SELECT x::int id, rnd_symbol('b', 'a', NULL) k, rnd_double() v, ('2023-12-31T23:50'::timestamp + (x / 3) * 2_000_000)::timestamp ts
                        FROM long_sequence(4_000)
                    ) TIMESTAMP(ts) PARTITION BY HOUR""");
            execute("CREATE TABLE n AS (SELECT id, k, v, ts::timestamp_ns + 1 ts FROM s) TIMESTAMP(ts) PARTITION BY HOUR");
            execute("CREATE TABLE u AS (SELECT CASE x WHEN 1 THEN 'a' ELSE 'b' END::symbol k, x * 7 w FROM long_sequence(2))");
            execute("CREATE TABLE e (id INT, k SYMBOL, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            final TableData tm = loadTable("m");
            final TableData ts = loadTable("s");
            final TableData tn = loadTable("n");
            final TableData te = loadTable("e");
            final int mId = tm.col("id"), mK = tm.col("k"), mS = tm.col("s"), mTs = tm.tsCol;
            final int sId = ts.col("id"), sK = ts.col("k"), sV = ts.col("v"), sTs = ts.tsCol;
            final int nId = tn.col("id"), nK = tn.col("k"), nTs = tn.tsCol;
            final HashMap<String, Integer> uMap = new HashMap<>();
            uMap.put("a", 7);
            uMap.put("b", 14);

            final int[][] pKeyless = spliceJoin(tm, ts, null, null);
            final TableData tsMod3 = ts.filter(j -> ts.longVals[j][sId] % 3 == 0);
            final int[][] pMod3 = spliceJoin(tm, tsMod3, null, null);
            final int[][] pMn = spliceJoin(tm, tn, null, null);
            final int[][] pNm = spliceJoin(tn, tm, null, null);
            final int[][] pK = spliceJoin(tm, ts, i -> tm.key(i, mK), j -> ts.key(j, sK));
            final TableData tmA = tm.filter(i -> !tm.isNull[i][mK] && "a".equals(tm.cells[i][mK]));
            final TableData tsA = ts.filter(j -> !ts.isNull[j][sK] && "a".equals(ts.cells[j][sK]));
            final int[][] pAA = spliceJoin(tmA, tsA, i -> tmA.key(i, mK), j -> tsA.key(j, sK));
            final int[][] pSelf = spliceJoin(tm, tm, i -> tm.key(i, mK), j -> tm.key(j, mK));
            final TableData tnB = tn.filter(j -> !tn.isNull[j][nK] && "b".equals(tn.cells[j][nK]));
            final int[][] pAB = spliceJoin(tmA, tnB, i -> tmA.key(i, mK), j -> tnB.key(j, nK));
            final int[][] pMe = spliceJoin(tm, te, i -> tm.key(i, mK), j -> te.key(j, 1));
            final int[][] pEs = spliceJoin(te, ts, null, null);
            final long t0010 = MicrosTimestampDriver.INSTANCE.parseFloorLiteral("2024-01-01T00:10");
            final long t0005 = MicrosTimestampDriver.INSTANCE.parseFloorLiteral("2024-01-01T00:05");
            final TableData tsLt10 = ts.filter(j -> ts.ts(j) < t0010);
            final TableData tmLt05 = tm.filter(i -> tm.ts(i) < t0005);
            final int[][] pLt10 = spliceJoin(tm, tsLt10, null, null);
            final int[][] pLt05 = spliceJoin(tmLt05, ts, null, null);
            final StringSink sb = new StringSink();

            // 0: SELECT m.id, m.ts, s.id, s.ts, m.s, s.v FROM m SPLICE JOIN s
            long cm13 = 0, cs13 = 0, si13 = 0;
            double sv13 = 0;
            sb.put("id\tts\tid1\tts1\ts\tv\n");
            for (int i = 0; i < pKeyless[0].length; i++) {
                final int mi = pKeyless[0][i], si = pKeyless[1][i];
                if (mi >= 0) {
                    cm13++;
                }
                if (si >= 0) {
                    cs13++;
                    si13 += ts.longVals[si][sId];
                    sv13 += ts.doubleVals[si][sV];
                }
                sb.put(mi >= 0 ? tm.cells[mi][mId] : "null").put('\t').put(mi >= 0 ? tm.cells[mi][mTs] : "").put('\t')
                        .put(si >= 0 ? ts.cells[si][sId] : "null").put('\t').put(si >= 0 ? ts.cells[si][sTs] : "").put('\t')
                        .put(mi >= 0 ? tm.cells[mi][mS] : "").put('\t').put(si >= 0 ? ts.cells[si][sV] : "null").put('\n');
            }
            assertBatch("SELECT m.id, m.ts, s.id, s.ts, m.s, s.v FROM m SPLICE JOIN s", sb.toString(), null);
            // 1
            sb.clear();
            sb.put("id\tid1\n");
            for (int i = 0; i < pMod3[0].length; i++) {
                final int mi = pMod3[0][i], si = pMod3[1][i];
                sb.put(mi >= 0 ? tm.cells[mi][mId] : "null").put('\t').put(si >= 0 ? tsMod3.cells[si][sId] : "null").put('\n');
            }
            assertBatch("SELECT m.id, s.id FROM m SPLICE JOIN (SELECT * FROM s WHERE id % 3 = 0) s", sb.toString(), null);
            // 2
            sb.clear();
            sb.put("id\tid1\tv\n");
            for (int i = 0; i < pKeyless[0].length; i++) {
                final int mi = pKeyless[0][i], si = pKeyless[1][i];
                if (mi < 0 || (si >= 0 && ts.doubleVals[si][sV] > 0.5)) {
                    sb.put(mi >= 0 ? tm.cells[mi][mId] : "null").put('\t').put(si >= 0 ? ts.cells[si][sId] : "null").put('\t')
                            .put(si >= 0 ? ts.cells[si][sV] : "null").put('\n');
                }
            }
            assertBatch("SELECT m.id, s.id, s.v FROM m SPLICE JOIN s WHERE s.v > 0.5 OR m.id IS NULL", sb.toString(), null);
            // 3
            sb.clear();
            sb.put("id\tid1\tts\n");
            for (int i = 0; i < pMn[0].length; i++) {
                final int mi = pMn[0][i], si = pMn[1][i];
                sb.put(mi >= 0 ? tm.cells[mi][mId] : "null").put('\t').put(si >= 0 ? tn.cells[si][nId] : "null").put('\t')
                        .put(si >= 0 ? tn.cells[si][nTs] : "").put('\n');
            }
            assertBatch("SELECT m.id, n.id, n.ts FROM m SPLICE JOIN n", sb.toString(), null);
            // 4
            sb.clear();
            sb.put("id\tid1\n");
            for (int i = 0; i < pNm[0].length; i++) {
                final int mi = pNm[0][i], si = pNm[1][i];
                sb.put(mi >= 0 ? tn.cells[mi][nId] : "null").put('\t').put(si >= 0 ? tm.cells[si][mId] : "null").put('\n');
            }
            assertBatch("SELECT n.id, m.id FROM n SPLICE JOIN m", sb.toString(), null);
            // 5
            sb.clear();
            sb.put("id\tk\tid1\tk1\tv\n");
            for (int i = 0; i < pK[0].length; i++) {
                final int mi = pK[0][i], si = pK[1][i];
                sb.put(mi >= 0 ? tm.cells[mi][mId] : "null").put('\t').put(mi >= 0 ? tm.cells[mi][mK] : "").put('\t')
                        .put(si >= 0 ? ts.cells[si][sId] : "null").put('\t').put(si >= 0 ? ts.cells[si][sK] : "").put('\t')
                        .put(si >= 0 ? ts.cells[si][sV] : "null").put('\n');
            }
            assertBatch("SELECT m.id, m.k, s.id, s.k, s.v FROM m SPLICE JOIN s ON (k)", sb.toString(), null);
            // 6..12
            final String[] idPairSqls = {
                    "SELECT m.id, s.id FROM (SELECT * FROM m WHERE k = 'a') m SPLICE JOIN (SELECT * FROM s WHERE k = 'a') s ON (k)",
                    "SELECT a.id, b.id FROM m a SPLICE JOIN m b ON (k)",
                    "SELECT m.id, n.id FROM (SELECT * FROM m WHERE k = 'a') m SPLICE JOIN (SELECT * FROM n WHERE k = 'b') n ON (k)",
                    "SELECT m.id, e.id FROM m SPLICE JOIN e ON (k)",
                    "SELECT e.id, s.id FROM e SPLICE JOIN s",
                    "SELECT m.id, s.id FROM m SPLICE JOIN (SELECT * FROM s WHERE ts < '2024-01-01T00:10') s",
                    "SELECT m.id, s.id FROM (SELECT * FROM m WHERE ts < '2024-01-01T00:05') m SPLICE JOIN s"
            };
            final TableData[] lTabs = {tmA, tm, tmA, tm, te, tm, tmLt05};
            final TableData[] rTabs = {tsA, tm, tnB, te, ts, tsLt10, ts};
            final int[][][] idPairs = {pAA, pSelf, pAB, pMe, pEs, pLt10, pLt05};
            for (int q = 0; q < idPairSqls.length; q++) {
                final TableData ld = lTabs[q], rd = rTabs[q];
                final int lc = ld.col("id"), rc = rd.col("id");
                sb.clear();
                sb.put("id\tid1\n");
                for (int i = 0; i < idPairs[q][0].length; i++) {
                    final int mi = idPairs[q][0][i], si = idPairs[q][1][i];
                    sb.put(mi >= 0 ? ld.cells[mi][lc] : "null").put('\t').put(si >= 0 ? rd.cells[si][rc] : "null").put('\n');
                }
                assertBatch(idPairSqls[q], sb.toString(), null);
            }
            // 13
            assertBatchNumeric("SELECT count() c, count(m.id) cm, count(s.id) cs, sum(s.id) si, round(sum(s.v), 9) sv FROM m SPLICE JOIN s",
                    "c\tcm\tcs\tsi\tsv\n" + pKeyless[0].length + '\t' + cm13 + '\t' + cs13 + '\t' + si13 + '\t'
                            + formatDouble(Math.round(sv13 * 1e9) / 1e9) + '\n', null);
            // 14
            sb.clear();
            sb.put("id\tid1\tw\n");
            for (int i = 0; i < pKeyless[0].length; i++) {
                final int mi = pKeyless[0][i], si = pKeyless[1][i];
                if (si >= 0 && !ts.isNull[si][sK]) {
                    final Integer w = uMap.get(ts.cells[si][sK]);
                    if (w != null) {
                        sb.put(mi >= 0 ? tm.cells[mi][mId] : "null").put('\t').put(ts.cells[si][sId]).put('\t').put(w).put('\n');
                    }
                }
            }
            assertBatchUnordered("SELECT m.id, s.id, u.w FROM m SPLICE JOIN s JOIN u ON s.k = u.k", sb.toString());
            // 15
            final ArrayList<long[]> top15 = new ArrayList<>(pKeyless[0].length);
            for (int i = 0; i < pKeyless[0].length; i++) {
                final int mi = pKeyless[0][i], si = pKeyless[1][i];
                top15.add(new long[]{mi >= 0 ? tm.longVals[mi][mId] : Numbers.LONG_NULL, si >= 0 ? ts.longVals[si][sId] : Numbers.LONG_NULL});
            }
            top15.sort((a, b) -> {
                final int c = Long.compare(b[1], a[1]);
                return c != 0 ? c : Long.compare(a[0], b[0]);
            });
            sb.clear();
            sb.put("id\tid1\n");
            for (int i = 0; i < Math.min(9, top15.size()); i++) {
                final long[] r = top15.get(i);
                sb.put(r[0] == Numbers.LONG_NULL ? "null" : Long.toString(r[0])).put('\t')
                        .put(r[1] == Numbers.LONG_NULL ? "null" : Long.toString(r[1])).put('\n');
            }
            assertBatch("SELECT m.id, s.id FROM m SPLICE JOIN s ORDER BY s.id DESC, m.id LIMIT 9", sb.toString(), null);
            // 16 & 17: ASOF preserves all rows of its left input
            sb.clear();
            sb.put("id\tid1\n");
            for (int i = 0; i < pKeyless[0].length; i++) {
                final int mi = pKeyless[0][i], si = pKeyless[1][i];
                sb.put(mi >= 0 ? tm.cells[mi][mId] : "null").put('\t').put(si >= 0 ? ts.cells[si][sId] : "null").put('\n');
            }
            final String keylessIds = sb.toString();
            assertBatch("SELECT m.id, x.id FROM m SPLICE JOIN (SELECT s.ts, s.id FROM s ASOF JOIN m) x", keylessIds, null);
            assertBatch("SELECT x.id, s.id FROM (SELECT m.ts, m.id FROM m ASOF JOIN s) x SPLICE JOIN s", keylessIds, null);

            assertBatchFails("SELECT m.id, s.id FROM m SPLICE JOIN s TOLERANCE 1s", "TOLERANCE is only supported for ASOF and LT joins");
            // batch keeps the rows it needs even when a non-random-access input carries a RECORD column; pg_class
            // joins each row with the rows of the catalogue, and a RECORD prints as nothing
            final int pgCount = loadTable("pg_class()").rowCount;
            final String[][] sRepCells = new String[ts.rowCount * pgCount][];
            final boolean[][] sRepNulls = new boolean[ts.rowCount * pgCount][];
            final long[][] sRepLongs = new long[ts.rowCount * pgCount][];
            final double[][] sRepDoubles = new double[ts.rowCount * pgCount][];
            final long[] sRepTs = new long[ts.rowCount * pgCount];
            for (int j = 0; j < ts.rowCount; j++) {
                for (int r = 0; r < pgCount; r++) {
                    final int dst = j * pgCount + r;
                    sRepCells[dst] = ts.cells[j];
                    sRepNulls[dst] = ts.isNull[j];
                    sRepLongs[dst] = ts.longVals[j];
                    sRepDoubles[dst] = ts.doubleVals[j];
                    sRepTs[dst] = ts.ts[j];
                }
            }
            final TableData tsRep = new TableData(ts.colNames, ts.colTypes, ts.tsCol, sRepCells, sRepNulls, sRepLongs, sRepDoubles, sRepTs);
            final int[][] pRightRec = spliceJoin(tm, tsRep, null, null);
            sb.clear();
            sb.put("id\tid1\tr\n");
            for (int i = 0; i < pRightRec[0].length; i++) {
                final int mi = pRightRec[0][i], si = pRightRec[1][i];
                sb.put(mi >= 0 ? tm.cells[mi][mId] : "null").put('\t').put(si >= 0 ? tsRep.cells[si][sId] : "null").put("\t\n");
            }
            assertBatch("SELECT m.id, x.id, x.r FROM m SPLICE JOIN (SELECT s.ts, s.id, pg_class r FROM s ASOF JOIN m) x", sb.toString(), null);

            final String[][] mRepCells = new String[tm.rowCount * pgCount][];
            final boolean[][] mRepNulls = new boolean[tm.rowCount * pgCount][];
            final long[][] mRepLongs = new long[tm.rowCount * pgCount][];
            final double[][] mRepDoubles = new double[tm.rowCount * pgCount][];
            final long[] mRepTs = new long[tm.rowCount * pgCount];
            for (int i = 0; i < tm.rowCount; i++) {
                for (int r = 0; r < pgCount; r++) {
                    final int dst = i * pgCount + r;
                    mRepCells[dst] = tm.cells[i];
                    mRepNulls[dst] = tm.isNull[i];
                    mRepLongs[dst] = tm.longVals[i];
                    mRepDoubles[dst] = tm.doubleVals[i];
                    mRepTs[dst] = tm.ts[i];
                }
            }
            final TableData tmRep = new TableData(tm.colNames, tm.colTypes, tm.tsCol, mRepCells, mRepNulls, mRepLongs, mRepDoubles, mRepTs);
            final int[][] pLeftRec = spliceJoin(tmRep, ts, null, null);
            sb.clear();
            sb.put("id\tid1\tr\n");
            for (int i = 0; i < pLeftRec[0].length; i++) {
                final int mi = pLeftRec[0][i], si = pLeftRec[1][i];
                sb.put(mi >= 0 ? tmRep.cells[mi][mId] : "null").put('\t').put(si >= 0 ? ts.cells[si][sId] : "null").put("\t\n");
            }
            assertBatch("SELECT x.id, s.id, x.r FROM (SELECT m.ts, m.id, pg_class r FROM m ASOF JOIN s) x SPLICE JOIN s", sb.toString(), null);

            execute("ALTER TABLE m ADD COLUMN c SYMBOL");
            execute("ALTER TABLE s ADD COLUMN c SYMBOL");
            execute("INSERT INTO m SELECT 5_000 + x::int, 'a', 'p', '2024-01-01T03:00'::timestamp + x * 1_000_000, rnd_symbol('x', NULL) FROM long_sequence(50)");
            execute("INSERT INTO s SELECT 5_000 + x::int, 'b', 0.5, '2024-01-01T03:00'::timestamp + x * 2_000_000, rnd_symbol('x', NULL) FROM long_sequence(40)");
            final TableData tm2 = loadTable("m");
            final TableData ts2 = loadTable("s");
            final int m2C = tm2.col("c"), s2C = ts2.col("c");
            execute("ALTER TABLE m CONVERT PARTITION TO PARQUET LIST '2024-01-01T00', '2024-01-01T01'");
            execute("ALTER TABLE s CONVERT PARTITION TO PARQUET LIST '2023-12-31T23', '2024-01-01T00'");
            final int[][] pAfter = spliceJoin(tm2, ts2, null, null);
            sb.clear();
            sb.put("id\tc\tid1\tc1\n");
            for (int i = 0; i < pAfter[0].length; i++) {
                final int mi = pAfter[0][i], si = pAfter[1][i];
                sb.put(mi >= 0 ? tm2.cells[mi][mId] : "null").put('\t').put(mi >= 0 ? tm2.cells[mi][m2C] : "").put('\t')
                        .put(si >= 0 ? ts2.cells[si][sId] : "null").put('\t').put(si >= 0 ? ts2.cells[si][s2C] : "").put('\n');
            }
            assertBatch("SELECT m.id, m.c, s.id, s.c FROM m SPLICE JOIN s", sb.toString(), null);
            final TableData tm2NullC = tm2.filter(i -> tm2.isNull[i][m2C]);
            final TableData ts2NullC = ts2.filter(j -> ts2.isNull[j][s2C]);
            final int[][] pNullC = spliceJoin(tm2NullC, ts2NullC, i -> tm2NullC.key(i, m2C), j -> ts2NullC.key(j, s2C));
            sb.clear();
            sb.put("id\tid1\n");
            for (int i = 0; i < pNullC[0].length; i++) {
                final int mi = pNullC[0][i], si = pNullC[1][i];
                sb.put(mi >= 0 ? tm2NullC.cells[mi][mId] : "null").put('\t').put(si >= 0 ? ts2NullC.cells[si][sId] : "null").put('\n');
            }
            assertBatch("SELECT m.id, s.id FROM (SELECT * FROM m WHERE c IS NULL) m SPLICE JOIN (SELECT * FROM s WHERE c IS NULL) s ON (c)", sb.toString(), null);
        });
    }

    @Test
    public void testSpliceJoinMatchesReferenceModel() throws Exception {
        assertMemoryLeak(() -> {
            // the master row pairs with the newest slave row of its key while a slave row of another key is pending
            assertBatchSpliceJoin(new long[]{5}, new String[]{"A"}, new long[]{1, 2, 10}, new String[]{"A", "A", "B"}, """
                    mv\tsv
                    null\t1
                    null\t2
                    1\t2
                    null\t3
                    """);
            // and after the slave input ends
            assertBatchSpliceJoin(new long[]{5}, new String[]{"A"}, new long[]{1, 2}, new String[]{"A", "A"}, """
                    mv\tsv
                    null\t1
                    null\t2
                    1\t2
                    """);
            // within an equal-timestamp group, unmatched slave rows emit before flushing pending master rows
            assertBatchSpliceJoin(new long[]{1, 2, 5}, new String[]{"B", "B", "A"}, new long[]{5}, new String[]{"B"}, """
                    mv\tsv
                    1\tnull
                    2\tnull
                    2\t1
                    3\tnull
                    """);
            assertBatchSpliceJoin(new long[]{5}, new String[]{"A"}, new long[]{5}, new String[]{"B"}, """
                    mv\tsv
                    null\t1
                    1\tnull
                    """);
            // rows of one key and timestamp form one row, NULL keys match each other
            assertBatchSpliceJoin(new long[]{1, 3, 3}, new String[]{null, "A", null}, new long[]{2, 3, 3}, new String[]{null, "A", null}, """
                    mv\tsv
                    1\tnull
                    1\t1
                    2\t2
                    3\t3
                    """);
            // a key of the slave alone takes the first slot, which the copies of the master leave empty when they compact
            final long[] timestamps = new long[3_000];
            final String[] sameKeys = new String[timestamps.length];
            for (int i = 0; i < timestamps.length; i++) {
                timestamps[i] = i + 1;
                sameKeys[i] = "A";
            }
            assertBatchSpliceJoin(timestamps, sameKeys, new long[]{0}, new String[]{"S"}, null);
            final Rnd rnd = TestUtils.generateRandom(LOG);
            final String[] keys = {"A", "B", "C", null};
            for (int i = 0; i < 4; i++) {
                final int masterCount = i == 0 ? 0 : rnd.nextInt(5_000);
                final int slaveCount = i == 1 ? 0 : rnd.nextInt(5_000);
                final long[] masterTimestamps = new long[masterCount];
                final String[] masterKeys = new String[masterCount];
                final long[] slaveTimestamps = new long[slaveCount];
                final String[] slaveKeys = new String[slaveCount];
                for (int j = 0, timestamp = 0; j < masterCount; j++) {
                    masterTimestamps[j] = timestamp += rnd.nextInt(3);
                    masterKeys[j] = keys[rnd.nextInt(keys.length)];
                }
                for (int j = 0, timestamp = 0; j < slaveCount; j++) {
                    slaveTimestamps[j] = timestamp += rnd.nextInt(3);
                    slaveKeys[j] = keys[rnd.nextInt(keys.length)];
                }
                assertBatchSpliceJoin(masterTimestamps, masterKeys, slaveTimestamps, slaveKeys, null);
            }
        });
    }

    @Test
    public void testSpliceJoinOverWideRowsMatchesLegacy() throws Exception {
        assertMemoryLeak(() -> {
            execute("""
                    CREATE TABLE m AS (
                        SELECT x::int id, rnd_symbol('a', 'b', NULL) k, rpad(x::VARCHAR, 400, 'm')::VARCHAR p,
                            ('2024-01-01'::timestamp + (x / 2) * 3_000_000)::timestamp ts
                        FROM long_sequence(6_000)
                    ) TIMESTAMP(ts) PARTITION BY HOUR""");
            execute("""
                    CREATE TABLE s AS (
                        SELECT x::int id, rnd_symbol('b', 'a', NULL) k, rpad(x::VARCHAR, 300, 's')::VARCHAR q, ARRAY[x::DOUBLE] a,
                            ('2023-12-31T23:50'::timestamp + (x / 3) * 2_000_000)::timestamp ts
                        FROM long_sequence(8_000)
                    ) TIMESTAMP(ts) PARTITION BY HOUR""");
            final TableData tm = loadTable("m");
            final TableData ts = loadTable("s");
            final int mId = tm.col("id"), mK = tm.col("k"), mP = tm.col("p");
            final int sId = ts.col("id"), sK = ts.col("k"), sQ = ts.col("q"), sA = ts.col("a");
            final int[][] p0 = spliceJoin(tm, ts, null, null);
            final TableData tmA = tm.filter(i -> !tm.isNull[i][mK] && "a".equals(tm.cells[i][mK]));
            final TableData tsA = ts.filter(j -> !ts.isNull[j][sK] && "a".equals(ts.cells[j][sK]));
            final int[][] p1 = spliceJoin(tmA, tsA, i -> tmA.key(i, mK), j -> tsA.key(j, sK));
            final TableData tsMod3 = ts.filter(j -> ts.longVals[j][sId] % 3 == 0);
            final int[][] p2 = spliceJoin(tm, tsMod3, null, null);
            final String[] queries = {
                    "SELECT m.id, s.id, m.p, s.q, s.a FROM m SPLICE JOIN s",
                    "SELECT m.id, s.id, m.p, s.q FROM (SELECT * FROM m WHERE k = 'a') m SPLICE JOIN (SELECT * FROM s WHERE k = 'a') s ON (k)",
                    "SELECT m.id, s.id, m.p, s.q FROM m SPLICE JOIN (SELECT id, k, q || '' q, a, ts FROM s WHERE id % 3 = 0) s",
                    "SELECT m.id, s.id, s.q FROM m SPLICE JOIN s ORDER BY s.id DESC, m.id LIMIT 9",
                    // a value of both sides
                    "SELECT m.id, s.id, m.p, s.q, m.p || s.q c FROM m SPLICE JOIN s ORDER BY s.id DESC, m.id LIMIT 9"
            };
            final String[] expected = new String[queries.length];
            final StringSink sb = new StringSink();
            sb.put("id\tid1\tp\tq\ta\n");
            for (int i = 0; i < p0[0].length; i++) {
                final int mi = p0[0][i], si = p0[1][i];
                sb.put(mi >= 0 ? tm.cells[mi][mId] : "null").put('\t').put(si >= 0 ? ts.cells[si][sId] : "null").put('\t')
                        .put(mi >= 0 ? tm.cells[mi][mP] : "").put('\t').put(si >= 0 ? ts.cells[si][sQ] : "").put('\t')
                        .put(si >= 0 ? ts.cells[si][sA] : "null").put('\n');
            }
            expected[0] = sb.toString();
            sb.clear();
            sb.put("id\tid1\tp\tq\n");
            for (int i = 0; i < p1[0].length; i++) {
                final int mi = p1[0][i], si = p1[1][i];
                sb.put(mi >= 0 ? tmA.cells[mi][mId] : "null").put('\t').put(si >= 0 ? tsA.cells[si][sId] : "null").put('\t')
                        .put(mi >= 0 ? tmA.cells[mi][mP] : "").put('\t').put(si >= 0 ? tsA.cells[si][sQ] : "").put('\n');
            }
            expected[1] = sb.toString();
            sb.clear();
            sb.put("id\tid1\tp\tq\n");
            for (int i = 0; i < p2[0].length; i++) {
                final int mi = p2[0][i], si = p2[1][i];
                sb.put(mi >= 0 ? tm.cells[mi][mId] : "null").put('\t').put(si >= 0 ? tsMod3.cells[si][sId] : "null").put('\t')
                        .put(mi >= 0 ? tm.cells[mi][mP] : "").put('\t').put(si >= 0 ? tsMod3.cells[si][sQ] : "").put('\n');
            }
            expected[2] = sb.toString();
            final ArrayList<int[]> topIdx = new ArrayList<>(p0[0].length);
            for (int i = 0; i < p0[0].length; i++) {
                topIdx.add(new int[]{p0[0][i], p0[1][i]});
            }
            topIdx.sort((a, b) -> {
                final long sAId = a[1] >= 0 ? ts.longVals[a[1]][sId] : Numbers.LONG_NULL;
                final long sBId = b[1] >= 0 ? ts.longVals[b[1]][sId] : Numbers.LONG_NULL;
                final int c = Long.compare(sBId, sAId);
                if (c != 0) {
                    return c;
                }
                final long mAId = a[0] >= 0 ? tm.longVals[a[0]][mId] : Numbers.LONG_NULL;
                final long mBId = b[0] >= 0 ? tm.longVals[b[0]][mId] : Numbers.LONG_NULL;
                return Long.compare(mAId, mBId);
            });
            sb.clear();
            sb.put("id\tid1\tq\n");
            final StringSink sb4 = new StringSink();
            sb4.put("id\tid1\tp\tq\tc\n");
            for (int i = 0; i < Math.min(9, topIdx.size()); i++) {
                final int mi = topIdx.get(i)[0], si = topIdx.get(i)[1];
                final String mp = mi >= 0 ? tm.cells[mi][mP] : "";
                final String sq = si >= 0 ? ts.cells[si][sQ] : "";
                sb.put(mi >= 0 ? tm.cells[mi][mId] : "null").put('\t').put(si >= 0 ? ts.cells[si][sId] : "null").put('\t').put(sq).put('\n');
                sb4.put(mi >= 0 ? tm.cells[mi][mId] : "null").put('\t').put(si >= 0 ? ts.cells[si][sId] : "null").put('\t')
                        .put(mp).put('\t').put(sq).put('\t').put(mp).put(sq).put('\n');
            }
            expected[3] = sb.toString();
            expected[4] = sb4.toString();
            for (int q = 0; q < queries.length; q++) {
                assertBatch(queries[q], expected[q], null);
            }
            execute("ALTER TABLE m CONVERT PARTITION TO PARQUET LIST '2024-01-01T00', '2024-01-01T02'");
            execute("ALTER TABLE s CONVERT PARTITION TO PARQUET LIST '2023-12-31T23', '2024-01-01T01'");
            for (int q = 0; q < queries.length; q++) {
                assertBatch(queries[q], expected[q], null);
            }
        });
    }

    @Test
    public void testSpliceJoinParquetLimitRepeatedExecutionsMatchLegacy() throws Exception {
        setProperty(PropertyKey.CAIRO_SQL_PAGE_FRAME_MAX_ROWS, 5_000);
        runParallel(4, (engine, compiler, context) -> {
            engine.execute("""
                    CREATE TABLE ml AS (
                        SELECT x id, (x % 30)::INT k, (x * 1_000_000)::TIMESTAMP ts
                        FROM long_sequence(12_000)
                    ) TIMESTAMP(ts) PARTITION BY HOUR""", context);
            engine.execute("""
                    CREATE TABLE sl AS (
                        SELECT x id, (x % 30)::INT k, (x * 500_000)::TIMESTAMP ts
                        FROM long_sequence(24_000)
                    ) TIMESTAMP(ts) PARTITION BY HOUR""", context);
            engine.execute("ALTER TABLE ml CONVERT PARTITION TO PARQUET WHERE ts >= 0", context);
            engine.execute("ALTER TABLE sl CONVERT PARTITION TO PARQUET WHERE ts >= 0", context);
            final String sql = "SELECT m.id, s.id FROM ml m SPLICE JOIN sl s ON (k) LIMIT 70";
            final long[] mTsArr = new long[100];
            final String[] mKArr = new String[100];
            for (int i = 0; i < 100; i++) {
                mTsArr[i] = (i + 1L) * 1_000_000L;
                mKArr[i] = Integer.toString((i + 1) % 30);
            }
            final long[] sTsArr = new long[200];
            final String[] sKArr = new String[200];
            for (int i = 0; i < 200; i++) {
                sTsArr[i] = (i + 1L) * 500_000L;
                sKArr[i] = Integer.toString((i + 1) % 30);
            }
            final String[] modelLines = spliceJoinModel(mTsArr, mKArr, sTsArr, sKArr).split("\n");
            final StringSink expSb = new StringSink();
            expSb.put("id\tid1\n");
            for (int i = 1; i <= 70; i++) {
                expSb.put(modelLines[i]).put('\n');
            }
            final String expected = expSb.toString();
            final StringSink actual = new StringSink();
            final QueryEngine previousEngine = context.getQueryEngine();
            context.setQueryEngine(QueryEngine.BATCH);
            try (RecordCursorFactory factory = compiler.compile(sql, context).getRecordCursorFactory()) {
                for (int i = 0; i < 5; i++) {
                    actual.clear();
                    try (RecordCursor cursor = factory.getCursor(context)) {
                        CursorPrinter.println(factory.getMetadata(), actual);
                        while (cursor.hasNext()) {
                            CursorPrinter.println(cursor.getRecord(), factory.getMetadata(), actual);
                        }
                    }
                    TestUtils.assertEquals("execution " + i, expected, actual);
                }
            } finally {
                context.setQueryEngine(previousEngine);
            }
        });
    }

    @Test
    public void testSpliceJoinParquetRangesParallelAndMinimalDecodes() throws Exception {
        setProperty(PropertyKey.CAIRO_SQL_PAGE_FRAME_MAX_ROWS, 25_000);
        setProperty(PropertyKey.CAIRO_PARQUET_EXPORT_ROW_GROUP_SIZE, 25_000);
        runParallel(4, (engine, compiler, context) -> {
            // Unequal-sized multi-partition tables (40k x 200k) across 8 HOUR partitions each.
            engine.execute("""
                    CREATE TABLE mp AS (
                        SELECT x id, (x % 200)::INT k, (x * 700_000)::TIMESTAMP ts
                        FROM long_sequence(40_000)
                    ) TIMESTAMP(ts) PARTITION BY HOUR""", context);
            engine.execute("""
                    CREATE TABLE sp AS (
                        SELECT x id, (x % 200)::INT k, (x * 140_000)::TIMESTAMP ts
                        FROM long_sequence(200_000)
                    ) TIMESTAMP(ts) PARTITION BY HOUR""", context);
            final String aggSql = "SELECT count() c, sum(m.id) sm, sum(s.id) ss FROM mp m SPLICE JOIN sp s ON (k)";
            final String orderedSql = "SELECT m.id, s.id FROM mp m SPLICE JOIN sp s ON (k)";
            final int[] mLatest = new int[200];
            final int[] sLatest = new int[200];
            final StringSink ordSb = new StringSink();
            ordSb.put("id\tid1\n");
            long count = 0, sumM = 0, sumS = 0;
            // mp(x) at 5*x*140_000, sp(y) at y*140_000
            for (int x = 1; x <= 40_000; x++) {
                final int baseY = (x - 1) * 5;
                for (int d = 1; d <= 4; d++) {
                    final int y = baseY + d;
                    final int sk = y % 200;
                    final int partner = mLatest[sk];
                    sLatest[sk] = y;
                    ordSb.put(partner > 0 ? Integer.toString(partner) : "null").put('\t').put(y).put('\n');
                    count++;
                    sumM += partner;
                    sumS += y;
                }
                // Equal timestamp: mp(x) and sp(5*x)
                final int y = baseY + 5;
                final int mk = x % 200;
                final int sk = y % 200;
                mLatest[mk] = x;
                if (mk == sk) {
                    sLatest[sk] = y;
                    ordSb.put(x).put('\t').put(y).put('\n');
                    count++;
                    sumM += x;
                    sumS += y;
                } else {
                    final int mPartner = mLatest[sk];
                    sLatest[sk] = y;
                    ordSb.put(mPartner > 0 ? Integer.toString(mPartner) : "null").put('\t').put(y).put('\n');
                    count++;
                    sumM += mPartner;
                    sumS += y;
                    final int sPartner = sLatest[mk];
                    ordSb.put(x).put('\t').put(sPartner > 0 ? Integer.toString(sPartner) : "null").put('\n');
                    count++;
                    sumM += x;
                    sumS += sPartner;
                }
            }
            final String expectedAgg = "c\tsm\tss\n" + count + '\t' + sumM + '\t' + sumS + '\n';
            final String expectedOrdered = ordSb.toString();

            // 1) Mixed native/Parquet (left Parquet, right native)
            engine.execute("ALTER TABLE mp CONVERT PARTITION TO PARQUET WHERE ts >= 0", context);
            assertSpliceParquetParallel(compiler, context, aggSql, expectedAgg, 24);
            assertSpliceParquetParallel(compiler, context, orderedSql, expectedOrdered, 24);

            // 2) All-Parquet (both sides converted to Parquet)
            engine.execute("ALTER TABLE sp CONVERT PARTITION TO PARQUET WHERE ts >= 0", context);
            assertSpliceParquetParallel(compiler, context, aggSql, expectedAgg, 32);
            assertSpliceParquetParallel(compiler, context, orderedSql, expectedOrdered, 32);

            // 3) Fixed-width Parquet under memory limits: 256 MiB (limitedRows >= maxParquetFrameRows) runs
            //    parallel ranges, while 64 MiB (M1: limitedRows < maxParquetFrameRows) and 16 MiB fall back
            //    cleanly to a single range, all matching LEGACY.
            final StringSink actual = new StringSink();
            final QueryEngine previousEngine = context.getQueryEngine();
            context.setQueryEngine(QueryEngine.BATCH);
            try (RecordCursorFactory factory = compiler.compile(aggSql, context).getRecordCursorFactory()) {
                final PlanAnalysis parallelEv = memoryFloorRows(factory, context, 256L << 20, actual);
                Assert.assertNotNull(parallelEv);
                TestUtils.assertEquals(expectedAgg, actual);
                Assert.assertTrue("expected parallel ranges on fixed-width Parquet under 256 MiB limit, morsels=" + parallelEv.getMetric(PlanAnalysis.Metric.MORSELS),
                        parallelEv.getMetric(PlanAnalysis.Metric.MORSELS) > 1);

                final PlanAnalysis rgFallbackEv = memoryFloorRows(factory, context, 64L << 20, actual);
                Assert.assertNotNull(rgFallbackEv);
                TestUtils.assertEquals(expectedAgg, actual);
                Assert.assertEquals("expected M1 single-range fallback when limitedRows < maxParquetFrameRows", 1, rgFallbackEv.getMetric(PlanAnalysis.Metric.MORSELS));

                final PlanAnalysis fallbackEv = memoryFloorRows(factory, context, 16L << 20, actual);
                Assert.assertNotNull(fallbackEv);
                TestUtils.assertEquals(expectedAgg, actual);
                Assert.assertEquals("expected single-range fallback under 16 MiB limit", 1, fallbackEv.getMetric(PlanAnalysis.Metric.MORSELS));
            } finally {
                setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 0);
                context.setQueryEngine(previousEngine);
            }
        });
    }

    @Test
    public void testTemporalClocksAndFormats() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table tc (d date,t timestamp,n timestamp_ns)");
            execute("insert into tc values ('1969-12-31', -1,-1),('2024-02-29',1001,1000000001),(null,null,null),(0,0,0)");
            assertBatch("select to_str(d,'EEE MMM dd yyyy'),to_str(t,'yyyy-MM-dd HH:mm:ss.SSSUUU'),"
                    + "to_str(n,'yyyy-MM-dd HH:mm:ss.SSSUUUNNN'),length(to_str(n,'MMM d')) from tc", """
                    to_str\tto_str1\tto_str2\tlength
                    WednesdayWed Dec 31 1969\t1969-12-31 23:59:59.999999\t1969-12-31 23:59:59.999999999\t6
                    ThursdayThu Feb 29 2024\t1970-01-01 00:00:00.001001\t1970-01-01 00:00:01.000000001\t5
                    \t\t\t-1
                    ThursdayThu Jan 01 1970\t1970-01-01 00:00:00.000000\t1970-01-01 00:00:00.000000000\t5
                    """, null);
            final String query = "select now(),now_ns(),systimestamp(),systimestamp_ns(),sysdate(),pg_postmaster_start_time() from tc";
            final AtomicInteger micros = new AtomicInteger();
            final AtomicInteger nanos = new AtomicInteger();
            try (SqlExecutionContextImpl context = new SqlExecutionContextImpl(engine, 0) {
                @Override
                public long getMicrosecondTimestamp() {
                    return micros.incrementAndGet();
                }

                @Override
                public long getNanosecondTimestamp() {
                    return nanos.incrementAndGet();
                }
            }) {
                context.with(sqlExecutionContext.getSecurityContext());
                context.setQueryEngine(QueryEngine.BATCH);
                try (RecordCursorFactory batch = select(query, context)) {
                    final String startTime = formatMicros(Micros.STARTUP_TIMESTAMP);
                    for (long snap : new long[]{2_000_000L, 9_000_001L}) {
                        setCurrentMicros(snap);
                        context.setNowAndFixClock(snap, ColumnType.TIMESTAMP_MICRO);
                        final String nowStr = formatMicros(snap);
                        final String nowNsStr = formatNanos(snap * 1_000L);
                        final String sysDateStr = formatDate(snap / 1_000L);
                        final StringSink expected = new StringSink();
                        expected.put("now\tnow_ns\tsystimestamp\tsystimestamp_ns\tsysdate\tpg_postmaster_start_time\n");
                        for (int r = 1; r <= 4; r++) {
                            expected.put(nowStr).put('\t').put(nowNsStr).put('\t')
                                    .put(formatMicros(r)).put('\t').put(formatNanos(r)).put('\t')
                                    .put(sysDateStr).put('\t').put(startTime).put('\n');
                        }
                        micros.set(0);
                        nanos.set(0);
                        Assert.assertEquals(expected.toString(), outcome(batch, context));
                        Assert.assertEquals(4, micros.get());
                        Assert.assertEquals(4, nanos.get());
                    }
                }
            } finally {
                setCurrentMicros(-1);
            }
        });
    }

    @Test
    public void testTemporalColumnFunctions() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table times as (select x, dateadd('h',cast(x-2050 as int),'2024-03-30T00:30:00'::timestamp) t, "
                    + "dateadd('h',cast(x-2050 as int),'2024-03-30T00:30:00.000000035'::timestamp_ns) n, "
                    + "case x%3 when 0 then 'h' when 1 then 'd' else 'M' end::char u, (x%5-2)::int k, "
                    + "case x%4 when 0 then 'Europe/London' when 1 then '+05:30' when 2 then 'unknown' else null end::string z, "
                    + "case x%4 when 0 then '2024-02-29' when 1 then '17292' when 2 then 'invalid' else null end::string s, "
                    + "case x%4 when 0 then '2024-02-29' when 1 then '17292' when 2 then 'invalid' else null end::varchar v "
                    + "from long_sequence(4103))");
            final String query = "select date_trunc('months',t),date_trunc('week',n),timestamp_floor('3h',t),"
                    + "timestamp_floor('2M',n),timestamp_floor('2h',t,'2024-03-01T00:30'::timestamp),timestamp_ceil('d',n), "
                    + "dateadd(u,k,t), dateadd('M',k,n), dateadd('d',k,n,'Europe/London'), datediff(u,t,n),datediff('h',t,n), t+cast(k as long), n-4, "
                    + "to_timezone(n,z),to_utc(t,z),to_timezone(t,'Europe/London'),to_utc(n,'+05:30'), "
                    + "to_timestamp(s),to_timestamp_ns(s),to_pg_date(s),to_timestamp(v),to_timestamp_ns(v),to_pg_date(v), "
                    + "to_timestamp(s,'yyyy-MM-dd'),to_timestamp_ns(s,'yyyy-MM-dd'),to_date(s,'yyyy-MM-dd'),"
                    + "to_timestamp(v,'yyyy-MM-dd'),to_timestamp_ns(v,'yyyy-MM-dd'),to_date(v,'yyyy-MM-dd') from times";
            final TimestampDriver md = MicrosTimestampDriver.INSTANCE;
            final TimestampDriver nd = NanosTimestampDriver.INSTANCE;
            final long t0 = md.parseFloorLiteral("2024-03-30T00:30:00");
            final long n0 = nd.parseFloorLiteral("2024-03-30T00:30:00.000000035");
            final long floorOrigin = md.parseFloorLiteral("2024-03-01T00:30");
            final long feb29Micros = md.parseFloorLiteral("2024-02-29");
            final long feb29Nanos = nd.parseFloorLiteral("2024-02-29");
            final long feb29Millis = MillisTimestampDriver.INSTANCE.parseFloorLiteral("2024-02-29");
            final TimeZoneRules londonNanos = nd.getTimezoneRules(DateLocaleFactory.EN_LOCALE, "Europe/London");
            final TimeZoneRules plus530Nanos = nd.getTimezoneRules(DateLocaleFactory.EN_LOCALE, "+05:30");
            final TimestampDriver.TimestampFloorMethod mFloorMonth = md.getTimestampFloorMethod("month");
            final TimestampDriver.TimestampFloorMethod nFloorWeek = nd.getTimestampFloorMethod("week");
            final TimestampDriver.TimestampFloorWithStrideMethod mFloorHour = md.getTimestampFloorWithStrideMethod("hour");
            final TimestampDriver.TimestampFloorWithStrideMethod nFloorMonth = nd.getTimestampFloorWithStrideMethod("month");
            final TimestampDriver.TimestampFloorWithOriginMethod mFloorHourOrigin = md.getTimestampFloorWithOriginMethod('h');
            final TimestampDriver.TimestampCeilMethod nCeilDay = nd.getTimestampCeilMethod('d');
            final TimestampDriver.TimestampAddMethod nAddMonth = nd.getAddMethod('M');
            final TimestampDriver.TimestampAddMethod nAddDay = nd.getAddMethod('d');

            final StringSink q1Exp = new StringSink();

            q1Exp.put("dateadd\tdatediff\tdatediff1\n");
            final String q2Header = "date_trunc\tdate_trunc1\ttimestamp_floor\ttimestamp_floor1\ttimestamp_floor2\ttimestamp_ceil\t"
                    + "dateadd\tdateadd1\tdateadd2\tdatediff\tdatediff1\tcolumn\tcolumn1\t"
                    + "to_timezone\tto_utc\tto_timezone1\tto_utc1\t"
                    + "to_timestamp\tto_timestamp_ns\tto_pg_date\tto_timestamp1\tto_timestamp_ns1\tto_pg_date1\t"
                    + "to_timestamp2\tto_timestamp_ns2\tto_date\tto_timestamp3\tto_timestamp_ns3\tto_date1\n";
            final StringSink q2Exp = new StringSink();
            q2Exp.put(q2Header);
            final ArrayList<String> q3Rows = new ArrayList<>();
            final String[] parts = {"century", "day", "decade", "dow", "doy", "epoch", "hour", "isodow", "isoyear",
                    "microseconds", "millennium", "milliseconds", "minute", "month", "nanoseconds", "quarter", "second", "week", "year"};
            final StringSink extHeader = new StringSink();
            extHeader.put("x");
            for (int i = 0; i < parts.length * 2; i++) {
                extHeader.put('\t').put("extract");
                if (i > 0) {
                    extHeader.put(i);
                }
            }
            extHeader.put('\n');
            final StringSink q4Exp = new StringSink();
            q4Exp.put(extHeader);
            final StringSink rowBuf = new StringSink();

            for (int x = 1; x <= 4103; x++) {
                final long t = md.add(t0, 'h', x - 2050);
                final long n = nd.add(n0, 'h', x - 2050);
                final char u = switch (x % 3) {
                    case 0 -> 'h';
                    case 1 -> 'd';
                    default -> 'M';
                };
                final int k = (x % 5) - 2;
                final int zm = x % 4;
                final String z = switch (zm) {
                    case 0 -> "Europe/London";
                    case 1 -> "+05:30";
                    case 2 -> "unknown";
                    default -> null;
                };
                if (zm < 2) {
                    final TimeZoneRules zr = zm == 0 ? londonNanos : plus530Nanos;
                    final long da = TimestampAddWithTimezoneFunctionFactory.compute(n, zr, k, nd.getAddMethod(u));
                    final long dd1 = nd.getPeriodBetween('M', n, feb29Micros, ColumnType.TIMESTAMP_NANO, ColumnType.TIMESTAMP_MICRO);
                    final long dd2 = nd.getPeriodBetween('M', feb29Micros, n, ColumnType.TIMESTAMP_MICRO, ColumnType.TIMESTAMP_NANO);
                    q1Exp.put(formatNanos(da)).put('\t').put(dd1).put('\t').put(dd2).put('\n');
                }
                long nTz = n;
                long tUtc = t;
                if (z != null) {
                    try {
                        nTz = nd.toTimezone(n, DateLocaleFactory.EN_LOCALE, z);
                    } catch (NumericException ignore) {
                    }
                    try {
                        tUtc = md.toUTC(t, DateLocaleFactory.EN_LOCALE, z);
                    } catch (NumericException ignore) {
                    }
                }
                final long tLondon = md.toTimezone(t, DateLocaleFactory.EN_LOCALE, "Europe/London");
                final long nPlus530 = nd.toUTC(n, DateLocaleFactory.EN_LOCALE, "+05:30");
                final String toTs = zm == 1 ? formatMicros(17292L) : "";
                final String toTsNs = zm == 1 ? formatNanos(17292L) : "";
                final String toPgDate = zm == 0 ? formatDate(feb29Millis) : "";
                final String toTsFmt = zm == 0 ? formatMicros(feb29Micros) : "";
                final String toTsNsFmt = zm == 0 ? formatNanos(feb29Nanos) : "";
                final String toDateFmt = zm == 0 ? formatDate(feb29Millis) : "";

                rowBuf.clear();
                rowBuf.put(formatMicros(mFloorMonth.floor(t))).put('\t')
                        .put(formatNanos(nFloorWeek.floor(n))).put('\t')
                        .put(formatMicros(mFloorHour.floor(t, 3))).put('\t')
                        .put(formatNanos(nFloorMonth.floor(n, 2))).put('\t')
                        .put(formatMicros(mFloorHourOrigin.floor(t, 2, floorOrigin))).put('\t')
                        .put(formatNanos(nCeilDay.ceil(n))).put('\t')
                        .put(formatMicros(md.add(t, u, k))).put('\t')
                        .put(formatNanos(nAddMonth.add(n, k))).put('\t')
                        .put(formatNanos(TimestampAddWithTimezoneFunctionFactory.compute(n, londonNanos, k, nAddDay))).put('\t')
                        .put(nd.getPeriodBetween(u, t, n, ColumnType.TIMESTAMP_MICRO, ColumnType.TIMESTAMP_NANO)).put('\t')
                        .put(nd.getPeriodBetween('h', t, n, ColumnType.TIMESTAMP_MICRO, ColumnType.TIMESTAMP_NANO)).put('\t')
                        .put(formatMicros(t + k)).put('\t')
                        .put(formatNanos(n - 4)).put('\t')
                        .put(formatNanos(nTz)).put('\t')
                        .put(formatMicros(tUtc)).put('\t')
                        .put(formatMicros(tLondon)).put('\t')
                        .put(formatNanos(nPlus530)).put('\t')
                        .put(toTs).put('\t').put(toTsNs).put('\t').put(toPgDate).put('\t')
                        .put(toTs).put('\t').put(toTsNs).put('\t').put(toPgDate).put('\t')
                        .put(toTsFmt).put('\t').put(toTsNsFmt).put('\t').put(toDateFmt).put('\t')
                        .put(toTsFmt).put('\t').put(toTsNsFmt).put('\t').put(toDateFmt).put('\n');
                final String rowStr = rowBuf.toString();
                q2Exp.put(rowStr);
                if (x % 3 == 1) {
                    q3Rows.add(rowStr);
                    q4Exp.put(x);
                    q4Exp.put('\t').put(nd.getCentury(n)).put('\t').put(md.getCentury(t));
                    q4Exp.put('\t').put(nd.getDayOfMonth(n)).put('\t').put(md.getDayOfMonth(t));
                    q4Exp.put('\t').put(nd.getDecade(n)).put('\t').put(md.getDecade(t));
                    q4Exp.put('\t').put(nd.getDow(n)).put('\t').put(md.getDow(t));
                    q4Exp.put('\t').put(nd.getDoy(n)).put('\t').put(md.getDoy(t));
                    q4Exp.put('\t').put(nd.toSeconds(n)).put('\t').put(md.toSeconds(t));
                    q4Exp.put('\t').put(nd.getHourOfDay(n)).put('\t').put(md.getHourOfDay(t));
                    q4Exp.put('\t').put(nd.getDayOfWeek(n)).put('\t').put(md.getDayOfWeek(t));
                    q4Exp.put('\t').put(nd.getIsoYear(n)).put('\t').put(md.getIsoYear(t));
                    q4Exp.put('\t').put(nd.getMicrosOfSecond(n)).put('\t').put(md.getMicrosOfSecond(t));
                    q4Exp.put('\t').put(nd.getMillennium(n)).put('\t').put(md.getMillennium(t));
                    q4Exp.put('\t').put(nd.getMillisOfSecond(n)).put('\t').put(md.getMillisOfSecond(t));
                    q4Exp.put('\t').put(nd.getMinuteOfHour(n)).put('\t').put(md.getMinuteOfHour(t));
                    q4Exp.put('\t').put(nd.getMonthOfYear(n)).put('\t').put(md.getMonthOfYear(t));
                    q4Exp.put('\t').put(nd.getNanosOfSecond(n)).put('\t').put(md.getNanosOfSecond(t));
                    q4Exp.put('\t').put(nd.getQuarter(n)).put('\t').put(md.getQuarter(t));
                    q4Exp.put('\t').put(nd.getSecondOfMinute(n)).put('\t').put(md.getSecondOfMinute(t));
                    q4Exp.put('\t').put(nd.getWeek(n)).put('\t').put(md.getWeek(t));
                    q4Exp.put('\t').put(nd.getYear(n)).put('\t').put(md.getYear(t));
                    q4Exp.put('\n');
                }
            }
            final StringSink q3Exp = new StringSink();
            q3Exp.put(q2Header);
            for (int i = q3Rows.size() - 1; i >= 0; i--) {
                q3Exp.put(q3Rows.get(i));
            }
            assertBatch("select dateadd(u,k,n,z),datediff('M',n,'2024-02-29'::timestamp),datediff('M','2024-02-29'::timestamp,n) from times where x%4<2",
                    q1Exp.toString(), null);
            assertBatch(query, q2Exp.toString(), null);
            assertBatch(query + " where x%3=1 order by x desc", q3Exp.toString(), null);
            final StringBuilder extract = new StringBuilder("select x");
            for (String part : parts) {
                extract.append(",extract(").append(part).append(" from n),extract(").append(part).append(" from t)");
            }
            assertBatch(extract + " from times where x%3=1", q4Exp.toString(), null);
        });
    }

    @Test
    public void testTemporalFrameJoinsResumeContendedRightPartition() throws Exception {
        setProperty(PropertyKey.CAIRO_SQL_PAGE_FRAME_MAX_ROWS, 256);
        final TestWorkerPool pool = new TestWorkerPool("frame-wait", 4, Metrics.DISABLED, WorkerPoolMode.FIBER_HOST);
        runParallel(pool, (engine, compiler, context) -> {
            engine.execute("CREATE TABLE m AS (SELECT x id, (x % 7)::string::symbol k, timestamp_sequence(0, 1000000) ts FROM long_sequence(12000)) TIMESTAMP(ts) PARTITION BY HOUR", context);
            engine.execute("CREATE TABLE s AS (SELECT x v, (x % 7)::string::symbol k, timestamp_sequence(0, 1000000) ts FROM long_sequence(12000)) TIMESTAMP(ts) PARTITION BY HOUR", context);
            final StringSink winExp = new StringSink();
            winExp.put("id\tfirst\tlast\tcount\tsum\n");
            final StringSink asofExp = new StringSink();
            asofExp.put("id\tv\n");
            final StringSink ltExp = new StringSink();
            ltExp.put("id\tv\n");
            for (int id = 1; id <= 12_000; id++) {
                final int firstV = id > 7 ? id - 7 : id;
                final int lastV = id + 7 <= 12_000 ? id + 7 : id;
                final int cnt = 1 + (id > 7 ? 1 : 0) + (id + 7 <= 12_000 ? 1 : 0);
                final long sumV = id + (id > 7 ? id - 7L : 0L) + (id + 7 <= 12_000 ? id + 7L : 0L);
                winExp.put(id).put('\t').put(firstV).put('\t').put(lastV).put('\t').put(cnt).put('\t').put(sumV).put('\n');
                asofExp.put(id).put('\t').put(id).put('\n');
                ltExp.put(id).put('\t').put(id > 1 ? Integer.toString(id - 1) : "null").put('\n');
            }
            final String[] queries = {
                    "SELECT m.id, first(s.v), last(s.v), count(), sum(s.v) FROM m WINDOW JOIN s ON (m.k = s.k) "
                            + "RANGE BETWEEN 2 SECONDS PRECEDING AND 8 SECONDS FOLLOWING INCLUDE PREVAILING",
                    "SELECT m.id, s.v FROM m ASOF JOIN s ON (k)",
                    "SELECT m.id, s.v FROM m LT JOIN s"
            };
            final String[] expected = {winExp.toString(), asofExp.toString(), ltExp.toString()};
            for (int q = 0; q < queries.length; q++) {
                final String sql = queries[q];
                final StringSink actual = new StringSink();
                engine.releaseAllReaders();
                final AtomicBoolean held = new AtomicBoolean();
                final CountDownLatch contended = new CountDownLatch(1);
                try (SqlExecutionContextImpl batch = new SqlExecutionContextImpl(engine, 4) {
                    @Override
                    public TaskWaitRegistration createTaskWait(TaskWaitRegistration.Source source) {
                        if (held.get() && contended.getCount() > 0 && openingTimeFramePartition()) {
                            contended.countDown();
                        }
                        return super.createTaskWait(source);
                    }
                }.with(context.getSecurityContext())) {
                    batch.setQueryEngine(QueryEngine.BATCH);
                    engine.setReaderListener((reader, partition) -> {
                        if (Chars.equals(reader.getTableToken().getTableName(), "s") && !held.get() && openingTimeFramePartition() && held.compareAndSet(false, true)) {
                            try {
                                Assert.assertTrue("no worker registered a frame wait", contended.await(5, TimeUnit.SECONDS));
                            } catch (InterruptedException e) {
                                throw new AssertionError(e);
                            }
                        }
                    });
                    final long launches = pool.getFiberRuntime().getLaunchCount(LaunchResult.LAUNCHED);
                    TestUtils.printSql(compiler, batch, sql, actual);
                    Assert.assertTrue(pool.getFiberRuntime().getLaunchCount(LaunchResult.LAUNCHED) > launches);
                    Assert.assertTrue("no right partition was opened", held.get());
                    Assert.assertEquals(0, contended.getCount());
                    TestUtils.assertEquals(expected[q], actual);
                } finally {
                    engine.setReaderListener(null);
                }
            }
        });
    }

    @Test
    public void testTemporalImplicitUnitAndIdentity() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table times (t timestamp_ns, u short, sym symbol, n varchar, s string, v varchar)");
            execute("insert into times values (0,104,'hour','2','arbitrary','猫'),(1,100,'day','1','1970-01-01',''),"
                    + "(null,-1,null,'0',null,null),(5,32767,'x','1','','z')");
            assertBatch("select dateadd(u,n,t),dateadd(sym,n,t),datediff(u,0,t),datediff(sym,t,0),"
                    + "date_trunc('nanosecond'::varchar,s),date_trunc('nanosecond',v),date_trunc('nanoseconds',sym) from times", """
                    dateadd\tdateadd1\tdatediff\tdatediff1\tdate_trunc\tdate_trunc1\tdate_trunc2
                    1970-01-01T02:00:00.000000000Z\t1970-01-01T02:00:00.000000000Z\t0\t0\tarbitrary\t猫\thour
                    1970-01-02T00:00:00.000000001Z\t1970-01-02T00:00:00.000000001Z\t0\t0\t1970-01-01\t\tday
                    \t\tnull\tnull\t\t\t
                    \t\tnull\tnull\t\tz\tx
                    """, null);
            assertBatch("select length(date_trunc('nanosecond',s)),date_trunc('microsecond',u::int) from times", """
                    length\tdate_trunc
                    9\t104
                    10\t100
                    -1\t-1
                    0\t32767
                    """, null);
            final String sql = "select dateadd(sym,n,t) from times";
            execute("insert into times values (5,104,'hour','NaN',null,null)");
            final String expected = """
                    1970-01-01T02:00:00.000000000Z
                    1970-01-02T00:00:00.000000001Z
                    
                    
                    error: inconvertible value: `NaN` [VARCHAR -> INT]
                    """;
            final StringSink actual = new StringSink();
            final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            try (RecordCursorFactory batch = select(sql)) {
                printRowsBeforeError(batch, actual);
                TestUtils.assertEquals(expected, actual);
            } finally {
                sqlExecutionContext.setQueryEngine(previousEngine);
            }
        });
    }

    @Test
    public void testTemporalIntervalsSequenceAndOffset() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table td as (select x, ('2024-03-30T10:15'::timestamp + x * 3600000000)::timestamp t,"
                    + " case x%4 when 0 then 'Europe/London' when 1 then '+05:30' when 2 then 'bad' end z from long_sequence(4103))");
            final TimestampDriver md = MicrosTimestampDriver.INSTANCE;
            final TimestampDriver nd = NanosTimestampDriver.INSTANCE;
            final long baseT = md.parseFloorLiteral("2024-03-30T10:15");
            final long fixedNow = md.parseFloorLiteral("2024-03-31T00:30:00");
            final TimeZoneRules londonMicro = md.getTimezoneRules(DateLocaleFactory.EN_LOCALE, "Europe/London");
            final TimeZoneRules londonNano = nd.getTimezoneRules(DateLocaleFactory.EN_LOCALE, "Europe/London");
            final long plus0030Micro = md.fromMinutes(30);
            final long plus0030Nano = nd.fromMinutes(30);
            final long plus0545Micro = md.fromMinutes(5 * 60 + 45);

            final StringSink expInt1 = new StringSink();

            expInt1.put("interval\tinterval_start\tinterval_end\n");
            final StringSink expInt2 = new StringSink();
            expInt2.put("interval_start\tinterval_end\n");
            final StringSink expFloor = new StringSink();
            expFloor.put("timestamp_floor\ttimestamp_floor_utc\ttimestamp_floor1\n");
            for (int x = 1; x <= 4103; x++) {
                final long t = baseT + x * 3_600_000_000L;
                final long tNs = t * 1_000L;
                final String tNsStr = formatNanos(tNs);
                if (x % 2 == 0) {
                    expInt1.put(formatInterval(tNs, tNs, ColumnType.INTERVAL_TIMESTAMP_NANO)).put('\t')
                            .put(tNsStr).put('\t').put(tNsStr).put('\n');
                }
                expInt2.put(tNsStr).put('\t').put(tNsStr).put('\n');
                final long f0 = floorWithTz(md, t, londonMicro, 0L, 'h', 3, plus0030Micro, false);
                final long f1 = floorWithTz(nd, tNs, londonNano, 0L, 'h', 3, plus0030Nano, true);
                final long f2 = floorWithTz(md, t, null, plus0545Micro, 'd', 1, 0L, false);
                expFloor.put(formatMicros(f0)).put('\t').put(formatNanos(f1)).put('\t').put(formatMicros(f2)).put('\n');
            }
            assertBatch("select interval(t,t::timestamp_ns), interval_start(interval(t,t::timestamp_ns)),"
                    + "interval_end(interval(t,t::timestamp_ns)) from td where x%2=0", expInt1.toString(), null);
            assertBatch("select interval_start(i),interval_end(i) from (select interval(t,t::timestamp_ns) i from td) where interval_start(i)>0",
                    expInt2.toString(), null);

            setCurrentMicros(fixedNow);
            try {
                final Interval iv = new Interval();
                final String todayUtc = formatInterval(
                        AbstractDayIntervalWithTimezoneFunction.calculateInterval(md, fixedNow, 0, null, iv).getLo(), iv.getHi(), ColumnType.INTERVAL_TIMESTAMP_MICRO);
                final String yestUtc = formatInterval(
                        AbstractDayIntervalWithTimezoneFunction.calculateInterval(md, fixedNow, -1, null, iv).getLo(), iv.getHi(), ColumnType.INTERVAL_TIMESTAMP_MICRO);
                final String tomUtc = formatInterval(
                        AbstractDayIntervalWithTimezoneFunction.calculateInterval(md, fixedNow, 1, null, iv).getLo(), iv.getHi(), ColumnType.INTERVAL_TIMESTAMP_MICRO);
                final StringSink expToday = new StringSink();
                expToday.put("today\tyesterday\ttomorrow\ttoday1\tyesterday1\ttomorrow1\n");
                int rows = 0;
                for (int x = 1; x <= 4103 && rows < 31; x++) {
                    if (x % 3 != 0) {
                        continue;
                    }
                    final String z = switch (x % 4) {
                        case 0 -> "Europe/London";
                        case 1 -> "+05:30";
                        case 2 -> "bad";
                        default -> null;
                    };
                    final String t1 = formatInterval(AbstractDayIntervalWithTimezoneFunction.calculateInterval(md, fixedNow, 0, z, iv).getLo(), iv.getHi(), ColumnType.INTERVAL_TIMESTAMP_MICRO);
                    final String y1 = formatInterval(AbstractDayIntervalWithTimezoneFunction.calculateInterval(md, fixedNow, -1, z, iv).getLo(), iv.getHi(), ColumnType.INTERVAL_TIMESTAMP_MICRO);
                    final String m1 = formatInterval(AbstractDayIntervalWithTimezoneFunction.calculateInterval(md, fixedNow, 1, z, iv).getLo(), iv.getHi(), ColumnType.INTERVAL_TIMESTAMP_MICRO);
                    expToday.put(todayUtc).put('\t').put(yestUtc).put('\t').put(tomUtc).put('\t')
                            .put(t1).put('\t').put(y1).put('\t').put(m1).put('\n');
                    rows++;
                }
                assertBatch("select today(),yesterday(),tomorrow(),today(z),yesterday(z),tomorrow(z) from td where x%3=0 limit 31",
                        expToday.toString(), null);
            } finally {
                setCurrentMicros(-1);
            }

            assertBatch("select timestamp_floor('3h',t,null,'+00:30','Europe/London'),"
                    + "timestamp_floor_utc('3h',t::timestamp_ns,null,'+00:30','Europe/London'),"
                    + "timestamp_floor('d',t,null,null,'+05:45') from td", expFloor.toString(), null);

            final long jan1 = md.parseFloorLiteral("2024-01-01");
            final long jan3 = md.parseFloorLiteral("2024-01-03");
            final long jan15 = md.parseFloorLiteral("2024-01-15");
            final long feb1 = md.parseFloorLiteral("2024-02-01");
            final long feb15 = md.parseFloorLiteral("2024-02-15");
            final Rnd rnd = new Rnd(42, 7);
            final StringSink expRnd1 = new StringSink();
            expRnd1.put("timestamp_sequence\ttimestamp_sequence_ns\ttimestamp_shuffle\trnd_long\n");
            long seq1 = jan1, seq1Ns = 0;
            for (int x = 1; x <= 4103; x++) {
                if (x % 3 != 1) {
                    continue;
                }
                final long t = baseT + x * 3_600_000_000L;
                final long col0 = seq1;
                seq1 += x;
                final long col1 = seq1Ns + t;
                seq1Ns += x;
                final long shuf = jan1 + rnd.nextPositiveLong() % (jan3 - jan1);
                final long rl = rnd.nextLong();
                expRnd1.put(formatMicros(col0)).put('\t').put(formatNanos(col1)).put('\t')
                        .put(formatMicros(shuf)).put('\t').put(rl).put('\n');
            }
            assertSeededBatch("select timestamp_sequence('2024-01-01', x),timestamp_sequence_ns(t, x),"
                    + "timestamp_shuffle('2024-01-03','2024-01-01'),rnd_long() from td where x%3=1", expRnd1.toString());

            rnd.reset(42, 7);
            final StringSink expRnd2 = new StringSink();
            expRnd2.put("timestamp_sequence\ttimestamp_sequence_ns\trnd_long\n");
            long seq2Sum = 0, seq2Ns = jan1 * 1_000L;
            for (int x = 1; x <= 53; x++) {
                // timestamp_sequence(start, step) evaluates its increment argument before its start argument.
                final long step = rndRangeLong(rnd, 1, 10);
                final long start = rndRangeLong(rnd, 1, 5000);
                final long col0 = seq2Sum + start;
                seq2Sum += step;
                final long col1 = seq2Ns;
                seq2Ns += x;
                final long rl = rnd.nextLong();
                expRnd2.put(formatMicros(col0)).put('\t').put(formatNanos(col1)).put('\t').put(rl).put('\n');
            }
            assertSeededBatch("select timestamp_sequence(rnd_timestamp(1,5000,0),rnd_long(1,10,0)),"
                    + "timestamp_sequence_ns('2024-01-01'::timestamp,x),rnd_long() from td limit 53", expRnd2.toString());

            rnd.reset(42, 7);
            final StringSink expRnd3 = new StringSink();
            expRnd3.put("timestamp_shuffle\ttimestamp_shuffle1\n");
            for (int x = 1; x <= 65; x++) {
                final long s1 = jan1 + rnd.nextPositiveLong() % (jan15 - jan1);
                final long s2 = feb1 + rnd.nextPositiveLong() % (feb15 - feb1);
                expRnd3.put(formatMicros(s1)).put('\t').put(formatMicros(s2)).put('\n');
            }
            assertSeededBatch("select timestamp_shuffle('2024-01-01','2024-01-15'),"
                    + "timestamp_shuffle('2024-02-01','2024-02-15') from td limit 65", expRnd3.toString());

            execute("create table seq(s symbol,n long)");
            execute("insert into seq values('100',2),('200',3),('bad',4)");
            assertBatch("select timestamp_sequence(s,n),timestamp_sequence_ns(s,n) from seq limit 2", """
                    timestamp_sequence\ttimestamp_sequence_ns
                    1970-01-01T00:00:00.000100Z\t1970-01-01T00:00:00.000000100Z
                    1970-01-01T00:00:00.000202Z\t1970-01-01T00:00:00.000000202Z
                    """, null);

            bindVariableService.setTimestamp(0, 17);
            bindVariableService.setTimestamp(1, 31);
            final String pairSql = "select interval_start(interval($1,$2)) lo,interval_end(interval($1,$2)) hi from td limit 1";
            final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            try (RecordCursorFactory batch = select(pairSql)) {
                final long[][] pairs = {{17, 31}, {31, 17}, {Numbers.LONG_NULL, 31}, {17, Numbers.LONG_NULL}, {18, 19}};
                final String[] pairExpected = {
                        "lo\thi\n1970-01-01T00:00:00.000017Z\t1970-01-01T00:00:00.000031Z\n",
                        pairSql.indexOf("interval(") + ": invalid interval boundaries",
                        "lo\thi\n\t\n",
                        "lo\thi\n\t\n",
                        "lo\thi\n1970-01-01T00:00:00.000018Z\t1970-01-01T00:00:00.000019Z\n"
                };
                for (int pi = 0; pi < pairs.length; pi++) {
                    bindVariableService.setTimestamp(0, pairs[pi][0]);
                    bindVariableService.setTimestamp(1, pairs[pi][1]);
                    Assert.assertEquals(pairExpected[pi], outcome(batch));
                }
            } finally {
                sqlExecutionContext.setQueryEngine(previousEngine);
            }

            bindVariableService.clear();
            bindVariableService.setStr(0, "UTC");
            bindVariableService.setStr(1, "+01:00");
            final String sql = "select today($1),timestamp_floor_utc('2h',t,null,$2,$1) from td limit 9";
            setCurrentMicros(fixedNow);
            final QueryEngine previousEngine2 = sqlExecutionContext.getQueryEngine();
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            try (RecordCursorFactory batch = select(sql)) {
                final Interval iv = new Interval();
                for (String[] pair : new String[][]{{"Europe/London", "+00:10"}, {"bad", "+01:00"}, {"UTC", "bad"}, {null, null}, {"+02:00", "-03:00"}}) {
                    bindVariableService.setStr(0, pair[0]);
                    bindVariableService.setStr(1, pair[1]);
                    if ("bad".equals(pair[0])) {
                        Assert.assertEquals(sql.lastIndexOf("$1") + ": invalid timezone: bad", outcome(batch));
                    } else if ("bad".equals(pair[1])) {
                        Assert.assertEquals(sql.indexOf("$2") + ": invalid offset: bad", outcome(batch));
                    } else {
                        final String todayStr = formatInterval(
                                AbstractDayIntervalWithTimezoneFunction.calculateInterval(md, fixedNow, 0, pair[0], iv).getLo(),
                                iv.getHi(), ColumnType.INTERVAL_TIMESTAMP_MICRO);
                        final long offVal = pair[1] == null ? 0L : md.fromMinutes(Numbers.decodeLowInt(Dates.parseOffset(pair[1])));
                        final long tzOff;
                        final TimeZoneRules tzRules;
                        if (pair[0] == null) {
                            tzOff = 0L;
                            tzRules = null;
                        } else {
                            final long parsedTz = Dates.parseOffset(pair[0]);
                            if (parsedTz != Long.MIN_VALUE) {
                                tzOff = md.fromMinutes(Numbers.decodeLowInt(parsedTz));
                                tzRules = null;
                            } else {
                                tzOff = 0L;
                                tzRules = md.getTimezoneRules(DateLocaleFactory.EN_LOCALE, pair[0]);
                            }
                        }
                        final StringSink expBind = new StringSink();
                        expBind.put("today\ttimestamp_floor_utc\n");
                        for (int x = 1; x <= 9; x++) {
                            final long t = baseT + x * 3_600_000_000L;
                            final long fl = floorWithTz(md, t, tzRules, tzOff, 'h', 2, offVal, true);
                            expBind.put(todayStr).put('\t').put(formatMicros(fl)).put('\n');
                        }
                        Assert.assertEquals(expBind.toString(), outcome(batch));
                    }
                }
            } finally {
                sqlExecutionContext.setQueryEngine(previousEngine2);
                setCurrentMicros(-1);
            }

            final String query = "select interval(t,case when x=7 then (t-1)::timestamp else t end) from td";
            final StringSink expLim6 = new StringSink();
            expLim6.put("interval\n");
            final StringSink expBeforeErr = new StringSink();
            for (int x = 1; x <= 6; x++) {
                final long t = baseT + x * 3_600_000_000L;
                final String cell = formatInterval(t, t, ColumnType.INTERVAL_TIMESTAMP_MICRO);
                expLim6.put(cell).put('\n');
                expBeforeErr.put(cell).put('\n');
            }
            expBeforeErr.put("error: invalid interval boundaries\n");
            assertBatch(query + " limit 6", expLim6.toString(), null);
            final StringSink actual = new StringSink();
            final QueryEngine previousEngine3 = sqlExecutionContext.getQueryEngine();
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            try (RecordCursorFactory batch = select(query)) {
                printRowsBeforeError(batch, actual);
                TestUtils.assertEquals(expBeforeErr, actual);
            } finally {
                sqlExecutionContext.setQueryEngine(previousEngine3);
            }
        });
    }

    @Test
    public void testTemporalJoinSymbolTables() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE m (k SYMBOL, ts TIMESTAMP) TIMESTAMP(ts)");
            execute("CREATE TABLE s (k SYMBOL, n LONG, ts TIMESTAMP) TIMESTAMP(ts)");
            execute("CREATE TABLE q (k SYMBOL, ts TIMESTAMP) TIMESTAMP(ts)");
            execute("INSERT INTO m VALUES ('master', 100)");
            execute("INSERT INTO s VALUES ('slave', 0, 100)");
            execute("INSERT INTO q VALUES ('second', 100)");
            final String[] expected = {"master", "slave", "second"};
            final QueryEngine previous = sqlExecutionContext.getQueryEngine();
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            try {
                for (String sql : new String[]{
                        "SELECT m.k, s.k, q.k FROM m HORIZON JOIN s ON (m.ts = s.ts) HORIZON JOIN q ON (m.ts = q.ts) LIST (0s) AS h",
                        "SELECT m.k, first(s.k) FROM m WINDOW JOIN s RANGE BETWEEN 1 PRECEDING AND CURRENT ROW",
                        "SELECT /*+ markout_horizon(m s) */ m.k, s.k, m.ts + s.n ht FROM m CROSS JOIN "
                                + "(SELECT x n, (CASE WHEN x = 1 THEN 'slave' ELSE 'extra' END)::SYMBOL k FROM long_sequence(1)) s "
                                + "ORDER BY m.ts + s.n"
                }) {
                    if (sql.contains("markout_horizon")) {
                        final StringSink plan = new StringSink();
                        printSql("EXPLAIN " + sql, plan);
                        TestUtils.assertContains(plan, "Markout Horizon Join");
                    }
                    try (RecordCursorFactory factory = select(sql); RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                        Assert.assertTrue(sql, cursor.hasNext());
                        final Record record = cursor.getRecord();
                        final int symbolCount = sql.contains("HORIZON JOIN") ? 3 : 2;
                        for (int i = 0; i < symbolCount; i++) {
                            Assert.assertTrue(sql, ColumnType.isSymbol(factory.getMetadata().getColumnType(i)));
                            final int key = record.getInt(i);
                            TestUtils.assertEquals(expected[i], cursor.getSymbolTable(i).valueOf(key));
                            final SymbolTable copy = cursor.newSymbolTable(i);
                            try {
                                TestUtils.assertEquals(expected[i], copy.valueOf(key));
                            } finally {
                                Misc.freeIfCloseable(copy);
                            }
                        }
                        Assert.assertFalse(sql, cursor.hasNext());
                    }
                }
            } finally {
                sqlExecutionContext.setQueryEngine(previous);
            }
        });
    }

    @Test
    public void testTemporalJoinsResumeAfterPendingReads() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE r1 AS (SELECT x id, x % 300 k, (x * 1_000)::TIMESTAMP ts FROM long_sequence(6_000)) TIMESTAMP(ts) PARTITION BY HOUR");
            execute("CREATE TABLE r2 AS (SELECT x + 6_000 id, x % 300 k, ((x + 6_000) * 1_000)::TIMESTAMP ts FROM long_sequence(6_000)) "
                    + "TIMESTAMP(ts) PARTITION BY HOUR");
            execute("CREATE TABLE l AS (SELECT x id, x % 300 k, (x * 1_700)::TIMESTAMP ts FROM long_sequence(7_000)) TIMESTAMP(ts) PARTITION BY HOUR");
            final String right = "((SELECT * FROM r1 WHERE test_latched_counter() UNION ALL SELECT * FROM r2 WHERE test_latched_counter()) TIMESTAMP(ts))";
            final String[] queries = {
                    "SELECT l.id, r.id FROM (l WHERE test_latched_counter()) l ASOF JOIN " + right + " r ON (k) TOLERANCE 1s",
                    "SELECT l.id, r.id FROM (l WHERE test_latched_counter()) l LT JOIN " + right + " r",
                    // the frame lookup, whose filter pauses its search
                    "SELECT l.id, r.id FROM (l WHERE test_latched_counter()) l ASOF JOIN (r1 WHERE test_latched_counter()) r ON (k) TOLERANCE 1s",
                    "SELECT l.id, r.id FROM (l WHERE test_latched_counter()) l LT JOIN (r1 WHERE test_latched_counter()) r",
                    "SELECT l.id, r.id FROM (l WHERE test_latched_counter()) l SPLICE JOIN (r1 WHERE test_latched_counter()) r ON (k)",
                    "SELECT l.id, count(), sum(r.id), last(r.id) FROM (l WHERE test_latched_counter()) l WINDOW JOIN r1 r "
                            + "ON (l.k = r.k) RANGE BETWEEN 1 second PRECEDING AND 1 second FOLLOWING INCLUDE PREVAILING"
            };
            final StringSink exp0 = new StringSink();
            exp0.put("id\tid1\n");
            final StringSink exp1 = new StringSink();
            exp1.put("id\tid1\n");
            final StringSink exp2 = new StringSink();
            exp2.put("id\tid1\n");
            final StringSink exp3 = new StringSink();
            exp3.put("id\tid1\n");
            final StringSink exp5 = new StringSink();
            exp5.put("id\tcount\tsum\tlast\n");
            final long[] r1Ts = new long[6_000];
            final int[] r1K = new int[6_000];
            for (int j = 0; j < 6_000; j++) {
                r1Ts[j] = (j + 1L) * 1_000L;
                r1K[j] = (j + 1) % 300;
            }
            for (int x = 1; x <= 7_000; x++) {
                final long lTs = x * 1_700L;
                final int lk = x % 300;
                // Q0: ASOF r1+r2 (1..12000) ON (k) TOLERANCE 1s
                final int maxY12 = (int) Math.min(12_000L, lTs / 1_000L);
                int y0 = maxY12 - Math.floorMod(maxY12 - lk, 300);
                if (y0 < 1 || lTs - y0 * 1_000L > 1_000_000L) {
                    y0 = -1;
                }
                exp0.put(x).put('\t').put(y0 >= 1 ? Integer.toString(y0) : "null").put('\n');
                // Q1: LT r1+r2 keyless
                final int y1 = (int) Math.min(12_000L, (lTs - 1L) / 1_000L);
                exp1.put(x).put('\t').put(y1 >= 1 ? Integer.toString(y1) : "null").put('\n');
                // Q2: ASOF r1 (1..6000) ON (k) TOLERANCE 1s
                final int maxY6 = (int) Math.min(6_000L, lTs / 1_000L);
                int y2 = maxY6 - Math.floorMod(maxY6 - lk, 300);
                if (y2 < 1 || lTs - y2 * 1_000L > 1_000_000L) {
                    y2 = -1;
                }
                exp2.put(x).put('\t').put(y2 >= 1 ? Integer.toString(y2) : "null").put('\n');
                // Q3: LT r1 keyless
                final int y3 = (int) Math.min(6_000L, (lTs - 1L) / 1_000L);
                exp3.put(x).put('\t').put(y3 >= 1 ? Integer.toString(y3) : "null").put('\n');
                // Q5: WINDOW JOIN r1 ON (l.k = r.k) RANGE BETWEEN 1s PRECEDING AND 1s FOLLOWING INCLUDE PREVAILING
                final long[] cnt = {0}, sum = {0}, last = {-1};
                windowJoinForMaster(r1Ts, lTs - 1_000_000L, lTs + 1_000_000L, true, j -> r1K[j] == lk, j -> {
                    cnt[0]++;
                    sum[0] += j + 1L;
                    last[0] = j + 1L;
                });
                exp5.put(x).put('\t').put(cnt[0]).put('\t')
                        .put(cnt[0] > 0 ? Long.toString(sum[0]) : "null").put('\t')
                        .put(last[0] >= 1 ? Long.toString(last[0]) : "null").put('\n');
            }
            // Q4: SPLICE JOIN r1 ON (k)
            final long[] lTsArr = new long[7_000];
            final String[] lKArr = new String[7_000];
            for (int i = 0; i < 7_000; i++) {
                lTsArr[i] = (i + 1L) * 1_700L;
                lKArr[i] = Integer.toString((i + 1) % 300);
            }
            final String[] r1KArr = new String[6_000];
            for (int j = 0; j < 6_000; j++) {
                r1KArr[j] = Integer.toString((j + 1) % 300);
            }
            final String exp4 = "id\tid1\n" + spliceJoinModel(lTsArr, lKArr, r1Ts, r1KArr).substring("mv\tsv\n".length());
            final String[] expected = {exp0.toString(), exp1.toString(), exp2.toString(), exp3.toString(), exp4, exp5.toString()};
            for (int q = 0; q < queries.length; q++) {
                for (int period : new int[]{7, 997, 2_049}) {
                    assertBatchPending(queries[q], expected[q], period);
                }
            }
        });
    }

    @Test
    public void testTemporalZoneReopenAndRowErrors() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table times (t timestamp_ns, u char, k int, z string)");
            execute("insert into times values ('2024-03-31T00:30:00.000000035Z','h',1,'Europe/London'),"
                    + "('2024-03-31T01:30:00.000000035Z','h',null,'bad'),(null,'!',0,null)");
            final TimestampDriver nd = NanosTimestampDriver.INSTANCE;
            final long t0 = nd.parseFloorLiteral("2024-03-31T00:30:00.000000035Z");
            final long t1 = nd.parseFloorLiteral("2024-03-31T01:30:00.000000035Z");
            bindVariableService.setStr(0, "UTC");
            final String sql = "select to_timezone(t,$1), to_utc(t,$1) from times";
            final int pos = sql.indexOf("$1");
            final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            try (RecordCursorFactory batch = select(sql)) {
                for (String zone : new String[]{"Europe/London", "+05:30", "bad", null, "UTC"}) {
                    bindVariableService.setStr(0, zone);
                    if (zone == null) {
                        Assert.assertEquals(pos + ": timezone must not be null", failureOf(batch));
                    } else if ("bad".equals(zone)) {
                        Assert.assertEquals(pos + ": invalid timezone: bad", failureOf(batch));
                    } else {
                        final StringSink expZone = new StringSink();
                        expZone.put("to_timezone\tto_utc\n");
                        for (long tv : new long[]{t0, t1, Numbers.LONG_NULL}) {
                            expZone.put(tv == Numbers.LONG_NULL ? "" : formatNanos(nd.toTimezone(tv, DateLocaleFactory.EN_LOCALE, zone))).put('\t')
                                    .put(tv == Numbers.LONG_NULL ? "" : formatNanos(nd.toUTC(tv, DateLocaleFactory.EN_LOCALE, zone))).put('\n');
                        }
                        Assert.assertEquals(expZone.toString(), outcome(batch));
                    }
                }
            } finally {
                sqlExecutionContext.setQueryEngine(previousEngine);
            }
            final TimeZoneRules londonNanos = nd.getTimezoneRules(DateLocaleFactory.EN_LOCALE, "Europe/London");
            final String row0Utc = formatNanos(nd.add(t0, 'h', 1));
            final String row0London = formatNanos(TimestampAddWithTimezoneFunctionFactory.compute(t0, londonNanos, 1, nd.getAddMethod('h')));
            final String[][] cases = {
                    {"dateadd(u,k,t)", row0Utc, "`null` is not a valid stride"},
                    {"dateadd(u,k,t,z)", row0London, "`null` is not a valid stride"},
                    {"dateadd('h',k,t,'UTC')", row0Utc, "`null` is not a valid stride"},
                    {"dateadd(u,1,t,z)", row0London, "invalid timezone: bad"}
            };
            final StringSink actual = new StringSink();
            for (String[] c : cases) {
                final String query = "select " + c[0] + " from times";
                assertBatch(query + " limit 1", "dateadd\n" + c[1] + '\n', null);
                final String expected = c[1] + "\nerror: " + c[2] + '\n';
                final QueryEngine previousEngine2 = sqlExecutionContext.getQueryEngine();
                sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
                try (RecordCursorFactory batch = select(query)) {
                    printRowsBeforeError(batch, actual);
                    TestUtils.assertEquals(query, expected, actual);
                } finally {
                    sqlExecutionContext.setQueryEngine(previousEngine2);
                }
            }
        });
    }

    @Test
    public void testWindowJoinAggregateKeepsItsAdvertisedStaticSymbolTable() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE labels (label SYMBOL, ts TIMESTAMP) TIMESTAMP(ts)");
            execute("INSERT INTO labels VALUES ('red',1),('green',2),('red',3),('blue',4)");
            registerSupportSourceFunctions(engine, new SupportSourceHooks());
            final boolean wasCloning = sqlExecutionContext.getCloneSymbolTables();
            final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
            try {
                final String window = " FROM labels m WINDOW JOIN labels s RANGE BETWEEN 1 PRECEDING AND CURRENT ROW EXCLUDE PREVAILING";
                final String[][] variants = {
                        {"", """
                                ts\tdirect
                                1970-01-01T00:00:00.000001Z\tred
                                1970-01-01T00:00:00.000002Z\tred
                                1970-01-01T00:00:00.000003Z\tgreen
                                1970-01-01T00:00:00.000004Z\tred
                                """},
                        {", sum(s.ts::LONG) FILTER (WHERE s.label = 'red') matched", """
                                ts\tdirect\tmatched
                                1970-01-01T00:00:00.000001Z\tred\t1
                                1970-01-01T00:00:00.000002Z\tred\t1
                                1970-01-01T00:00:00.000003Z\tgreen\t3
                                1970-01-01T00:00:00.000004Z\tred\t3
                                """},
                        {", first(support_echo(support_echo(s.label))) computed", """
                                ts\tdirect\tcomputed
                                1970-01-01T00:00:00.000001Z\tred\tred
                                1970-01-01T00:00:00.000002Z\tred\tred
                                1970-01-01T00:00:00.000003Z\tgreen\tgreen
                                1970-01-01T00:00:00.000004Z\tred\tred
                                """}
                };
                for (String[] variant : variants) {
                    final String sql = "SELECT m.ts, first(s.label) direct" + variant[0] + window;
                    assertBatch(sql, variant[1], "ts");
                    sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
                    try (RecordCursorFactory factory = select(sql)) {
                        for (boolean clone : new boolean[]{false, true}) {
                            for (int column = 1; column < factory.getMetadata().getColumnCount(); column++) {
                                if (!ColumnType.isSymbol(factory.getMetadata().getColumnType(column))) {
                                    continue;
                                }
                                final boolean isStatic = factory.getMetadata().isSymbolTableStatic(column);
                                Assert.assertEquals(column == 1, isStatic);
                                try (RecordCursor cursor = factory.getCursor(sqlExecutionContext); SymbolColumn value = new SymbolColumn(column, isStatic)) {
                                    sqlExecutionContext.setCloneSymbolTables(clone);
                                    try {
                                        value.init(cursor, sqlExecutionContext);
                                    } finally {
                                        sqlExecutionContext.setCloneSymbolTables(wasCloning);
                                    }
                                    final StaticSymbolTable symbols = value.getStaticSymbolTable();
                                    if (isStatic) {
                                        Assert.assertNotNull(symbols);
                                    }
                                    for (int pass = 0; pass < 2; pass++) {
                                        for (String label : new String[]{"red", "red", "green", "red"}) {
                                            Assert.assertTrue(cursor.hasNext());
                                            if (isStatic) {
                                                Assert.assertEquals(symbols.keyOf(label), cursor.getRecord().getInt(column));
                                            }
                                            TestUtils.assertEquals(label, value.getSymbol(cursor.getRecord()));
                                        }
                                        Assert.assertFalse(cursor.hasNext());
                                        if (pass == 0) {
                                            cursor.toTop();
                                        }
                                    }
                                }
                            }
                        }
                    }
                }
            } finally {
                sqlExecutionContext.setCloneSymbolTables(wasCloning);
                sqlExecutionContext.setQueryEngine(previousEngine);
                unregisterSupportSourceFunctions(engine);
            }
        });
    }

    @Test
    public void testWindowJoinAggregatesReadOnlyRowsInsideTheWindowAndKey() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE votes AS (SELECT x, (x % 2)::STRING::SYMBOL k, x::TIMESTAMP ts FROM long_sequence(9)) TIMESTAMP(ts)");
            execute("CREATE TABLE sparse AS (SELECT x, k, ts FROM votes WHERE x IN (2, 8)) TIMESTAMP(ts)");
            final String unmatchedTime = "sum((CASE WHEN s.x = 4 THEN 'x' ELSE '1' END)::INT)";
            final String unmatchedKey = "sum((CASE WHEN s.x = 7 THEN 'x' ELSE '1' END)::INT)";
            final String point = " RANGE BETWEEN CURRENT ROW AND CURRENT ROW EXCLUDE PREVAILING";
            final String range = " RANGE BETWEEN 2 PRECEDING AND CURRENT ROW EXCLUDE PREVAILING";
            final String atTime = " JOIN votes s ON (m.ts = s.ts)";
            final String inRange = "s.x BETWEEN m.x - 2 AND m.x";
            final String keyedRange = " JOIN votes s ON (m.k = s.k) WHERE " + inRange;
            record WindowCase(String aggregate, String window, String reference, int first, int second) {
            }
            final WindowCase[] cases = {
                    new WindowCase(unmatchedTime, point, atTime, 1, 1),
                    new WindowCase(unmatchedTime, " ON (k)" + point, atTime + " WHERE m.k = s.k", 1, 1),
                    new WindowCase(unmatchedKey, " ON (k)" + range, keyedRange, 1, 2),
                    new WindowCase("sum(s.x + m.x)", range, " CROSS JOIN votes s WHERE " + inRange, 7, 45),
                    new WindowCase("sum(s.x + m.x)", " ON (k)" + range, keyedRange, 4, 30)
            };
            final boolean parallel = sqlExecutionContext.isParallelWindowJoinEnabled();
            final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
            try {
                for (WindowCase check : cases) {
                    final String start = "SELECT v FROM (SELECT m.x, " + check.aggregate() + " v FROM sparse m";
                    final String reference = start + check.reference() + " ORDER BY m.x)";
                    final String window = start + " WINDOW JOIN votes s" + check.window() + ")";
                    final String first = "v\n" + check.first() + "\n";
                    final String expected = first + check.second() + "\n";
                    sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
                    try (RecordCursorFactory factory = select(reference)) {
                        TestUtils.assertEquals(reference, expected, print(factory));
                    }
                    for (boolean useParallel : new boolean[]{false, true}) {
                        sqlExecutionContext.setParallelWindowJoinEnabled(useParallel);
                        sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
                        try (RecordCursorFactory factory = select(window); RecordCursorFactory limited = select(window + " LIMIT 1")) {
                            for (int pass = 0; pass < 2; pass++) {
                                TestUtils.assertEquals(window, expected, print(factory));
                                TestUtils.assertEquals(window, first, print(limited));
                            }
                        }
                    }
                }
                final String positive = "SELECT m.x, " + unmatchedKey.replace("= 7", "= 8") + " v FROM sparse m WINDOW JOIN votes s ON (k) "
                        + "RANGE BETWEEN 2 PRECEDING AND CURRENT ROW EXCLUDE PREVAILING";
                sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
                TestUtils.assertContains(positive, failure(positive), "inconvertible value: x [CHAR -> INT]");
            } finally {
                sqlExecutionContext.setParallelWindowJoinEnabled(parallel);
                sqlExecutionContext.setQueryEngine(previousEngine);
            }
        });
    }

    @Test
    public void testWindowJoinBindingsAndParquet() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE m AS (SELECT x id, (x % 3)::INT radius, timestamp_sequence(0, 10_000_000) ts FROM long_sequence(2_150)) TIMESTAMP(ts) PARTITION BY HOUR");
            execute("CREATE TABLE s AS (SELECT (x % 7)::INT v, (x % 5)::STRING tag, timestamp_sequence(0, 1_000_000) ts FROM long_sequence(21_501)) TIMESTAMP(ts) PARTITION BY HOUR");
            execute("ALTER TABLE s CONVERT PARTITION TO PARQUET WHERE ts < '1970-01-01T04'");
            final long[] sTs = new long[21_501];
            final int[] sV = new int[21_501];
            final String[] sTag = new String[21_501];
            for (int j = 0; j < 21_501; j++) {
                final int y = j + 1;
                sTs[j] = j * 1_000_000L;
                sV[j] = y % 7;
                sTag[j] = Integer.toString(y % 5);
            }
            final long[][] bindings = {{0}, {12}, {1}};
            final String[] bindExpected = new String[bindings.length];
            for (int b = 0; b < bindings.length; b++) {
                final long prec = bindings[b][0] * 1_000_000L;
                final StringSink sb = new StringSink();
                sb.put("id\tc\tt\tv\n");
                for (int i = 0; i < 2_150; i++) {
                    final int id = i + 1;
                    final int radius = id % 3;
                    final long mTs = i * 10_000_000L;
                    final long[] cnt = {0}, sum = {0};
                    final int[] lastJ = {-1};
                    windowJoinForMaster(sTs, mTs - prec, mTs + radius * 1_000_000L, true, j -> sV[j] > radius, j -> {
                        cnt[0]++;
                        sum[0] += sV[j];
                        lastJ[0] = j;
                    });
                    sb.put(id).put('\t').put(cnt[0]).put('\t')
                            .put(lastJ[0] >= 0 ? sTag[lastJ[0]] : "").put('\t')
                            .put(cnt[0] > 0 ? Long.toString(sum[0]) : "null").put('\n');
                }
                bindExpected[b] = sb.toString();
            }
            assertBatchBindings("SELECT m.id, count() c, last(s.tag) t, sum(s.v) v FROM m WINDOW JOIN s "
                            + "ON (s.v > m.radius) RANGE BETWEEN $1 seconds PRECEDING AND m.radius seconds FOLLOWING INCLUDE PREVAILING",
                    bindings, bindExpected);
            final StringSink exp2 = new StringSink();
            exp2.put("ts\ttag\tc\n");
            for (int i = 0; i < 2_150; i++) {
                final long mTs = i * 10_000_000L;
                final int[] firstJ = {-1};
                windowJoinForMaster(sTs, mTs - 2_000_000L, mTs, true, j -> true, j -> {
                    if (firstJ[0] < 0) {
                        firstJ[0] = j;
                    }
                });
                exp2.put(formatMicros(mTs)).put('\t').put(firstJ[0] >= 0 ? sTag[firstJ[0]] : "").put("\t0\n");
            }
            assertBatch("SELECT m.ts, first(q.tag) tag, count(r.v) c FROM m "
                    + "WINDOW JOIN s q RANGE BETWEEN 2 seconds PRECEDING AND CURRENT ROW INCLUDE PREVAILING "
                    + "WINDOW JOIN s r ON (1 = 0) RANGE BETWEEN CURRENT ROW AND 1 second FOLLOWING EXCLUDE PREVAILING", exp2.toString(), "ts");
        });
    }

    @Test
    public void testWindowJoinCancellationReusesFactory() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE m (id INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("INSERT INTO m VALUES (0, '1970-01-01T00:00:00.020000Z')");
            execute("CREATE TABLE s AS (SELECT x v, timestamp_sequence(0, 1) ts FROM long_sequence(40_000)) TIMESTAMP(ts) PARTITION BY DAY");
            final String sql = "SELECT count() c FROM m WINDOW JOIN s ON (s.v > m.id) "
                    + "RANGE BETWEEN 10_000 PRECEDING AND CURRENT ROW EXCLUDE PREVAILING";
            final SqlExecutionCircuitBreaker breaker = sqlExecutionContext.getCircuitBreaker();
            final SqlExecutionContextImpl context = (SqlExecutionContextImpl) sqlExecutionContext;
            final TripAtCheckCircuitBreaker tripping = new TripAtCheckCircuitBreaker(breaker, 1);
            final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            try (RecordCursorFactory factory = select(sql)) {
                int cancellations = 0;
                for (boolean isCancelled = true; isCancelled; ) {
                    tripping.arm(cancellations + 1);
                    context.with(tripping);
                    try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                        Assert.assertTrue(cursor.hasNext());
                        Assert.assertEquals(10_001, cursor.getRecord().getLong(0));
                        Assert.assertFalse(cursor.hasNext());
                        isCancelled = false;
                    } catch (CairoException e) {
                        Assert.assertTrue(e.isInterruption());
                        cancellations++;
                    }
                    context.with(breaker);
                    assertFactory("c\n10001\n", factory);
                }
                // the join reads its window, and the pairs of that, in batches with a check for each
                final int batches = 10_001 / BatchRuntime.BATCH_ROW_COUNT;
                Assert.assertTrue("cancellations: " + cancellations, cancellations > 2 * batches);
            } finally {
                ((SqlExecutionContextImpl) sqlExecutionContext).with(breaker);
                sqlExecutionContext.setQueryEngine(previousEngine);
            }
        });
    }

    @Test
    public void testWindowJoinDeliversRowsBeforeAggregateOverflow() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE m (ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("INSERT INTO m VALUES (1), (2), (3), (4), (5)");
            execute("CREATE TABLE s (v DECIMAL(76,0), ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            final String max = "9".repeat(76);
            execute("INSERT INTO s VALUES ('" + max + "', 5), ('" + max + "', 5)");
            final String sql = "SELECT count() c, sum(s.v) v FROM m WINDOW JOIN s "
                    + "RANGE BETWEEN CURRENT ROW AND CURRENT ROW EXCLUDE PREVAILING";
            assertBatch(sql + " LIMIT 4", "c\tv\n0\t\n0\t\n0\t\n0\t\n", null);
            final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            try (RecordCursorFactory factory = select(sql)) {
                for (int execution = 0; execution < 2; execution++) {
                    try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                        for (int row = 0; row < 4; row++) {
                            Assert.assertTrue(cursor.hasNext());
                            Assert.assertEquals(0, cursor.getRecord().getLong(0));
                        }
                        // the sum of the fifth window fails as its cell is read, as legacy's does: its count reads
                        Assert.assertTrue(cursor.hasNext());
                        Assert.assertEquals(2, cursor.getRecord().getLong(0));
                        try {
                            cursor.getRecord().getDecimal256(1, new Decimal256());
                            Assert.fail("expected overflow in the fifth window");
                        } catch (CairoException e) {
                            TestUtils.assertEquals("sum aggregation failed: an overflow occurred", e.getFlyweightMessage());
                        }
                        Assert.assertFalse(cursor.hasNext());
                    }
                }
            } finally {
                sqlExecutionContext.setQueryEngine(previousEngine);
            }
        });
    }

    @Test
    public void testWindowJoinExplain() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE m (id INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE s (v INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            // the drivers read the rows of their windows, and those that prevail in them, in the table
            assertExplain("SELECT m.id, count() c, sum(s.v) v FROM m WINDOW JOIN s RANGE BETWEEN 2 seconds PRECEDING AND CURRENT ROW INCLUDE PREVAILING", """
                    -----------------------------------------
                    | Id | Operation      | Table | Workers |
                    -----------------------------------------
                    |  0 | Projection     |       |       1 |
                    |  1 | └─Window Join  |       |       1 |
                    |  2 |   ├─Table Scan | m     |       1 |
                    |  3 |   └─Table Scan | s     |       1 |
                    -----------------------------------------
                    
                      0 - columns: [id, c, v]
                      1 - range: between 2s preceding and current row
                          prevailing: include
                          values: [count() AS c, sum(v) AS v]
                    """, 3);
            // the row that prevails is the latest one that passes the filter, which reads both sides
            assertExplain("SELECT m.id, count() c FROM m WINDOW JOIN s ON (s.v > m.id) "
                    + "RANGE BETWEEN 2 seconds PRECEDING AND CURRENT ROW INCLUDE PREVAILING", """
                    -----------------------------------------
                    | Id | Operation      | Table | Workers |
                    -----------------------------------------
                    |  0 | Projection     |       |       1 |
                    |* 1 | └─Window Join  |       |       1 |
                    |  2 |   ├─Table Scan | m     |       1 |
                    |  3 |   └─Table Scan | s     |       1 |
                    -----------------------------------------
                    
                      0 - columns: [id, c]
                      1 - range: between 2s preceding and current row
                          prevailing: include
                          filter: v > id
                          values: [count() AS c]
                    """, 3);
            // a filter that is not the same when it runs again decides each pair once, over collected rows
            assertExplain("SELECT m.id, count() c FROM m WINDOW JOIN s ON (s.v > m.id AND rnd_boolean()) "
                    + "RANGE BETWEEN 2 seconds PRECEDING AND CURRENT ROW INCLUDE PREVAILING", """
                    --------------------------------------------
                    | Id | Operation         | Table | Workers |
                    --------------------------------------------
                    |  0 | Projection        |       |       1 |
                    |* 1 | └─Window Join     |       |       1 |
                    |  2 |   ├─Table Scan    | m     |       1 |
                    |  3 |   └─Ordered Build |       |       1 |
                    |  4 |     └─Table Scan  | s     |       1 |
                    --------------------------------------------
                    
                      0 - columns: [id, c]
                      1 - range: between 2s preceding and current row
                          prevailing: include
                          filter: v > id AND rnd_boolean()
                          values: [count() AS c]
                    """);
        });
    }

    @Test
    public void testWindowJoinIndexesKeysAcrossOverlappingWindows() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE s AS (SELECT (x % 128)::SYMBOL k, x v, timestamp_sequence(1, 1) ts "
                    + "FROM long_sequence(16384)) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE m AS (SELECT (x % 128)::SYMBOL k, 8192 radius, timestamp_sequence(8193, 1) ts "
                    + "FROM long_sequence(256)) TIMESTAMP(ts) PARTITION BY DAY");
            // the equality keys the windows wherever it stands among the conjuncts, and under bounds of the row
            for (String windows : new String[]{
                    "(m.k = s.k AND s.v > 0) RANGE BETWEEN 8192 PRECEDING",
                    "(s.v > 0 AND m.k = s.k) RANGE BETWEEN 8192 PRECEDING",
                    "(s.v > 0 AND s.v < 1_000_000 AND s.k = m.k) RANGE BETWEEN m.radius PRECEDING"
            }) {
                assertWindowKeysIndexed("SELECT first(s.v) f, last(s.v) l, count() c FROM m WINDOW JOIN s ON " + windows
                        + " AND CURRENT ROW EXCLUDE PREVAILING");
            }
        });
    }

    @Test
    public void testWindowJoinKernelCellErrorsFailLikeLegacy() throws Exception {
        // an argument that fails at a slave row fails the window that reads the row, after the windows before it came
        // out, and a filter that fails first at an earlier row fails it with the filter's error, as legacy reads the
        // filter of a row before the arguments
        assertMemoryLeak(() -> {
            createWindowJoinKernelTables();
            final String failsAt1000 = "CASE WHEN s.id = 1_000 THEN 'x' ELSE '1' END::INT";
            final String failsAt500 = "CASE WHEN s.id = 500 THEN 'y' ELSE '1' END::INT";
            // rows 995 and 996 first meet in the window of the master row at 100 seconds
            final String failsAt995 = "CASE WHEN s.id = 995 THEN 'x' ELSE '1' END::INT";
            final String failsAt996 = "CASE WHEN s.id = 996 THEN 'y' ELSE '1' END::INT";
            final String window = " RANGE BETWEEN 3 seconds PRECEDING AND CURRENT ROW INCLUDE PREVAILING";
            for (String[] failure : new String[][]{
                    {"SELECT m.id, count() c, sum(" + failsAt1000 + ") v FROM wm m WINDOW JOIN ws s" + window, "x"},
                    {"SELECT m.id, sum(" + failsAt1000 + ") v FROM wm m WINDOW JOIN ws s ON (" + failsAt500 + " > 0)" + window, "y"},
                    {"SELECT m.id, sum(" + failsAt500 + ") v FROM wm m WINDOW JOIN ws s ON (" + failsAt1000 + " > 0)" + window, "y"},
                    {"SELECT m.id, sum(" + failsAt995 + ") v FROM wm m WINDOW JOIN ws s ON (" + failsAt996 + " > 0)" + window, "x"},
                    {"SELECT m.id, sum(" + failsAt1000 + ") v FROM wm m WINDOW JOIN ws s ON (m.k = s.k)" + window, "x"}
            }) {
                assertBatchFails(failure[0], failure[1]);
                Assert.assertEquals(failure[0], 0, aggregateKernelLegacyCalls(failure[0]));
            }
        });
    }

    @Test
    public void testWindowJoinKernelComputedSymbolTablesFollowTheCursor() throws Exception {
        setProperty(PropertyKey.CAIRO_SQL_PAGE_FRAME_MAX_ROWS, 512);
        runParallel(4, (engine, compiler, context) -> {
            engine.execute("CREATE TABLE wm AS (SELECT x id, x::TIMESTAMP ts FROM long_sequence(9000)) TIMESTAMP(ts) PARTITION BY DAY", context);
            engine.execute("CREATE TABLE ws AS (SELECT x * 2 id, (x * 2)::TIMESTAMP ts FROM long_sequence(4500)) TIMESTAMP(ts) PARTITION BY DAY", context);
            context.setQueryEngine(QueryEngine.BATCH);
            final String window = " FROM wm m WINDOW JOIN ws s RANGE BETWEEN CURRENT ROW AND CURRENT ROW EXCLUDE PREVAILING";
            // The computed argument interns new keys while the join runs. Both a table acquired before the first row
            // and the dictionary published with each batch must resolve them, including after a reopened execution.
            for (String extra : new String[]{"", ", sum(m.id + s.id + timestamp_sequence(0, 1)::LONG)"}) {
                context.getBindVariableService().setStr(0, "!");
                final String sql = "SELECT m.id, first((s.id::VARCHAR || $1)::SYMBOL) label, first('fixed'::SYMBOL) fixed, last(NULL::SYMBOL) missing"
                        + extra + window;
                final AtomicInteger legacy = countLegacyAggregateCalls(engine.getBatchTestHooks());
                try (RecordCursorFactory factory = compiler.compile(sql, context).getRecordCursorFactory()) {
                    Assert.assertFalse(factory.getMetadata().isSymbolTableStatic(1));
                    for (String suffix : new String[]{"!", "?"}) {
                        context.getBindVariableService().setStr(0, suffix);
                        try (RecordCursor cursor = factory.getCursor(context)) {
                            final SymbolTable held = cursor.newSymbolTable(1);
                            try {
                                long rows = 0;
                                final Record record = cursor.getRecord();
                                while (cursor.hasNext()) {
                                    final long id = record.getLong(0);
                                    final String expected = id % 2 == 0 ? id + suffix : null;
                                    final int key = record.getInt(1);
                                    TestUtils.assertEquals(expected, record.getSymA(1));
                                    TestUtils.assertEquals(expected, held.valueOf(key));
                                    TestUtils.assertEquals(expected, cursor.getSymbolTable(1).valueBOf(key));
                                    TestUtils.assertEquals(id % 2 == 0 ? "fixed" : null, record.getSymA(2));
                                    Assert.assertNull(record.getSymA(3));
                                    rows++;
                                }
                                Assert.assertEquals(9000, rows);
                            } finally {
                                Misc.freeIfCloseable(held);
                            }
                        }
                    }
                    Assert.assertEquals(sql, 0, legacy.get());
                } finally {
                    engine.getBatchTestHooks().setCompileObserver(null);
                }
            }
        });
    }

    @Test
    public void testWindowJoinKernelComputesWideArgumentsOncePerSlaveRow() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE wm AS (SELECT 4096::TIMESTAMP ts FROM long_sequence(1)) TIMESTAMP(ts)");
            execute("CREATE TABLE ws AS (SELECT x id, x::TIMESTAMP ts FROM long_sequence(4096)) TIMESTAMP(ts)");
            final String sql = "SELECT max(rpad(s.id::VARCHAR, 4096, 'p')) m, count() c FROM wm m WINDOW JOIN ws s "
                    + "RANGE BETWEEN 4096 PRECEDING AND CURRENT ROW EXCLUDE PREVAILING";
            Assert.assertEquals(sql, 0, aggregateKernelLegacyCalls(sql));
            try (SqlCompiler compiler = engine.getSqlCompiler()) {
                // the join keeps the 4 KiB that it computes for each of the 4,096 rows
                assertBatchMemoryFloorAt(compiler, sqlExecutionContext, sql, "m\tc\n9" + "p".repeat(4095) + "\t4096\n", 6 * 4096 * 4096);
            }
        });
    }

    @Test
    public void testWindowJoinKernelGroupingCallsRequireGroupingSets() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE w AS (SELECT x id, x::TIMESTAMP ts FROM long_sequence(5)) TIMESTAMP(ts)");
            final String expectedRollup = """
                    k\tg\tcount
                    null\t1\t5
                    1\t0\t1
                    2\t0\t1
                    3\t0\t1
                    4\t0\t1
                    5\t0\t1
                    """;
            for (String name : new String[]{"grouping", "grouping_id"}) {
                // A grouping function reads the grouping-set mask. The key may have been projected by a fallible cast.
                final String grouped = "SELECT k, " + name + "(k) g, count() FROM (SELECT id::VARCHAR::LONG k FROM w) GROUP BY ROLLUP(k)";
                assertBatchUnordered(grouped, expectedRollup);
                Assert.assertEquals(grouped, 0, aggregateKernelLegacyCalls(grouped));
                // A WINDOW JOIN has no grouping sets. The binder rejects both functions at their call sites.
                final String sql = "SELECT m.id, " + name + "(s.id) FROM w m WINDOW JOIN w s RANGE BETWEEN 5 PRECEDING AND CURRENT ROW";
                final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
                sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
                try {
                    final SqlException e = Assert.assertThrows(SqlException.class, () -> Misc.free(select(sql)));
                    Assert.assertEquals(sql.indexOf(name), e.getPosition());
                    TestUtils.assertEquals("GROUPING() / GROUPING_ID() can only be used with GROUPING SETS, ROLLUP, or CUBE", e.getFlyweightMessage());
                } finally {
                    sqlExecutionContext.setQueryEngine(previousEngine);
                }
            }
        });
    }

    @Test
    public void testWindowJoinKernelIsOrderedStopsReadingAtTheFirstDecrease() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE waiting (ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("CREATE TABLE wm AS (SELECT x id, x::TIMESTAMP ts FROM long_sequence(3)) TIMESTAMP(ts)");
            execute("CREATE TABLE ws AS (SELECT x id, (10 - x)::INT::IPv4 ip, x::TIMESTAMP ts FROM long_sequence(5)) TIMESTAMP(ts)");
            final String window = " FROM wm m WINDOW JOIN ws s RANGE BETWEEN 5 PRECEDING AND 5 FOLLOWING EXCLUDE PREVAILING";
            final String value = "CASE WHEN s.id = 1 THEN '2' WHEN s.id = 2 THEN '1' ELSE 'x' END::LONG";
            final String ordered = "SELECT m.id, isOrdered(" + value + "), isOrdered(s.ip)" + window;
            assertBatch(ordered, """
                    id\tisOrdered\tisOrdered1
                    1\tfalse\tfalse
                    2\tfalse\tfalse
                    3\tfalse\tfalse
                    """, null);
            Assert.assertEquals(ordered, 0, aggregateKernelLegacyCalls(ordered));
            final String sampleOrdered = "SELECT ts, isOrdered(" + value.replace("s.id", "id") + ") FROM ws SAMPLE BY 10U ALIGN TO FIRST OBSERVATION";
            assertBatch(sampleOrdered, """
                    ts\tisOrdered
                    1970-01-01T00:00:00.000001Z\tfalse
                    """, "ts");
            Assert.assertEquals(sampleOrdered, 0, aggregateKernelLegacyCalls(sampleOrdered));
            final String fail = ordered.replace("THEN '2'", "THEN '1'");
            assertBatchFails(fail, "x");
            Assert.assertEquals(0, aggregateKernelLegacyCalls(fail));
            // BATCH computes the argument of all five rows of a window, so that it can wait for one behind the
            // decrease, as in the second query, which changes no result.
            final String waiting = "SELECT m.id, isOrdered(CASE WHEN test_latched_counter() AND (s.id <> 2 OR wait_wal_table('waiting')) "
                    + "THEN -s.id END), count()" + window;
            final String expectedWait = """
                    id\tisOrdered\tcount
                    1\tfalse\t5
                    2\tfalse\t5
                    3\tfalse\t5
                    """;
            assertBatchWaitSuspends(1, -1, new String[]{expectedWait, expectedWait}, false, waiting, waiting.replace("s.id <> 2", "s.id <> 4"));
        });
    }

    @Test
    public void testWindowJoinKernelMasksSlaveAggregateFilters() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE wm (id LONG, ts TIMESTAMP) TIMESTAMP(ts)");
            execute("CREATE TABLE ws (id LONG, v LONG, ts TIMESTAMP) TIMESTAMP(ts)");
            execute("INSERT INTO wm VALUES (1, 5), (2, 10), (3, 11)");
            execute("INSERT INTO ws VALUES (1, 21, 8), (2, null, 9), (3, 6, 10), (4, 7, 15)");
            final String window = " FROM wm m WINDOW JOIN ws s RANGE BETWEEN 2 PRECEDING AND CURRENT ROW EXCLUDE PREVAILING";
            final String keeps = " FILTER (WHERE s.id > 1)";
            final String rejects = " FILTER (WHERE s.id < 0)";
            final String query = "SELECT m.id, count()" + keeps + " n, count(s.v)" + keeps + " nv, sum(s.v)" + keeps + " total, "
                    + "avg(s.v)" + keeps + " mean, min(s.v)" + rejects + " smallest, max(s.v)" + keeps + " largest, "
                    + "count_distinct(s.v)" + keeps + " vals" + window;
            assertBatch(query, """
                    id\tn\tnv\ttotal\tmean\tsmallest\tlargest\tvals
                    1\t0\t0\tnull\tnull\tnull\tnull\t0
                    2\t2\t1\t6\t6.0\tnull\t6\t1
                    3\t2\t1\t6\t6.0\tnull\t6\t1
                    """, null);
            Assert.assertEquals(query, 0, aggregateKernelLegacyCalls(query));
            final String correlated = "SELECT m.id, sum(s.v) FILTER (WHERE s.id >= m.id) total" + window;
            assertBatch(correlated, """
                    id\ttotal
                    1\tnull
                    2\t6
                    3\t6
                    """, null);
            Assert.assertEquals(correlated, 0, aggregateKernelLegacyCalls(correlated));

            final String outOfRange = "CASE WHEN s.id = 4 THEN 'z' ELSE '1' END::LONG";
            final String selected = "CASE WHEN s.id = 3 THEN 'y' ELSE '1' END::LONG";
            final String outOfRangeSql = "SELECT m.id, count() FILTER (WHERE " + outOfRange + " = 1) n" + window;
            assertBatch(outOfRangeSql, """
                    id\tn
                    1\t0
                    2\t3
                    3\t2
                    """, null);
            Assert.assertEquals(outOfRangeSql, 0, aggregateKernelLegacyCalls(outOfRangeSql));
            final String selectedSql = "SELECT m.id, sum(" + selected + ") FILTER (WHERE s.id < 3) total" + window;
            assertBatch(selectedSql, """
                    id\ttotal
                    1\tnull
                    2\t2
                    3\t1
                    """, null);
            Assert.assertEquals(selectedSql, 0, aggregateKernelLegacyCalls(selectedSql));
            final String fails = "SELECT m.id, count() FILTER (WHERE " + selected + " = 1) n" + window;
            assertBatchFails(fails, "y");
            Assert.assertEquals(fails, 0, aggregateKernelLegacyCalls(fails));
        });
    }

    @Test
    public void testWindowJoinKernelMasterArgumentsUseTheCurrentRow() throws Exception {
        assertMemoryLeak(() -> {
            createWindowJoinKernelTables();
            final TableData wm = loadTable("wm");
            final TableData ws = loadTable("ws");
            final int wmId = wm.col("id");
            final int wmK = wm.col("k");
            final int wsId = ws.col("id");
            final int wsK = ws.col("k");
            final int wsI = ws.col("i");
            final int wsSt = ws.col("st");
            final String calls = "sum(m.id * s.i) total, first(s.st || m.k) label, last(m.k) symbol, count() n";
            final String[] queries = {
                    "SELECT m.id, " + calls + " FROM wm m WINDOW JOIN ws s RANGE BETWEEN 10 seconds PRECEDING AND CURRENT ROW EXCLUDE PREVAILING",
                    "SELECT m.id, " + calls + " FROM (SELECT * FROM wm WHERE id % 7 < 3) m WINDOW JOIN ws s ON (m.k = s.k) "
                            + "RANGE BETWEEN 2 seconds PRECEDING AND CURRENT ROW INCLUDE PREVAILING",
                    "SELECT m.id, " + calls + " FROM wm m WINDOW JOIN ws s ON (s.id < 3) "
                            + "RANGE BETWEEN 2 seconds PRECEDING AND CURRENT ROW EXCLUDE PREVAILING"
            };
            final TableData[] masters = {wm, wm.filter(i -> wm.longVals[i][wmId] % 7L < 3L), wm};
            final long[] precs = {10_000_000L, 2_000_000L, 2_000_000L};
            final boolean[] prevs = {false, true, false};
            for (int q = 0; q < queries.length; q++) {
                final TableData m = masters[q];
                final int qi = q;
                final StringSink expected = new StringSink();
                expected.put("id\ttotal\tlabel\tsymbol\tn\n");
                for (int i = 0; i < m.rowCount; i++) {
                    final int mi = i;
                    final long mId = m.longVals[i][wmId];
                    final Object mk = m.key(i, wmK);
                    final long[] total = {0}, cnt = {0};
                    final int[] firstJ = {-1};
                    windowJoinForMaster(ws.ts, m.ts[i] - precs[q], m.ts[i], prevs[q],
                            j -> switch (qi) {
                                case 1 -> Objects.equals(mk, ws.key(j, wsK));
                                case 2 -> ws.longVals[j][wsId] < 3L;
                                default -> true;
                            },
                            j -> {
                                cnt[0]++;
                                total[0] += mId * ws.longVals[j][wsI];
                                if (firstJ[0] < 0) {
                                    firstJ[0] = j;
                                }
                            });
                    final String mKeyText = m.cells[mi][wmK];
                    final String label = firstJ[0] < 0 ? "" : (ws.isNull[firstJ[0]][wsSt] ? "" : ws.cells[firstJ[0]][wsSt]) + mKeyText;
                    expected.put(mId).put('\t')
                            .put(cnt[0] > 0 ? Long.toString(total[0]) : "null").put('\t')
                            .put(label).put('\t')
                            .put(cnt[0] > 0 ? mKeyText : "").put('\t')
                            .put(cnt[0]).put('\n');
                }
                assertBatch(queries[q], expected.toString(), null);
                Assert.assertEquals(queries[q], 0, aggregateKernelLegacyCalls(queries[q]));
            }
            final String fail = "SELECT m.id, sum(s.i * (CASE WHEN m.id = 11 THEN 'x' ELSE '2' END)::INT) v "
                    + "FROM wm m WINDOW JOIN ws s RANGE BETWEEN 2 seconds PRECEDING AND CURRENT ROW EXCLUDE PREVAILING";
            assertBatchFails(fail, "x");
            Assert.assertEquals(0, aggregateKernelLegacyCalls(fail));
        });
    }

    @Test
    public void testWindowJoinKernelResumesRowArgumentsAcrossWindows() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE waiting (ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("CREATE TABLE wm AS (SELECT x id, x::TIMESTAMP ts FROM long_sequence(6)) TIMESTAMP(ts)");
            execute("CREATE TABLE ws AS (SELECT x id, ('k' || x)::SYMBOL k, x::TIMESTAMP ts FROM long_sequence(9)) TIMESTAMP(ts)");
            final String window = " FROM wm m WINDOW JOIN ws s RANGE BETWEEN 2 PRECEDING AND 2 FOLLOWING EXCLUDE PREVAILING";
            // A sequence continues across overlapping windows, for each of their rows.
            final StringSink seqExpected = new StringSink();
            seqExpected.put("id\tsum\tlast\n");
            long seq = 0;
            for (int m = 1; m <= 6; m++) {
                final int lo = Math.max(1, m - 2);
                final int hi = Math.min(9, m + 2);
                long sum = 0;
                for (int s = lo; s <= hi; s++) {
                    sum += (seq++) + m + s;
                }
                seqExpected.put(m).put('\t').put(sum).put("\tk").put(hi).put('\n');
            }
            assertBatch("SELECT m.id, sum(timestamp_sequence(0, 1)::LONG + m.id + s.id), last(s.k)" + window, seqExpected.toString(), null);
            // BATCH computes a volatile argument once for each row of each window, whichever of the
            // values the call reads, so that it goes on by the rows of the windows: 3, 4, 5, 5 and 5.
            final String first = "SELECT m.id, first(timestamp_sequence(20, 1)::LONG) f, last(s.k) l" + window;
            assertBatch(first, """
                    id\tf\tl
                    1\t20\tk3
                    2\t23\tk4
                    3\t27\tk5
                    4\t32\tk6
                    5\t37\tk7
                    6\t42\tk8
                    """, null);

            // The second row of the first window waits after count() and the first random draw. Resuming keeps the
            // earlier row, the preceding calls, and the volatile operand evaluated before the wait.
            final String calls = "SELECT m.id, count(), sum(rnd_int(1, 100, 0) + s.id), "
                    + "sum(CASE WHEN test_latched_counter() AND (m.id <> 1 OR s.id <> 2 OR wait_wal_table('waiting')) "
                    + "THEN rnd_int(1, 100, 0) + s.id END)";
            final String unfiltered = calls + window;
            final String filtered = calls + window.replace(" RANGE", " ON (test_latched_counter() AND s.id >= m.id) RANGE");
            // A computed SYMBOL result keeps the dictionary of its argument across the wait.
            final String computedSymbol = unfiltered.replace("count(),", "first((s.k || '!')::SYMBOL), count(),");
            // corr() reads its arguments in order. arg_max() reads the ordering key before the value it selects.
            // Each wait leaves one completed sibling and a later random draw that detects a repeated evaluation.
            final String secondWaits = "SELECT m.id, corr((s.id + rnd_int(1, 100, 0))::DOUBLE, "
                    + "CASE WHEN m.id <> 1 OR s.id <> 2 OR wait_wal_table('waiting') THEN s.id::DOUBLE END), "
                    + "sum(s.id + rnd_int(1, 100, 0))" + window;
            final String firstWaits = "SELECT m.id, arg_max(CASE WHEN m.id <> 1 OR s.id <> 2 OR wait_wal_table('waiting') "
                    + "THEN s.id END, rnd_int(1000, 2000, 0) + 5000 * s.id), sum(s.id + rnd_int(1, 100, 0))" + window;
            final String timestampWaits = "SELECT m.id, arg_max(CASE WHEN test_latched_counter() AND (m.id <> 1 OR s.id <> 2"
                    + " OR wait_wal_table('waiting')) THEN (s.id::TIMESTAMP_NS)::STRING END, to_uuid(0L,s.id))" + window;
            final StringSink expUnfiltered = new StringSink();
            expUnfiltered.put("id\tcount\tsum\tsum1\n");
            final StringSink expComputedSymbol = new StringSink();
            expComputedSymbol.put("id\tfirst\tcount\tsum\tsum1\n");
            Rnd rnd = new Rnd(1, 2);
            for (int m = 1; m <= 6; m++) {
                final int lo = Math.max(1, m - 2);
                final int hi = Math.min(9, m + 2);
                long cnt = 0, s1 = 0, s2 = 0;
                for (int s = lo; s <= hi; s++) {
                    cnt++;
                    s1 += rndRangeInt(rnd, 1, 100) + s;
                    s2 += rndRangeInt(rnd, 1, 100) + s;
                }
                expUnfiltered.put(m).put('\t').put(cnt).put('\t').put(s1).put('\t').put(s2).put('\n');
                expComputedSymbol.put(m).put("\tk").put(lo).put("!\t").put(cnt).put('\t').put(s1).put('\t').put(s2).put('\n');
            }
            final StringSink expFiltered = new StringSink();
            expFiltered.put("id\tcount\tsum\tsum1\n");
            rnd = new Rnd(1, 2);
            for (int m = 1; m <= 6; m++) {
                final int hi = Math.min(9, m + 2);
                long cnt = 0, s1 = 0, s2 = 0;
                for (int s = m; s <= hi; s++) {
                    cnt++;
                    s1 += rndRangeInt(rnd, 1, 100) + s;
                    s2 += rndRangeInt(rnd, 1, 100) + s;
                }
                expFiltered.put(m).put('\t').put(cnt).put('\t').put(s1).put('\t').put(s2).put('\n');
            }
            final StringSink expSecondWaits = new StringSink();
            expSecondWaits.put("id\tcorr\tsum\n");
            rnd = new Rnd(1, 2);
            for (int m = 1; m <= 6; m++) {
                final int lo = Math.max(1, m - 2);
                final int hi = Math.min(9, m + 2);
                double meanY = 0, sumY = 0, meanX = 0, sumX = 0, sumXY = 0;
                long cnt = 0, sum = 0;
                for (int s = lo; s <= hi; s++) {
                    final double y = s + rndRangeInt(rnd, 1, 100);
                    final double x = s;
                    sum += s + rndRangeInt(rnd, 1, 100);
                    cnt++;
                    final double oldMeanY = meanY;
                    final double oldMeanX = meanX;
                    meanY += (y - meanY) / cnt;
                    meanX += (x - meanX) / cnt;
                    sumY += (y - oldMeanY) * (y - meanY);
                    sumX += (x - oldMeanX) * (x - meanX);
                    sumXY += (y - oldMeanY) * (x - meanX);
                }
                expSecondWaits.put(m).put('\t').put(formatDouble(Numbers.corrFromSums(sumXY, sumY, sumX))).put('\t').put(sum).put('\n');
            }
            final StringSink expFirstWaits = new StringSink();
            expFirstWaits.put("id\targ_max\tsum\n");
            rnd = new Rnd(1, 2);
            for (int m = 1; m <= 6; m++) {
                final int lo = Math.max(1, m - 2);
                final int hi = Math.min(9, m + 2);
                long sum = 0;
                for (int s = lo; s <= hi; s++) {
                    rndRangeInt(rnd, 1000, 2000);
                    sum += s + rndRangeInt(rnd, 1, 100);
                }
                expFirstWaits.put(m).put('\t').put(hi).put('\t').put(sum).put('\n');
            }
            final StringSink expTimestampWaits = new StringSink();
            expTimestampWaits.put("id\targ_max\n");
            for (int m = 1; m <= 6; m++) {
                final int hi = Math.min(9, m + 2);
                expTimestampWaits.put(m).put('\t').put(formatNanos(hi)).put('\n');
            }
            assertBatchWaitSuspends(1, -1, new String[]{
                    expUnfiltered.toString(),
                    expFiltered.toString(),
                    expComputedSymbol.toString(),
                    expFirstWaits.toString(),
                    expTimestampWaits.toString()
            }, false, unfiltered, filtered, computedSymbol, firstWaits, timestampWaits);
            assertBatchWaitSuspends(1, -1, new String[]{expSecondWaits.toString()}, true, secondWaits);
        });
    }

    @Test
    public void testWindowJoinKernelRunsNoLegacyAggregate() throws Exception {
        // a WINDOW JOIN step whose every call has a kernel and reads the slave rows alone reduces each window on kernels and
        // returns legacy's rows: with and without the prevailing row, with a filter and a key, over empty windows and
        // windows that span the batches of the slave rows, with computed, fallible, some-row and variable-size arguments
        assertMemoryLeak(() -> {
            createWindowJoinKernelTables();
            // one GEOHASH of each width of storage, and a row without any
            execute("CREATE TABLE wg AS (SELECT rnd_symbol('a', 'b', 'c') k, rnd_geohash(5) g1, rnd_geohash(10) g2, rnd_geohash(20) g4, rnd_geohash(40) g8, "
                    + "(x * 1_000_000)::TIMESTAMP ts FROM long_sequence(6_000)) TIMESTAMP(ts) PARTITION BY HOUR");
            execute("INSERT INTO wg (k, ts) VALUES ('a', 1_500_000)");
            final TableData wm = loadTable("wm");
            final TableData ws = loadTable("ws");
            final TableData wg = loadTable("wg");
            final int wmId = wm.col("id");
            final int wmK = wm.col("k");
            final int wsK = ws.col("k");
            final int wsV = ws.col("v");
            final int wsD = ws.col("d");
            final int wsI = ws.col("i");
            final int wsSt = ws.col("st");
            final int wgK = wg.col("k");
            final int wg1 = wg.col("g1");
            final int wg2 = wg.col("g2");
            final int wg4 = wg.col("g4");
            final int wg8 = wg.col("g8");
            final String calls = """
                    count() c, sum(s.v) sv, avg(s.d) a, min(s.i) mi, max(s.d) ma, first(s.v) f, last(s.d) l, ksum(s.d) ks, sum(s.v * 2) s2,
                    count_distinct(s.i) cd, string_agg(s.st, ',') sa, approx_percentile(s.i::DOUBLE, 0.5) p, first((s.v % 100)::DECIMAL(2, 0)) fd""";
            final String geohashes = "first(s.g1) f1, last(s.g2) l2, first_not_null(s.g4) f4, last_not_null(s.g8) l8, last(s.g1) l1, first(s.g8) f8";
            final String[] callsQueries = {
                    "SELECT m.id, " + calls + " FROM wm m WINDOW JOIN ws s RANGE BETWEEN 10 seconds PRECEDING AND CURRENT ROW EXCLUDE PREVAILING",
                    "SELECT m.id, " + calls + " FROM wm m WINDOW JOIN ws s RANGE BETWEEN 1 second PRECEDING AND 1 second FOLLOWING INCLUDE PREVAILING",
                    "SELECT m.id, " + calls + " FROM wm m WINDOW JOIN ws s ON (s.i > 40) RANGE BETWEEN 3 seconds PRECEDING AND CURRENT ROW INCLUDE PREVAILING",
                    "SELECT m.id, " + calls + " FROM wm m WINDOW JOIN ws s ON (m.k = s.k) RANGE BETWEEN 5 seconds PRECEDING AND CURRENT ROW INCLUDE PREVAILING",
                    "SELECT m.id, " + calls + " FROM wm m WINDOW JOIN ws s ON (m.k = s.k AND s.i % 3 = 0) RANGE BETWEEN 5 seconds PRECEDING AND CURRENT ROW EXCLUDE PREVAILING"
            };
            final long[] callsPrec = {10_000_000L, 1_000_000L, 3_000_000L, 5_000_000L, 5_000_000L};
            final long[] callsFoll = {0L, 1_000_000L, 0L, 0L, 0L};
            final boolean[] callsPrev = {false, true, true, true, false};
            final DoubleHistogram hist = new DoubleHistogram(1000, 1);
            hist.setAutoResize(true);
            final IntHashSet distinctI = new IntHashSet();
            final StringSink saBuf = new StringSink();
            for (int q = 0; q < callsQueries.length; q++) {
                final int qi = q;
                final StringSink expected = new StringSink();
                expected.put("id\tc\tsv\ta\tmi\tma\tf\tl\tks\ts2\tcd\tsa\tp\tfd\n");
                for (int i = 0; i < wm.rowCount; i++) {
                    final Object mk = wm.key(i, wmK);
                    final long[] cnt = {0}, sv = {0}, s2 = {0}, dCnt = {0};
                    final boolean[] hasSv = {false}, hasS2 = {false}, hasMinI = {false}, hasMaxD = {false}, hasSa = {false};
                    final int[] minI = {0}, firstJ = {-1}, lastJ = {-1};
                    final double[] dSum = {0}, maxD = {0}, kSum = {0}, kComp = {0};
                    distinctI.clear();
                    hist.reset();
                    saBuf.clear();
                    windowJoinForMaster(ws.ts, wm.ts[i] - callsPrec[q], wm.ts[i] + callsFoll[q], callsPrev[q],
                            j -> switch (qi) {
                                case 2 -> ws.longVals[j][wsI] > 40L;
                                case 3 -> Objects.equals(mk, ws.key(j, wsK));
                                case 4 -> Objects.equals(mk, ws.key(j, wsK)) && ws.longVals[j][wsI] % 3L == 0L;
                                default -> true;
                            },
                            j -> {
                                cnt[0]++;
                                if (firstJ[0] < 0) {
                                    firstJ[0] = j;
                                }
                                lastJ[0] = j;
                                if (!ws.isNull[j][wsV]) {
                                    final long v = ws.longVals[j][wsV];
                                    sv[0] += v;
                                    hasSv[0] = true;
                                    final long v2 = v * 2L;
                                    if (v2 != Numbers.LONG_NULL) {
                                        s2[0] += v2;
                                        hasS2[0] = true;
                                    }
                                }
                                if (!ws.isNull[j][wsD]) {
                                    final double d = ws.doubleVals[j][wsD];
                                    dSum[0] += d;
                                    dCnt[0]++;
                                    if (!hasMaxD[0] || d > maxD[0]) {
                                        maxD[0] = d;
                                        hasMaxD[0] = true;
                                    }
                                    final double y = d - kComp[0];
                                    final double t = kSum[0] + y;
                                    kComp[0] = (t - kSum[0]) - y;
                                    kSum[0] = t;
                                }
                                final int iv = (int) ws.longVals[j][wsI];
                                if (!hasMinI[0] || iv < minI[0]) {
                                    minI[0] = iv;
                                    hasMinI[0] = true;
                                }
                                distinctI.add(iv);
                                hist.recordValue(iv);
                                if (!ws.isNull[j][wsSt]) {
                                    if (hasSa[0]) {
                                        saBuf.put(',');
                                    }
                                    saBuf.put(ws.cells[j][wsSt]);
                                    hasSa[0] = true;
                                }
                            });
                    final String firstV = firstJ[0] < 0 || ws.isNull[firstJ[0]][wsV] ? "null" : Long.toString(ws.longVals[firstJ[0]][wsV]);
                    final String firstDec = firstJ[0] < 0 || ws.isNull[firstJ[0]][wsV] ? "" : Long.toString(ws.longVals[firstJ[0]][wsV] % 100L);
                    final String lastD = lastJ[0] < 0 || ws.isNull[lastJ[0]][wsD] ? "null" : ws.cells[lastJ[0]][wsD];
                    expected.put(wm.longVals[i][wmId]).put('\t')
                            .put(cnt[0]).put('\t')
                            .put(hasSv[0] && sv[0] != Numbers.LONG_NULL ? Long.toString(sv[0]) : "null").put('\t')
                            .put(dCnt[0] > 0 ? formatDouble(dSum[0] / dCnt[0]) : "null").put('\t')
                            .put(hasMinI[0] ? Integer.toString(minI[0]) : "null").put('\t')
                            .put(hasMaxD[0] ? formatDouble(maxD[0]) : "null").put('\t')
                            .put(firstV).put('\t')
                            .put(lastD).put('\t')
                            .put(dCnt[0] > 0 ? formatDouble(kSum[0]) : "null").put('\t')
                            .put(hasS2[0] && s2[0] != Numbers.LONG_NULL ? Long.toString(s2[0]) : "null").put('\t')
                            .put(distinctI.size()).put('\t')
                            .put(saBuf).put('\t')
                            .put(hist.getTotalCount() == 0 ? "null" : formatDouble(hist.getValueAtPercentile(50.0))).put('\t')
                            .put(firstDec).put('\n');
                }
                assertBatchNumeric(callsQueries[q], expected.toString(), null);
                Assert.assertEquals(callsQueries[q], 0, aggregateKernelLegacyCalls(callsQueries[q]));
            }
            final String qArgMin = "SELECT m.id, first(s.st) f, last(s.st) l, arg_min(s.st::VARCHAR, s.id) a FROM wm m WINDOW JOIN ws s RANGE BETWEEN 1 second PRECEDING AND CURRENT ROW EXCLUDE PREVAILING";
            final StringSink expArgMin = new StringSink();
            expArgMin.put("id\tf\tl\ta\n");
            for (int i = 0; i < wm.rowCount; i++) {
                final int[] firstJ = {-1}, lastJ = {-1};
                windowJoinForMaster(ws.ts, wm.ts[i] - 1_000_000L, wm.ts[i], false, j -> true, j -> {
                    if (firstJ[0] < 0) {
                        firstJ[0] = j;
                    }
                    lastJ[0] = j;
                });
                final String f = firstJ[0] >= 0 ? ws.cells[firstJ[0]][wsSt] : "";
                final String l = lastJ[0] >= 0 ? ws.cells[lastJ[0]][wsSt] : "";
                expArgMin.put(wm.longVals[i][wmId]).put('\t').put(f).put('\t').put(l).put('\t').put(f).put('\n');
            }
            assertBatch(qArgMin, expArgMin.toString(), null);
            Assert.assertEquals(qArgMin, 0, aggregateKernelLegacyCalls(qArgMin));

            final String qTiny = "SELECT m.id, count() c, sum(s.v) sv, first(s.d) f FROM wm m WINDOW JOIN ws s RANGE BETWEEN 10 PRECEDING AND CURRENT ROW EXCLUDE PREVAILING";
            final StringSink expTiny = new StringSink();
            expTiny.put("id\tc\tsv\tf\n");
            for (int i = 0; i < wm.rowCount; i++) {
                final long[] cnt = {0}, sv = {0};
                final boolean[] hasSv = {false};
                final int[] firstJ = {-1};
                windowJoinForMaster(ws.ts, wm.ts[i] - 10L, wm.ts[i], false, j -> true, j -> {
                    cnt[0]++;
                    if (firstJ[0] < 0) {
                        firstJ[0] = j;
                    }
                    if (!ws.isNull[j][wsV]) {
                        sv[0] += ws.longVals[j][wsV];
                        hasSv[0] = true;
                    }
                });
                expTiny.put(wm.longVals[i][wmId]).put('\t').put(cnt[0]).put('\t')
                        .put(hasSv[0] && sv[0] != Numbers.LONG_NULL ? Long.toString(sv[0]) : "null").put('\t')
                        .put(firstJ[0] >= 0 ? ws.cells[firstJ[0]][wsD] : "null").put('\n');
            }
            assertBatch(qTiny, expTiny.toString(), null);
            Assert.assertEquals(qTiny, 0, aggregateKernelLegacyCalls(qTiny));

            final String qWideLimit = "SELECT m.id, count() c, sum(s.v) sv, last(s.d) l FROM wm m WINDOW JOIN ws s RANGE BETWEEN 3600 seconds PRECEDING AND CURRENT ROW EXCLUDE PREVAILING LIMIT 40";
            final StringSink expWideLimit = new StringSink();
            expWideLimit.put("id\tc\tsv\tl\n");
            for (int i = 0; i < 40; i++) {
                final long[] cnt = {0}, sv = {0};
                final boolean[] hasSv = {false};
                final int[] lastJ = {-1};
                windowJoinForMaster(ws.ts, wm.ts[i] - 3_600_000_000L, wm.ts[i], false, j -> true, j -> {
                    cnt[0]++;
                    lastJ[0] = j;
                    if (!ws.isNull[j][wsV]) {
                        sv[0] += ws.longVals[j][wsV];
                        hasSv[0] = true;
                    }
                });
                expWideLimit.put(wm.longVals[i][wmId]).put('\t').put(cnt[0]).put('\t')
                        .put(hasSv[0] && sv[0] != Numbers.LONG_NULL ? Long.toString(sv[0]) : "null").put('\t')
                        .put(lastJ[0] >= 0 ? ws.cells[lastJ[0]][wsD] : "null").put('\n');
            }
            assertBatch(qWideLimit, expWideLimit.toString(), null);
            Assert.assertEquals(qWideLimit, 0, aggregateKernelLegacyCalls(qWideLimit));

            final String[] geoQueries = {
                    "SELECT m.id, " + geohashes + " FROM wm m WINDOW JOIN wg s RANGE BETWEEN 3 seconds PRECEDING AND CURRENT ROW EXCLUDE PREVAILING",
                    "SELECT m.id, " + geohashes + " FROM wm m WINDOW JOIN wg s ON (m.k = s.k) RANGE BETWEEN 1 second PRECEDING AND CURRENT ROW INCLUDE PREVAILING",
                    "SELECT m.id, " + geohashes + " FROM wm m WINDOW JOIN wg s ON (s.g2 IS NOT NULL) RANGE BETWEEN 3 seconds PRECEDING AND CURRENT ROW INCLUDE PREVAILING"
            };
            final long[] geoPrec = {3_000_000L, 1_000_000L, 3_000_000L};
            final boolean[] geoPrev = {false, true, true};
            for (int q = 0; q < geoQueries.length; q++) {
                final int qi = q;
                final StringSink expected = new StringSink();
                expected.put("id\tf1\tl2\tf4\tl8\tl1\tf8\n");
                for (int i = 0; i < wm.rowCount; i++) {
                    final Object mk = wm.key(i, wmK);
                    final int[] firstJ = {-1}, lastJ = {-1}, firstNn4 = {-1}, lastNn8 = {-1};
                    windowJoinForMaster(wg.ts, wm.ts[i] - geoPrec[q], wm.ts[i], geoPrev[q],
                            j -> switch (qi) {
                                case 1 -> Objects.equals(mk, wg.key(j, wgK));
                                case 2 -> !wg.isNull[j][wg2];
                                default -> true;
                            },
                            j -> {
                                if (firstJ[0] < 0) {
                                    firstJ[0] = j;
                                }
                                lastJ[0] = j;
                                if (firstNn4[0] < 0 && !wg.isNull[j][wg4]) {
                                    firstNn4[0] = j;
                                }
                                if (!wg.isNull[j][wg8]) {
                                    lastNn8[0] = j;
                                }
                            });
                    expected.put(wm.longVals[i][wmId]).put('\t')
                            .put(firstJ[0] >= 0 ? wg.cells[firstJ[0]][wg1] : "").put('\t')
                            .put(lastJ[0] >= 0 ? wg.cells[lastJ[0]][wg2] : "").put('\t')
                            .put(firstNn4[0] >= 0 ? wg.cells[firstNn4[0]][wg4] : "").put('\t')
                            .put(lastNn8[0] >= 0 ? wg.cells[lastNn8[0]][wg8] : "").put('\t')
                            .put(lastJ[0] >= 0 ? wg.cells[lastJ[0]][wg1] : "").put('\t')
                            .put(firstJ[0] >= 0 ? wg.cells[firstJ[0]][wg8] : "").put('\n');
                }
                assertBatch(geoQueries[q], expected.toString(), null);
                Assert.assertEquals(geoQueries[q], 0, aggregateKernelLegacyCalls(geoQueries[q]));
            }
        });
    }

    @Test
    public void testWindowJoinKeysOfEveryTypeMatchLegacy() throws Exception {
        assertMemoryLeak(() -> {
            createAllTypes(300, "HOUR");
            execute("""
                    CREATE TABLE b AS (
                        SELECT *, a_symbol::string s_str, a_symbol::varchar s_vc, a_string::varchar str_vc, (ts::timestamp_ns + a_long % 2)::timestamp_ns n
                        FROM all_types WHERE a_int % 3 = 0
                    ) TIMESTAMP(ts) PARTITION BY HOUR""");
            final TableData a = loadTable("all_types");
            final TableData b = loadTable("b");
            for (String column : SORT_KEY_COLUMNS) {
                // the equality of floating point numbers has a tolerance, which no key has
                final boolean isKey = !column.equals("a_float") && !column.equals("a_double");
                final int ac = a.col(column);
                final int bc = b.col(column);
                final BiPredicate<Integer, Integer> match = column.equals("a_float")
                        ? (mi, sj) -> Numbers.equals((float) a.doubleVals[mi][ac], (float) b.doubleVals[sj][bc])
                        : column.equals("a_double")
                          ? (mi, sj) -> Numbers.equals(a.doubleVals[mi][ac], b.doubleVals[sj][bc])
                          : (mi, sj) -> Objects.equals(a.key(mi, ac), b.key(sj, bc));
                assertBatchWindowJoinKeys(a, b, "a." + column + " = b." + column, isKey ? "condition: " + column + " = " + column : "filter: ", match);
            }
            final int aSym = a.col("a_symbol");
            final int aStr = a.col("a_string");
            final int aVc = a.col("a_varchar");
            final int aInt = a.col("a_int");
            final int aL256 = a.col("a_long256");
            final int aBool = a.col("a_boolean");
            final int bSym = b.col("a_symbol");
            final int bSStr = b.col("s_str");
            final int bSVc = b.col("s_vc");
            final int bStrVc = b.col("str_vc");
            final int bN = b.col("n");
            final int bInt = b.col("a_int");
            final int bL256 = b.col("a_long256");
            final int bBool = b.col("a_boolean");
            final int bByte = b.col("a_byte");
            assertBatchWindowJoinKeys(a, b, "b.s_str = a.a_symbol", "condition: a_symbol = s_str",
                    (mi, sj) -> Objects.equals(a.key(mi, aSym), b.key(sj, bSStr)));
            assertBatchWindowJoinKeys(a, b, "a.a_symbol = b.s_vc", "condition: a_symbol = s_vc",
                    (mi, sj) -> Objects.equals(a.key(mi, aSym), b.key(sj, bSVc)));
            assertBatchWindowJoinKeys(a, b, "a.a_string = b.str_vc", "condition: a_string = str_vc",
                    (mi, sj) -> Objects.equals(a.key(mi, aStr), b.key(sj, bStrVc)));
            assertBatchWindowJoinKeys(a, b, "a.a_varchar = b.a_symbol", "condition: a_varchar = a_symbol",
                    (mi, sj) -> Objects.equals(a.key(mi, aVc), b.key(sj, bSym)));
            // nanoseconds between two microseconds equal none
            assertBatchWindowJoinKeys(a, b, "a.ts = b.n", "condition: ts = n",
                    (mi, sj) -> a.ts[mi] == Numbers.LONG_NULL
                            ? b.isNull[sj][bN]
                            : (!b.isNull[sj][bN] && a.ts[mi] * 1_000L == b.longVals[sj][bN]));
            assertBatchWindowJoinKeys(a, b, "a.a_int = b.a_int AND a.a_symbol = b.s_vc AND a.a_long256 = b.a_long256",
                    "condition: a_int = a_int AND a_symbol = s_vc AND a_long256 = a_long256",
                    (mi, sj) -> Objects.equals(a.key(mi, aInt), b.key(sj, bInt))
                            && Objects.equals(a.key(mi, aSym), b.key(sj, bSVc))
                            && Objects.equals(a.key(mi, aL256), b.key(sj, bL256)));
            assertBatchWindowJoinKeys(a, b, "a.a_symbol = b.a_symbol AND a.a_varchar = b.a_symbol", "condition: a_symbol = a_symbol AND a_varchar = a_symbol",
                    (mi, sj) -> Objects.equals(a.key(mi, aSym), b.key(sj, bSym))
                            && Objects.equals(a.key(mi, aVc), b.key(sj, bSym)));
            // two columns of one side, a constant and a computed value are no keys
            assertBatchWindowJoinKeys(a, b, "a.a_boolean = b.a_boolean AND b.s_str = b.s_vc AND b.a_int + 1 = a.a_int + 1 AND b.a_byte = 1::BYTE",
                    "condition: a_boolean = a_boolean\n",
                    (mi, sj) -> {
                        final int av = a.isNull[mi][aInt] ? Numbers.INT_NULL : ((int) a.longVals[mi][aInt] + 1);
                        final int bv = b.isNull[sj][bInt] ? Numbers.INT_NULL : ((int) b.longVals[sj][bInt] + 1);
                        return a.longVals[mi][aBool] == b.longVals[sj][bBool]
                                && Objects.equals(b.key(sj, bSStr), b.key(sj, bSVc))
                                && av == bv
                                && b.longVals[sj][bByte] == 1L;
                    });
        });
    }

    @Test
    public void testWindowJoinMatchesHandComputedResults() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE m (id INT, k SYMBOL, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("""
                    INSERT INTO m VALUES
                    (1, 'a', '2024-01-01T00:00:10.000000Z'),
                    (2, 'b', '2024-01-01T00:00:20.000000Z'),
                    (3, NULL, '2024-01-01T00:00:30.000000Z'),
                    (4, 'a', '2024-01-01T00:01:00.000000Z')
                    """);
            execute("CREATE TABLE s (k SYMBOL, v DOUBLE, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("""
                    INSERT INTO s VALUES
                    ('a', 1.0, '2024-01-01T00:00:00.000000Z'),
                    ('b', 2.0, '2024-01-01T00:00:05.000000Z'),
                    ('a', NULL, '2024-01-01T00:00:10.000000Z'),
                    (NULL, 4.0, '2024-01-01T00:00:15.000000Z'),
                    ('b', 5.0, '2024-01-01T00:00:25.000000Z'),
                    ('a', 3.0, '2024-01-01T00:00:50.000000Z')
                    """);
            final String select = "SELECT m.id, count() c, sum(s.v) sv, first(s.v) f FROM m WINDOW JOIN s ";
            final String[][] cases = {
                    {"RANGE BETWEEN 5 second PRECEDING AND CURRENT ROW EXCLUDE PREVAILING", """
                            id\tc\tsv\tf
                            1\t2\t2.0\t2.0
                            2\t1\t4.0\t4.0
                            3\t1\t5.0\t5.0
                            4\t0\tnull\tnull
                            """},
                    {"RANGE BETWEEN 5 second PRECEDING AND CURRENT ROW INCLUDE PREVAILING", """
                            id\tc\tsv\tf
                            1\t2\t2.0\t2.0
                            2\t1\t4.0\t4.0
                            3\t1\t5.0\t5.0
                            4\t1\t3.0\t3.0
                            """},
                    {"RANGE BETWEEN 4 second PRECEDING AND CURRENT ROW INCLUDE PREVAILING", """
                            id\tc\tsv\tf
                            1\t2\t2.0\t2.0
                            2\t1\t4.0\t4.0
                            3\t1\t5.0\t5.0
                            4\t1\t3.0\t3.0
                            """},
                    {"ON (m.k = s.k) RANGE BETWEEN 5 second PRECEDING AND CURRENT ROW INCLUDE PREVAILING", """
                            id\tc\tsv\tf
                            1\t2\t1.0\t1.0
                            2\t1\t2.0\t2.0
                            3\t1\t4.0\t4.0
                            4\t1\t3.0\t3.0
                            """},
                    {"ON (m.k = s.k) RANGE BETWEEN 5 second PRECEDING AND CURRENT ROW EXCLUDE PREVAILING", """
                            id\tc\tsv\tf
                            1\t1\tnull\tnull
                            2\t0\tnull\tnull
                            3\t0\tnull\tnull
                            4\t0\tnull\tnull
                            """},
                    {"ON (m.k = s.k AND s.v > 1.5) RANGE BETWEEN 5 second PRECEDING AND CURRENT ROW INCLUDE PREVAILING", """
                            id\tc\tsv\tf
                            1\t0\tnull\tnull
                            2\t1\t2.0\t2.0
                            3\t1\t4.0\t4.0
                            4\t1\t3.0\t3.0
                            """},
                    {"ON (s.v > m.id + 0.5) RANGE BETWEEN 4 second PRECEDING AND CURRENT ROW INCLUDE PREVAILING", """
                            id\tc\tsv\tf
                            1\t1\t2.0\t2.0
                            2\t1\t4.0\t4.0
                            3\t1\t5.0\t5.0
                            4\t1\t5.0\t5.0
                            """},
                    {"ON (s.v > m.id + 0.5) RANGE BETWEEN 5 second PRECEDING AND CURRENT ROW INCLUDE PREVAILING", """
                            id\tc\tsv\tf
                            1\t1\t2.0\t2.0
                            2\t1\t4.0\t4.0
                            3\t1\t5.0\t5.0
                            4\t1\t5.0\t5.0
                            """},
                    {"ON (s.v > m.id + 1.5) RANGE BETWEEN 5 second PRECEDING AND CURRENT ROW INCLUDE PREVAILING", """
                            id\tc\tsv\tf
                            1\t0\tnull\tnull
                            2\t1\t4.0\t4.0
                            3\t1\t5.0\t5.0
                            4\t0\tnull\tnull
                            """},
                    {"ON (1 = 0) RANGE BETWEEN 5 second PRECEDING AND CURRENT ROW INCLUDE PREVAILING", """
                            id\tc\tsv\tf
                            1\t0\tnull\tnull
                            2\t0\tnull\tnull
                            3\t0\tnull\tnull
                            4\t0\tnull\tnull
                            """},
                    {"RANGE BETWEEN 1 second FOLLOWING AND 10 second FOLLOWING EXCLUDE PREVAILING", """
                            id\tc\tsv\tf
                            1\t1\t4.0\t4.0
                            2\t1\t5.0\t5.0
                            3\t0\tnull\tnull
                            4\t0\tnull\tnull
                            """},
                    {"RANGE BETWEEN 1 second PRECEDING AND CURRENT ROW EXCLUDE PREVAILING WHERE 1 = 0", "id\tc\tsv\tf\n"}
            };
            for (String[] c : cases) {
                assertBatch(select + c[0], c[1], null);
            }
            assertBatch("SELECT m.ts, m.id, count() c FROM m WINDOW JOIN s RANGE BETWEEN 10 second PRECEDING AND CURRENT ROW EXCLUDE PREVAILING", """
                    ts\tid\tc
                    2024-01-01T00:00:10.000000Z\t1\t3
                    2024-01-01T00:00:20.000000Z\t2\t2
                    2024-01-01T00:00:30.000000Z\t3\t1
                    2024-01-01T00:01:00.000000Z\t4\t1
                    """, "ts");
        });
    }

    @Test
    public void testWindowJoinOversizedFirstAndLastWithShortFinalChunk() throws Exception {
        setProperty(PropertyKey.CAIRO_SQL_WINDOW_STORE_PAGE_SIZE, 1024);
        assertMemoryLeak(() -> {
            execute("CREATE TABLE m (ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("INSERT INTO m VALUES (259), (260)");
            execute("CREATE TABLE s AS (SELECT x v, timestamp_sequence(1, 1) ts FROM long_sequence(260)) TIMESTAMP(ts) PARTITION BY DAY");
            final String sql = "SELECT first(s.v) f, last(s.v) l, min(s.v) lo, max(s.v) hi, count() c, sum(s.v) total"
                    + " FROM m WINDOW JOIN s RANGE BETWEEN 258 PRECEDING AND CURRENT ROW EXCLUDE PREVAILING";
            final String expected = "f\tl\tlo\thi\tc\ttotal\n1\t259\t1\t259\t259\t33670\n2\t260\t2\t260\t259\t33929\n";
            assertBatch(sql, expected, null);
            execute("ALTER TABLE s CONVERT PARTITION TO PARQUET LIST '1970-01-01'");
            assertBatch(sql, expected, null);
        });
    }

    @Test
    public void testWindowJoinPrevailingFailsWhereAWindowNeedsTheRow() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE m (id INT, k INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("INSERT INTO m VALUES (1, 7, 2_000_000), (2, 7, 3_500_000), (9, 7, 4_500_000), (3, 7, 5_000_000), (4, 7, 6_500_000)");
            execute("CREATE TABLE s AS (SELECT x v, 7 k, (x * 1_000_000)::TIMESTAMP ts FROM long_sequence(10)) TIMESTAMP(ts) PARTITION BY DAY");
            final String error = "inconvertible value: 1000 [LONG -> DECIMAL(2,0)]";
            for (String key : new String[]{"", "m.k = s.k AND "}) {
                for (String slave : new String[]{"s", "(s WHERE v <> 1) s"}) {
                    // the filter fails for the row at 4s, which prevails in the window of master row 9 alone: that of row 3
                    // begins with a row at its first time
                    final String sql = "SELECT m.id, count() c, sum(s.v) n FROM (m WHERE id <> %d) m WINDOW JOIN " + slave + " ON (" + key
                            + "(CASE WHEN s.v = 4 AND m.id > 0 THEN 1000 ELSE s.v END)::DECIMAL(2,0) > 0) RANGE BETWEEN CURRENT ROW AND CURRENT ROW INCLUDE PREVAILING";
                    assertBatch(String.format(sql, 9), "id\tc\tn\n1\t1\t2\n2\t1\t3\n3\t1\t5\n4\t1\t6\n", null);
                    final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
                    sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
                    try {
                        assertRowsBeforeError(String.format(sql, 0), "1\t1\t2\n2\t1\t3\n", error);
                    } finally {
                        sqlExecutionContext.setQueryEngine(previousEngine);
                    }
                }
            }
        });
    }

    @Test
    public void testWindowJoinPrevailingKeysWithResidualAndMovingBounds() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE s (k SYMBOL, v INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("INSERT INTO s VALUES ('a',10,10), ('b',11,11), (null,12,12), ('a',20,20), "
                    + "('b',21,21), (null,22,22), ('a',30,30), ('a',31,30), ('b',32,32)");
            execute("CREATE TABLE m (k SYMBOL, ceiling INT, radius INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("INSERT INTO m VALUES ('b',30,0,40), ('a',25,0,41), (null,50,0,42), "
                    + "('a',20,23,43), ('a',50,45,44), (null,5,0,45), ('missing',50,0,46)");
            final String sql = "SELECT m.k, first(s.v) f, last(s.v) l, count() c FROM m WINDOW JOIN s "
                    + "ON (s.k = m.k AND s.v <= m.ceiling) RANGE BETWEEN m.radius PRECEDING AND CURRENT ROW INCLUDE PREVAILING";
            final String expected = """
                    k	f	l	c
                    b	21	21	1
                    a	20	20	1
                    	22	22	1
                    a	20	20	1
                    a	10	31	4
                    	null	null	0
                    missing	null	null	0
                    """;
            assertBatch(sql, expected, null);
            execute("ALTER TABLE s CONVERT PARTITION TO PARQUET LIST '1970-01-01'");
            assertBatch(sql, expected, null);
        });
    }

    @Test
    public void testWindowJoinPrevailingPassesAFilterOfBothSidesInPlace() throws Exception {
        setProperty(PropertyKey.CAIRO_SQL_PAGE_FRAME_MAX_ROWS, 512);
        runParallel(4, (engine, compiler, context) -> {
            engine.execute("""
                    CREATE TABLE m AS (SELECT x id, CASE WHEN x % 17 > 0 THEN (x % 5)::STRING END::SYMBOL k, CASE WHEN x % 13 > 0 THEN rnd_long(0, 999, 0) END w,
                    CASE WHEN x % 11 > 0 THEN (x % 9 - 2)::INT END radius, (x * 3_000_000)::TIMESTAMP ts FROM long_sequence(3_000)) TIMESTAMP(ts) PARTITION BY HOUR""", context);
            engine.execute("""
                    CREATE TABLE s AS (SELECT x id, CASE WHEN x % 19 > 0 THEN (x % 6)::STRING END::SYMBOL k, CASE WHEN x % 7 > 0 THEN rnd_long(0, 999, 0) END v,
                    ('g' || x % 23)::SYMBOL g, (x / 2 * 2_000_000)::TIMESTAMP ts FROM long_sequence(9_000)) TIMESTAMP(ts) PARTITION BY HOUR""", context);
            engine.execute("CREATE TABLE f AS (SELECT * FROM s WHERE id % 4 <> 1) TIMESTAMP(ts) PARTITION BY HOUR", context);
            final TableData tm = TableData.load(compiler, context, "m");
            final TableData ts = TableData.load(compiler, context, "s");
            final TableData tf = TableData.load(compiler, context, "f");
            final int mId = tm.col("id");
            final int mK = tm.col("k");
            final int mW = tm.col("w");
            final int mRad = tm.col("radius");
            final int sId = ts.col("id");
            final int sK = ts.col("k");
            final int sV = ts.col("v");
            final int sG = ts.col("g");
            final String[] conditions = {
                    "s.v > m.w",
                    // few rows pass, or none
                    "s.v <= m.w AND s.v >= m.w",
                    "s.v > m.w + 5_000",
                    "m.k = s.k AND s.v < m.w",
                    "m.k = s.k AND s.v <= m.w AND s.v >= m.w AND s.id > 100",
                    // a value of the master in an argument, and the symbols of a value, need the row for each pair as well
                    "m.k = s.k",
                    ""
            };
            final String[] ranges = {
                    "5 SECONDS PRECEDING AND CURRENT ROW",
                    "m.radius SECONDS PRECEDING AND 1 SECOND FOLLOWING",
                    "CURRENT ROW AND CURRENT ROW"
            };
            final TableData[] slaves = {ts, tf};
            final String[][][] expected = new String[conditions.length][ranges.length][2];
            for (int c = 0; c < conditions.length; c++) {
                final int ci = c;
                for (int r = 0; r < ranges.length; r++) {
                    for (int sl = 0; sl < 2; sl++) {
                        final TableData slave = slaves[sl];
                        final StringSink sb = new StringSink();
                        sb.put("id\tc\tf\tl\td\tg\ty\n");
                        for (int i = 0; i < tm.rowCount; i++) {
                            final long mid = tm.longVals[i][mId];
                            final Object mk = tm.key(i, mK);
                            final long mw = tm.isNull[i][mW] ? Numbers.LONG_NULL : tm.longVals[i][mW];
                            if (r == 1 && tm.isNull[i][mRad]) {
                                sb.put(mid).put("\t0\tnull\tnull\tnull\t\t\n");
                                continue;
                            }
                            final long lo = r == 0 ? tm.ts[i] - 5_000_000L
                                    : r == 1 ? tm.ts[i] - Math.max(0L, tm.longVals[i][mRad]) * 1_000_000L : tm.ts[i];
                            final long hi = r == 1 ? tm.ts[i] + 1_000_000L : tm.ts[i];
                            final long[] cnt = {0}, dSum = {0};
                            final boolean[] hasD = {false};
                            final int[] firstJ = {-1}, lastJ = {-1};
                            windowJoinForMaster(slave.ts, lo, hi, true,
                                    j -> {
                                        final long sv = slave.isNull[j][sV] ? Numbers.LONG_NULL : slave.longVals[j][sV];
                                        return switch (ci) {
                                            case 0 -> Numbers.lessThan(mw, sv, false);
                                            case 1 -> Numbers.lessThan(mw, sv, true) && Numbers.lessThan(sv, mw, true);
                                            case 2 ->
                                                    mw != Numbers.LONG_NULL && sv != Numbers.LONG_NULL && sv > mw + 5_000L;
                                            case 3 ->
                                                    Objects.equals(mk, slave.key(j, sK)) && Numbers.lessThan(sv, mw, false);
                                            case 4 -> Objects.equals(mk, slave.key(j, sK))
                                                    && Numbers.lessThan(mw, sv, true) && Numbers.lessThan(sv, mw, true)
                                                    && slave.longVals[j][sId] > 100L;
                                            case 5 -> Objects.equals(mk, slave.key(j, sK));
                                            default -> true;
                                        };
                                    },
                                    j -> {
                                        cnt[0]++;
                                        if (firstJ[0] < 0) {
                                            firstJ[0] = j;
                                        }
                                        lastJ[0] = j;
                                        if (mw != Numbers.LONG_NULL && !slave.isNull[j][sV]) {
                                            dSum[0] += slave.longVals[j][sV] - mw;
                                            hasD[0] = true;
                                        }
                                    });
                            final String yCell = firstJ[0] < 0 || slave.isNull[firstJ[0]][sV] ? "" : Long.toString(slave.longVals[firstJ[0]][sV]);
                            sb.put(mid).put('\t')
                                    .put(cnt[0]).put('\t')
                                    .put(firstJ[0] >= 0 ? Long.toString(slave.longVals[firstJ[0]][sId]) : "null").put('\t')
                                    .put(lastJ[0] >= 0 ? Long.toString(slave.longVals[lastJ[0]][sId]) : "null").put('\t')
                                    .put(hasD[0] && dSum[0] != Numbers.LONG_NULL ? Long.toString(dSum[0]) : "null").put('\t')
                                    .put(lastJ[0] >= 0 ? slave.cells[lastJ[0]][sG] : "").put('\t')
                                    .put(yCell).put('\n');
                        }
                        expected[c][r][sl] = sb.toString();
                    }
                }
            }
            for (int run = 0; run < 2; run++) {
                for (int c = 0; c < conditions.length; c++) {
                    final String condition = conditions[c];
                    for (int r = 0; r < ranges.length; r++) {
                        final String sql = "SELECT m.id, count() c, first(s.id) f, last(s.id) l, sum(s.v - m.w) d, last(s.g) g, first(s.v::SYMBOL) y FROM m WINDOW JOIN $s s"
                                + (condition.isEmpty() ? "" : " ON (" + condition + ')') + " RANGE BETWEEN " + ranges[r] + " INCLUDE PREVAILING";
                        assertBatchWindowJoinInPlace(compiler, context, sql.replace("$s", "s"), expected[c][r][0]);
                        // the filter and the columns of the slave are those of a sub-query
                        assertBatchWindowJoinInPlace(compiler, context, sql.replace("$s", "(SELECT ts, g, v, id, k FROM s WHERE id % 4 <> 1)"), expected[c][r][1]);
                    }
                }
                engine.execute("ALTER TABLE s CONVERT PARTITION TO PARQUET LIST '1970-01-01T00'", context);
            }
        });
    }

    @Test
    public void testWindowJoinPrevailingReadsSparseKeysOnce() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE s AS (SELECT (CASE WHEN x <= 4096 THEN x ELSE 0 END)::SYMBOL k, "
                    + "x v, timestamp_sequence(1, 1) ts FROM long_sequence(30_000)) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE m AS (SELECT x::SYMBOL k, timestamp_sequence(30_001, 1) ts FROM long_sequence(64)) TIMESTAMP(ts) PARTITION BY DAY");
            final String sql = "SELECT m.k, first(s.v) v FROM m WINDOW JOIN s ON (m.k = s.k) "
                    + "RANGE BETWEEN CURRENT ROW AND CURRENT ROW INCLUDE PREVAILING";
            final SqlExecutionCircuitBreaker previous = sqlExecutionContext.getCircuitBreaker();
            final int[] checks = {0};
            final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            try (RecordCursorFactory factory = select(sql)) {
                ((SqlExecutionContextImpl) sqlExecutionContext).with(new AtomicBooleanCircuitBreaker(engine) {
                    @Override
                    public void statefulThrowExceptionIfTrippedNoThrottle() {
                        checks[0]++;
                        super.statefulThrowExceptionIfTrippedNoThrottle();
                    }
                });
                try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                    final Record record = cursor.getRecord();
                    for (int key = 1; key <= 64; key++) {
                        Assert.assertTrue(cursor.hasNext());
                        TestUtils.assertEquals(Integer.toString(key), record.getSymA(0));
                        Assert.assertEquals(key, record.getLong(1));
                    }
                    Assert.assertFalse(cursor.hasNext());
                }
                Assert.assertTrue("candidate checks: " + checks[0], checks[0] < 60_000);
            } finally {
                ((SqlExecutionContextImpl) sqlExecutionContext).with(previous);
                sqlExecutionContext.setQueryEngine(previousEngine);
            }
        });
    }

    @Test
    public void testWindowJoinReadsChangedTimestampParameterInLaterOutputBatches() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE mutable_join_bind AS (SELECT x id,to_uuid(0L,x) u,(x*1000L)::TIMESTAMP ts"
                    + " FROM long_sequence(4096)) TIMESTAMP(ts)");
            final String beforeEpoch = "1969-12-31T23:59:59.999999993Z";
            final String seven = "1970-01-01T00:00:00.000000007Z";
            final String nine = "1970-01-01T00:00:00.000000009Z";
            final String sql = "SELECT m.ts,arg_max($1,t.u) FROM mutable_join_bind m WINDOW JOIN mutable_join_bind t"
                    + " RANGE BETWEEN 1 PRECEDING AND CURRENT ROW EXCLUDE PREVAILING";
            final boolean parallel = sqlExecutionContext.isParallelWindowJoinEnabled();
            final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
            try {
                sqlExecutionContext.setParallelWindowJoinEnabled(false);
                sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
                for (boolean varchar : new boolean[]{false, true}) {
                    bindVariableService.clear();
                    setTimestampTextParameter(varchar, beforeEpoch);
                    try (RecordCursorFactory factory = select(sql)) {
                        for (int open = 0; open < 4; open++) {
                            final String initial = open == 1 ? null : open == 2 ? beforeEpoch : open == 3 ? nine : seven;
                            final long expected = open == 1 ? Numbers.LONG_NULL : open == 2 ? -7 : open == 3 ? 9 : 7;
                            setTimestampTextParameter(varchar, initial);
                            int rows = 0;
                            // Temporal text bind variables are parsed once at cursor open; mid-cursor mutation keeps the open-time value,
                            // while reopening reflects the updated bind value.
                            try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                                while (cursor.hasNext()) {
                                    Assert.assertEquals(sql, expected, cursor.getRecord().getTimestamp(1));
                                    if (++rows == 1025) {
                                        setTimestampTextParameter(varchar, nine);
                                    } else if (rows == 2049) {
                                        setTimestampTextParameter(varchar, open == 0 ? "wrong_join_bind" : initial);
                                    }
                                }
                                Assert.assertEquals(4096, rows);
                            }
                        }
                        setTimestampTextParameter(varchar, "wrong_join_bind");
                        final ImplicitCastException failure = Assert.assertThrows(ImplicitCastException.class,
                                () -> printFactoryRows(factory, sqlExecutionContext));
                        TestUtils.assertContains(failure.getFlyweightMessage(), "wrong_join_bind");
                    }
                }
            } finally {
                sqlExecutionContext.setParallelWindowJoinEnabled(parallel);
                sqlExecutionContext.setQueryEngine(previousEngine);
                bindVariableService.clear();
            }
        });
    }

    @Test
    public void testWindowJoinReadsTimestampAtItsDemandedJoinedRow() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE offset_values AS (SELECT id,s,s::VARCHAR v,s::SYMBOL sym,wanted,"
                    + " CASE WHEN wanted THEN '00000000-0000-0000-0000-000000000001'::UUID END score,"
                    + " '00000000-0000-0000-0000-000000000001'::UUID all_scores,ts FROM (SELECT x id,"
                    + " x IN (3,5,7,14,20) wanted, CASE x"
                    + " WHEN 3 THEN '1970-01-01T00:00:00.000000003Z' WHEN 5 THEN '1970-01-01T00:00:00.000000005Z'"
                    + " WHEN 7 THEN '1970-01-01T00:00:00.000000007Z' WHEN 14 THEN '1970-01-01T00:00:00.000000014Z'"
                    + " WHEN 20 THEN '1970-01-01T00:00:00.000000020Z' ELSE 'unread_range_row' END s,"
                    + " (x*1_000_000L)::TIMESTAMP ts FROM long_sequence(21) WHERE x NOT IN (16,17,18))) TIMESTAMP(ts)");
            execute("CREATE TABLE offset_probes AS (SELECT ((x-1)*3_000_000L)::TIMESTAMP ts FROM long_sequence(8)) TIMESTAMP(ts)");
            // Each nonempty three-row range demands position 2, 1, 0, no position, 1, or 1. The range at 18 is empty.
            final long[] expected = {Numbers.LONG_NULL, 3, 5, 7, Numbers.LONG_NULL, 14, Numbers.LONG_NULL, 20};
            for (String column : new String[]{"s", "v", "sym"}) {
                for (String call : new String[]{"arg_max(t." + column + ",t.score)", "arg_min(t." + column + ",t.all_scores) FILTER (WHERE t.wanted)"}) {
                    final String sql = "SELECT m.ts, " + call + " stamp FROM offset_probes m WINDOW JOIN offset_values t"
                            + " RANGE BETWEEN 2000000 PRECEDING AND CURRENT ROW EXCLUDE PREVAILING";
                    final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
                    sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
                    try (RecordCursorFactory factory = select(sql)) {
                        Assert.assertTrue(sql, ColumnType.isTimestampNano(factory.getMetadata().getColumnType(1)));
                        for (int pass = 0; pass < 2; pass++) {
                            try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                                for (int i = 0; i < expected.length; i++) {
                                    Assert.assertTrue(sql, cursor.hasNext());
                                    Assert.assertEquals(sql, i * 3_000_000L, cursor.getRecord().getTimestamp(0));
                                    Assert.assertEquals(sql, expected[i], cursor.getRecord().getTimestamp(1));
                                }
                                Assert.assertFalse(sql, cursor.hasNext());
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
    public void testWindowJoinSharesRightFramesAcrossDrivers() throws Exception {
        setProperty(PropertyKey.CAIRO_SQL_PAGE_FRAME_MAX_ROWS, 512);
        runParallel(4, (engine, compiler, context) -> {
            engine.execute("create table m as (select x id, (x % 5)::string::symbol k, timestamp_sequence(0, 1000000) ts "
                    + "from long_sequence(9000)) timestamp(ts) partition by hour", context);
            engine.execute("create table s as (select (x % 5)::string::symbol k, x v, timestamp_sequence(0, 1000000) ts "
                    + "from long_sequence(9000)) timestamp(ts) partition by hour", context);
            final String sql = "select m.id, first(s.v), last(s.v), count() from m window join s on (m.k = s.k) "
                    + "range between 2 seconds preceding and 1 second following include prevailing";
            context.setQueryEngine(QueryEngine.BATCH);
            final StringSink plan = new StringSink();
            TestUtils.printSql(compiler, context, "explain " + sql, plan);
            Assert.assertTrue(plan.toString(), plan.toString().lines().anyMatch(line -> line.contains("Window Join") && line.endsWith("4 |")));
            final StringSink expected = new StringSink();
            expected.put("id\tfirst\tlast\tcount\n");
            for (int id = 1; id <= 9_000; id++) {
                if (id <= 5) {
                    expected.put(id).put('\t').put(id).put('\t').put(id).put("\t1\n");
                } else {
                    expected.put(id).put('\t').put(id - 5).put('\t').put(id).put("\t2\n");
                }
            }
            assertBatchOnContext(compiler, context, sql, expected.toString());
            engine.execute("alter table s convert partition to parquet list '1970-01-01T00'", context);
            assertBatchOnContext(compiler, context, sql, expected.toString());
        });
    }

    @Test
    public void testWindowJoinVectorAggregatesSkipInfiniteMaximum() throws Exception {
        // max() skips +/-Infinity as NULL on every path, the vectorized one included, so the window holds 5.0 as its
        // maximum; it used to return Infinity, which the vectorized path compared as a number
        assertMemoryLeak(() -> {
            execute("CREATE TABLE m (ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("INSERT INTO m VALUES (2)");
            execute("CREATE TABLE s (v DOUBLE, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("INSERT INTO s VALUES ('Infinity', 1), (5.0, 2)");
            final String sql = "SELECT max(s.v), count() FROM m WINDOW JOIN s "
                    + "RANGE BETWEEN 1 PRECEDING AND CURRENT ROW EXCLUDE PREVAILING";
            final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            try (RecordCursorFactory factory = select(sql); RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                Assert.assertTrue(cursor.hasNext());
                Assert.assertEquals(5.0, cursor.getRecord().getDouble(0), 0.0);
                Assert.assertEquals(2, cursor.getRecord().getLong(1));
                Assert.assertFalse(cursor.hasNext());
            } finally {
                sqlExecutionContext.setQueryEngine(previousEngine);
            }
        });
    }

    private static int[] asofJoin(
            TableData master,
            TableData slave,
            boolean isLt,
            long tolerance,
            @Nullable IntFunction<Object> masterKey,
            @Nullable IntFunction<Object> slaveKey
    ) {
        final boolean isMixed = master.isNanoTs() != slave.isNanoTs();
        final int[] matched = new int[master.rowCount];
        final HashMap<Object, Integer> latestByKey = masterKey != null ? new HashMap<>() : null;
        int latest = -1;
        int j = 0;
        for (int i = 0; i < master.rowCount; i++) {
            final long mTs = isMixed ? master.tsNanos(i) : master.ts(i);
            if (mTs == Numbers.LONG_NULL) {
                matched[i] = -1;
                continue;
            }
            while (j < slave.rowCount) {
                final long sTs = isMixed ? slave.tsNanos(j) : slave.ts(j);
                if (isLt ? sTs < mTs : sTs <= mTs) {
                    if (latestByKey != null) {
                        latestByKey.put(slaveKey.apply(j), j);
                    } else {
                        latest = j;
                    }
                    j++;
                } else {
                    break;
                }
            }
            int cand;
            if (latestByKey != null) {
                final Integer idx = latestByKey.get(masterKey.apply(i));
                cand = idx != null ? idx : -1;
            } else {
                cand = latest;
            }
            if (cand >= 0 && tolerance < Long.MAX_VALUE) {
                final long sTs = isMixed ? slave.tsNanos(cand) : slave.ts(cand);
                if (mTs - sTs > tolerance) {
                    cand = -1;
                }
            }
            matched[i] = cand;
        }
        return matched;
    }

    private static void assertBatchHorizonFaultsOfReadRows(CairoEngine engine, SqlCompiler compiler, SqlExecutionContext context) throws SqlException {
        engine.execute("CREATE TABLE m AS (SELECT x::INT x, (x % 3)::STRING::SYMBOL sym, (x * 1_000_000)::TIMESTAMP ts "
                + "FROM long_sequence(12_000)) TIMESTAMP(ts) PARTITION BY HOUR", context);
        engine.execute("CREATE TABLE s AS (SELECT x::INT x, (x % 3)::STRING::SYMBOL sym, (x * 1_000_000 + 500_000)::TIMESTAMP ts "
                + "FROM long_sequence(12_000)) TIMESTAMP(ts) PARTITION BY HOUR", context);
        final String error = "error: inconvertible value: 1000 [INT -> DECIMAL(2,0)]\n";
        final String horizon = "SELECT * FROM (SELECT m.ts, h.offset o, s.x sx FROM m HORIZON JOIN s ON (sym) LIST (0s, 1s) AS h) "
                + "WHERE (CASE WHEN sx = %d THEN 1000 ELSE 1 END)::DECIMAL(2,0) > 0";

        // Build independent reference strings for the 10 stopping queries (LIMIT 16).
        // m: x = 1..12_000, sym = x % 3, ts = x * 1_000_000
        // s: x = 1..12_000, sym = x % 3, ts = x * 1_000_000 + 500_000
        // For m.x at offset 0s (ts = x*1s): latest s with same sym and s.ts <= x*1s is x - 3 (or null if x <= 3).
        // For m.x at offset 1s (ts = (x+1)*1s): latest s with same sym and s.ts <= (x+1)*1s is x.
        final StringSink horizonOrderDescRef = new StringSink();
        horizonOrderDescRef.put("ts\to\tsx\n");
        final StringSink horizonAscRef = new StringSink();
        horizonAscRef.put("ts\to\tsx\n");
        for (int x = 1; x <= 8; x++) {
            final String tsStr = formatMicros(x * 1_000_000L);
            final String sx0 = x > 3 ? Integer.toString(x - 3) : "null";
            final String sx1 = Integer.toString(x);
            horizonOrderDescRef.put(tsStr).put("\t1000000\t").put(sx1).put('\n');
            horizonOrderDescRef.put(tsStr).put("\t0\t").put(sx0).put('\n');
            horizonAscRef.put(tsStr).put("\t0\t").put(sx0).put('\n');
            horizonAscRef.put(tsStr).put("\t1000000\t").put(sx1).put('\n');
        }
        final StringSink mAscRef = new StringSink();
        mAscRef.put("ts\tx\n");
        for (int x = 1; x <= 16; x++) {
            mAscRef.put(formatMicros(x * 1_000_000L)).put('\t').put(x).put('\n');
        }
        final StringSink mDescRef = new StringSink();
        mDescRef.put("ts\tx\n");
        for (int x = 12_000; x > 12_000 - 16; x--) {
            mDescRef.put(formatMicros(x * 1_000_000L)).put('\t').put(x).put('\n');
        }
        final StringSink asofRef = new StringSink();
        asofRef.put("ts\tx\tsx\n");
        for (int x = 1; x <= 16; x++) {
            asofRef.put(formatMicros(x * 1_000_000L)).put('\t').put(x).put('\t').put(x > 3 ? Integer.toString(x - 3) : "null").put('\n');
        }
        // SPLICE JOIN ON (sym): m.x at x*1s, s.x at x*1s + 0.5s. Alternating m(1), s(1), m(2), s(2), ...
        // Row for m(x) pairs with s(x-3) (or null if x<=3); row for s(x) pairs with m(x).
        final StringSink spliceRef = new StringSink();
        spliceRef.put("ts\tx\tsx\n");
        for (int x = 1; x <= 8; x++) {
            spliceRef.put(formatMicros(x * 1_000_000L)).put('\t').put(x).put('\t').put(x > 3 ? Integer.toString(x - 3) : "null").put('\n');
            spliceRef.put(formatMicros(x * 1_000_000L)).put('\t').put(x).put('\t').put(x).put('\n');
        }
        // WINDOW JOIN ON (sym) RANGE BETWEEN 1s PRECEDING AND 1s FOLLOWING (default INCLUDE PREVAILING):
        // For m(x), window is [(x-1)*1s, (x+1)*1s]. Same-sym s rows are at (x+3k)*1s + 0.5s.
        // In [x-1, x+1]: only k=0 (x + 0.5s) falls inside the window; no s row at exact lo = x-1, so prevailing s(x-3) is included if x > 3!
        final StringSink windowRef = new StringSink();
        windowRef.put("ts\tx\tc\n");
        for (int x = 1; x <= 16; x++) {
            windowRef.put(formatMicros(x * 1_000_000L)).put('\t').put(x).put('\t').put(x > 3 ? 2 : 1).put('\n');
        }

        final String[][] stopping = {
                {horizon + " ORDER BY ts, o DESC LIMIT 16", "5", "20", horizonOrderDescRef.toString()},
                {horizon + " LIMIT 16", "5", "20", horizonAscRef.toString()},
                {"SELECT m.ts, h.offset o, s.x sx FROM m HORIZON JOIN s ON (sym) LIST (0s, 1s) AS h "
                        + "WHERE (CASE WHEN m.x = %d THEN 1000 ELSE 1 END)::DECIMAL(2,0) > 0 ORDER BY m.ts, o DESC LIMIT 16", "5", "20", horizonOrderDescRef.toString()},
                {"SELECT ts, x FROM m WHERE (CASE WHEN x = %d THEN 1000 ELSE 1 END)::DECIMAL(2,0) > 0 ORDER BY ts, x DESC LIMIT 16", "5", "20", mAscRef.toString()},
                {"SELECT ts, x FROM m WHERE (CASE WHEN x = %d THEN 1000 ELSE 1 END)::DECIMAL(2,0) > 0 ORDER BY ts DESC, x LIMIT 16", "11_995", "11_900", mDescRef.toString()},
                {"SELECT ts, x FROM m WHERE (CASE WHEN x = %d THEN 1000 ELSE 1 END)::DECIMAL(2,0) > 0 LIMIT 16", "5", "20", mAscRef.toString()},
                {"SELECT m.ts, m.x, s.x sx FROM m ASOF JOIN s ON (sym) WHERE (CASE WHEN s.x = %d THEN 1000 ELSE 1 END)::DECIMAL(2,0) > 0 "
                        + "ORDER BY m.ts, sx DESC LIMIT 16", "5", "20", asofRef.toString()},
                {"SELECT m.ts, m.x, s.x sx FROM m ASOF JOIN s ON (sym) WHERE (CASE WHEN s.x = %d THEN 1000 ELSE 1 END)::DECIMAL(2,0) > 0 LIMIT 16", "5", "20", asofRef.toString()},
                {"SELECT m.ts, m.x, s.x sx FROM m SPLICE JOIN s ON (sym) WHERE (CASE WHEN m.x = %d THEN 1000 ELSE 1 END)::DECIMAL(2,0) > 0 LIMIT 16", "5", "20", spliceRef.toString()},
                {"SELECT m.ts, m.x, count() c FROM m WINDOW JOIN s ON (sym) RANGE BETWEEN 1 second PRECEDING AND 1 second FOLLOWING "
                        + "WHERE (CASE WHEN m.x = %d THEN 1000 ELSE 1 END)::DECIMAL(2,0) > 0 LIMIT 16", "5", "20", windowRef.toString()}
        };
        for (String[] query : stopping) {
            final String reference = query[3];
            TestUtils.assertEquals(query[0], reference, horizonFaultRows(compiler, context, String.format(query[0], 0), QueryEngine.BATCH));
            final String failed = horizonFaultRows(compiler, context, String.format(query[0], Numbers.parseInt(query[1])), QueryEngine.BATCH);
            Assert.assertTrue(query[0] + '\n' + failed, failed.endsWith(error) && reference.startsWith(failed.substring(0, failed.length() - error.length())));
            TestUtils.assertEquals(query[0], reference, horizonFaultRows(compiler, context, String.format(query[0], Numbers.parseInt(query[2])), QueryEngine.BATCH));
        }
        final String[][] draining = {
                {"SELECT ts, x FROM m WHERE (CASE WHEN x = %d THEN 1000 ELSE 1 END)::DECIMAL(2,0) > 0 ORDER BY x DESC LIMIT 3", "ts\tx\n"},
                {"SELECT m.ts, m.x, s.x sx FROM m SPLICE JOIN s ON (sym) WHERE (CASE WHEN m.x = %d THEN 1000 ELSE 1 END)::DECIMAL(2,0) > 0 "
                        + "ORDER BY m.ts, sx DESC LIMIT 16", "ts\tx\tsx\n"},
                {"SELECT sym, count() c FROM m WHERE (CASE WHEN x = %d THEN 1000 ELSE 1 END)::DECIMAL(2,0) > 0 GROUP BY sym LIMIT 2", "sym\tc\n"}
        };
        for (String[] query : draining) {
            for (int row : new int[]{5, 11_000}) {
                TestUtils.assertEquals(query[0], query[1] + error, horizonFaultRows(compiler, context, String.format(query[0], row), QueryEngine.BATCH));
            }
        }
        TestUtils.assertEquals("count\n12000\n", horizonFaultRows(compiler, context, "SELECT count() FROM m", QueryEngine.BATCH));
        engine.execute("DROP TABLE m", context);
        engine.execute("DROP TABLE s", context);
    }

    private static void assertBatchMemoryFloorAt(SqlCompiler compiler, SqlExecutionContext context, String sql, String expected, long limit) throws Exception {
        final QueryEngine previousEngine = context.getQueryEngine();
        context.setQueryEngine(QueryEngine.BATCH);
        try (RecordCursorFactory factory = compiler.compile(sql, context).getRecordCursorFactory()) {
            final StringSink actual = new StringSink();
            Assert.assertNotNull(sql, memoryFloorRows(factory, context, 0, actual));
            TestUtils.assertEquals(sql, expected, actual);
            for (int i = 0; i < 2; i++) {
                if (limit > 0) {
                    final PlanAnalysis evidence = memoryFloorRows(factory, context, limit, actual);
                    Assert.assertNotNull(sql + " under " + limit + ", execution " + i, evidence);
                    TestUtils.assertEquals(sql, expected, actual);
                    Assert.assertTrue(sql, evidence.getMetric(PlanAnalysis.Metric.PEAK_RETAINED_BYTES) <= limit / 2);
                }
                Assert.assertNull(sql, memoryFloorRows(factory, context, 512, actual));
                Assert.assertNull(context.getMemoryTracker());
            }
        } finally {
            context.setQueryEngine(previousEngine);
        }
    }

    private static void assertBatchOnContext(SqlCompiler compiler, SqlExecutionContext context, String sql, String expected) throws SqlException {
        TestUtils.assertEquals(sql, expected, printRows(compiler, context, sql, QueryEngine.BATCH));
    }

    private static void assertBatchOnContextLimitSubset(
            SqlCompiler compiler,
            SqlExecutionContext context,
            String sql,
            String fullExpected,
            int expectedRows
    ) throws SqlException {
        final String actual = printRows(compiler, context, sql, QueryEngine.BATCH);
        final String[] actualLines = actual.split("\n");
        Assert.assertEquals(sql, expectedRows + 1, actualLines.length);
        final String[] fullLines = fullExpected.split("\n");
        TestUtils.assertEquals(sql, fullLines[0], actualLines[0]);
        final List<String> pool = new ArrayList<>(Arrays.asList(fullLines).subList(1, fullLines.length));
        Collections.sort(pool);
        for (int i = 1; i < actualLines.length; i++) {
            final int index = Collections.binarySearch(pool, actualLines[i]);
            Assert.assertTrue(sql + ": " + actualLines[i], index >= 0);
            pool.remove(index);
        }
    }

    private static void assertBatchOnContextUnordered(SqlCompiler compiler, SqlExecutionContext context, String sql, String expected) throws SqlException {
        TestUtils.assertEquals(sql, sortedRows(expected), sortedRows(printRows(compiler, context, sql, QueryEngine.BATCH)));
    }

    private static void assertBatchWindowJoinInPlace(SqlCompiler compiler, SqlExecutionContext context, String sql, String expected) throws SqlException {
        final QueryEngine previousEngine = context.getQueryEngine();
        context.setQueryEngine(QueryEngine.BATCH);
        try {
            final StringSink sink = new StringSink();
            TestUtils.printSql(compiler, context, "EXPLAIN " + sql, sink);
            TestUtils.assertNotContains(sql, sink, "Ordered Build");
            sink.clear();
            TestUtils.printSql(compiler, context, sql, sink);
            TestUtils.assertEquals(sql, expected, sink);
        } finally {
            context.setQueryEngine(previousEngine);
        }
    }

    private static long floorWithTz(
            TimestampDriver driver,
            long timestamp,
            TimeZoneRules tzRules,
            long fixedTzOffset,
            char unit,
            int stride,
            long origin,
            boolean returnUtc
    ) {
        if (timestamp == Numbers.LONG_NULL) {
            return Numbers.LONG_NULL;
        }
        final TimestampDriver.TimestampFloorWithOriginMethod floorFunc = driver.getTimestampFloorWithOriginMethod(unit);
        if (tzRules == null) {
            final long local = CommonUtils.shiftWithinRange(timestamp, fixedTzOffset);
            if (local == Numbers.LONG_NULL) {
                return Numbers.LONG_NULL;
            }
            final long result = floorFunc.floor(local, stride, origin);
            return returnUtc ? CommonUtils.shiftWithinRange(result, -fixedTzOffset) : result;
        }
        if (returnUtc) {
            if (CommonUtils.isSubDayUnit(unit)) {
                final long off = tzRules.getStandardOffset();
                final long local = CommonUtils.shiftWithinRange(timestamp, off);
                if (local == Numbers.LONG_NULL) {
                    return Numbers.LONG_NULL;
                }
                return CommonUtils.shiftWithinRange(floorFunc.floor(local, stride, origin), -off);
            }
            final long local = floorFunc.floor(CommonUtils.floorUtcToLocal(tzRules, timestamp, unit), stride, origin);
            return local != Numbers.LONG_NULL ? CommonUtils.floorLocalToUtc(tzRules, local, unit) : Numbers.LONG_NULL;
        }
        if (!CommonUtils.isSubDayUnit(unit)) {
            return floorFunc.floor(CommonUtils.floorUtcToLocal(tzRules, timestamp, unit), stride, origin);
        }
        final long off = tzRules.getOffset(timestamp);
        final long local = CommonUtils.shiftWithinRange(timestamp, off);
        final long result = local == Numbers.LONG_NULL ? Numbers.LONG_NULL : floorFunc.floor(local, stride, origin);
        final long gapDuration = result != Numbers.LONG_NULL ? tzRules.getDstGapOffset(result) : 0;
        return gapDuration != 0 ? floorFunc.floor(result - gapDuration, stride, origin) : result;
    }

    private static String formatDate(long millis) {
        if (millis == Numbers.LONG_NULL) {
            return "";
        }
        final StringSink sink = new StringSink();
        DateFormatUtils.appendDateTime(sink, millis);
        return sink.toString();
    }

    private static String formatDouble(double v) {
        if (!Numbers.isFinite(v)) {
            return "null";
        }
        final StringSink sink = new StringSink();
        sink.put(v);
        return sink.toString();
    }

    private static String formatInterval(long lo, long hi, int intervalType) {
        if (lo == Numbers.LONG_NULL && hi == Numbers.LONG_NULL) {
            return "";
        }
        final StringSink sink = new StringSink();
        new Interval().of(lo, hi).toSink(sink, intervalType);
        return sink.toString();
    }

    private static String formatMicros(long micros) {
        if (micros == Numbers.LONG_NULL) {
            return "";
        }
        final StringSink sink = new StringSink();
        MicrosTimestampDriver.INSTANCE.append(sink, micros);
        return sink.toString();
    }

    private static String formatNanos(long nanos) {
        if (nanos == Numbers.LONG_NULL) {
            return "";
        }
        final StringSink sink = new StringSink();
        NanosTimestampDriver.INSTANCE.append(sink, nanos);
        return sink.toString();
    }

    private static int[][] horizonJoin(
            TableData master,
            TableData slave,
            long[] offsets,
            @Nullable IntFunction<Object> masterKey,
            @Nullable IntFunction<Object> slaveKey
    ) {
        final boolean isMixed = master.isNanoTs() != slave.isNanoTs();
        final boolean masterIsMicro = !master.isNanoTs();
        final int[][] matched = new int[master.rowCount][offsets.length];
        for (int o = 0; o < offsets.length; o++) {
            final long off = offsets[o];
            final HashMap<Object, Integer> latestByKey = masterKey != null ? new HashMap<>() : null;
            int latest = -1;
            int j = 0;
            for (int i = 0; i < master.rowCount; i++) {
                final long mTsRaw = master.ts(i);
                if (mTsRaw == Numbers.LONG_NULL) {
                    matched[i][o] = -1;
                    continue;
                }
                final long hTsRaw = mTsRaw + off;
                final long hTs = isMixed && masterIsMicro ? hTsRaw * 1_000L : hTsRaw;
                while (j < slave.rowCount) {
                    final long sTs = isMixed ? slave.tsNanos(j) : slave.ts(j);
                    if (sTs <= hTs) {
                        if (latestByKey != null) {
                            latestByKey.put(slaveKey.apply(j), j);
                        } else {
                            latest = j;
                        }
                        j++;
                    } else {
                        break;
                    }
                }
                if (latestByKey != null) {
                    final Integer idx = latestByKey.get(masterKey.apply(i));
                    matched[i][o] = idx != null ? idx : -1;
                } else {
                    matched[i][o] = latest;
                }
            }
        }
        return matched;
    }

    private static int lowerBound(long[] sorted, long target) {
        int lo = 0;
        int hi = sorted.length;
        while (lo < hi) {
            final int mid = (lo + hi) >>> 1;
            if (sorted[mid] < target) {
                lo = mid + 1;
            } else {
                hi = mid;
            }
        }
        return lo;
    }

    private static String nullCell(int columnType) {
        return switch (ColumnType.tagOf(columnType)) {
            case ColumnType.INT, ColumnType.LONG, ColumnType.FLOAT, ColumnType.DOUBLE, ColumnType.NULL,
                 ColumnType.ARRAY -> "null";
            case ColumnType.BOOLEAN -> "false";
            case ColumnType.BYTE, ColumnType.SHORT -> "0";
            default -> "";
        };
    }

    private static int rndRangeInt(Rnd rnd, int lo, int hi) {
        rnd.nextInt();
        return lo + rnd.nextPositiveInt() % (hi - lo + 1);
    }

    private static long rndRangeLong(Rnd rnd, long lo, long hi) {
        rnd.nextInt();
        return lo + rnd.nextPositiveLong() % (hi - lo + 1);
    }

    private static int[][] spliceJoin(
            TableData master,
            TableData slave,
            @Nullable IntFunction<Object> masterKey,
            @Nullable IntFunction<Object> slaveKey
    ) {
        final boolean isMixed = master.isNanoTs() != slave.isNanoTs();
        final IntList mOut = new IntList();
        final IntList sOut = new IntList();
        final HashMap<Object, Integer> masterLatest = new HashMap<>();
        final HashMap<Object, Integer> slaveLatest = new HashMap<>();
        final ObjList<Object> pendingKeys = new ObjList<>();
        final IntList pendingMasterRows = new IntList();
        int m = 0;
        int s = 0;
        while (m < master.rowCount || s < slave.rowCount) {
            final int order = s == slave.rowCount ? -1 : m == master.rowCount ? 1
                                                         : Long.compare(isMixed ? master.tsNanos(m) : master.ts(m), isMixed ? slave.tsNanos(s) : slave.ts(s));
            if (order < 0) {
                final Object mk = masterKey != null ? masterKey.apply(m) : null;
                final Integer partner = slaveLatest.get(mk);
                masterLatest.put(mk, m);
                mOut.add(m++);
                sOut.add(partner != null ? partner : -1);
                continue;
            }
            if (order > 0) {
                final Object sk = slaveKey != null ? slaveKey.apply(s) : null;
                final Integer partner = masterLatest.get(sk);
                slaveLatest.put(sk, s);
                mOut.add(partner != null ? partner : -1);
                sOut.add(s++);
                continue;
            }
            final long groupTs = isMixed ? master.tsNanos(m) : master.ts(m);
            pendingKeys.clear();
            pendingMasterRows.clear();
            while (m < master.rowCount && (isMixed ? master.tsNanos(m) : master.ts(m)) == groupTs
                    && s < slave.rowCount && (isMixed ? slave.tsNanos(s) : slave.ts(s)) == groupTs) {
                final Object sk = slaveKey != null ? slaveKey.apply(s) : null;
                int matchedPending = -1;
                for (int p = 0, pn = pendingMasterRows.size(); p < pn; p++) {
                    if (pendingMasterRows.getQuick(p) >= 0 && Objects.equals(pendingKeys.getQuick(p), sk)) {
                        matchedPending = p;
                        break;
                    }
                }
                if (matchedPending >= 0) {
                    final int mRow = pendingMasterRows.getQuick(matchedPending);
                    pendingMasterRows.setQuick(matchedPending, -1);
                    slaveLatest.put(sk, s);
                    mOut.add(mRow);
                    sOut.add(s++);
                    continue;
                }
                final Object mk = masterKey != null ? masterKey.apply(m) : null;
                final int mRow = m++;
                masterLatest.put(mk, mRow);
                if (Objects.equals(mk, sk)) {
                    slaveLatest.put(sk, s);
                    mOut.add(mRow);
                    sOut.add(s++);
                } else {
                    pendingKeys.add(mk);
                    pendingMasterRows.add(mRow);
                }
            }
            while (s < slave.rowCount && (isMixed ? slave.tsNanos(s) : slave.ts(s)) == groupTs) {
                final Object sk = slaveKey != null ? slaveKey.apply(s) : null;
                int matchedPending = -1;
                for (int p = 0, pn = pendingMasterRows.size(); p < pn; p++) {
                    if (pendingMasterRows.getQuick(p) >= 0 && Objects.equals(pendingKeys.getQuick(p), sk)) {
                        matchedPending = p;
                        break;
                    }
                }
                final Integer partner;
                if (matchedPending >= 0) {
                    partner = pendingMasterRows.getQuick(matchedPending);
                    pendingMasterRows.setQuick(matchedPending, -1);
                } else {
                    partner = masterLatest.get(sk);
                }
                slaveLatest.put(sk, s);
                mOut.add(partner != null ? partner : -1);
                sOut.add(s++);
            }
            for (int p = 0, pn = pendingMasterRows.size(); p < pn; p++) {
                final int mRow = pendingMasterRows.getQuick(p);
                if (mRow >= 0) {
                    final Integer partner = slaveLatest.get(pendingKeys.getQuick(p));
                    mOut.add(mRow);
                    sOut.add(partner != null ? partner : -1);
                }
            }
            while (m < master.rowCount && (isMixed ? master.tsNanos(m) : master.ts(m)) == groupTs) {
                final Object mk = masterKey != null ? masterKey.apply(m) : null;
                final Integer partner = slaveLatest.get(mk);
                masterLatest.put(mk, m);
                mOut.add(m++);
                sOut.add(partner != null ? partner : -1);
            }
        }
        final int count = mOut.size();
        final int[] mArr = new int[count];
        final int[] sArr = new int[count];
        for (int i = 0; i < count; i++) {
            mArr[i] = mOut.getQuick(i);
            sArr[i] = sOut.getQuick(i);
        }
        return new int[][]{mArr, sArr};
    }

    private static int upperBound(long[] sorted, long target) {
        int lo = 0;
        int hi = sorted.length;
        while (lo < hi) {
            final int mid = (lo + hi) >>> 1;
            if (sorted[mid] <= target) {
                lo = mid + 1;
            } else {
                hi = mid;
            }
        }
        return lo;
    }

    private static void windowJoinForMaster(
            long[] slaveTs,
            long lo,
            long hi,
            boolean includePrevailing,
            IntPredicate slaveFilter,
            IntConsumer onMatch
    ) {
        final int firstIn = lowerBound(slaveTs, lo);
        final int endIn = upperBound(slaveTs, hi);
        if (includePrevailing) {
            boolean hasAtLo = false;
            for (int j = firstIn; j < endIn && slaveTs[j] == lo; j++) {
                if (slaveFilter.test(j)) {
                    hasAtLo = true;
                    break;
                }
            }
            if (!hasAtLo) {
                for (int j = firstIn - 1; j >= 0; j--) {
                    if (slaveFilter.test(j)) {
                        onMatch.accept(j);
                        break;
                    }
                }
            }
        }
        for (int j = firstIn; j < endIn; j++) {
            if (slaveFilter.test(j)) {
                onMatch.accept(j);
            }
        }
    }

    private void assertBatchBindings(String sql, long[][] bindings, String[] expectedOutputs) throws Exception {
        bindVariableService.clear();
        final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
        sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
        try (RecordCursorFactory factory = select(sql)) {
            for (int b = 0; b < bindings.length; b++) {
                for (int i = 0; i < bindings[b].length; i++) {
                    bindVariableService.setLong(i, bindings[b][i]);
                }
                assertFactory(expectedOutputs[b], factory);
            }
        } finally {
            sqlExecutionContext.setQueryEngine(previousEngine);
        }
    }

    private void assertBatchFails(String sql, String expectedMessage) throws Exception {
        final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
        sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
        try {
            TestUtils.assertContains(sql, failure(sql), expectedMessage);
        } finally {
            sqlExecutionContext.setQueryEngine(previousEngine);
        }
    }

    private void assertBatchHorizonStepFilterCount(String sql, String expected, int most) throws Exception {
        assertBatch(sql, expected, null);
        final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
        sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
        try (RecordCursorFactory factory = select(sql)) {
            final long rows = count(factory, sqlExecutionContext);
            for (int pass = 0; pass < 2; pass++) {
                TestLatchedCounterFunctionFactory.reset(null);
                final AtomicReference<TaskWait> registered = new AtomicReference<>();
                final TaskWait.Sink previous = pass == 0 ? null : TaskWait.enter(registered::set);
                try {
                    Assert.assertEquals(sql, rows, pass == 0 ? count(factory, sqlExecutionContext) : countResumingWaits(factory, registered));
                } finally {
                    if (pass > 0) {
                        TaskWait.enter(previous);
                    }
                }
                final int filtered = TestLatchedCounterFunctionFactory.getCount();
                Assert.assertTrue(sql + " filtered " + filtered, filtered <= most);
            }
        } finally {
            sqlExecutionContext.setQueryEngine(previousEngine);
        }
    }

    private void assertBatchNumeric(String sql, String expected, @Nullable String timestamp) throws Exception {
        final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
        sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
        try (RecordCursorFactory factory = select(sql)) {
            final RecordMetadata metadata = factory.getMetadata();
            final String actualTs = metadata.getTimestampIndex() < 0 ? null : metadata.getColumnName(metadata.getTimestampIndex());
            Assert.assertEquals(sql, timestamp, actualTs);
            final String actual = print(factory);
            assertWithinNumericRule(expected, actual);
            assertFactory(actual, factory);
        } finally {
            sqlExecutionContext.setQueryEngine(previousEngine);
        }
    }

    private void assertBatchPending(String sql, String expected, int period) throws Exception {
        final LongHashSet paused = new LongHashSet();
        final ConcurrentLinkedQueue<Runnable> wakes = new ConcurrentLinkedQueue<>();
        TestLatchedCounterFunctionFactory.reset(new TestLatchedCounterFunctionFactory.Callback() {
            @Override
            public boolean canReadAhead() {
                return true;
            }

            @Override
            public boolean onGet(Record rec, int count) {
                Assert.assertTrue("the first input column of " + sql + " is no LONG", BatchTestHooks.isLongWide(rec, 0));
                final long id = rec.getLong(0);
                if (id % period == 0 && TaskWait.current() != null) {
                    synchronized (paused) {
                        if (!paused.add(id)) {
                            return true;
                        }
                    }
                    throw deferredWait(wakes);
                }
                return true;
            }
        });
        final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
        sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
        final TaskWait.Sink previous = TaskWait.enter(wait -> {
        });
        try (RecordCursorFactory factory = select(sql); RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
            final ResultBatch result = Objects.requireNonNull(ResultBatch.of(cursor));
            final RecordMetadata metadata = factory.getMetadata();
            final StringSink actual = new StringSink();
            CursorPrinter.println(metadata, actual);
            ResultBatch.Status status;
            while ((status = result.poll()) != ResultBatch.Status.END) {
                if (status == ResultBatch.Status.FAILED) {
                    throw result.getFailure();
                }
                for (Runnable wake; (wake = wakes.poll()) != null; ) {
                    wake.run();
                }
                while (result.remaining() > 0) {
                    CursorPrinter.println(result.nextRow(), metadata, actual);
                }
            }
            TestUtils.assertEquals(sql, expected, actual);
            synchronized (paused) {
                Assert.assertTrue(paused.size() > 0);
            }
        } finally {
            TaskWait.enter(previous);
            TestLatchedCounterFunctionFactory.reset(null);
            sqlExecutionContext.setQueryEngine(previousEngine);
        }
        assertInjectedPendingMatches(sql);
    }

    private void assertBatchSpliceJoin(
            long[] masterTimestamps,
            String[] masterKeys,
            long[] slaveTimestamps,
            String[] slaveKeys,
            @Nullable String expected
    ) throws Exception {
        execute("DROP TABLE IF EXISTS m");
        execute("DROP TABLE IF EXISTS s");
        execute("CREATE TABLE m (v INT, k SYMBOL, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
        execute("CREATE TABLE s (v INT, k SYMBOL, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
        insertSpliceRows("m", masterTimestamps, masterKeys);
        insertSpliceRows("s", slaveTimestamps, slaveKeys);
        final String model = spliceJoinModel(masterTimestamps, masterKeys, slaveTimestamps, slaveKeys);
        if (expected != null) {
            TestUtils.assertEquals(expected, model);
        }
        assertBatch("SELECT m.v mv, s.v sv FROM m SPLICE JOIN s ON (k)", model, null);
        final String[] noKeys = new String[Math.max(masterKeys.length, slaveKeys.length)];
        final String keylessModel = spliceJoinModel(masterTimestamps, Arrays.copyOf(noKeys, masterKeys.length), slaveTimestamps,
                Arrays.copyOf(noKeys, slaveKeys.length));
        assertBatch("SELECT m.v mv, s.v sv FROM m SPLICE JOIN s", keylessModel, null);
    }

    private void assertBatchWaitSuspends(int workers, int pageFrameRows, String[] expectedOutputs, boolean isNumeric, String... queries) throws Exception {
        final AtomicInteger polls = new AtomicInteger();
        final AtomicBooleanCircuitBreaker breaker = new AtomicBooleanCircuitBreaker(engine) {
            @Override
            public void statefulThrowExceptionIfTrippedTimeThrottledOrYield() {
                if (StackWalker.getInstance().walk(frames -> frames.anyMatch(frame -> frame.getClassName().equals(WaitWalFunction.class.getName())))) {
                    polls.incrementAndGet();
                    cancel();
                }
                super.statefulThrowExceptionIfTrippedTimeThrottledOrYield();
            }
        };
        try (SqlExecutionContextImpl context = new SqlExecutionContextImpl(engine, workers)
                .with(sqlExecutionContext.getSecurityContext(), null, null, -1, breaker)) {
            context.setQueryEngine(QueryEngine.BATCH);
            if (pageFrameRows > 0) {
                context.changePageFrameSizes(pageFrameRows, pageFrameRows);
            }
            for (int q = 0; q < queries.length; q++) {
                final String sql = queries[q];
                execute("INSERT INTO waiting VALUES (0)");
                TestLatchedCounterFunctionFactory.reset(null);
                final AtomicReference<TaskWait> wait = new AtomicReference<>();
                final StringSink actual = new StringSink();
                boolean isSuspended = false;
                context.setRandom(new Rnd(1, 2));
                try (RecordCursorFactory factory = select(sql, context); RecordCursor cursor = factory.getCursor(context)) {
                    CursorPrinter.println(factory.getMetadata(), actual);
                    final TaskWait.Sink previous = TaskWait.enter(wait::set);
                    try {
                        while (true) {
                            try {
                                if (!cursor.hasNext()) {
                                    break;
                                }
                            } catch (QueryPendingException e) {
                                Assert.assertNotNull(sql, wait.getAndSet(null));
                                isSuspended = true;
                                drainWalQueue();
                                continue;
                            }
                            CursorPrinter.println(cursor.getRecord(), factory.getMetadata(), actual);
                        }
                    } finally {
                        TaskWait.enter(previous);
                    }
                }
                Assert.assertTrue(sql, isSuspended);
                Assert.assertEquals(sql, 0, polls.get());
                final int calls = TestLatchedCounterFunctionFactory.getCount();
                // Verify suspended run matches unsuspended run (rows and counter calls)
                TestLatchedCounterFunctionFactory.reset(null);
                context.setRandom(new Rnd(1, 2));
                final StringSink unsuspended = new StringSink();
                try (RecordCursorFactory factory = select(sql, context); RecordCursor cursor = factory.getCursor(context)) {
                    CursorPrinter.println(factory.getMetadata(), unsuspended);
                    while (cursor.hasNext()) {
                        CursorPrinter.println(cursor.getRecord(), factory.getMetadata(), unsuspended);
                    }
                }
                TestUtils.assertEquals(sql, unsuspended, actual);
                Assert.assertEquals(sql, TestLatchedCounterFunctionFactory.getCount(), calls);
                if (expectedOutputs[q] != null) {
                    if (isNumeric) {
                        assertWithinNumericRule(expectedOutputs[q], actual.toString());
                    } else {
                        TestUtils.assertEquals(sql, expectedOutputs[q], actual);
                    }
                }
            }
        } finally {
            TestLatchedCounterFunctionFactory.reset(null);
        }
    }

    private void assertBatchWindowJoinKeys(TableData a, TableData b, String condition, String matching, BiPredicate<Integer, Integer> keyMatch) throws Exception {
        final String select = "SELECT a.ts, count() c, sum(b.a_long) s, first(b.ts) f, last(b.a_int) l FROM all_types a WINDOW JOIN b ON (" + condition;
        final String[] sqls = {
                select + ") RANGE BETWEEN 5 MINUTES PRECEDING AND 1 MINUTE FOLLOWING EXCLUDE PREVAILING",
                select + ") RANGE BETWEEN 15 SECONDS PRECEDING AND CURRENT ROW INCLUDE PREVAILING",
                select + " AND b.a_short < a.a_short) RANGE BETWEEN 5 MINUTES PRECEDING AND CURRENT ROW INCLUDE PREVAILING"
        };
        final long[] prec = {300_000_000L, 15_000_000L, 300_000_000L};
        final long[] foll = {60_000_000L, 0L, 0L};
        final boolean[] prev = {false, true, true};
        final int aShortCol = a.col("a_short");
        final int bShortCol = b.col("a_short");
        final int bLongCol = b.col("a_long");
        final int bIntCol = b.col("a_int");
        final int bTsCol = b.tsCol;
        for (int q = 0; q < sqls.length; q++) {
            final boolean checkShort = q == 2;
            final StringSink expected = new StringSink();
            expected.put("ts\tc\ts\tf\tl\n");
            for (int i = 0; i < a.rowCount; i++) {
                final int mi = i;
                final long lo = a.ts[i] - prec[q];
                final long hi = a.ts[i] + foll[q];
                final long[] count = {0};
                final long[] sum = {0};
                final boolean[] hasSum = {false};
                final int[] firstRow = {-1};
                final int[] lastRow = {-1};
                windowJoinForMaster(b.ts, lo, hi, prev[q],
                        j -> keyMatch.test(mi, j) && (!checkShort || b.longVals[j][bShortCol] < a.longVals[mi][aShortCol]),
                        j -> {
                            count[0]++;
                            if (!b.isNull[j][bLongCol]) {
                                sum[0] += b.longVals[j][bLongCol];
                                hasSum[0] = true;
                            }
                            if (firstRow[0] < 0) {
                                firstRow[0] = j;
                            }
                            lastRow[0] = j;
                        });
                expected.put(a.cells[i][a.tsCol]).put('\t')
                        .put(count[0]).put('\t')
                        .put(hasSum[0] ? Long.toString(sum[0]) : "null").put('\t')
                        .put(firstRow[0] >= 0 ? b.cells[firstRow[0]][bTsCol] : "").put('\t')
                        .put(lastRow[0] >= 0 ? b.cells[lastRow[0]][bIntCol] : "null").put('\n');
            }
            assertBatch(sqls[q], expected.toString(), "ts");
            final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            try {
                TestUtils.assertContains(explain(sqls[q]), matching);
            } finally {
                sqlExecutionContext.setQueryEngine(previousEngine);
            }
        }
    }

    private void assertSeededBatch(String sql, String expected) throws Exception {
        final Rnd rnd = new Rnd(42, 7);
        sqlExecutionContext.setRandom(rnd);
        try {
            final StringSink actual = new StringSink();
            withQueryEngine(QueryEngine.BATCH, () -> printSql(sql, actual));
            TestUtils.assertEquals(sql, expected, actual);
        } finally {
            sqlExecutionContext.setRandom(null);
        }
    }

    private TableData loadTable(String tableName) throws SqlException {
        try (SqlCompiler compiler = engine.getSqlCompiler()) {
            return TableData.load(compiler, sqlExecutionContext, tableName);
        }
    }

    private static final class TableData {
        final String[][] cells;
        final String[] colNames;
        final int[] colTypes;
        final double[][] doubleVals;
        final boolean[][] isNull;
        final long[][] longVals;
        final int rowCount;
        final long[] ts;
        final int tsCol;

        TableData(
                String[] colNames,
                int[] colTypes,
                int tsCol,
                String[][] cells,
                boolean[][] isNull,
                long[][] longVals,
                double[][] doubleVals,
                long[] ts
        ) {
            this.colNames = colNames;
            this.colTypes = colTypes;
            this.tsCol = tsCol;
            this.cells = cells;
            this.isNull = isNull;
            this.longVals = longVals;
            this.doubleVals = doubleVals;
            this.ts = ts;
            this.rowCount = cells.length;
        }

        static TableData load(SqlCompiler compiler, SqlExecutionContext context, String tableName) throws SqlException {
            final QueryEngine previousEngine = context.getQueryEngine();
            context.setQueryEngine(QueryEngine.BATCH);
            try (RecordCursorFactory factory = compiler.compile("SELECT * FROM " + tableName, context).getRecordCursorFactory();
                 RecordCursor cursor = factory.getCursor(context)) {
                final RecordMetadata meta = factory.getMetadata();
                final int colCount = meta.getColumnCount();
                final String[] colNames = new String[colCount];
                final int[] colTypes = new int[colCount];
                for (int c = 0; c < colCount; c++) {
                    colNames[c] = meta.getColumnName(c);
                    colTypes[c] = meta.getColumnType(c);
                }
                final int tsCol = meta.getTimestampIndex();
                final ArrayList<String[]> cellList = new ArrayList<>();
                final ArrayList<boolean[]> nullList = new ArrayList<>();
                final ArrayList<long[]> longList = new ArrayList<>();
                final ArrayList<double[]> doubleList = new ArrayList<>();
                final StringSink sink = new StringSink();
                final Decimal128 dec128 = new Decimal128();
                final Decimal256 dec256 = new Decimal256();
                final Record rec = cursor.getRecord();
                while (cursor.hasNext()) {
                    final String[] rowCells = new String[colCount];
                    final boolean[] rowNulls = new boolean[colCount];
                    final long[] rowLongs = new long[colCount];
                    final double[] rowDoubles = new double[colCount];
                    for (int c = 0; c < colCount; c++) {
                        sink.clear();
                        CursorPrinter.printColumn(rec, meta, c, sink);
                        rowCells[c] = sink.toString();
                        final int type = colTypes[c];
                        switch (ColumnType.tagOf(type)) {
                            case ColumnType.BOOLEAN -> rowLongs[c] = rec.getBool(c) ? 1L : 0L;
                            case ColumnType.BYTE -> rowLongs[c] = rec.getByte(c);
                            case ColumnType.SHORT -> rowLongs[c] = rec.getShort(c);
                            case ColumnType.CHAR -> {
                                final char ch = rec.getChar(c);
                                rowNulls[c] = ch == 0;
                                rowLongs[c] = ch;
                            }
                            case ColumnType.INT -> {
                                final int v = rec.getInt(c);
                                rowNulls[c] = v == Numbers.INT_NULL;
                                rowLongs[c] = v;
                                rowDoubles[c] = v == Numbers.INT_NULL ? Double.NaN : v;
                            }
                            case ColumnType.IPv4 -> {
                                final int v = rec.getIPv4(c);
                                rowNulls[c] = v == Numbers.IPv4_NULL;
                                rowLongs[c] = v;
                            }
                            case ColumnType.LONG -> {
                                final long v = rec.getLong(c);
                                rowNulls[c] = v == Numbers.LONG_NULL;
                                rowLongs[c] = v;
                                rowDoubles[c] = v == Numbers.LONG_NULL ? Double.NaN : v;
                            }
                            case ColumnType.DATE -> {
                                final long v = rec.getDate(c);
                                rowNulls[c] = v == Numbers.LONG_NULL;
                                rowLongs[c] = v;
                            }
                            case ColumnType.TIMESTAMP -> {
                                final long v = rec.getTimestamp(c);
                                rowNulls[c] = v == Numbers.LONG_NULL;
                                rowLongs[c] = v;
                            }
                            case ColumnType.FLOAT -> {
                                final float v = rec.getFloat(c);
                                rowNulls[c] = Float.isNaN(v);
                                rowDoubles[c] = v;
                                rowLongs[c] = Float.floatToRawIntBits(v);
                            }
                            case ColumnType.DOUBLE -> {
                                final double v = rec.getDouble(c);
                                rowNulls[c] = Double.isNaN(v);
                                rowDoubles[c] = v;
                                rowLongs[c] = Double.doubleToRawLongBits(v);
                            }
                            case ColumnType.GEOBYTE -> {
                                final byte v = rec.getGeoByte(c);
                                rowNulls[c] = v == GeoHashes.BYTE_NULL;
                                rowLongs[c] = v;
                            }
                            case ColumnType.GEOSHORT -> {
                                final short v = rec.getGeoShort(c);
                                rowNulls[c] = v == GeoHashes.SHORT_NULL;
                                rowLongs[c] = v;
                            }
                            case ColumnType.GEOINT -> {
                                final int v = rec.getGeoInt(c);
                                rowNulls[c] = v == GeoHashes.INT_NULL;
                                rowLongs[c] = v;
                            }
                            case ColumnType.GEOLONG -> {
                                final long v = rec.getGeoLong(c);
                                rowNulls[c] = v == GeoHashes.NULL;
                                rowLongs[c] = v;
                            }
                            case ColumnType.DECIMAL8 -> rowNulls[c] = rec.getDecimal8(c) == Decimals.DECIMAL8_NULL;
                            case ColumnType.DECIMAL16 -> rowNulls[c] = rec.getDecimal16(c) == Decimals.DECIMAL16_NULL;
                            case ColumnType.DECIMAL32 -> rowNulls[c] = rec.getDecimal32(c) == Decimals.DECIMAL32_NULL;
                            case ColumnType.DECIMAL64 -> rowNulls[c] = rec.getDecimal64(c) == Decimals.DECIMAL64_NULL;
                            case ColumnType.DECIMAL128 -> {
                                rec.getDecimal128(c, dec128);
                                rowNulls[c] = dec128.isNull();
                            }
                            case ColumnType.DECIMAL256 -> {
                                rec.getDecimal256(c, dec256);
                                rowNulls[c] = dec256.isNull();
                            }
                            case ColumnType.UUID, ColumnType.LONG128 ->
                                    rowNulls[c] = rec.getLong128Lo(c) == Numbers.LONG_NULL && rec.getLong128Hi(c) == Numbers.LONG_NULL;
                            case ColumnType.LONG256 -> rowNulls[c] = Long256Impl.isNull(rec.getLong256A(c));
                            case ColumnType.STRING -> rowNulls[c] = rec.getStrA(c) == null;
                            case ColumnType.VARCHAR -> rowNulls[c] = rec.getVarcharA(c) == null;
                            case ColumnType.SYMBOL -> rowNulls[c] = rec.getSymA(c) == null;
                            case ColumnType.BINARY -> rowNulls[c] = rec.getBin(c) == null;
                            case ColumnType.ARRAY -> rowNulls[c] = rec.getArray(c, type).isNull();
                            default -> {
                            }
                        }
                    }
                    cellList.add(rowCells);
                    nullList.add(rowNulls);
                    longList.add(rowLongs);
                    doubleList.add(rowDoubles);
                }
                final int n = cellList.size();
                final long[] ts = new long[n];
                for (int i = 0; i < n; i++) {
                    ts[i] = tsCol >= 0 ? longList.get(i)[tsCol] : Numbers.LONG_NULL;
                }
                return new TableData(
                        colNames,
                        colTypes,
                        tsCol,
                        cellList.toArray(new String[0][]),
                        nullList.toArray(new boolean[0][]),
                        longList.toArray(new long[0][]),
                        doubleList.toArray(new double[0][]),
                        ts
                );
            } finally {
                context.setQueryEngine(previousEngine);
            }
        }

        int col(String name) {
            for (int c = 0; c < colNames.length; c++) {
                if (colNames[c].equalsIgnoreCase(name)) {
                    return c;
                }
            }
            throw new IllegalArgumentException("column not found: " + name);
        }

        TableData filter(IntPredicate keep) {
            final IntList kept = new IntList();
            for (int i = 0; i < rowCount; i++) {
                if (keep.test(i)) {
                    kept.add(i);
                }
            }
            final int n = kept.size();
            final String[][] c = new String[n][];
            final boolean[][] nu = new boolean[n][];
            final long[][] l = new long[n][];
            final double[][] d = new double[n][];
            final long[] t = new long[n];
            for (int i = 0; i < n; i++) {
                final int src = kept.getQuick(i);
                c[i] = cells[src];
                nu[i] = isNull[src];
                l[i] = longVals[src];
                d[i] = doubleVals[src];
                t[i] = ts[src];
            }
            return new TableData(colNames, colTypes, tsCol, c, nu, l, d, t);
        }

        boolean isNanoTs() {
            return tsCol >= 0 && ColumnType.isTimestampNano(colTypes[tsCol]);
        }

        Object key(int row, int col) {
            if (isNull[row][col]) {
                return null;
            }
            final int tag = ColumnType.tagOf(colTypes[col]);
            if (tag == ColumnType.FLOAT || tag == ColumnType.DOUBLE) {
                return longVals[row][col];
            }
            return cells[row][col];
        }

        List<Object> multiKey(int row, int... cols) {
            final Object[] arr = new Object[cols.length];
            for (int i = 0; i < cols.length; i++) {
                arr[i] = key(row, cols[i]);
            }
            return Arrays.asList(arr);
        }

        long ts(int row) {
            return ts[row];
        }

        long tsNanos(int row) {
            final long v = ts[row];
            if (v == Numbers.LONG_NULL) {
                return Numbers.LONG_NULL;
            }
            return isNanoTs() ? v : v * 1_000L;
        }
    }
}
