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
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.CursorPrinter;
import io.questdb.cairo.GenericRecordMetadata;
import io.questdb.cairo.GeoHashes;
import io.questdb.cairo.ImplicitCastException;
import io.questdb.cairo.MicrosTimestampDriver;
import io.questdb.cairo.NanosTimestampDriver;
import io.questdb.cairo.TableColumnMetadata;
import io.questdb.cairo.TableReader;
import io.questdb.cairo.TableToken;
import io.questdb.cairo.TableWriter;
import io.questdb.cairo.TimestampDriver;
import io.questdb.cairo.arr.ArrayView;
import io.questdb.cairo.lv.LiveViewCompiledPlan;
import io.questdb.cairo.lv.LiveViewInMemoryTier;
import io.questdb.cairo.lv.LiveViewInstance;
import io.questdb.cairo.lv.LiveViewRefreshJob;
import io.questdb.cairo.lv.WalSegmentPageFrameCursor;
import io.questdb.cairo.security.AllowAllSecurityContext;
import io.questdb.cairo.sql.AtomicBooleanCircuitBreaker;
import io.questdb.cairo.sql.Function;
import io.questdb.cairo.sql.Record;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.cairo.sql.RecordMetadata;
import io.questdb.cairo.sql.SqlExecutionCircuitBreaker;
import io.questdb.cairo.sql.StaticSymbolTable;
import io.questdb.cairo.wal.WalWriter;
import io.questdb.griffin.AggregateLowering;
import io.questdb.griffin.FunctionResolver;
import io.questdb.griffin.LiveViewCompileMode;
import io.questdb.griffin.QueryEngine;
import io.questdb.griffin.SqlCompiler;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.SqlExecutionContextImpl;
import io.questdb.griffin.batch.BatchCopier;
import io.questdb.griffin.batch.plan.BatchExplain;
import io.questdb.griffin.batch.BatchRecord;
import io.questdb.griffin.batch.BatchRecordCursorFactory;
import io.questdb.griffin.batch.BatchTestHooks;
import io.questdb.griffin.batch.BatchView;
import io.questdb.griffin.batch.ColumnView;
import io.questdb.griffin.batch.PlanAnalysis;
import io.questdb.griffin.batch.LiveViewFrameScan;
import io.questdb.griffin.batch.LiveViewWalScan;
import io.questdb.griffin.batch.ResultBatch;
import io.questdb.griffin.engine.functions.bind.BindVariableServiceImpl;
import io.questdb.griffin.engine.functions.catalogue.TxIDCurrentFunctionFactory;
import io.questdb.griffin.engine.functions.constants.StrConstant;
import io.questdb.griffin.engine.functions.groupby.ArgMaxDoubleLongGroupByFunctionFactory;
import io.questdb.griffin.engine.functions.groupby.FirstDoubleGroupByFunctionFactory;
import io.questdb.griffin.engine.functions.groupby.FirstStrGroupByFunctionFactory;
import io.questdb.griffin.engine.functions.groupby.HaversineDistDegreeGroupByFunction;
import io.questdb.griffin.engine.functions.test.TestCloseCounterFunctionFactory;
import io.questdb.griffin.engine.functions.test.TestFaultFunctionFactory;
import io.questdb.griffin.engine.functions.test.TestLatchedCounterFunctionFactory;
import io.questdb.griffin.engine.groupby.InterpolationUtil;
import io.questdb.griffin.engine.groupby.TimestampSampler;
import io.questdb.griffin.engine.groupby.TimestampSamplerFactory;
import io.questdb.griffin.engine.groupby.TimezoneFloorTimestampSampler;
import io.questdb.griffin.engine.lv.LiveViewRecordCursorFactory;
import io.questdb.mp.WorkerPool;
import io.questdb.mp.WorkerPoolMode;
import io.questdb.mp.WorkerPoolUtils;
import io.questdb.mp.continuation.LaunchResult;
import io.questdb.mp.continuation.TaskWait;
import io.questdb.std.Chars;
import io.questdb.std.Files;
import io.questdb.std.IntList;
import io.questdb.std.LongList;
import io.questdb.std.MemoryTag;
import io.questdb.std.MemoryTracker;
import io.questdb.std.MemoryTrackerWorkload;
import io.questdb.std.Misc;
import io.questdb.std.Numbers;
import io.questdb.std.NumericException;
import io.questdb.std.ObjList;
import io.questdb.std.QuietCloseable;
import io.questdb.std.Rnd;
import io.questdb.std.Unsafe;
import io.questdb.std.datetime.CommonUtils;
import io.questdb.std.datetime.DateLocaleFactory;
import io.questdb.std.datetime.TimeZoneRules;
import io.questdb.std.datetime.millitime.Dates;
import io.questdb.std.histogram.org.HdrHistogram.DoubleHistogram;
import io.questdb.std.str.LPSZ;
import io.questdb.std.str.Path;
import io.questdb.std.str.StringSink;
import io.questdb.std.str.Utf8s;
import io.questdb.test.mp.TestWorkerPool;
import io.questdb.test.tools.TestUtils;
import org.jetbrains.annotations.Nullable;
import org.junit.Assert;
import org.junit.Before;
import org.junit.Test;

import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.IntPredicate;
import java.util.function.UnaryOperator;
import java.util.stream.Stream;


public class BatchEngineSampleByAndFillTest extends AbstractBatchEngineTest {
    @Test
    public void testAggregateDeliversGroupsBeforeResultOverflow() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t (k INT, v DECIMAL(76,0))");
            final String big = "9".repeat(76);
            execute("INSERT INTO t VALUES (1, 3), (2, " + big + "m), (2, " + big + "m)");
            final String sql = "SELECT k, sum(v) FROM t GROUP BY k";
            assertBatchRowsBeforeError(sql, "1\t3\n", "sum aggregation failed: an overflow occurred");
        });
    }

    @Test
    public void testCalendarAveragesKeepEachGroupsRowsAcrossStateRuns() throws Exception {
        runParallel(4, (engine, compiler, context) -> {
            // values whose sums are exact in any order, as the kernels add the rows of a group in lanes
            engine.execute("CREATE TABLE calendar_avg_runs AS (SELECT (x*100L)::TIMESTAMP ts,"
                    + " CASE WHEN x%10000 BETWEEN 567 AND 599 THEN ((x/5)%16)::INT ELSE (x%16)::INT END k,"
                    + " CASE WHEN x%17=0 THEN NULL WHEN x%13=1 THEN 1099511627776.0"
                    + " WHEN x%13=3 THEN -1099511627776.0 ELSE (x%7-3)::DOUBLE END d"
                    + " FROM long_sequence(65573)) TIMESTAMP(ts) PARTITION BY HOUR", context);
            final double[][] sums = new double[7][16];
            final long[][] counts = new long[7][16];
            for (long x = 1; x <= 65_573; x++) {
                final int bucket = (int) ((x * 100L) / 1_000_000L);
                final long mod = x % 10_000;
                final int key = (int) (mod >= 567 && mod <= 599 ? (x / 5) % 16 : x % 16);
                if (x % 17 != 0) {
                    final double d = x % 13 == 1 ? 1_099_511_627_776.0
                            : x % 13 == 3 ? -1_099_511_627_776.0
                              : (double) (x % 7 - 3);
                    sums[bucket][key] += d;
                    counts[bucket][key]++;
                }
            }
            try (SqlExecutionContextImpl serial = aggregateParSerialContext(engine, context)) {
                final String sql = "SELECT ts,k,avg(d),count(d) FROM calendar_avg_runs SAMPLE BY 1s";
                for (SqlExecutionContext execution : new SqlExecutionContext[]{serial, context}) {
                    final QueryEngine previousEngine = execution.getQueryEngine();
                    execution.setQueryEngine(QueryEngine.BATCH);
                    try (RecordCursorFactory factory = compiler.compile(sql, execution).getRecordCursorFactory()) {
                        for (int open = 0; open < 2; open++) {
                            final boolean[][] seen = new boolean[7][16];
                            int groups = 0;
                            try (RecordCursor cursor = factory.getCursor(execution)) {
                                final Record row = cursor.getRecord();
                                while (cursor.hasNext()) {
                                    final int bucket = (int) (row.getTimestamp(0) / 1_000_000);
                                    final int key = row.getInt(1);
                                    Assert.assertFalse(seen[bucket][key]);
                                    seen[bucket][key] = true;
                                    groups++;
                                    Assert.assertEquals(counts[bucket][key], row.getLong(3));
                                    Assert.assertEquals(Double.doubleToRawLongBits(sums[bucket][key] / counts[bucket][key]),
                                            Double.doubleToRawLongBits(row.getDouble(2)));
                                }
                            }
                            Assert.assertEquals(7 * 16, groups);
                        }
                    } finally {
                        execution.setQueryEngine(previousEngine);
                    }
                }
            }
        });
    }

    @Test
    public void testCorrectExchangeEvidenceReadsTheExecutionOfTheLatestOpen() throws Exception {
        // a prepared plan discards its first execution once it fails after its open, and the next open takes another
        // execution: the factory's evidence is the evidence of the execution its latest open took, which the cursor's
        // own evidence names
        assertMemoryLeak(() -> {
            setProperty(PropertyKey.DEV_MODE_ENABLED, "true");
            execute("CREATE TABLE t AS (SELECT x, timestamp_sequence('2024-01-01', 1_000_000) ts FROM long_sequence(200_000))"
                    + " TIMESTAMP(ts) PARTITION BY HOUR");
            final TestWorkerPool pool = new TestWorkerPool("evidence", 4, Metrics.DISABLED, WorkerPoolMode.FIBER_HOST);
            WorkerPoolUtils.setupQueryJobs(pool, engine, true);
            pool.start(LOG);
            try (
                    SqlCompiler compiler = engine.getSqlCompiler();
                    SqlExecutionContextImpl context = TestUtils.createSqlExecutionCtx(engine, 4)
            ) {
                context.setQueryEngine(QueryEngine.BATCH);
                try (RecordCursorFactory compiled = compiler.compile("SELECT x FROM t WHERE test_fault()", context).getRecordCursorFactory()) {
                    final BatchRecordCursorFactory factory = (BatchRecordCursorFactory) compiled.getBaseFactory();
                    TestFaultFunctionFactory.armToFailAfter(1_000);
                    try (BatchMetrics metrics = BatchMetrics.open(); RecordCursor cursor = factory.getCursor(context)) {
                        Assert.assertTrue(cursor.hasNext());
                        Assert.assertTrue(metrics.get(PlanAnalysis.Metric.DRIVERS) > 1);
                        TestUtils.assertContains(Assert.assertThrows(CairoException.class, () -> {
                            while (cursor.hasNext()) {
                                cursor.getRecord().getLong(0);
                            }
                        }).getFlyweightMessage(), "test_fault: injected failure");
                    } finally {
                        TestFaultFunctionFactory.disarm();
                    }
                    for (int i = 0; i < 2; i++) {
                        try (BatchMetrics metrics = BatchMetrics.open()) {
                            final long morselsBeforeClose;
                            final long decodeWindowsBeforeClose;
                            try (RecordCursor cursor = factory.getCursor(context)) {
                                long rows = 0;
                                while (cursor.hasNext()) {
                                    rows++;
                                }
                                Assert.assertEquals(200_000, rows);
                                Assert.assertTrue(metrics.get(PlanAnalysis.Metric.DRIVERS) > 1);
                                morselsBeforeClose = metrics.get(PlanAnalysis.Metric.MORSELS);
                                decodeWindowsBeforeClose = metrics.get(PlanAnalysis.Metric.DECODE_WINDOWS);
                                Assert.assertTrue(morselsBeforeClose > 0);
                            }
                            Assert.assertEquals(morselsBeforeClose, metrics.get(PlanAnalysis.Metric.MORSELS));
                            if (isExplicitRead()) {
                                Assert.assertTrue(decodeWindowsBeforeClose > 0);
                                Assert.assertEquals(decodeWindowsBeforeClose, metrics.get(PlanAnalysis.Metric.DECODE_WINDOWS));
                            } else {
                                Assert.assertEquals(0, metrics.get(PlanAnalysis.Metric.DECODE_WINDOWS));
                            }
                        }
                    }
                }
            } finally {
                pool.halt();
            }
        });
    }

    @Test
    public void testGroupingSetsSampleByMatchesLegacy() throws Exception {
        assertMemoryLeak(() -> {
            createAllTypes(10_000, "DAY");
            final TableData allTypes = readTableRows("all_types");
            final String[] queries = {
                    "SELECT ts, a_symbol, sum(a_int) s, grouping(a_symbol) g FROM all_types SAMPLE BY 1d ROLLUP(a_symbol)",
                    "SELECT ts, a_symbol, a_boolean, count() c, grouping_id(a_symbol, a_boolean) g FROM all_types WHERE a_int > 0 SAMPLE BY 6h CUBE(a_symbol, a_boolean)",
                    "SELECT ts, a_symbol, sum(a_long) s, grouping(a_symbol) g FROM all_types SAMPLE BY 1d ROLLUP(a_symbol) FILL(NULL)",
                    "SELECT ts, a_boolean, sum(a_long) s, max(a_int) m FROM all_types WHERE a_int > 900 SAMPLE BY 1h ROLLUP(a_boolean) FILL(0, 7)",
                    "SELECT ts, a_boolean, count() c FROM all_types WHERE a_int > 900 SAMPLE BY 1h CUBE(a_boolean) FROM '2023-12-31' TO '2024-01-05' FILL(NULL)",
                    "SELECT ts, a_symbol, count() c FROM all_types SAMPLE BY 1d ROLLUP(a_symbol) ALIGN TO CALENDAR TIME ZONE 'Europe/Berlin'",
                    "SELECT ts, a_symbol, count() c FROM (SELECT * FROM all_types WHERE a_int > 0) SAMPLE BY 1d GROUPING SETS ((a_symbol), ())",
                    "SELECT ts, a_boolean, count() c FROM all_types WHERE a_int > 900 SAMPLE BY 1d GROUPING SETS ((a_boolean), ()) FROM '2023-12-31' TO '2024-01-03' FILL(NULL)"
            };
            for (int i = 0; i < queries.length; i++) {
                assertBatchByBucket(queries[i], expectedGroupingSetsSampleBy(allTypes, i));
            }
        });
    }

    @Test
    public void testHashJoinOutputBatchesFillAcrossBuildPages() throws Exception {
        assertMemoryLeak(() -> {
            // the build pages of instruments hold its VARCHAR column, the NULL row is its own; trades alternate between them
            execute("CREATE TABLE instruments AS (SELECT (x * 2)::int sym, ('name' || x)::varchar name FROM long_sequence(5_000))");
            execute("CREATE TABLE trades AS (SELECT x::int sym, x id FROM long_sequence(10_000))");
            // a build of 334 partitions, whose pages random keys read in no order
            execute("CREATE TABLE ref AS (SELECT x::int k, ('v' || x)::varchar v, (x * 60_000_000L)::timestamp ts FROM long_sequence(20_000)) "
                    + "TIMESTAMP(ts) PARTITION BY HOUR");
            // more probe rows than build rows, so the plan builds ref
            execute("CREATE TABLE probes AS (SELECT ((x * 7_919) % 20_000 + 1)::int k, x id FROM long_sequence(40_000))");
            // every probe row has one output row, so the output batches are the probe input's: its rows in batches of 2,048
            final String alternating = "[2048,2048,2048,2048,1808]";
            final String random = "[2048,2048,2048,2048,2048,2048,2048,2048,2048,2048,2048,2048,2048,2048,2048,2048,2048,2048,2048,1088]";
            final StringBuilder leftInstruments = new StringBuilder("id\tname\n");
            for (int x = 1; x <= 10_000; x++) {
                leftInstruments.append(x).append('\t');
                if ((x & 1) == 0) {
                    leftInstruments.append("name").append(x / 2);
                }
                leftInstruments.append('\n');
            }
            final StringBuilder innerRef = new StringBuilder("id\tv\n");
            final StringBuilder leftEvenRef = new StringBuilder("id\tv\tj\n");
            final StringBuilder lastThreeRef = new StringBuilder("id\tv\n");
            for (long x = 1; x <= 40_000; x++) {
                final int k = (int) ((x * 7_919L) % 20_000L + 1);
                innerRef.append(x).append("\tv").append(k).append('\n');
                leftEvenRef.append(x).append('\t');
                if ((k & 1) == 0) {
                    leftEvenRef.append('v').append(k).append('\t').append(k + 1).append('\n');
                } else {
                    leftEvenRef.append("\tnull\n");
                }
                if (x > 39_997) {
                    lastThreeRef.append(x).append("\tv").append(k).append('\n');
                }
            }
            final String[][] queries = {
                    {"SELECT t.id, i.name FROM trades t LEFT JOIN instruments i ON t.sym = i.sym", alternating, leftInstruments.toString()},
                    {"SELECT p.id, r.v FROM probes p JOIN ref r ON p.k = r.k", random, innerRef.toString()},
                    {"SELECT p.id, r.v FROM probes p JOIN ref r ON p.k = r.k AND r.v <> 'v0'", random, innerRef.toString()},
                    {"SELECT p.id, r.v, r.k + 1 j FROM probes p LEFT JOIN (SELECT k, v FROM ref WHERE k % 2 = 0) r ON p.k = r.k", random, leftEvenRef.toString()}
            };
            sqlExecutionContext.changePageFrameSizes(100_000, 100_000);
            try {
                for (String[] query : queries) {
                    assertBatch(query[0], query[2], null);
                    assertBatchRowCounts(query[0], query[1]);
                }
                // the last rows read the tail of the probing input
                assertBatch("SELECT p.id, r.v FROM probes p JOIN ref r ON p.k = r.k LIMIT -3", lastThreeRef.toString(), null);
            } finally {
                sqlExecutionContext.restoreToDefaultPageFrameSizes();
            }
        });
    }

    @Test
    public void testIndexExplainSamplesTheBoundKeysOnEachOpen() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table priced (ts timestamp, k symbol index type posting, amount long) timestamp(ts) partition by day bypass wal");
            execute("insert into priced select timestamp_sequence(0, 100), case when x<=95 then 'A' else 'B' end, x from long_sequence(100)");
            final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            bindVariableService.setStr(0, "A");
            try (RecordCursorFactory factory = select("explain select amount from priced where k=$1")) {
                final StringSink plan = new StringSink();
                for (String key : new String[]{"A", "B", "missing", "A"}) {
                    bindVariableService.setStr(0, key);
                    plan.clear();
                    try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                        while (cursor.hasNext()) {
                            plan.put(cursor.getRecord().getStrA(0)).put('\n');
                        }
                    }
                    if (key.equals("A")) {
                        TestUtils.assertContains(plan, "Frame Scan");
                        TestUtils.assertContains(plan, "filter: k = $1");
                        TestUtils.assertContains(plan, "95 of 100 sampled rows, threshold 1/4");
                    } else {
                        TestUtils.assertContains(plan, "Index Scan");
                    }
                }
                plan.clear();
                printSql("explain (format json) select amount from priced where k='A'", plan);
                TestUtils.assertContains(plan, "Frame Scan");
                TestUtils.assertContains(plan, "95 of 100 sampled rows");
                plan.clear();
                printSql("explain (format json) select amount from priced where k='A' and amount % 2 = 0", plan);
                TestUtils.assertContains(plan, "\"key filter\": \"k = 'A'\"");
                TestUtils.assertContains(plan, "\"filter\": \"amount % 2 = 0\"");
                try (RecordCursorFactory select = select("select amount from priced where k=$1");
                     RecordCursor active = select.getCursor(sqlExecutionContext)) {
                    Assert.assertTrue(active.hasNext());
                    final int readers = engine.getBusyReaderCount();
                    bindVariableService.setStr(0, "B");
                    final BatchRecordCursorFactory batch = (BatchRecordCursorFactory) select.getBaseFactory();
                    final BatchExplain explain = new BatchExplain(BatchExplain.LEVEL_TYPICAL);
                    batch.explain(explain, sqlExecutionContext);
                    Assert.assertEquals(readers, engine.getBusyReaderCount());
                    int rows = 1;
                    while (active.hasNext()) {
                        Assert.assertEquals(++rows, active.getRecord().getLong(0));
                    }
                    Assert.assertEquals(95, rows);
                }
            } finally {
                sqlExecutionContext.setQueryEngine(previousEngine);
            }
        });
    }

    @Test
    public void testJoinDeliversRowsBeforeResidualError() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE m AS (SELECT x FROM long_sequence(10))");
            execute("CREATE TABLE s AS (SELECT x FROM long_sequence(10))");
            final String sql = "SELECT m.x, s.x FROM m LEFT JOIN s ON m.x = s.x " +
                    "AND (CASE WHEN m.x + s.x = 14 THEN 1000 ELSE m.x END)::DECIMAL(2,0) > 0";
            final String prefix = "1\t1\n2\t2\n3\t3\n4\t4\n5\t5\n6\t6\n";
            final String error = "inconvertible value: 1000 [LONG -> DECIMAL(2,0)]";
            // a pair that fails keeps back none of those that a batch tests with it
            assertBatchRowsBeforeError(sql, prefix + "8\t8\n9\t9\n10\t10\n", error);
        });
    }

    @Test
    public void testLatestByWithoutDesignatedTimestampReadsRowsBackward() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE lp (id INT, k SYMBOL, ts TIMESTAMP)");
            execute("INSERT INTO lp VALUES (1, 'a', '2024-01-02'), (2, 'b', '2024-01-01'), (3, 'a', '2024-01-01'), (4, 'b', '2024-01-03')");
            // the last row of each key in table order wins, whatever ts holds
            assertBatch("SELECT id FROM lp LATEST BY k", "id\n3\n4\n", null);
            assertBatch("SELECT id FROM lp LATEST BY k WHERE id < 4", "id\n2\n3\n", null);
            assertExplain("SELECT id FROM lp LATEST BY k", """
                    -----------------------------------------
                    | Id | Operation      | Table | Workers |
                    -----------------------------------------
                    |  0 | Projection     |       |       1 |
                    |  1 | └─Latest By    |       |       1 |
                    |  2 |   └─Table Scan | lp    |       1 |
                    -----------------------------------------
                    
                      0 - columns: [id]
                      1 - keys: [k]
                      2 - order: backward
                    """);
        });
    }

    @Test
    public void testLatestOnCoveringKeyListOrder() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t (ts TIMESTAMP, sym SYMBOL INDEX TYPE POSTING INCLUDE (price), price INT, qty INT)"
                    + " TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL");
            execute("INSERT INTO t VALUES ('2024-01-01', 'Z', 1, 10), ('2024-01-02', 'A', 2, 20),"
                    + " ('2024-01-02T12', null, 3, 30), ('2024-01-03', 'Z', 4, 40)");
            final String latest = " FROM t WHERE sym IN ('Z', 'A') LATEST ON ts PARTITION BY sym";
            assertBatch("SELECT price" + latest + " LIMIT 1", "price\n4\n", null);
            assertBatch("SELECT price" + latest + " LIMIT -1", "price\n2\n", null);
            assertBatch("SELECT sym, price" + latest, "sym\tprice\nZ\t4\nA\t2\n", null);
            assertBatch("SELECT sym, price FROM t WHERE sym IN ('A', 'Z', 'A', 'absent', null) LATEST ON ts PARTITION BY sym",
                    "sym\tprice\nA\t2\nZ\t4\n\t3\n", null);
            assertBatch("SELECT sym, price" + latest + " ORDER BY sym", "sym\tprice\nA\t2\nZ\t4\n", null);
            assertBatch("SELECT sym, price" + latest + " ORDER BY sym DESC LIMIT 1", "sym\tprice\nZ\t4\n", null);
            assertBatch("SELECT sym, price" + latest + " ORDER BY ts", "sym\tprice\nA\t2\nZ\t4\n", null);
            assertBatch("SELECT sym, price" + latest + " ORDER BY ts DESC LIMIT 1", "sym\tprice\nZ\t4\n", null);
            assertBatch("SELECT qty" + latest, "qty\n20\n40\n", null);
            assertBatch("SELECT price FROM t WHERE sym IN ('Z', 'A') AND ts IN '2024-01-02' LATEST ON ts PARTITION BY sym",
                    "price\n2\n", null);

            execute("CREATE TABLE tops (ts TIMESTAMP, price INT) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL");
            execute("INSERT INTO tops VALUES ('2024-01-01', 1)");
            execute("ALTER TABLE tops ADD COLUMN sym SYMBOL");
            execute("INSERT INTO tops VALUES ('2024-01-02', 2, 'Z'), ('2024-01-02T01', 3, null), ('2024-01-03', 4, 'A')");
            execute("ALTER TABLE tops ALTER COLUMN sym ADD INDEX TYPE POSTING INCLUDE (ts, price)");
            final String keys = "SELECT sym, price FROM tops WHERE sym IN ('A', null, 'Z')";
            final String partitionBy = " LATEST ON ts PARTITION BY sym";
            assertBatch(keys + partitionBy, "sym\tprice\nZ\t2\n\t3\nA\t4\n", null);
            assertBatch(keys + " AND ts >= '2024-01-02'" + partitionBy, "sym\tprice\nA\t4\n\t3\nZ\t2\n", null);
            assertBatch(keys + " AND ts < '2024-01-02'" + partitionBy, "sym\tprice\n\t1\n", null);
        });
    }

    @Test
    public void testLatestOnIndexDecodesParquetPayloadOnlyForWinner() throws Exception {
        assertMemoryLeak(() -> {
            final ParquetReadCounts tracking = new ParquetReadCounts(temp.newFolder().getAbsolutePath(), 40_960);
            try (CairoEngine db = new CairoEngine(tracking); SqlExecutionContext ctx = TestUtils.createSqlExecutionCtx(db, 1)) {
                db.execute("create table t (ts timestamp, k symbol index, v int, payload varchar) timestamp(ts) partition by day bypass wal", ctx);
                db.execute("insert into t select timestamp_sequence(0,1), case when x in (5,997,2133) then 'B' else 'A' end,"
                        + " x::int,lpad(x::varchar,128,'0') from long_sequence(40_960)", ctx);
                db.execute("insert into t values('1970-01-02','A',50_000,'active')", ctx);
                db.execute("alter table t convert partition to parquet list '1970-01-01'", ctx);
                ctx.setQueryEngine(QueryEngine.BATCH);
                for (int ceiling : new int[]{1000, 4}) {
                    tracking.clearCounts();
                    final String sql = "select payload from t where k='B' and v<" + ceiling + " latest on ts partition by k";
                    try (RecordCursorFactory factory = db.select(sql, ctx); RecordCursor cursor = factory.getCursor(ctx)) {
                        if (ceiling == 1000) {
                            Assert.assertTrue(cursor.hasNext());
                            Assert.assertEquals(997, Integer.parseInt(cursor.getRecord().getVarcharA(0).toString()));
                        }
                        Assert.assertFalse(cursor.hasNext());
                    }
                    // Parquet page-index pruning skips data pages outside v < ceiling (256 rows = 1024 bytes per INT page).
                    Assert.assertEquals((ceiling == 1000 ? 1024L : 256L) * Integer.BYTES, tracking.fullBytes.get());
                    Assert.assertEquals(ceiling == 1000 ? 1 : 0, tracking.selectedRows.get());
                }
            }
        });
    }

    @Test
    public void testLatestOnIndexFindsTheLatestCandidateOfEachKey() throws Exception {
        assertMemoryLeak(() -> {
            final String[] keyed = {
                    "SELECT v, s FROM h WHERE s = 'A' LATEST ON ts PARTITION BY s",
                    "SELECT v, s FROM h WHERE s IN ('A', 'B', 'Z') LATEST ON ts PARTITION BY s",
                    "SELECT v, s FROM h WHERE s IN ('A', 'B') AND v < 7 LATEST ON ts PARTITION BY s",
                    "SELECT v FROM h WHERE s = NULL LATEST ON ts PARTITION BY s",
                    "SELECT v FROM h WHERE s = NULL AND v < 6 LATEST ON ts PARTITION BY s",
                    "SELECT v FROM h WHERE s = NULL AND v < 2 LATEST ON ts PARTITION BY s",
                    "SELECT v FROM h WHERE s = 'A' AND v > 8 LATEST ON ts PARTITION BY s",
                    "SELECT v, s FROM h WHERE s IN (SELECT 'B' UNION ALL SELECT NULL::STRING) LATEST ON ts PARTITION BY s",
                    "SELECT v, s FROM h WHERE s IN ('A', 'B') AND ts < '2024-01-03' LATEST ON ts PARTITION BY s",
                    "SELECT v, s FROM h WHERE s IN ('A', 'B') AND now() > '2000-01-01' LATEST ON ts PARTITION BY s",
                    "SELECT v, s FROM h WHERE s IN ('A', 'B') AND now() < '2000-01-01' LATEST ON ts PARTITION BY s"
            };
            final String[] keyedResults = {
                    "v\ts\n8\tA\n",
                    "v\ts\n7\tB\n8\tA\n",
                    // the residual passes over the newest rows of both keys, and the latest candidates come in table order
                    "v\ts\n4\tB\n5\tA\n",
                    "v\n6\n",
                    // past the indexed NULL row come the rows below the column top
                    "v\n2\n",
                    "v\n1\n",
                    "v\n",
                    "v\ts\n6\t\n7\tB\n",
                    "v\ts\n4\tB\n5\tA\n",
                    // a residual of one value for the execution gates the read
                    "v\ts\n7\tB\n8\tA\n",
                    "v\ts\n"
            };
            final String[] unkeyed = {
                    "SELECT v, s FROM h LATEST ON ts PARTITION BY s",
                    "SELECT v, s FROM h WHERE ts < '2024-01-03' LATEST ON ts PARTITION BY s",
                    "SELECT v, s FROM h WHERE ts < '2024-01-02' LATEST ON ts PARTITION BY s"
            };
            final String[] unkeyedResults = {"v\ts\n6\t\n7\tB\n8\tA\n", "v\ts\n2\t\n4\tB\n5\tA\n", "v\ts\n2\t\n"};
            for (String index : new String[]{"INDEX", "INDEX TYPE POSTING"}) {
                // rows 1 and 2 predate the key column, which reads NULL below its column top
                execute("CREATE TABLE h (ts TIMESTAMP, v INT) TIMESTAMP(ts) PARTITION BY DAY");
                execute("INSERT INTO h VALUES ('2024-01-01T00:00', 1), ('2024-01-01T01:00', 2)");
                execute("ALTER TABLE h ADD COLUMN s SYMBOL " + index);
                execute("""
                        INSERT INTO h VALUES
                        ('2024-01-02T00:00', 3, 'A'), ('2024-01-02T01:00', 4, 'B'), ('2024-01-02T02:00', 5, 'A'),
                        ('2024-01-03T00:00', 6, NULL), ('2024-01-03T01:00', 7, 'B'), ('2024-01-04T00:00', 8, 'A')
                        """);
                for (int pass = 0; pass < 2; pass++) {
                    for (int i = 0; i < keyed.length; i++) {
                        assertBatch(keyed[i], keyedResults[i], null);
                    }
                    for (int i = 0; i < unkeyed.length; i++) {
                        assertBatch(unkeyed[i], unkeyedResults[i], null);
                    }
                    if (pass == 0) {
                        execute("ALTER TABLE h CONVERT PARTITION TO PARQUET WHERE ts < '2024-01-03'");
                        assertParquetPartitions("h", 2);
                    }
                }
                // the index finds the NULL key of a column whose null flag is unset
                unsetSymbolNullFlag("h", "s");
                for (int i = 3; i < 6; i++) {
                    assertBatch(keyed[i], keyedResults[i], null);
                }
                // and so does a read of every key of a bitmap index, which intervals turn into a scan of the frames
                if ("INDEX".equals(index)) {
                    assertBatch(unkeyed[0], unkeyedResults[0], null);
                }
                execute("DROP TABLE h");
            }
            // NULL rows only in a partition that predates the key column: both the index scan and the frame scan find them
            execute("CREATE TABLE h (ts TIMESTAMP, v INT) TIMESTAMP(ts) PARTITION BY DAY");
            execute("INSERT INTO h VALUES ('2024-01-01T00:00', 1), ('2024-01-01T01:00', 2)");
            execute("ALTER TABLE h ADD COLUMN s SYMBOL INDEX");
            execute("INSERT INTO h VALUES ('2024-01-02T00:00', 3, 'A'), ('2024-01-02T01:00', 4, 'B')");
            assertBatch("SELECT v, s FROM h LATEST ON ts PARTITION BY s", "v\ts\n2\t\n3\tA\n4\tB\n", null);
            assertBatch("SELECT /*+ no_index */ v, s FROM h LATEST ON ts PARTITION BY s", "v\ts\n2\t\n3\tA\n4\tB\n", null);
            assertBatch("SELECT v, s FROM h WHERE s = NULL LATEST ON ts PARTITION BY s", "v\ts\n2\t\n", null);
            // a WAL table whose rows arrive out of order, and a table without a designated timestamp, read from its last row
            execute("CREATE TABLE w (ts TIMESTAMP, s SYMBOL INDEX, v INT) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("INSERT INTO w VALUES ('2024-01-03T00:00', 'A', 1), ('2024-01-01T00:00', 'B', 2), ('2024-01-02T00:00', 'A', 3), ('2024-01-01T05:00', 'B', 4)");
            drainWalQueue();
            execute("CREATE TABLE n (s SYMBOL INDEX, v INT)");
            execute("INSERT INTO n VALUES ('A', 1), ('B', 2), ('A', 3), (NULL, 4), ('B', 5)");
            final String[] modes = {
                    "SELECT v, s FROM w LATEST ON ts PARTITION BY s",
                    "SELECT v, s FROM w WHERE s IN ('A', 'B') AND v < 4 LATEST ON ts PARTITION BY s",
                    "SELECT v, s FROM n LATEST BY s",
                    "SELECT v, s FROM n LATEST BY s WHERE s = 'A'",
                    "SELECT v, s FROM n LATEST BY s WHERE s IN ('A', 'B') AND v < 5"
            };
            final String[] modeResults = {"v\ts\n4\tB\n1\tA\n", "v\ts\n2\tB\n1\tA\n", "v\ts\n3\tA\n4\t\n5\tB\n", "v\ts\n3\tA\n",
                    "v\ts\n2\tB\n3\tA\n"};
            for (int i = 0; i < modes.length; i++) {
                assertBatch(modes[i], modeResults[i], null);
            }
        });
    }

    @Test
    public void testLatestOnIndexMatchesLegacy() throws Exception {
        assertMemoryLeak(() -> {
            createIndexTables(engine, sqlExecutionContext, 5_000);
            final TableData keysData = readTableRows("keys");
            final TableData[] tableData = new TableData[INDEX_TABLES.length];
            for (int t = 0; t < INDEX_TABLES.length; t++) {
                tableData[t] = readTableRows(INDEX_TABLES[t]);
            }
            bindVariableService.clear();
            bindVariableService.setStr(0, "Z");
            // frames of a partition, and of several partitions
            for (int pageFrameMaxRows : new int[]{1_000_000, 100}) {
                sqlExecutionContext.changePageFrameSizes(100, pageFrameMaxRows);
                for (int t = 0; t < INDEX_TABLES.length; t++) {
                    final String table = INDEX_TABLES[t];
                    final ObjList<String> queries = latestIndexQueries(table);
                    for (int i = 0, n = queries.size(); i < n; i++) {
                        final String sql = queries.getQuick(i);
                        final String expected = expectedLatestIndexQuery(table, tableData[t], keysData, i, "Z");
                        assertBatch(sql, expected, latestIndexExpectedTimestamp(table, i));
                    }
                }
            }
            sqlExecutionContext.restoreToDefaultPageFrameSizes();
            // the setting reads every key of a bitmap index through intervals too, including NULL rows below a column top
            setProperty(PropertyKey.QUERY_WITHIN_LATEST_BY_OPTIMISATION_ENABLED, "true");
            for (int t : new int[]{0, 2}) {
                final String table = INDEX_TABLES[t];
                final long[][] bounds = {
                        {Long.MIN_VALUE, MicrosTimestampDriver.floor("2024-01-05") - 1},
                        {MicrosTimestampDriver.floor("2024-01-02"), MicrosTimestampDriver.floor("2024-01-03") - 1},
                        {Long.MIN_VALUE, MicrosTimestampDriver.floor("2024-01-03T19") - 1},
                        {MicrosTimestampDriver.floor("2024-01-04") + 1, MicrosTimestampDriver.floor("2024-01-07T12") - 1}
                };
                final String[] intervals = {
                        "ts < '2024-01-05'",
                        "ts IN '2024-01-02'",
                        "ts < '2024-01-03T19'",
                        "ts > '2024-01-04' AND ts < '2024-01-07T12'"
                };
                for (int j = 0; j < intervals.length; j++) {
                    final long lo = bounds[j][0];
                    final long hi = bounds[j][1];
                    final String expected = latestOnTable(tableData[t], row -> {
                        final long ts = tableData[t].longVals[row][0];
                        return ts >= lo && ts <= hi;
                    }, 0, new int[]{tableData[t].colIndex("sym")}, null);
                    assertBatch("SELECT * FROM " + table + " WHERE " + intervals[j] + " LATEST ON ts PARTITION BY sym", expected, "ts");
                }
            }
        });
    }

    @Test
    public void testLatestOnIndexParallelMatchesLegacy() throws Exception {
        runParallel(4, (engine, compiler, context) -> {
            createIndexTables(engine, context, 60_000);
            final TableData keysData = readTableRows(compiler, context, "keys");
            final TableData[] tableData = new TableData[INDEX_TABLES.length];
            for (int t = 0; t < INDEX_TABLES.length; t++) {
                tableData[t] = readTableRows(compiler, context, INDEX_TABLES[t]);
            }
            context.getBindVariableService().clear();
            context.getBindVariableService().setStr(0, "Z");
            for (int pageFrameMaxRows : new int[]{1_000_000, 1_000}) {
                context.changePageFrameSizes(100, pageFrameMaxRows);
                for (int t = 0; t < INDEX_TABLES.length; t++) {
                    final String table = INDEX_TABLES[t];
                    final ObjList<String> queries = latestIndexQueries(table);
                    for (int i = 0, n = queries.size(); i < n; i++) {
                        final String sql = queries.getQuick(i);
                        final String expected = expectedLatestIndexQuery(table, tableData[t], keysData, i, "Z");
                        assertBatchParallel(compiler, context, sql, expected);
                    }
                }
            }
            context.restoreToDefaultPageFrameSizes();
        });
    }

    @Test
    public void testLatestOnIndexPlan() throws Exception {
        setProperty(PropertyKey.QUERY_WITHIN_LATEST_BY_OPTIMISATION_ENABLED, "true");
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t (ts TIMESTAMP, a INT, s SYMBOL INDEX, g GEOHASH(4c)) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE u (ts TIMESTAMP, k SYMBOL) TIMESTAMP(ts) PARTITION BY DAY");
            assertExplain("SELECT * FROM t WHERE s = 'x' LATEST ON ts PARTITION BY s", """
                    ---------------------------------------
                    | Id | Operation    | Table | Workers |
                    ---------------------------------------
                    |  0 | Latest By    |       |       1 |
                    |* 1 | └─Index Scan | t     |       1 |
                    ---------------------------------------
                    
                      0 - keys: [s]
                          timestamp: ts
                      1 - keys: s = 'x'
                          order: ts desc
                    
                    Note
                      - output ordered by ts
                    """);
            bindVariableService.clear();
            bindVariableService.setStr(0, "y");
            assertExplain("SELECT a FROM t WHERE s IN ('x', $1) AND a > 0 LATEST ON ts PARTITION BY s", """
                    -----------------------------------------
                    | Id | Operation      | Table | Workers |
                    -----------------------------------------
                    |  0 | Projection     |       |       1 |
                    |  1 | └─Latest By    |       |       1 |
                    |* 2 |   └─Index Scan | t     |       1 |
                    -----------------------------------------
                    
                      0 - columns: [a]
                      1 - keys: [s]
                          timestamp: ts
                      2 - keys: s IN ('x', $1)
                          filter: a > 0
                          order: ts desc
                    """);
            assertExplain("SELECT * FROM t LATEST ON ts PARTITION BY s", """
                    ---------------------------------------
                    | Id | Operation    | Table | Workers |
                    ---------------------------------------
                    |  0 | Latest By    |       |       1 |
                    |  1 | └─Index Scan | t     |       1 |
                    ---------------------------------------
                    
                      0 - keys: [s]
                          timestamp: ts
                      1 - order: ts desc
                    
                    Note
                      - output ordered by ts
                    """);
            assertExplain("SELECT * FROM t WHERE ts > '2024-01-02' LATEST ON ts PARTITION BY s", """
                    ---------------------------------------
                    | Id | Operation    | Table | Workers |
                    ---------------------------------------
                    |  0 | Latest By    |       |       1 |
                    |* 1 | └─Index Scan | t     |       1 |
                    ---------------------------------------
                    
                      0 - keys: [s]
                          timestamp: ts
                      1 - intervals: ts in [2024-01-02T00:00:00.000001Z, +inf)
                          order: ts desc
                    
                    Note
                      - output ordered by ts
                    """);
            // the prefixes filter the latest rows the index finds
            assertExplain("SELECT * FROM t WHERE g within(#dr5) LATEST ON ts PARTITION BY s", """
                    ---------------------------------------
                    | Id | Operation    | Table | Workers |
                    ---------------------------------------
                    |* 0 | Latest By    |       |       1 |
                    |  1 | └─Index Scan | t     |       1 |
                    ---------------------------------------
                    
                      0 - keys: [s]
                          timestamp: ts
                          filter: within(g, GEOHASH(3c) constant)
                      1 - order: ts desc
                    
                    Note
                      - output ordered by ts
                    """);
            assertExplain("SELECT * FROM t WHERE s IN (SELECT k FROM u) AND ts > '2024-01-02' LATEST ON ts PARTITION BY s", """
                    -------------------------------------------
                    | Id | Operation        | Table | Workers |
                    -------------------------------------------
                    |  0 | Latest By        |       |       1 |
                    |* 1 | └─Index Scan     | t     |       1 |
                    |  2 |   └─Subquery #1  |       |       1 |
                    |  3 |     └─Table Scan | u     |       1 |
                    -------------------------------------------
                    
                      0 - keys: [s]
                          timestamp: ts
                      1 - keys: s IN (subquery #1)
                          intervals: ts in [2024-01-02T00:00:00.000001Z, +inf)
                          order: ts desc
                    
                    Note
                      - output ordered by ts
                    """);
        });
    }

    @Test
    public void testLatestOnIndexReadsItsSnapshotWhileTheTableGrows() throws Exception {
        assertMemoryLeak(() -> {
            createIndexTables(engine, sqlExecutionContext, 5_000);
            for (String table : new String[]{"bt", "pt"}) {
                final String sql = "SELECT * FROM " + table + " WHERE sym IN ('AA', 'C', 'Q') LATEST ON ts PARTITION BY sym";
                final TableData before = readTableRows(table);
                final int symCol = before.colIndex("sym");
                final String expectedBefore = latestOnTable(before, row -> {
                    final String s = before.stringOrNull(row, symCol);
                    return "AA".equals(s) || "C".equals(s) || "Q".equals(s);
                }, 0, new int[]{symCol}, null);
                final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
                sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
                try (RecordCursorFactory factory = select(sql)) {
                    final StringSink actual = new StringSink();
                    try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                        // newer rows of every key, in index blocks past the published index, before the scan reads it
                        execute("INSERT INTO " + table + " SELECT timestamp_sequence('2024-01-09T20', 1_000_000) ts, "
                                + "rnd_symbol('AA', 'C', 'Q') sym, x v, x::INT w FROM long_sequence(3_000)");
                        CursorPrinter.println(factory.getMetadata(), actual);
                        while (cursor.hasNext()) {
                            CursorPrinter.println(cursor.getRecord(), factory.getMetadata(), actual);
                        }
                    }
                    TestUtils.assertEquals(expectedBefore, actual);
                    final TableData after = readTableRows(table);
                    final String expectedAfter = latestOnTable(after, row -> {
                        final String s = after.stringOrNull(row, symCol);
                        return "AA".equals(s) || "C".equals(s) || "Q".equals(s);
                    }, 0, new int[]{symCol}, null);
                    assertFactory(expectedAfter, factory);
                } finally {
                    sqlExecutionContext.setQueryEngine(previousEngine);
                }
            }
            // rows of AA, and of C, which the last partition lacks, appended while the scan reads, which the later frames
            // of the partition find in index blocks past the index the first frame published
            sqlExecutionContext.changePageFrameSizes(100, 100);
            for (String index : new String[]{"INDEX", "INDEX TYPE POSTING"}) {
                execute("CREATE TABLE g (ts TIMESTAMP, sym SYMBOL " + index + ", v LONG) TIMESTAMP(ts) PARTITION BY DAY");
                execute("""
                        INSERT INTO g SELECT timestamp_sequence('2024-01-01', 60_000_000) ts, (CASE WHEN x % 2 = 0 THEN 'C' ELSE 'AA' END)::SYMBOL sym, x v
                        FROM long_sequence(100)
                        """);
                execute("""
                        INSERT INTO g SELECT timestamp_sequence('2024-01-02', 60_000_000) ts, (CASE WHEN x % 2 = 0 THEN 'B' ELSE 'AA' END)::SYMBOL sym, x v
                        FROM long_sequence(1_000)
                        """);
                final String sql = "SELECT * FROM g WHERE sym IN ('AA', 'C') AND test_latched_counter() AND v <= 850 LATEST ON ts PARTITION BY sym";
                final String expected = """
                        ts\tsym\tv
                        2024-01-01T01:39:00.000000Z\tC\t100
                        2024-01-02T14:08:00.000000Z\tAA\t849
                        """;
                TestLatchedCounterFunctionFactory.reset(new TestLatchedCounterFunctionFactory.Callback() {
                    @Override
                    public boolean onGet(Record rec, int count) {
                        if (count == 1) {
                            try (TableWriter writer = getWriter("g")) {
                                for (int i = 0; i < 1_000; i++) {
                                    final TableWriter.Row row = writer.newRow(MicrosTimestampDriver.floor("2024-01-02T20") + i * 1_000_000L);
                                    row.putSym(1, i % 2 == 0 ? "AA" : "C");
                                    row.putLong(2, i);
                                    row.append();
                                }
                                writer.commit();
                            }
                        }
                        return true;
                    }
                });
                final QueryEngine previousEngine2 = sqlExecutionContext.getQueryEngine();
                sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
                try (RecordCursorFactory factory = select(sql)) {
                    final StringSink actual = new StringSink();
                    try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                        CursorPrinter.println(cursor, factory.getMetadata(), actual);
                    }
                    TestUtils.assertEquals(expected, actual);
                } finally {
                    sqlExecutionContext.setQueryEngine(previousEngine2);
                    TestLatchedCounterFunctionFactory.reset(null);
                }
                assertBatch("SELECT count() FROM g WHERE ts >= '2024-01-02T20'", "count\n1000\n", null);
                execute("DROP TABLE g");
            }
            sqlExecutionContext.restoreToDefaultPageFrameSizes();
        });
    }

    @Test
    public void testLatestOnIndexResumesCandidateAfterWalWait() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE waiting (ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
            for (String index : new String[]{"INDEX", "INDEX TYPE POSTING", "INDEX TYPE POSTING INCLUDE(v)"}) {
                execute("CREATE TABLE t (ts TIMESTAMP, k SYMBOL " + index + ", v LONG) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL");
                execute("INSERT INTO t SELECT x::TIMESTAMP, 'A', x FROM long_sequence(20)");
                execute("INSERT INTO waiting VALUES (0)");
                final LongList visits = new LongList();
                TestLatchedCounterFunctionFactory.reset(new TestLatchedCounterFunctionFactory.Callback() {
                    @Override
                    public boolean onGet(Record rec, int count) {
                        visits.add(rec.getLong(0));
                        return true;
                    }
                });
                final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
                sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
                final String query = "SELECT v FROM t WHERE k='A' AND test_latched_counter()"
                        + " AND (v=17 AND wait_wal_table('waiting')) LATEST ON ts PARTITION BY k";
                try (RecordCursorFactory factory = select(query); RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                    final ResultBatch result = Objects.requireNonNull(ResultBatch.of(cursor));
                    final AtomicReference<TaskWait> wait = new AtomicReference<>();
                    final TaskWait.Sink prior = TaskWait.enter(wait::set);
                    try {
                        Assert.assertEquals(ResultBatch.Status.PENDING, result.poll());
                        Assert.assertEquals("[20,19,18,17]", visits.toString());
                        Assert.assertEquals(ResultBatch.Status.PENDING, result.poll());
                        Assert.assertEquals("[20,19,18,17]", visits.toString());
                        Assert.assertNotNull(wait.get());
                        drainWalQueue();
                        Assert.assertEquals(ResultBatch.Status.READY, result.poll());
                        Assert.assertEquals(17, result.nextRow().getLong(0));
                        Assert.assertEquals(ResultBatch.Status.END, result.poll());
                        Assert.assertEquals("[20,19,18,17]", visits.toString());
                    } finally {
                        TaskWait.enter(prior);
                    }
                } finally {
                    sqlExecutionContext.setQueryEngine(previousEngine);
                    TestLatchedCounterFunctionFactory.reset(null);
                }
                execute("DROP TABLE t");
            }
        });
    }

    @Test
    public void testLatestOnIndexStopsAtTheLatestCandidateOfEachKey() throws Exception {
        assertMemoryLeak(() -> {
            final boolean[] isOldUnreadable = {false};
            ff = new RefusedOpens() {
                @Override
                boolean isRefused(LPSZ name) {
                    return isOldUnreadable[0] && Utf8s.containsAscii(name, "2024-01-0") && !Utf8s.containsAscii(name, "2024-01-09");
                }
            };
            for (String index : new String[]{"INDEX", "INDEX TYPE POSTING"}) {
                // nine partitions of ten rows, A in every row but the first, which holds the only B
                execute("CREATE TABLE sk (ts TIMESTAMP, s SYMBOL " + index + ", v INT) TIMESTAMP(ts) PARTITION BY DAY");
                execute("""
                        INSERT INTO sk SELECT timestamp_sequence('2024-01-01', 8_640_000_000) ts, (CASE WHEN x = 1 THEN 'B' ELSE 'A' END)::SYMBOL s,
                        x::INT v FROM long_sequence(90)
                        """);
                // the latest row of A passes, and older partitions no longer read A
                assertRowsEvaluated("SELECT v FROM sk WHERE s = 'A' AND test_latched_counter() LATEST ON ts PARTITION BY s", "v\n90\n", 1);
                assertRowsEvaluated("SELECT v FROM sk WHERE s IN ('A', 'B') AND test_latched_counter() LATEST ON ts PARTITION BY s", "v\n1\n90\n", 2);
                // the candidates of A from the newest, 90 down to 75
                assertRowsEvaluated("SELECT v FROM sk WHERE s = 'A' AND test_latched_counter() AND v <= 75 LATEST ON ts PARTITION BY s", "v\n75\n", 16);
                // no candidate of A passes, and B's only row does
                assertRowsEvaluated("SELECT v FROM sk WHERE s IN ('A', 'B') AND test_latched_counter() AND v < 2 LATEST ON ts PARTITION BY s", "v\n1\n", 90);
                // the newest partition holds the only key, and the scan reads no other
                isOldUnreadable[0] = true;
                engine.releaseAllReaders();
                assertBatch("SELECT v FROM sk WHERE s = 'A' LATEST ON ts PARTITION BY s", "v\n90\n", null);
                assertBatch("SELECT v FROM sk WHERE s IN ('A', 'Z') LATEST ON ts PARTITION BY s", "v\n90\n", null);
                assertBatch("SELECT v FROM sk WHERE s = 'Z' LATEST ON ts PARTITION BY s", "v\n", null);
                final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
                sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
                try {
                    assertException("SELECT v FROM sk WHERE s IN ('A', 'B') LATEST ON ts PARTITION BY s", 0, "could not open");
                } finally {
                    sqlExecutionContext.setQueryEngine(previousEngine);
                }
                isOldUnreadable[0] = false;
                engine.releaseAllReaders();
                execute("DROP TABLE sk");
            }
        });
    }

    @Test
    public void testLatestOnIndexWithinFiltersTheLatestRowOfEachKey() throws Exception {
        // the setting moves the WITHIN prefixes onto the index read of the key
        setProperty(PropertyKey.QUERY_WITHIN_LATEST_BY_OPTIMISATION_ENABLED, "true");
        assertMemoryLeak(() -> {
            execute("CREATE TABLE pos (id INT, s SYMBOL INDEX, p SYMBOL INDEX TYPE POSTING, g GEOHASH(4c), ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("""
                    INSERT INTO pos VALUES
                      (1, 'a', 'a', #dr5r, '2021-09-01T00:00:00.000000Z'),
                      (2, 'b', 'b', #dr5x, '2021-09-02T00:00:01.000000Z'),
                      (3, 'a', 'a', #u33d, '2021-09-02T00:00:02.000000Z'),
                      (4, NULL, NULL, #dr5z, '2021-09-03T00:00:00.000000Z')
                    """);
            // the prefixes apply to the latest row of each key only, so the latest row of a, outside them, drops the key
            assertBatch("SELECT id FROM pos WHERE g within(#dr5) LATEST ON ts PARTITION BY s", "id\n2\n4\n", null);
            assertBatch("SELECT id FROM pos WHERE g within(#dr5, #u33) LATEST ON ts PARTITION BY s", "id\n2\n3\n4\n", null);
            assertBatch("SELECT id FROM pos WHERE g within(#u33) LATEST ON ts PARTITION BY s", "id\n3\n", null);
            assertBatch("SELECT id FROM pos WHERE g within(#dr5) AND ts < '2021-09-03' LATEST ON ts PARTITION BY s", "id\n2\n", null);
            // the prefixes filter the rows of every other LATEST ON before it picks the latest one
            assertBatch("SELECT id FROM pos WHERE g within(#dr5) LATEST ON ts PARTITION BY p", "id\n1\n2\n4\n", null);
            // rows that predate the GEOHASH column hold NULL, which lies outside the prefixes
            execute("CREATE TABLE late (id INT, s SYMBOL INDEX, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("INSERT INTO late VALUES (1, 'a', '2021-09-01T00:00:00'), (2, 'b', '2021-09-01T01:00:00')");
            execute("ALTER TABLE late ADD COLUMN g GEOHASH(4c)");
            execute("INSERT INTO late VALUES (3, 'b', '2021-09-02T00:00:00', #dr5r), (4, 'c', '2021-09-02T00:00:01', #u33d)");
            assertBatch("SELECT id, s, g FROM late WHERE g within(#dr5) LATEST ON ts PARTITION BY s", "id\ts\tg\n3\tb\tdr5r\n", null);
            assertBatch("SELECT id, s, g FROM late WHERE g within(#zzzz) LATEST ON ts PARTITION BY s", "id\ts\tg\n", null);
            assertBatch("SELECT /*+ no_index */ id, s, g FROM late WHERE g within(#dr5) LATEST ON ts PARTITION BY s", "id\ts\tg\n3\tb\tdr5r\n", null);
        });
    }

    @Test
    public void testLatestOnKeysIgnoreMapResizeLimit() throws Exception {
        setProperty(PropertyKey.CAIRO_SQL_MAP_MAX_RESIZES, 0);
        setProperty(PropertyKey.CAIRO_SQL_SMALL_MAP_KEY_CAPACITY, 32);
        setProperty(PropertyKey.CAIRO_SQL_SMALL_MAP_PAGE_SIZE, 32 * 1024);
        assertMemoryLeak(() -> {
            // x = 100 * t + s, so every row is a key of its own
            execute("""
                    CREATE TABLE g AS (
                        SELECT ('a' || (x % 100))::SYMBOL s, ('b' || (x / 100))::SYMBOL t, x v, (x * 1_000_000L)::TIMESTAMP ts
                        FROM long_sequence(10_000)
                    ) TIMESTAMP(ts) PARTITION BY DAY
                    """);
            assertBatch("SELECT count() FROM (SELECT v FROM g WHERE v <= 2_000 LATEST ON ts PARTITION BY s, t)", "count\n2000\n", null);
            // legacy fails these on the resize limit of its map, a cap of a structure the batch engine does not carry
            assertBatch("SELECT count() FROM (SELECT v FROM g LATEST ON ts PARTITION BY s, t)", "count\n10000\n", null);
            assertBatch("SELECT count() FROM ((SELECT * FROM g WHERE v > 0) LATEST ON ts PARTITION BY v)", "count\n10000\n", null);
        });
    }

    @Test
    public void testLatestOnKeysOfEveryTypeMatchLegacy() throws Exception {
        assertMemoryLeak(() -> {
            createAllTypes(10_000, "DAY");
            final TableData allTypes = readTableRows("all_types");
            final int tsCol = allTypes.colIndex("ts");
            final int intCol = allTypes.colIndex("a_int");
            final int[] positiveRows = allTypes.filterRows(r -> !allTypes.isNull[r][intCol] && allTypes.longVals[r][intCol] > 0);
            for (String key : SORT_KEY_COLUMNS) {
                if (!key.startsWith("a_decimal")) {
                    // light: winners in the order of their keys' first rows
                    final String expected = latestOnRows(allTypes, positiveRows, tsCol, new int[]{allTypes.colIndex(key)}, LatestOrder.KEY_FIRST_APPEARANCE, null);
                    assertBatch("SELECT * FROM (SELECT * FROM all_types WHERE a_int > 0) LATEST ON ts PARTITION BY " + key, expected, null);
                }
            }
            assertBatch(
                    "SELECT * FROM (SELECT * FROM all_types WHERE a_int > 0) LATEST ON ts PARTITION BY a_symbol, a_boolean, a_char",
                    latestOnRows(allTypes, positiveRows, tsCol, new int[]{allTypes.colIndex("a_symbol"), allTypes.colIndex("a_boolean"), allTypes.colIndex("a_char")}, LatestOrder.KEY_FIRST_APPEARANCE, null),
                    null
            );
            assertBatch(
                    "SELECT * FROM (SELECT * FROM all_types WHERE a_int > 0) LATEST ON ts PARTITION BY a_varchar, a_long",
                    latestOnRows(allTypes, positiveRows, tsCol, new int[]{allTypes.colIndex("a_varchar"), allTypes.colIndex("a_long")}, LatestOrder.KEY_FIRST_APPEARANCE, null),
                    null
            );
        });
    }

    @Test
    public void testLatestOnMatchesLegacy() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t (ts TIMESTAMP, k SYMBOL, v VARCHAR, a INT) TIMESTAMP(ts) PARTITION BY DAY");
            execute("""
                    INSERT INTO t VALUES
                    ('2024-01-01T00:00:00.000000Z', 'B', 'b1', 1),
                    ('2024-01-01T01:00:00.000000Z', 'A', 'old', 2),
                    ('2024-01-01T01:00:00.000000Z', 'A', 'new', 3),
                    ('2024-01-02T00:00:00.000000Z', NULL, 'n1', 4),
                    ('2024-01-02T01:00:00.000000Z', 'B', 'b2', 5),
                    ('2024-01-03T00:00:00.000000Z', NULL, 'n2', -6)
                    """);
            // the later of two rows with equal timestamps wins; keys follow their first rows
            assertBatch(
                    "SELECT * FROM (SELECT * FROM t WHERE a > 0) LATEST ON ts PARTITION BY k",
                    """
                            ts\tk\tv\ta
                            2024-01-02T01:00:00.000000Z\tB\tb2\t5
                            2024-01-01T01:00:00.000000Z\tA\tnew\t3
                            2024-01-02T00:00:00.000000Z\t\tn1\t4
                            """,
                    null
            );
            // over an input in no timestamp order the greatest timestamp wins, not the last row
            assertBatch(
                    "SELECT * FROM (SELECT * FROM t ORDER BY a DESC) LATEST ON ts PARTITION BY k",
                    """
                            ts\tk\tv\ta
                            2024-01-02T01:00:00.000000Z\tB\tb2\t5
                            2024-01-03T00:00:00.000000Z\t\tn2\t-6
                            2024-01-01T01:00:00.000000Z\tA\told\t2
                            """,
                    null
            );
            // an input without random access keeps the winners in scan order and the timestamp
            assertBatch(
                    "SELECT * FROM (SELECT ts, k, count() c FROM t WHERE a > 0 SAMPLE BY 1h ALIGN TO FIRST OBSERVATION) LATEST ON ts PARTITION BY k",
                    """
                            ts\tk\tc
                            2024-01-01T01:00:00.000000Z\tA\t2
                            2024-01-02T00:00:00.000000Z\t\t1
                            2024-01-02T01:00:00.000000Z\tB\t1
                            """,
                    "ts"
            );
            assertBatch("SELECT * FROM (SELECT * FROM t WHERE a > 100) LATEST ON ts PARTITION BY k", "ts\tk\tv\ta\n", null);
            assertBatch("SELECT * FROM (SELECT ts, k, count() c FROM t WHERE a > 100 SAMPLE BY 1h ALIGN TO FIRST OBSERVATION) LATEST ON ts PARTITION BY k", "ts\tk\tc\n", "ts");
            // the winners span two batches of copies; without c, the first holds none
            execute("""
                    CREATE TABLE m AS (SELECT timestamp_sequence('2024-01-01', 1_000_000) ts, x,
                    CASE WHEN x = 1 THEN 'c' WHEN x % 2 = 0 THEN 'a' ELSE 'b' END k FROM long_sequence(2_051)) TIMESTAMP(ts) PARTITION BY DAY
                    """);
            assertBatch("SELECT * FROM (SELECT ts, k, sum(x) s FROM m SAMPLE BY 1s ALIGN TO FIRST OBSERVATION) LATEST ON ts PARTITION BY k", """
                    ts\tk\ts
                    2024-01-01T00:00:00.000000Z\tc\t1
                    2024-01-01T00:34:09.000000Z\ta\t2050
                    2024-01-01T00:34:10.000000Z\tb\t2051
                    """, "ts");
            assertBatch("SELECT * FROM (SELECT ts, k, sum(x) s FROM m WHERE x > 1 SAMPLE BY 1s ALIGN TO FIRST OBSERVATION) LATEST ON ts PARTITION BY k", """
                    ts\tk\ts
                    2024-01-01T00:34:09.000000Z\ta\t2050
                    2024-01-01T00:34:10.000000Z\tb\t2051
                    """, "ts");
            assertBatch("SELECT * FROM (SELECT * FROM t WHERE a = 5) LATEST ON ts PARTITION BY k, v", "ts\tk\tv\ta\n2024-01-02T01:00:00.000000Z\tB\tb2\t5\n", null);
            // a NULL timestamp loses to any other and wins over an earlier NULL
            assertBatch(
                    "SELECT * FROM (SELECT CASE WHEN a < 4 THEN NULL ELSE ts END ts2, k, v FROM t) TIMESTAMP(ts2) LATEST ON ts2 PARTITION BY k",
                    """
                            ts2\tk\tv
                            2024-01-02T01:00:00.000000Z\tB\tb2
                            \tA\tnew
                            2024-01-02T00:00:00.000000Z\t\tn1
                            """,
                    null
            );
            assertBatch(
                    "SELECT * FROM (SELECT * FROM t WHERE a > 0) LATEST ON ts PARTITION BY k, v",
                    """
                            ts\tk\tv\ta
                            2024-01-01T00:00:00.000000Z\tB\tb1\t1
                            2024-01-01T01:00:00.000000Z\tA\told\t2
                            2024-01-01T01:00:00.000000Z\tA\tnew\t3
                            2024-01-02T00:00:00.000000Z\t\tn1\t4
                            2024-01-02T01:00:00.000000Z\tB\tb2\t5
                            """,
                    null
            );
            assertBatch(
                    "SELECT v, a FROM (SELECT * FROM t WHERE a > 0) LATEST ON ts PARTITION BY k",
                    """
                            v\ta
                            b2\t5
                            new\t3
                            n1\t4
                            """,
                    null
            );
            assertBatch(
                    "SELECT * FROM (SELECT ts, k, a * 2 b FROM t) LATEST ON ts PARTITION BY k",
                    """
                            ts\tk\tb
                            2024-01-02T01:00:00.000000Z\tB\t10
                            2024-01-01T01:00:00.000000Z\tA\t6
                            2024-01-03T00:00:00.000000Z\t\t-12
                            """,
                    null
            );
            assertBatch(
                    "SELECT * FROM (SELECT * FROM t WHERE a > 0 LIMIT 4) LATEST ON ts PARTITION BY k",
                    """
                            ts\tk\tv\ta
                            2024-01-01T00:00:00.000000Z\tB\tb1\t1
                            2024-01-01T01:00:00.000000Z\tA\tnew\t3
                            2024-01-02T00:00:00.000000Z\t\tn1\t4
                            """,
                    null
            );
            assertBatch(
                    "SELECT count() c FROM (SELECT * FROM (SELECT * FROM t WHERE a > 0) LATEST ON ts PARTITION BY k)",
                    "c\n3\n",
                    null
            );
            assertBatch(
                    "SELECT * FROM (SELECT * FROM (SELECT * FROM t WHERE a > 0) LATEST ON ts PARTITION BY k) WHERE a > 3",
                    """
                            ts\tk\tv\ta
                            2024-01-02T01:00:00.000000Z\tB\tb2\t5
                            2024-01-02T00:00:00.000000Z\t\tn1\t4
                            """,
                    null
            );
            assertBatch(
                    "SELECT * FROM (SELECT * FROM (SELECT * FROM t WHERE a > 0) LATEST ON ts PARTITION BY k) ORDER BY a",
                    """
                            ts\tk\tv\ta
                            2024-01-01T01:00:00.000000Z\tA\tnew\t3
                            2024-01-02T00:00:00.000000Z\t\tn1\t4
                            2024-01-02T01:00:00.000000Z\tB\tb2\t5
                            """,
                    null
            );
            assertBatch(
                    "SELECT * FROM (SELECT ts, k, first(v) f FROM t SAMPLE BY 1h ALIGN TO FIRST OBSERVATION) LATEST ON ts PARTITION BY k",
                    """
                            ts\tk\tf
                            2024-01-01T01:00:00.000000Z\tA\told
                            2024-01-02T01:00:00.000000Z\tB\tb2
                            2024-01-03T00:00:00.000000Z\t\tn2
                            """,
                    "ts"
            );
            execute("CREATE TABLE lat_orders AS (SELECT x::int id, timestamp_sequence('2024-01-01', 3_600_000_000) ts FROM long_sequence(5)) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE lat_trades AS (SELECT (x % 5 + 1)::int order_id, x::double qty, timestamp_sequence('2024-01-01', 600_000_000) ts FROM long_sequence(3_000)) TIMESTAMP(ts) PARTITION BY DAY");
            // decorrelation leaves no key: the outer column is constant per outer row
            final String allLatest = """
                    id\tqty
                    1\t3000.0
                    2\t3000.0
                    3\t3000.0
                    4\t3000.0
                    5\t3000.0
                    """;
            assertBatch("SELECT o.id, t.qty FROM lat_orders o JOIN LATERAL (SELECT qty FROM lat_trades LATEST ON ts PARTITION BY id) t ORDER BY o.id", allLatest, null);
            assertBatch("SELECT o.id, t.qty FROM lat_orders o JOIN LATERAL (SELECT qty FROM lat_trades WHERE order_id <= o.id LATEST ON ts PARTITION BY id) t ORDER BY o.id", allLatest, null);
            assertBatch(
                    "SELECT o.id, t.qty FROM lat_orders o LEFT JOIN LATERAL (SELECT qty FROM lat_trades WHERE qty < o.id LATEST ON ts PARTITION BY id) t ORDER BY o.id",
                    """
                            id\tqty
                            1\tnull
                            2\t1.0
                            3\t2.0
                            4\t3.0
                            5\t4.0
                            """,
                    null
            );
        });
    }

    @Test
    public void testLatestOnOrdersAcrossBatchesFramesAndParquet() throws Exception {
        assertMemoryLeak(() -> {
            createAllTypes(10_000, "DAY");
            final TableData allTypes = readTableRows("all_types");
            final int tsCol = allTypes.colIndex("ts");
            final int intCol = allTypes.colIndex("a_int");
            final int dblCol = allTypes.colIndex("a_double");
            final int longCol = allTypes.colIndex("a_long");
            final int[] filtered = allTypes.filterRows(r -> !allTypes.isNull[r][intCol] && allTypes.longVals[r][intCol] > -2_000);
            final int[] sortedByDouble = allTypes.sortedRows(Comparator.comparing((Integer r) -> allTypes.isNull[r][dblCol] ? 0 : 1)
                    .thenComparingDouble(r -> allTypes.isNull[r][dblCol] ? 0.0 : allTypes.doubleVals[r][dblCol]));
            final String[] queries = {
                    // more winners than a batch, and compaction of superseded copies
                    "SELECT * FROM (SELECT * FROM all_types WHERE a_int > -2_000) LATEST ON ts PARTITION BY a_long",
                    "SELECT * FROM (SELECT * FROM all_types ORDER BY a_double) LATEST ON ts PARTITION BY a_int",
                    "SELECT * FROM (SELECT ts, a_short, sum(a_long) s, last(a_varchar) l FROM all_types SAMPLE BY 1h ALIGN TO FIRST OBSERVATION) LATEST ON ts PARTITION BY a_short"
            };
            final String[] expected = {
                    latestOnRows(allTypes, filtered, tsCol, new int[]{longCol}, LatestOrder.KEY_FIRST_APPEARANCE, null),
                    latestOnRows(allTypes, sortedByDouble, tsCol, new int[]{intCol}, LatestOrder.KEY_FIRST_APPEARANCE, null),
                    expectedLatestOverSampleByAllTypes(allTypes, "a_short", "sum(a_long) s", "last(a_varchar) l")
            };
            final String[] timestamps = {null, null, "ts"};
            for (int i = 0; i < queries.length; i++) {
                assertBatch(queries[i], expected[i], timestamps[i]);
            }
            sqlExecutionContext.changePageFrameSizes(100, 1_000);
            try {
                for (int i = 0; i < queries.length; i++) {
                    assertBatch(queries[i], expected[i], timestamps[i]);
                }
            } finally {
                sqlExecutionContext.restoreToDefaultPageFrameSizes();
            }
            execute("ALTER TABLE all_types CONVERT PARTITION TO PARQUET WHERE ts < '2024-01-03'");
            assertParquetPartitions("all_types", 2);
            for (int i = 0; i < queries.length; i++) {
                assertBatch(queries[i], expected[i], timestamps[i]);
            }
        });
    }

    @Test
    public void testLatestOnOverATableReadInAnyOrderMatchesLegacy() throws Exception {
        // the ids of the rows tell their order where the scan keeps them, forward, backward, by an index or key by key
        runParallel(4, (engine, compiler, context) -> {
            engine.execute("CREATE TABLE t AS (SELECT x, (x * 7_919 % 13)::INT k, rnd_symbol('a', 'b', 'c', 'd') s, rnd_varchar(1, 40, 2) v,"
                    + " timestamp_sequence('2024-01-01', 60_000_000) ts, CASE WHEN x % 11 > 0 THEN (x * 7_919 % 1_013)::TIMESTAMP END t2"
                    + " FROM long_sequence(20_000)), INDEX(s) TIMESTAMP(ts) PARTITION BY DAY", context);
            final TableData t = readTableRows(compiler, context, "t");
            final int[][] inputRowOrders = buildAnyOrderInputs(t);
            context.changePageFrameSizes(256, 256);
            final String[] inputs = {
                    "t", "(SELECT * FROM t WHERE x > 5)", "(SELECT * FROM t ORDER BY ts DESC)", "(SELECT * FROM t WHERE x > 5 ORDER BY ts DESC)",
                    "(SELECT * FROM t WHERE s = 'a')", "(SELECT * FROM t WHERE s IN ('a', 'b'))", "(SELECT * FROM t WHERE s = 'a' ORDER BY ts DESC)",
                    "(SELECT * FROM t WHERE s IN ('a', 'b') ORDER BY s, ts)", "(SELECT * FROM t WHERE s IN ('a', 'b') ORDER BY s, ts DESC)",
                    "(SELECT * FROM t ORDER BY ts DESC LIMIT 15_000)", "(SELECT * FROM t WHERE s IN ('a', 'b') LIMIT 9_000)", "(SELECT * FROM t ORDER BY t2)"
            };
            final String[] keySpecs = {"k", "s", "s, k", "v"};
            final int[][] keyCols = {
                    {t.colIndex("k")},
                    {t.colIndex("s")},
                    {t.colIndex("s"), t.colIndex("k")},
                    {t.colIndex("v")}
            };
            final int tsCol = t.colIndex("ts");
            final int t2Col = t.colIndex("t2");
            for (int i = 0; i < 2; i++) {
                for (int in = 0; in < inputs.length; in++) {
                    for (int k = 0; k < keySpecs.length; k++) {
                        // many rows have the same time in t2, and the last one of them wins
                        final String expectedTs = latestOnRows(t, inputRowOrders[in], tsCol, keyCols[k], LatestOrder.KEY_FIRST_APPEARANCE, null);
                        final String expectedT2 = latestOnRows(t, inputRowOrders[in], t2Col, keyCols[k], LatestOrder.KEY_FIRST_APPEARANCE, null);
                        assertBatchParallel(compiler, context, "SELECT * FROM (SELECT * FROM " + inputs[in] + ") LATEST ON ts PARTITION BY " + keySpecs[k], expectedTs);
                        assertBatchParallel(compiler, context, "SELECT * FROM (SELECT * FROM " + inputs[in] + ") LATEST ON t2 PARTITION BY " + keySpecs[k], expectedT2);
                    }
                }
                engine.execute("ALTER TABLE t CONVERT PARTITION TO PARQUET WHERE ts < '2024-01-08'", context);
            }
        });
    }

    @Test
    public void testLatestOnOverLazyRandomProjectionMatchesItsRows() throws Exception {
        // verify LATEST ON over a lazy random projection against the exact materialized rows of the same seeded projection
        final String[] projections = {
                "SELECT x::timestamp ts, rnd_symbol('a', 'b', 'c', NULL) k, rnd_int() r FROM long_sequence(10_000, 42, 7)",
                "SELECT (x / 3)::timestamp ts, rnd_int(0, 50, 0) k, rnd_long() r, rnd_str(2, 4, 1) s FROM long_sequence(10_000, 42, 7)",
                "SELECT x::timestamp ts, rnd_int(0, 5, 0) k, rnd_double() r FROM long_sequence(10_000, 42, 7) WHERE rnd_int(0, 3, 0) > 0"
        };
        final String[] expected = new String[projections.length];
        assertMemoryLeak(() -> {
            for (int i = 0; i < projections.length; i++) {
                execute("CREATE TABLE latest_rows" + i + " AS (" + projections[i] + ") TIMESTAMP(ts)");
                final TableData rows = readTableRows("latest_rows" + i);
                expected[i] = latestOnTable(rows, null, 0, new int[]{1}, null);
                final String sql = "SELECT * FROM ((" + projections[i] + ") timestamp(ts)) LATEST ON ts PARTITION BY k";
                assertBatch(sql, expected[i], null);
            }
        });
        runParallel(4, (engine, compiler, context) -> {
            final QueryEngine previousEngine = context.getQueryEngine();
            context.setQueryEngine(QueryEngine.BATCH);
            try {
                for (int i = 0; i < projections.length; i++) {
                    final String sql = "SELECT * FROM ((" + projections[i] + ") timestamp(ts)) LATEST ON ts PARTITION BY k";
                    try (RecordCursorFactory batch = compiler.compile(sql, context).getRecordCursorFactory()) {
                        for (int pass = 0; pass < 2; pass++) {
                            TestUtils.assertEquals(expected[i], print(batch, context));
                        }
                    }
                }
            } finally {
                context.setQueryEngine(previousEngine);
            }
        });
    }

    @Test
    public void testLatestOnPlan() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t (ts TIMESTAMP, s SYMBOL, k SYMBOL, a INT) TIMESTAMP(ts) PARTITION BY DAY");
            assertExplain("SELECT * FROM (SELECT * FROM t WHERE a > 0) LATEST ON ts PARTITION BY s, k", """
                    ---------------------------------------
                    | Id | Operation    | Table | Workers |
                    ---------------------------------------
                    |  0 | Latest By    |       |       1 |
                    |* 1 | └─Table Scan | t     |       1 |
                    ---------------------------------------
                    
                      0 - keys: [s, k]
                          timestamp: ts
                      1 - filter: a > 0
                          read after filter: ts, s, k
                    """);
        });
    }

    @Test
    public void testLatestOnTableBindVariablesOnReusedFactory() throws Exception {
        assertMemoryLeak(() -> {
            execute("""
                    CREATE TABLE t AS (
                        SELECT timestamp_sequence('2024-01-01', 3_600_000_000) ts, rnd_symbol('A', 'B', 'C', NULL) s, x::int a FROM long_sequence(200)
                    ) TIMESTAMP(ts) PARTITION BY DAY
                    """);
            final TableData t = readTableRows("t");
            final String sql = "SELECT * FROM t WHERE s IN ($1, $2) AND s != $3 AND ts < $4 AND a > $5 LATEST ON ts PARTITION BY s";
            final String[][] keys = {{"A", "B", "C"}, {"A", null, "B"}, {"C", "Z", "C"}, {"B", "C", null}, {null, null, "A"}};
            final String[] bounds = {"2024-01-09", "2024-01-03T05:00", "2030-01-01", "2024-01-02", "1970-01-01"};
            final int[] values = {0, 150, 10, -5, 0};
            bindVariableService.clear();
            final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            try (RecordCursorFactory factory = select(sql)) {
                for (int i = 0; i < keys.length; i++) {
                    for (int j = 0; j < 3; j++) {
                        bindVariableService.setStr(j, keys[i][j]);
                    }
                    final long boundTs = MicrosTimestampDriver.floor(bounds[i]);
                    final int minA = values[i];
                    final String k0 = keys[i][0];
                    final String k1 = keys[i][1];
                    final String k2 = keys[i][2];
                    bindVariableService.setTimestamp(3, boundTs);
                    bindVariableService.setInt(4, minA);
                    final String expected = latestOnTable(t, r -> {
                        final String s = t.stringOrNull(r, 1);
                        return (Objects.equals(s, k0) || Objects.equals(s, k1))
                                && !Objects.equals(s, k2)
                                && t.longVals[r][0] < boundTs
                                && !t.isNull[r][2] && t.longVals[r][2] > minA;
                    }, 0, new int[]{1}, null);
                    assertFactory(expected, factory);
                }
            } finally {
                sqlExecutionContext.setQueryEngine(previousEngine);
            }
            // the same keys bound once more find the same rows: the key sets start empty on each execution
            bindVariableService.setStr(0, "A");
            bindVariableService.setStr(1, "B");
            bindVariableService.setStr(2, "C");
            final long bound2030 = MicrosTimestampDriver.floor("2030-01-01");
            bindVariableService.setTimestamp(3, bound2030);
            bindVariableService.setInt(4, 0);
            final String expectedRebound = latestOnTable(t, r -> {
                final String s = t.stringOrNull(r, 1);
                return ("A".equals(s) || "B".equals(s)) && !"C".equals(s) && t.longVals[r][0] < bound2030 && !t.isNull[r][2] && t.longVals[r][2] > 0;
            }, 0, new int[]{1}, null);
            assertBatch(sql, expectedRebound, "ts");
            bindVariableService.setLong(0, 1);
            assertBatch("SELECT * FROM t WHERE s = $1 LATEST ON ts PARTITION BY s", "ts\ts\ta\n", "ts");
        });
    }

    @Test
    public void testLatestOnTableDataShapesMatchLegacy() throws Exception {
        assertMemoryLeak(() -> {
            final String[] shapes = {
                    "SELECT * FROM TABLE LATEST ON ts PARTITION BY s",
                    "SELECT * FROM TABLE WHERE a % 3 = 0 LATEST ON ts PARTITION BY s",
                    "SELECT * FROM TABLE LATEST ON ts PARTITION BY s, k",
                    "SELECT * FROM TABLE LATEST ON ts PARTITION BY a",
                    "SELECT * FROM TABLE WHERE s IN ('A', 'Z') LATEST ON ts PARTITION BY s",
                    "SELECT * FROM TABLE WHERE s != 'A' LATEST ON ts PARTITION BY s",
                    "SELECT s, a FROM TABLE WHERE s = 'A' AND s = 'B' LATEST ON ts PARTITION BY s"
            };
            execute("CREATE TABLE empty (ts TIMESTAMP, s SYMBOL, k SYMBOL, a INT) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE single (ts TIMESTAMP, s SYMBOL, k SYMBOL, a INT) TIMESTAMP(ts) PARTITION BY DAY");
            execute("INSERT INTO single VALUES ('2024-01-01T00:00:00.000000Z', 'A', 'x', 3)");
            // the key Z only in the oldest partition, past more rows than a morsel holds
            execute("""
                    CREATE TABLE big AS (
                        SELECT timestamp_sequence('2024-01-01', 1_000_000) ts, (CASE WHEN x = 1 THEN 'Z' ELSE 'A' END)::symbol s,
                        rnd_symbol('x', 'y', NULL) k, (x % 4)::int a FROM long_sequence(300_000)
                    ) TIMESTAMP(ts) PARTITION BY MONTH
                    """);
            // more keys than a batch, which the map grows for
            execute("""
                    CREATE TABLE wide AS (
                        SELECT timestamp_sequence('2024-01-01', 10_000_000) ts, ('k' || (x % 5_000))::symbol s, rnd_symbol('x', 'y') k,
                        (x % 7_000)::int a FROM long_sequence(20_000)
                    ) TIMESTAMP(ts) PARTITION BY HOUR
                    """);
            execute("""
                    CREATE TABLE w (ts TIMESTAMP, s SYMBOL, k SYMBOL, a INT) TIMESTAMP(ts) PARTITION BY DAY WAL
                    """);
            execute("""
                    INSERT INTO w SELECT timestamp_sequence('2024-01-05', 3_600_000_000) ts, rnd_symbol('A', 'B', NULL) s, rnd_symbol('x', 'y') k,
                    x::int a FROM long_sequence(100)
                    """);
            // out of order rows land in older partitions
            execute("INSERT INTO w VALUES ('2024-01-01T00:00:00.000000Z', 'Z', 'x', 1), ('2024-01-02T00:00:00.000000Z', 'A', 'z', 2)");
            drainWalQueue();
            final String[] tableNames = {"empty", "single", "big", "wide", "w"};
            TableData wideData = null;
            for (String table : tableNames) {
                final TableData data = readTableRows(table);
                if ("wide".equals(table)) {
                    wideData = data;
                }
                for (int s = 0; s < shapes.length; s++) {
                    assertBatch(shapes[s].replace("TABLE", table), expectedLatestOnTableShape(data, s), s == 6 ? null : "ts");
                }
            }
            sqlExecutionContext.changePageFrameSizes(100, 1_000);
            try {
                for (int s = 0; s < shapes.length; s++) {
                    assertBatch(shapes[s].replace("TABLE", "wide"), expectedLatestOnTableShape(wideData, s), s == 6 ? null : "ts");
                }
            } finally {
                sqlExecutionContext.restoreToDefaultPageFrameSizes();
            }
            // more key combinations than a long holds read every row
            execute("""
                    CREATE TABLE many AS (
                        SELECT timestamp_sequence('2024-01-01', 1_000_000) ts, x::symbol s1, (x + 1)::symbol s2, (x + 2)::symbol s3,
                        (x + 3)::symbol s4, (x + 4)::symbol s5, (x + 5)::symbol s6, (x + 6)::symbol s7 FROM long_sequence(1_000)
                    ) TIMESTAMP(ts) PARTITION BY DAY
                    """);
            final StringSink manyExpected = new StringSink();
            manyExpected.put("ts\ts1\ts2\ts3\ts4\ts5\ts6\ts7\n");
            final long manyBase = MicrosTimestampDriver.floor("2024-01-01");
            for (long x = 1; x <= 1_000; x++) {
                MicrosTimestampDriver.INSTANCE.append(manyExpected, manyBase + (x - 1) * 1_000_000L);
                for (int k = 0; k < 7; k++) {
                    manyExpected.put('\t').put(x + k);
                }
                manyExpected.put('\n');
            }
            assertBatch("SELECT * FROM many LATEST ON ts PARTITION BY s1, s2, s3, s4, s5, s6, s7", manyExpected.toString(), "ts");
        });
    }

    @Test
    public void testLatestOnTableKeyListsMatchLegacy() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t (ts TIMESTAMP, s SYMBOL, v VARCHAR, a INT) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL");
            execute("""
                    INSERT INTO t VALUES
                    ('2024-01-01T00:00:00.000000Z', 'B', 'b1', 1),
                    ('2024-01-01T01:00:00.000000Z', 'A', 'old', 2),
                    ('2024-01-01T01:00:00.000000Z', 'A', 'new', 3),
                    ('2024-01-02T00:00:00.000000Z', NULL, 'n1', 4),
                    ('2024-01-02T01:00:00.000000Z', 'B', 'b2', 5),
                    ('2024-01-03T00:00:00.000000Z', NULL, 'n2', -6),
                    ('2024-01-03T01:00:00.000000Z', '1', 'one', 7)
                    """);
            // the later of two rows with equal timestamps wins, and the winners come in table order
            assertBatch("SELECT * FROM t LATEST ON ts PARTITION BY s", """
                    ts\ts\tv\ta
                    2024-01-01T01:00:00.000000Z\tA\tnew\t3
                    2024-01-02T01:00:00.000000Z\tB\tb2\t5
                    2024-01-03T00:00:00.000000Z\t\tn2\t-6
                    2024-01-03T01:00:00.000000Z\t1\tone\t7
                    """, "ts");
            assertBatch("SELECT * FROM t WHERE a > 0 LATEST ON ts PARTITION BY s", """
                    ts\ts\tv\ta
                    2024-01-01T01:00:00.000000Z\tA\tnew\t3
                    2024-01-02T00:00:00.000000Z\t\tn1\t4
                    2024-01-02T01:00:00.000000Z\tB\tb2\t5
                    2024-01-03T01:00:00.000000Z\t1\tone\t7
                    """, "ts");
            assertBatch("SELECT * FROM t WHERE s IN ('B', NULL) LATEST ON ts PARTITION BY s", """
                    ts\ts\tv\ta
                    2024-01-02T01:00:00.000000Z\tB\tb2\t5
                    2024-01-03T00:00:00.000000Z\t\tn2\t-6
                    """, "ts");
            assertBatch("SELECT v FROM t WHERE s != 'B' AND s != NULL LATEST ON ts PARTITION BY s", "v\nnew\none\n", null);
            assertBatch("SELECT v FROM t WHERE s = 1 LATEST ON ts PARTITION BY s", "v\none\n", null);
            final String rowA = "2024-01-01T01:00:00.000000Z\tA\tnew\t3\n";
            final String rowB = "2024-01-02T01:00:00.000000Z\tB\tb2\t5\n";
            final String rowNull = "2024-01-03T00:00:00.000000Z\t\tn2\t-6\n";
            final String rowOne = "2024-01-03T01:00:00.000000Z\t1\tone\t7\n";
            final String hdr = "ts\ts\tv\ta\n";
            assertBatch("SELECT * FROM t WHERE s = 'A' LATEST ON ts PARTITION BY s", hdr + rowA, "ts");
            assertBatch("SELECT * FROM t WHERE s = NULL LATEST ON ts PARTITION BY s", hdr + rowNull, "ts");
            assertBatch("SELECT * FROM t WHERE s = 'Z' LATEST ON ts PARTITION BY s", hdr, "ts");
            assertBatch("SELECT * FROM t WHERE s IN ('A', 'B', 'Z') LATEST ON ts PARTITION BY s", hdr + rowA + rowB, "ts");
            assertBatch("SELECT * FROM t WHERE s IN ('A', 'B') AND s != 'B' LATEST ON ts PARTITION BY s", hdr + rowA, "ts");
            assertBatch("SELECT * FROM t WHERE s IN ('A', NULL) AND a > 3 LATEST ON ts PARTITION BY s",
                    hdr + "2024-01-02T00:00:00.000000Z\t\tn1\t4\n", "ts");
            assertBatch("SELECT * FROM t WHERE (s = 'A' OR s = 'B') AND ts < '2024-01-02' LATEST ON ts PARTITION BY s",
                    hdr + "2024-01-01T00:00:00.000000Z\tB\tb1\t1\n" + rowA, "ts");
            assertBatch("SELECT * FROM t WHERE s NOT IN ('A', 'B') LATEST ON ts PARTITION BY s", hdr + rowNull + rowOne, "ts");
            assertBatch("SELECT * FROM t WHERE s NOT IN ('A', 'B', '1', NULL) LATEST ON ts PARTITION BY s", hdr, "ts");
            assertBatch("SELECT * FROM t WHERE s NOT IN ('Z') LATEST ON ts PARTITION BY s", hdr + rowA + rowB + rowNull + rowOne, "ts");
            assertBatch("SELECT * FROM t WHERE s = 'A'::char LATEST ON ts PARTITION BY s", hdr + rowA, "ts");
            assertBatch("SELECT * FROM t WHERE s = 1::long LATEST ON ts PARTITION BY s", hdr + rowOne, "ts");
            // excluded keys read an indexed column without its index
            execute("CREATE TABLE ix (ts TIMESTAMP, s SYMBOL INDEX, a INT) TIMESTAMP(ts) PARTITION BY DAY");
            execute("INSERT INTO ix SELECT ts, s, a FROM t");
            assertBatch("SELECT * FROM ix WHERE s != 'A' LATEST ON ts PARTITION BY s", """
                    ts\ts\ta
                    2024-01-02T01:00:00.000000Z\tB\t5
                    2024-01-03T00:00:00.000000Z\t\t-6
                    2024-01-03T01:00:00.000000Z\t1\t7
                    """, "ts");
            assertBatch("SELECT * FROM ix WHERE s NOT IN ('A', NULL) AND a > 1 LATEST ON ts PARTITION BY s", """
                    ts\ts\ta
                    2024-01-02T01:00:00.000000Z\tB\t5
                    2024-01-03T01:00:00.000000Z\t1\t7
                    """, "ts");
            // without NULL rows the null flag is unset, and a requested NULL key matches nothing
            execute("CREATE TABLE u (ts TIMESTAMP, s SYMBOL, a INT) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL");
            execute("INSERT INTO u VALUES ('2024-01-01T00:00:00.000000Z', 'A', 1), ('2024-01-02T00:00:00.000000Z', 'B', 2)");
            assertBatch("SELECT a FROM u WHERE s IN ('A', NULL) LATEST ON ts PARTITION BY s", "a\n1\n", null);
            assertBatch("SELECT a FROM u WHERE s NOT IN ('A', NULL) LATEST ON ts PARTITION BY s", "a\n2\n", null);
            assertBatch("SELECT a FROM u WHERE s NOT IN ('A', 'B') LATEST ON ts PARTITION BY s", "a\n", null);
            // a column that lost its null flag stops one group short of its NULL rows
            execute("CREATE TABLE f (ts TIMESTAMP, s SYMBOL, x INT) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL");
            execute("INSERT INTO f VALUES ('2024-01-01T00:00:00.000000Z', 'A', 1), ('2024-01-01T01:00:00.000000Z', NULL, 2), ('2024-01-02T00:00:00.000000Z', 'B', 3)");
            unsetSymbolNullFlag("f", "s");
            assertBatch("SELECT x, s FROM f LATEST ON ts PARTITION BY s", "x\ts\n2\t\n3\tB\n", null);
            assertBatch("SELECT x, s FROM f WHERE s IN ('A', NULL) LATEST ON ts PARTITION BY s", "x\ts\n1\tA\n", null);
            assertBatch("SELECT x, s FROM f WHERE s NOT IN ('B') LATEST ON ts PARTITION BY s", "x\ts\n2\t\n", null);
            assertBatch("SELECT x, s FROM f WHERE s NOT IN ('A', 'B') LATEST ON ts PARTITION BY s", "x\ts\n2\t\n", null);
            // a NULL key returned by a sub-query is still kept whatever the flag says
            assertBatch("SELECT x, s FROM f WHERE s IN (SELECT NULL::STRING) LATEST ON ts PARTITION BY s", "x\ts\n2\t\n", null);
            assertBatch("SELECT x, s FROM f WHERE s IN (SELECT NULL::STRING) AND x > 0 LATEST ON ts PARTITION BY s", "x\ts\n2\t\n", null);
            assertBatch("SELECT x, s FROM f WHERE s IN (SELECT 'A' UNION ALL SELECT NULL::STRING) LATEST ON ts PARTITION BY s",
                    "x\ts\n1\tA\n2\t\n", null);
            // with no symbol and no flag the count is zero, which leaves the read unbounded
            execute("CREATE TABLE g (ts TIMESTAMP, s SYMBOL, x INT) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL");
            execute("INSERT INTO g VALUES ('2024-01-01T00:00:00.000000Z', NULL, 1), ('2024-01-02T00:00:00.000000Z', NULL, 2)");
            unsetSymbolNullFlag("g", "s");
            assertBatch("SELECT x, s FROM g LATEST ON ts PARTITION BY s", "x\ts\n2\t\n", null);
        });
    }

    @Test
    public void testLatestOnTableKeysFromSubqueryMatchLegacy() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t AS (SELECT rnd_symbol('a', 'b', 'c', 'd', NULL) s, x::int a, timestamp_sequence('2024-01-01', 60_000_000) ts FROM long_sequence(5_000)) TIMESTAMP(ts) PARTITION BY HOUR");
            execute("CREATE TABLE u AS (SELECT rnd_symbol('b', 'd', 'z', NULL) s, rnd_varchar('a', 'c', 'y') v, rnd_str('b', 'q') str, x::int n FROM long_sequence(30))");
            final TableData t = readTableRows("t");
            final TableData u = readTableRows("u");
            final Set<String> uSym = u.distinctStrings(0, null);
            final Set<String> uVar = u.distinctStrings(1, null);
            final Set<String> uStr = u.distinctStrings(2, null);
            final long cutoff20240103 = MicrosTimestampDriver.floor("2024-01-03");
            assertBatch("SELECT * FROM t WHERE s IN (SELECT s FROM u) LATEST ON ts PARTITION BY s",
                    latestOnTable(t, r -> uSym.contains(t.stringOrNull(r, 0)), 2, new int[]{0}, null), "ts");
            assertBatch("SELECT * FROM t WHERE s IN (SELECT v FROM u) LATEST ON ts PARTITION BY s",
                    latestOnTable(t, r -> uVar.contains(t.stringOrNull(r, 0)), 2, new int[]{0}, null), "ts");
            assertBatch("SELECT * FROM t WHERE s IN (SELECT str FROM u) LATEST ON ts PARTITION BY s",
                    latestOnTable(t, r -> uStr.contains(t.stringOrNull(r, 0)), 2, new int[]{0}, null), "ts");
            assertBatch("SELECT * FROM t WHERE s IN (SELECT s FROM u WHERE n > 1_000) LATEST ON ts PARTITION BY s", "s\ta\tts\n", "ts");
            assertBatch("SELECT * FROM t WHERE s IN (SELECT 'zz' FROM u) LATEST ON ts PARTITION BY s", "s\ta\tts\n", "ts");
            assertBatch("SELECT s, a FROM t WHERE s IN (SELECT s FROM u) AND a % 2 = 0 LATEST ON ts PARTITION BY s",
                    latestOnTable(t, r -> uSym.contains(t.stringOrNull(r, 0)) && t.longVals[r][1] % 2 == 0, 2, new int[]{0}, new int[]{0, 1}), null);
            assertBatch("SELECT * FROM t WHERE s IN (SELECT s FROM u) AND ts < '2024-01-03' LATEST ON ts PARTITION BY s",
                    latestOnTable(t, r -> uSym.contains(t.stringOrNull(r, 0)) && t.longVals[r][2] < cutoff20240103, 2, new int[]{0}, null), "ts");
            assertBatch("SELECT * FROM t WHERE a > (SELECT max(n) * 100 FROM u) LATEST ON ts PARTITION BY s",
                    latestOnTable(t, r -> t.longVals[r][1] > 3_000, 2, new int[]{0}, null), "ts");
            bindVariableService.clear();
            bindVariableService.setInt(0, 10);
            final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            try (RecordCursorFactory factory = select("SELECT * FROM t WHERE s IN (SELECT s FROM u WHERE n < $1) LATEST ON ts PARTITION BY s")) {
                for (int bound : new int[]{10, 2, 0}) {
                    bindVariableService.setInt(0, bound);
                    final Set<String> allowed = u.distinctStrings(0, r -> u.longVals[r][3] < bound);
                    final String expected = latestOnTable(t, r -> allowed.contains(t.stringOrNull(r, 0)), 2, new int[]{0}, null);
                    assertFactory(expected, factory);
                }
            } finally {
                sqlExecutionContext.setQueryEngine(previousEngine);
            }
            assertExplain("SELECT * FROM t WHERE s IN (SELECT s FROM u) LATEST ON ts PARTITION BY s", """
                    -----------------------------------------
                    | Id | Operation      | Table | Workers |
                    -----------------------------------------
                    |* 0 | Latest By      |       |       1 |
                    |  1 | ├─Table Scan   | t     |       1 |
                    |  2 | └─Subquery #1  |       |       1 |
                    |  3 |   └─Table Scan | u     |       1 |
                    -----------------------------------------
                    
                      0 - keys: [s]
                          timestamp: ts
                          filter: s IN (subquery #1)
                      1 - order: ts desc
                    
                    Note
                      - output ordered by ts
                    """);
        });
    }

    @Test
    public void testLatestOnTableKeysOfEveryTypeMatchLegacy() throws Exception {
        assertMemoryLeak(() -> {
            createAllTypes(10_000, "DAY");
            final TableData allTypes = readTableRows("all_types");
            final int tsCol = allTypes.colIndex("ts");
            final int intCol = allTypes.colIndex("a_int");
            final int longCol = allTypes.colIndex("a_long");
            final IntPredicate intPos = r -> !allTypes.isNull[r][intCol] && allTypes.longVals[r][intCol] > 0;
            for (String key : SORT_KEY_COLUMNS) {
                // LATEST ON rejects DECIMAL keys when it binds them
                if (!key.startsWith("a_decimal")) {
                    final int keyCol = allTypes.colIndex(key);
                    assertBatch("SELECT * FROM all_types LATEST ON ts PARTITION BY " + key,
                            latestOnTable(allTypes, null, tsCol, new int[]{keyCol}, null), "ts");
                    assertBatch("SELECT * FROM all_types WHERE a_int > 0 LATEST ON ts PARTITION BY " + key,
                            latestOnTable(allTypes, intPos, tsCol, new int[]{keyCol}, null), "ts");
                }
            }
            assertBatch("SELECT * FROM all_types LATEST ON ts PARTITION BY a_symbol, a_boolean, a_char",
                    latestOnTable(allTypes, null, tsCol, new int[]{allTypes.colIndex("a_symbol"), allTypes.colIndex("a_boolean"), allTypes.colIndex("a_char")}, null), "ts");
            assertBatch("SELECT * FROM all_types WHERE a_long > 0 LATEST ON ts PARTITION BY a_varchar, a_long",
                    latestOnTable(allTypes, r -> !allTypes.isNull[r][longCol] && allTypes.longVals[r][longCol] > 0, tsCol, new int[]{allTypes.colIndex("a_varchar"), longCol}, null), "ts");
        });
    }

    @Test
    public void testLatestOnTableMatchesLegacy() throws Exception {
        assertMemoryLeak(() -> {
            execute("""
                    CREATE TABLE t AS (
                        SELECT timestamp_sequence('2024-01-01', 600_000_000) ts, rnd_symbol('A', 'B', 'C', NULL) s, rnd_symbol('x', 'y', NULL) k,
                        rnd_int(0, 5, 2) i, rnd_varchar('p', 'q', NULL) v, x::int a FROM long_sequence(1_000)
                    ) TIMESTAMP(ts) PARTITION BY DAY
                    """);
            execute("CREATE TABLE u AS (SELECT rnd_symbol('A', 'B', NULL) s, x::int b FROM long_sequence(5))");
            final TableData t = readTableRows("t");
            final TableData u = readTableRows("u");
            final String[] orderedQueries = {
                    "SELECT * FROM t LATEST ON ts PARTITION BY s",
                    "SELECT * FROM t WHERE a % 3 = 0 LATEST ON ts PARTITION BY s",
                    "SELECT * FROM t WHERE a > 990 LATEST ON ts PARTITION BY s",
                    "SELECT * FROM t LATEST ON ts PARTITION BY s, k",
                    "SELECT * FROM t WHERE k = 'x' LATEST ON ts PARTITION BY s, k",
                    "SELECT * FROM t WHERE k IN ('x', NULL) AND s = 'A' LATEST ON ts PARTITION BY s, k",
                    "SELECT * FROM t WHERE k = 'x' OR s = 'A' LATEST ON ts PARTITION BY s, k",
                    "SELECT * FROM t WHERE k != 'x' LATEST ON ts PARTITION BY s, k",
                    "SELECT * FROM t LATEST ON ts PARTITION BY i",
                    "SELECT * FROM t WHERE a > 500 LATEST ON ts PARTITION BY i, s",
                    "SELECT * FROM t LATEST ON ts PARTITION BY v, s",
                    "SELECT * FROM t WHERE s IN ('A', 'C') LATEST ON ts PARTITION BY s",
                    "SELECT * FROM t WHERE ts < '2024-01-03' LATEST ON ts PARTITION BY s",
                    "SELECT * FROM t WHERE ts IN '2024-01-02' AND s = 'B' LATEST ON ts PARTITION BY s",
                    "SELECT * FROM t WHERE ts IN '2024-01-02' OR ts IN '2024-01-05' LATEST ON ts PARTITION BY s, k",
                    "SELECT * FROM t WHERE ts > '2030-01-01' LATEST ON ts PARTITION BY s",
                    "SELECT s, a FROM t LATEST ON ts PARTITION BY s",
                    "SELECT a FROM t WHERE k = 'y' LATEST ON ts PARTITION BY s, k",
                    "SELECT a * 2 b, s FROM t LATEST ON ts PARTITION BY s",
                    "SELECT * FROM (SELECT * FROM t LATEST ON ts PARTITION BY s) WHERE a > 3",
                    "WITH l AS (SELECT * FROM t WHERE i > 1 LATEST ON ts PARTITION BY s) SELECT s, a FROM l ORDER BY a DESC",
                    "SELECT * FROM t WHERE a > 3 LATEST ON ts PARTITION BY s ORDER BY a",
                    "SELECT * FROM t LATEST ON ts PARTITION BY s LIMIT 2",
                    "SELECT * FROM t LATEST ON ts PARTITION BY s LIMIT -2",
                    "SELECT count() c, max(a) m FROM (t LATEST ON ts PARTITION BY s, k)",
                    "SELECT s, sum(a) FROM (t LATEST ON ts PARTITION BY s, k) ORDER BY s",
                    "SELECT s, a, row_number() OVER (ORDER BY a) r FROM (t LATEST ON ts PARTITION BY s)",
                    "SELECT * FROM (t LATEST ON ts PARTITION BY s) UNION ALL SELECT * FROM (t WHERE a > 990 LATEST ON ts PARTITION BY s)",
                    "SELECT s FROM (t LATEST ON ts PARTITION BY s) EXCEPT SELECT s FROM (t WHERE k = 'x' LATEST ON ts PARTITION BY s)"
            };
            for (int q = 0; q < orderedQueries.length; q++) {
                final String expected = expectedLatestOnTableQuery(t, q);
                final String ts = (q <= 15 || q == 19 || q == 22 || q == 23) ? "ts" : null;
                assertBatch(orderedQueries[q], expected, ts);
            }
            final String[] joinQueries = {
                    "SELECT l.a, u.b FROM (t LATEST ON ts PARTITION BY s) l JOIN u ON l.s = u.s",
                    "SELECT u.b, l.a FROM u JOIN (t WHERE a > 3 LATEST ON ts PARTITION BY s) l ON l.s = u.s",
                    "SELECT u.b, l.a FROM u LEFT JOIN (t LATEST ON ts PARTITION BY s) l ON l.s = u.s"
            };
            for (int q = 0; q < joinQueries.length; q++) {
                assertBatchUnordered(joinQueries[q], expectedLatestOnTableJoin(t, u, q));
            }
            execute("CREATE TABLE lp_latest (id INT, s SYMBOL INDEX, ts TIMESTAMP, k SYMBOL) TIMESTAMP(ts) PARTITION BY DAY");
            execute("INSERT INTO lp_latest VALUES (1, 'A', '2020-01-01', 'A'), (2, 'B', '2020-01-02', 'B')");
            // a predicate that is always false empties the scan, and the planner prunes the keys from its output
            assertBatch("SELECT id FROM lp_latest WHERE 1 = 2 LATEST ON ts PARTITION BY s", "id\n", null);
            assertBatch("SELECT id FROM lp_latest WHERE id < id LATEST ON ts PARTITION BY s", "id\n", null);
            assertBatch("SELECT id FROM lp_latest WHERE 1 = 2 LATEST ON ts PARTITION BY k", "id\n", null);
            assertBatch("SELECT * FROM lp_latest WHERE 1 = 2 LATEST ON ts PARTITION BY s", "id\ts\tts\tk\n", "ts");
            assertExplain("SELECT id FROM lp_latest WHERE 1 = 2 LATEST ON ts PARTITION BY s", """
                    ---------------------------------------------
                    | Id | Operation      | Table     | Workers |
                    ---------------------------------------------
                    |  0 | Projection     |           |       1 |
                    |  1 | └─Latest By    |           |       1 |
                    |  2 |   └─Empty Scan | lp_latest |       1 |
                    ---------------------------------------------
                    
                      0 - columns: [id]
                      1 - keys: [s]
                          timestamp: ts
                    """);
        });
    }

    @Test
    public void testLatestOnTableOfAbsentKeysReadsNoPartition() throws Exception {
        assertMemoryLeak(() -> {
            ff = new RefusedOpens() {
                @Override
                boolean isRefused(LPSZ name) {
                    return Utf8s.containsAscii(name, "1970-01-01") || Utf8s.containsAscii(name, "1970-01-02");
                }
            };
            execute("CREATE TABLE t AS (SELECT x, rnd_symbol('g', 'd', 'f') s, timestamp_sequence(0, 3_600_000_000) ts FROM long_sequence(40)) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE u (k STRING)");
            execute("INSERT INTO u VALUES ('a'), ('b')");
            // the symbol table holds none of the keys, and no NULL, so no partition can hold one
            for (String sql : new String[]{
                    "SELECT * FROM t WHERE s IN ('a', 'b') LATEST ON ts PARTITION BY s",
                    "SELECT * FROM t WHERE s = 'a' LATEST ON ts PARTITION BY s",
                    "SELECT * FROM t WHERE s = NULL LATEST ON ts PARTITION BY s",
                    "SELECT * FROM t WHERE s IN ('a', 'b') AND x > 0 LATEST ON ts PARTITION BY s",
                    "SELECT * FROM t WHERE s IN (SELECT k FROM u) LATEST ON ts PARTITION BY s"
            }) {
                assertBatch(sql, "x\ts\tts\n", "ts");
            }
            final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            try {
                assertException("SELECT * FROM t WHERE s IN ('a', 'g') LATEST ON ts PARTITION BY s", 0, "could not open");
            } finally {
                sqlExecutionContext.setQueryEngine(previousEngine);
            }
        });
    }

    @Test
    public void testLatestOnTableParallelMatchesLegacy() throws Exception {
        runParallel(4, (engine, compiler, context) -> {
            engine.execute("""
                    CREATE TABLE t AS (
                        SELECT timestamp_sequence('2024-01-01', 3_600_000_000) ts,
                        (CASE WHEN x % 4 = 0 THEN 'A' WHEN x % 4 = 1 THEN 'B' WHEN x % 4 = 2 THEN 'C' END)::symbol s,
                        rnd_symbol('x', 'y') k, x::int a FROM long_sequence(10_000)
                    ) TIMESTAMP(ts) PARTITION BY DAY
                    """, context);
            final TableData t = readTableRows(compiler, context, "t");
            assertBatchParallel(compiler, context, "SELECT * FROM t LATEST ON ts PARTITION BY s",
                    latestOnTable(t, null, 0, new int[]{1}, null));
            assertBatchParallel(compiler, context, "SELECT * FROM t WHERE a % 7 = 0 LATEST ON ts PARTITION BY s, k",
                    latestOnTable(t, r -> t.longVals[r][3] % 7 == 0, 0, new int[]{1, 2}, null));
            assertBatchParallel(compiler, context, "SELECT * FROM t WHERE s IN ('A', NULL) LATEST ON ts PARTITION BY s",
                    latestOnTable(t, r -> {
                        final String s = t.stringOrNull(r, 1);
                        return "A".equals(s) || s == null;
                    }, 0, new int[]{1}, null));
            assertBatchParallel(compiler, context, "SELECT * FROM t WHERE s != 'B' LATEST ON ts PARTITION BY s",
                    latestOnTable(t, r -> !"B".equals(t.stringOrNull(r, 1)), 0, new int[]{1}, null));
            assertBatchParallel(compiler, context, "SELECT * FROM t LATEST ON ts PARTITION BY a",
                    latestOnTable(t, null, 0, new int[]{3}, null));
            assertBatchParallel(compiler, context, "SELECT * FROM t WHERE a < 50 LATEST ON ts PARTITION BY s",
                    latestOnTable(t, r -> t.longVals[r][3] < 50, 0, new int[]{1}, null));
            // the newest partition, of 16 rows, holds every key; drivers claim at most 16 morsels, partitions of 24 rows, ahead of the consumer
            final QueryEngine previousEngine = context.getQueryEngine();
            context.setQueryEngine(QueryEngine.BATCH);
            try (RecordCursorFactory factory = compiler.compile("SELECT * FROM t WHERE test_latched_counter() LATEST ON ts PARTITION BY s", context).getRecordCursorFactory()) {
                TestLatchedCounterFunctionFactory.reset(null);
                Assert.assertEquals(4, count(factory, context));
                final int evaluated = TestLatchedCounterFunctionFactory.getCount();
                Assert.assertTrue("evaluated " + evaluated, evaluated >= 16 && evaluated <= 16 + 15 * 24);
            } finally {
                context.setQueryEngine(previousEngine);
            }
        });
    }

    @Test
    public void testLatestOnTableParquetAndColumnTopsMatchLegacy() throws Exception {
        assertMemoryLeak(() -> {
            createAllTypes(10_000, "DAY");
            execute("ALTER TABLE all_types ADD COLUMN s2 SYMBOL");
            execute("ALTER TABLE all_types ADD COLUMN i2 INT");
            execute("""
                    INSERT INTO all_types (ts, a_int, a_symbol, s2, i2)
                    SELECT timestamp_sequence('2024-01-05', 60_000_000), x::int, rnd_symbol('a', 'b'), rnd_symbol('X', 'Y'), (x % 3)::int FROM long_sequence(100)
                    """);
            final TableData allTypes = readTableRows("all_types");
            final int tsCol = allTypes.colIndex("ts");
            final int aSymCol = allTypes.colIndex("a_symbol");
            final int s2Col = allTypes.colIndex("s2");
            final int i2Col = allTypes.colIndex("i2");
            final int aIntCol = allTypes.colIndex("a_int");
            final int aLongCol = allTypes.colIndex("a_long");
            final String[] queries = {
                    "SELECT * FROM all_types LATEST ON ts PARTITION BY a_symbol",
                    "SELECT * FROM all_types LATEST ON ts PARTITION BY s2",
                    "SELECT * FROM all_types WHERE s2 = NULL LATEST ON ts PARTITION BY s2",
                    "SELECT * FROM all_types WHERE s2 IN ('X', NULL) LATEST ON ts PARTITION BY s2",
                    "SELECT * FROM all_types LATEST ON ts PARTITION BY a_symbol, s2",
                    "SELECT * FROM all_types LATEST ON ts PARTITION BY i2",
                    "SELECT * FROM all_types WHERE a_int > 0 LATEST ON ts PARTITION BY a_long",
                    "SELECT * FROM all_types WHERE a_symbol != 'a' LATEST ON ts PARTITION BY a_symbol"
            };
            final String[] expected = {
                    latestOnTable(allTypes, null, tsCol, new int[]{aSymCol}, null),
                    latestOnTable(allTypes, null, tsCol, new int[]{s2Col}, null),
                    latestOnTable(allTypes, r -> allTypes.stringOrNull(r, s2Col) == null, tsCol, new int[]{s2Col}, null),
                    latestOnTable(allTypes, r -> {
                        final String s = allTypes.stringOrNull(r, s2Col);
                        return "X".equals(s) || s == null;
                    }, tsCol, new int[]{s2Col}, null),
                    latestOnTable(allTypes, null, tsCol, new int[]{aSymCol, s2Col}, null),
                    latestOnTable(allTypes, null, tsCol, new int[]{i2Col}, null),
                    latestOnTable(allTypes, r -> !allTypes.isNull[r][aIntCol] && allTypes.longVals[r][aIntCol] > 0, tsCol, new int[]{aLongCol}, null),
                    latestOnTable(allTypes, r -> !"a".equals(allTypes.stringOrNull(r, aSymCol)), tsCol, new int[]{aSymCol}, null)
            };
            for (int i = 0; i < queries.length; i++) {
                assertBatch(queries[i], expected[i], "ts");
            }
            execute("ALTER TABLE all_types CONVERT PARTITION TO PARQUET WHERE ts < '2024-01-03'");
            assertParquetPartitions("all_types", 2);
            for (int i = 0; i < queries.length; i++) {
                assertBatch(queries[i], expected[i], "ts");
            }
        });
    }

    @Test
    public void testLatestOnTablePlan() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t (ts TIMESTAMP, s SYMBOL, k SYMBOL, a INT) TIMESTAMP(ts) PARTITION BY DAY");
            assertExplain("SELECT * FROM t WHERE a > 0 LATEST ON ts PARTITION BY s, k", """
                    ---------------------------------------
                    | Id | Operation    | Table | Workers |
                    ---------------------------------------
                    |  0 | Latest By    |       |       1 |
                    |* 1 | └─Table Scan | t     |       1 |
                    ---------------------------------------
                    
                      0 - keys: [s, k]
                          timestamp: ts
                      1 - filter: a > 0
                          order: ts desc
                          read after filter: ts, s, k
                    
                    Note
                      - output ordered by ts
                    """);
            bindVariableService.clear();
            bindVariableService.setStr(0, "B");
            bindVariableService.setStr(1, "C");
            // the scan filters by a key it excludes once the LATEST ON requests others
            assertExplain("SELECT a FROM t WHERE s IN ('A', $1) AND s != $2 LATEST ON ts PARTITION BY s", """
                    -----------------------------------------
                    | Id | Operation      | Table | Workers |
                    -----------------------------------------
                    |  0 | Projection     |       |       1 |
                    |* 1 | └─Latest By    |       |       1 |
                    |* 2 |   └─Table Scan | t     |       1 |
                    -----------------------------------------
                    
                      0 - columns: [a]
                      1 - keys: [s]
                          timestamp: ts
                          filter: s IN ('A', $1)
                      2 - filter: s IN ('A', $1) AND s != $2
                          order: ts desc
                          read after filter: a
                    """);
            bindVariableService.clear();
            bindVariableService.setTimestamp(0, MicrosTimestampDriver.floor("2024-01-03"));
            assertExplain("SELECT * FROM t WHERE ts > $1 AND s != NULL LATEST ON ts PARTITION BY s", """
                    ------------------------------------------
                    | Id | Operation       | Table | Workers |
                    ------------------------------------------
                    |* 0 | Latest By       |       |       1 |
                    |* 1 | └─Interval Scan | t     |       1 |
                    ------------------------------------------
                    
                      0 - keys: [s]
                          timestamp: ts
                          filter: s NOT IN (null)
                      1 - intervals: ts > $1
                          order: ts desc
                    
                    Note
                      - output ordered by ts
                    """);
        });
    }

    @Test
    public void testLatestOnTableStopsReadingOnceEveryKeyIsFound() throws Exception {
        assertMemoryLeak(() -> {
            // one frame, read backward in batches; the symbol z holds Z in its oldest row only
            execute("""
                    CREATE TABLE r AS (
                        SELECT timestamp_sequence('2024-01-01', 1_000_000) ts, x::int a,
                        (CASE WHEN x % 3 = 0 THEN 'A' WHEN x % 3 = 1 THEN 'B' ELSE 'C' END)::symbol s,
                        (CASE WHEN x % 2 = 0 THEN 'x' ELSE 'y' END)::symbol k,
                        (CASE WHEN x = 1 THEN 'Z' ELSE 'A' END)::symbol z,
                        (CASE WHEN x % 4 = 0 THEN NULL ELSE 'v' END)::symbol n,
                        (x % 5)::int i
                        FROM long_sequence(10_000)
                    ) TIMESTAMP(ts)
                    """);
            assertRowsEvaluated("SELECT a, s FROM r WHERE test_latched_counter() LATEST ON ts PARTITION BY s",
                    "a\ts\n9998\tC\n9999\tA\n10000\tB\n", BATCH_ROW_COUNT);
            assertRowsEvaluated("SELECT a, s, k FROM r WHERE test_latched_counter() LATEST ON ts PARTITION BY s, k",
                    "a\ts\tk\n9995\tC\ty\n9996\tA\tx\n9997\tB\ty\n9998\tC\tx\n9999\tA\ty\n10000\tB\tx\n", BATCH_ROW_COUNT);
            // the residual admits one value of k, which halves the key combinations
            assertRowsEvaluated("SELECT a, s, k FROM r WHERE test_latched_counter() AND k = 'x' LATEST ON ts PARTITION BY s, k",
                    "a\ts\tk\n9996\tA\tx\n9998\tC\tx\n10000\tB\tx\n", BATCH_ROW_COUNT);
            assertRowsEvaluated("SELECT a FROM r WHERE test_latched_counter() AND s = 'A' LATEST ON ts PARTITION BY s", "a\n9999\n", BATCH_ROW_COUNT);
            assertRowsEvaluated("SELECT a FROM r WHERE test_latched_counter() AND s IN ('A', 'Q') LATEST ON ts PARTITION BY s", "a\n9999\n", BATCH_ROW_COUNT);
            // a key the symbol table lacks leaves nothing to read, as legacy reads no partition for it
            assertRowsEvaluated("SELECT a FROM r WHERE test_latched_counter() AND s IN ('Q') LATEST ON ts PARTITION BY s", "a\n", 0);
            assertRowsEvaluated("SELECT a FROM r WHERE test_latched_counter() AND s != 'B' LATEST ON ts PARTITION BY s", "a\n9998\n9999\n", BATCH_ROW_COUNT);
            // the null flag counts the NULL group, which the newest rows hold
            assertRowsEvaluated("SELECT a, n FROM r WHERE test_latched_counter() LATEST ON ts PARTITION BY n", "a\tn\n9999\tv\n10000\t\n", BATCH_ROW_COUNT);
            // a key in the oldest row only, a key the residual removes and a key that is not a SYMBOL read every row
            assertRowsEvaluated("SELECT a, z FROM r WHERE test_latched_counter() LATEST ON ts PARTITION BY z", "a\tz\n1\tZ\n10000\tA\n", 10_000);
            assertRowsEvaluated("SELECT a FROM r WHERE test_latched_counter() AND a % 3 != 0 LATEST ON ts PARTITION BY s", "a\n9998\n10000\n", 10_000);
            assertRowsEvaluated("SELECT a, i FROM r WHERE test_latched_counter() LATEST ON ts PARTITION BY i",
                    "a\ti\n9996\t1\n9997\t2\n9998\t3\n9999\t4\n10000\t0\n", 10_000);
        });
    }

    @Test
    public void testLatestRowsCompactTheCopiesTheirKeysSupersede() throws Exception {
        // a computed input whose 4,000 keys of a 256-byte payload each win in every batch: the latest rows keep the last
        // winner of each key of a batch and compact the rows superseded once they outnumber the winners, so what they
        // hold does not grow with the rows superseded, 40 a key in the second table where the first has 10
        final String sql = "SELECT * FROM (SELECT x, k, payload || '' p, ts FROM lc) LATEST ON ts PARTITION BY k";
        for (int workers : new int[]{1, 4}) {
            runParallel(workers, (engine, compiler, context) -> {
                long floor = 0;
                for (int rows : new int[]{40_000, 160_000}) {
                    engine.execute("CREATE TABLE lc AS (SELECT x, (x % 4_000)::INT k, lpad(x::VARCHAR, 256, 'z') payload,"
                            + " timestamp_sequence('2024-01-01', " + 4_000_000_000L / rows + ") ts FROM long_sequence(" + rows + "))"
                            + " TIMESTAMP(ts) PARTITION BY HOUR", context);
                    TestUtils.assertEquals("frames=0 copies=1", latestRows(compiler, context, sql));
                    if (rows == 40_000) {
                        floor = memoryFloorOf(compiler, context, sql, QueryEngine.BATCH);
                    } else {
                        final long superseding = memoryFloorOf(compiler, context, sql, QueryEngine.BATCH);
                        Assert.assertTrue(floor + " then " + superseding, superseding <= floor + floor / 4);
                        // exact rows under twice the first floor, with everything released at the end, and the room the
                        // windows of the drivers take over explicit reads, which grow with the limit
                        assertBatchMemoryFloorAt(compiler, context, sql, expectedLatestLcOrLr(rows, 4_000_000_000L / rows),
                                explicitReadLimit(engine, "lc", 2 * floor, workers));
                    }
                    engine.execute("DROP TABLE lc", context);
                }
            });
        }
    }

    @Test
    public void testLatestRowsCopyRecordAndArrayColumns() throws Exception {
        // the latest rows copy the last winner of each key of a batch, a RECORD and a text[] as any other column, on one
        // driver and in the hash partitions of 4
        final String[] queries = {
                "SELECT * FROM (SELECT i % 7 k, support_record(i) r, support_text_array(i) a, ts FROM pt) LATEST ON ts PARTITION BY k",
                "SELECT * FROM (SELECT i % 3_000 k, support_record(i) r, ts FROM pt) LATEST ON ts PARTITION BY k"
        };
        final String[] expected = {
                expectedLatestPt(7, true),
                expectedLatestPt(3_000, false)
        };
        final String table = "CREATE TABLE pt AS (SELECT CASE WHEN x % 4 = 0 THEN NULL ELSE x::INT END i, timestamp_sequence(0, 1_000_000) ts"
                + " FROM long_sequence(9_000)) TIMESTAMP(ts) PARTITION BY HOUR";
        assertMemoryLeak(() -> {
            execute(table);
            registerSupportSourceFunctions(engine, new SupportSourceHooks());
            try {
                for (int i = 0; i < queries.length; i++) {
                    assertBatch(queries[i], expected[i], null);
                }
            } finally {
                unregisterSupportSourceFunctions(engine);
            }
            execute("DROP TABLE pt");
        });
        runParallel(4, (engine, compiler, context) -> {
            engine.execute(table, context);
            registerSupportSourceFunctions(engine, new SupportSourceHooks());
            try {
                for (int i = 0; i < queries.length; i++) {
                    TestUtils.assertContains(explainBatch(compiler, context, queries[i]), "hash partitions choose latest rows");
                    assertBatchParallel(compiler, context, queries[i], expected[i]);
                }
            } finally {
                unregisterSupportSourceFunctions(engine);
            }
            engine.execute("DROP TABLE pt", context);
        });
    }

    @Test
    public void testLatestRowsGrowOncePerBatch() throws Exception {
        // a warm execution of LATEST ON through the index over 1,000 keys, on a reused factory, makes 54 native
        // allocations and reallocations in all: the latest rows keep the scan row id of each winner and grow their slots
        // once a batch. Copies of the winners took 59, and slots grown one at a time 64
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t AS (SELECT x, rpad(x::VARCHAR, 64, 'p')::VARCHAR payload, ('s' || (x % 1_000))::SYMBOL s,"
                    + " timestamp_sequence('2024-01-01', 100_000) ts FROM long_sequence(200_000)), INDEX(s) TIMESTAMP(ts) PARTITION BY HOUR");
            final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            try (RecordCursorFactory factory = select("SELECT x, s, payload, ts FROM t LATEST ON ts PARTITION BY s")) {
                long allocations = 0;
                for (int i = 0; i < 100; i++) {
                    if (i == 50) {
                        allocations = -(Unsafe.getMallocCount() + Unsafe.getReallocCount());
                    }
                    try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                        long winners = 0;
                        while (cursor.hasNext()) {
                            winners++;
                        }
                        Assert.assertEquals(1_000, winners);
                    }
                }
                allocations += Unsafe.getMallocCount() + Unsafe.getReallocCount();
                Assert.assertTrue("allocations per execution: " + allocations / 50.0, allocations <= 56 * 50);
            } finally {
                sqlExecutionContext.setQueryEngine(previousEngine);
            }
        });
    }

    @Test
    public void testLatestRowsHoldTheirWinnersAlone() throws Exception {
        // over a native scan the latest rows hold a scan row id for each winner, and an emitted batch gathers the
        // payloads of its winners: what they hold does not grow with the rows and payloads their winners superseded, 4
        // times as many in the second table, and stays within the measured bound, where a copy of each winner took 20
        // MB or more. Over explicit reads the latest rows hold a locator for each row they keep and a copy of its other
        // columns, and an emitted batch reads the payloads of its winners back, which holds as well, within the windows
        // of the scan, see locatorWindowLimit: the rows they keep, at most twice the winners and two batches, take a
        // locator, a copy row, a secondary row and their place in a compaction, 20 bytes, and a copy of x, k, s and ts
        // and of a NULL entry of payload, which a compaction copies into a second, whose capacity stays for the next.
        // Kept in the windows they came from, or in copies, the winners took 14 to 23 MiB more than over mapped frames.
        // An emitted batch takes the winners whose values and read-back windows fit its share of the limit, so its
        // memory does not follow how the winners fall into partitions: without that, its read-back of 2_048 winners
        // took a window for each partition they lay in, and the floor over the second table, whose partitions hold
        // 13_333 rows rather than 3_600, was 3.2 MB higher
        final LocatedRows latest = new LocatedRows("lw").emitting(1, "payload").keeping(2 * 10_000 + 2 * BATCH_ROW_COUNT, 20, false)
                .copying(2, Long.BYTES, Integer.BYTES, Integer.BYTES, Long.BYTES, 16);
        for (int workers : new int[]{1, 4}) {
            runParallel(workers, (engine, compiler, context) -> {
                final long[] floors = new long[4];
                final String[] tables = {latestRowsWide(30_000), latestRowsWide(120_000)};
                // explicit reads on one worker, whose every execution takes the same memory
                try (SqlExecutionContextImpl serial = new SqlExecutionContextImpl(engine, 0).with(context.getSecurityContext())) {
                    final SqlExecutionContext floorContext = isExplicitRead() ? serial : context;
                    for (int t = 0; t < tables.length; t++) {
                        engine.execute(tables[t], context);
                        for (int i = 0; i < floors.length; i++) {
                            final String sql = LATEST_ROWS_SCAN_SHAPES[i];
                            final long floor = memoryFloorOf(compiler, floorContext, sql, QueryEngine.BATCH);
                            if (t == 0) {
                                floors[i] = floor;
                                continue;
                            }
                            Assert.assertTrue(sql + ": " + floors[i] + " then " + floor, floor <= floors[i] + (1 << 20));
                            final long limit = locatorReadLimit(engine, LATEST_ROWS_MEMORY_LIMIT, latest);
                            Assert.assertTrue(sql + ": " + floor + ", bound " + limit, floor <= limit);
                            // exact rows under the bound, with everything released at the end
                            assertBatchMemoryFloorAt(compiler, context, sql, expectedLatestRowsWideShape(120_000, i), limit);
                        }
                        engine.execute("DROP TABLE lw", context);
                    }
                }
            });
        }
    }

    @Test
    public void testLatestRowsKeepScanRowIds() throws Exception {
        keepWideFileValues();
        assertMemoryLeak(() -> {
            execute(LATEST_ROWS_WIDE);
            execute("CREATE TABLE li AS (SELECT x, ('k' || (x % 100))::SYMBOL k, lpad(x::VARCHAR, 512, 'z') payload,"
                    + " timestamp_sequence('2024-01-01', 10_000_000) ts FROM long_sequence(3_000)), INDEX(k) TIMESTAMP(ts) PARTITION BY HOUR");
            final String[] lwExpected = new String[LATEST_ROWS_SCAN_SHAPES.length];
            final String[] lwTimestamps = {null, "ts", "ts", null, "ts", "ts"};
            for (int i = 0; i < LATEST_ROWS_SCAN_SHAPES.length; i++) {
                lwExpected[i] = expectedLatestRowsWideShape(30_000, i);
            }
            try (SqlCompiler compiler = engine.getSqlCompiler()) {
                // a LATEST ON first over a scan keeps the scan row id of the latest row of each key, or over explicit reads,
                // which keep no frames to read it by, a locator of the row and a copy of its narrow columns
                for (int i = 0; i < LATEST_ROWS_SCAN_SHAPES.length; i++) {
                    final String sql = LATEST_ROWS_SCAN_SHAPES[i];
                    TestUtils.assertEquals(sql, latestRowStores(1, 0), latestRows(compiler, sqlExecutionContext, sql));
                    assertBatch(sql, lwExpected[i], lwTimestamps[i]);
                }
                // frames of at most 100 rows, so that the winners of an output batch lie on several frames
                sqlExecutionContext.changePageFrameSizes(10, 100);
                try {
                    for (int i = 0; i < LATEST_ROWS_SCAN_SHAPES.length; i++) {
                        assertBatch(LATEST_ROWS_SCAN_SHAPES[i], lwExpected[i], lwTimestamps[i]);
                    }
                } finally {
                    sqlExecutionContext.restoreToDefaultPageFrameSizes();
                }
                // an index read keeps the scan row ids of the rows it selects in native frames, and copies those of Parquet
                // frames, of which it decodes only those rows; an input that computes a column keeps a locator and a copy
                // of the values of each latest row
                final String liAllExpected = expectedLatestLi(null, Long.MAX_VALUE);
                final String liTwoExpected = expectedLatestLi(new String[]{"k3", "k70"}, Long.MAX_VALUE);
                final String liParquetTwoExpected = expectedLatestLi(new String[]{"k3", "k70"}, MicrosTimestampDriver.floor("2024-01-01T08"));
                for (int i = 0; i < 2; i++) {
                    final String sql = i == 0 ? "SELECT * FROM li LATEST ON ts PARTITION BY k"
                            : "SELECT * FROM li WHERE k IN ('k3', 'k70') LATEST ON ts PARTITION BY k";
                    TestUtils.assertEquals(sql, "frames=1 copies=0", latestRows(compiler, sqlExecutionContext, sql));
                    assertBatch(sql, i == 0 ? liAllExpected : liTwoExpected, "ts");
                }
                execute("ALTER TABLE li CONVERT PARTITION TO PARQUET WHERE ts < '2024-01-01T08'");
                for (int i = 0; i < 2; i++) {
                    final String sql = i == 0 ? "SELECT * FROM li LATEST ON ts PARTITION BY k"
                            : "SELECT * FROM li WHERE ts < '2024-01-01T08' AND k IN ('k3', 'k70') LATEST ON ts PARTITION BY k";
                    TestUtils.assertEquals(sql, "frames=0 copies=1", latestRows(compiler, sqlExecutionContext, sql));
                    assertBatch(sql, i == 0 ? liAllExpected : liParquetTwoExpected, "ts");
                }
                TestUtils.assertEquals("frames=0 copies=1", latestRows(compiler, sqlExecutionContext,
                        "SELECT * FROM (SELECT k, payload || '' p, ts FROM lw) LATEST ON ts PARTITION BY k"));
                // over Parquet partitions too, whose frames the emission decodes once more: each frame that holds winners,
                // one a partition here, once, however the winners interleave the frames
                execute("ALTER TABLE lw CONVERT PARTITION TO PARQUET WHERE ts < '2024-01-01T08'");
                for (int i = 0; i < LATEST_ROWS_SCAN_SHAPES.length; i++) {
                    final String sql = LATEST_ROWS_SCAN_SHAPES[i];
                    TestUtils.assertEquals(sql, latestRowStores(1, 0), latestRows(compiler, sqlExecutionContext, sql));
                    assertBatch(sql, lwExpected[i], lwTimestamps[i]);
                    // a read back from the files decodes the rows of the first batch that reads a frame, and the frame whole for
                    // the second
                    final long frames;
                    final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
                    sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
                    try {
                        frames = count(compiler, sqlExecutionContext, "SELECT DISTINCT timestamp_floor('h', ts) h FROM (" + sql + ") WHERE ts < '2024-01-01T08'");
                    } finally {
                        sqlExecutionContext.setQueryEngine(previousEngine);
                    }
                    final long decodes = latestRowsFetchDecodes(compiler, sqlExecutionContext, sql);
                    Assert.assertTrue(sql + " decodes " + decodes + ", frames " + frames, decodes >= frames && decodes <= (isExplicitRead() ? 2 : 1) * frames);
                }
            }
            execute("DROP TABLE lw");
            execute("DROP TABLE li");
        });
        // on 4 workers, where hash partitions of the keys choose the latest rows of a derived input
        runParallel(4, (engine, compiler, context) -> {
            engine.execute(LATEST_ROWS_WIDE, context);
            final String[] lwExpected = new String[LATEST_ROWS_SCAN_SHAPES.length];
            for (int i = 0; i < LATEST_ROWS_SCAN_SHAPES.length; i++) {
                lwExpected[i] = expectedLatestRowsWideShape(30_000, i);
                final String sql = LATEST_ROWS_SCAN_SHAPES[i];
                TestUtils.assertEquals(sql, latestRowStores(1, 0), latestRows(compiler, context, sql));
                assertBatchParallel(compiler, context, sql, lwExpected[i]);
            }
            TestUtils.assertContains(explainBatch(compiler, context, LATEST_ROWS_SCAN_SHAPES[0]), "hash partitions choose latest rows");
            engine.execute("ALTER TABLE lw CONVERT PARTITION TO PARQUET WHERE ts < '2024-01-01T08'", context);
            for (int i = 0; i < LATEST_ROWS_SCAN_SHAPES.length; i++) {
                final String sql = LATEST_ROWS_SCAN_SHAPES[i];
                TestUtils.assertEquals(sql, latestRowStores(1, 0), latestRows(compiler, context, sql));
                assertBatchParallel(compiler, context, sql, lwExpected[i]);
            }
            engine.execute("DROP TABLE lw", context);
        });
    }

    @Test
    public void testLatestRowsReleaseSupersededPayloadUnderLimit() throws Exception {
        // One driver and synchronous reads keep the budget independent of worker scheduling. Each key wins
        // ten times. Holding a second set of superseded STRING payloads used to exhaust both limits.
        readOnTheDriver();
        runOnOneThread((engine, compiler, context) -> {
            engine.execute("CREATE TABLE lr AS (SELECT x, (x % 4_000)::INT k, lpad(x::VARCHAR, 256, 'z') payload,"
                    + " timestamp_sequence('2024-01-01', 100_000) ts FROM long_sequence(40_000)) TIMESTAMP(ts) PARTITION BY HOUR", context);
            final String sql = "SELECT * FROM (SELECT x, k, payload || '' p, ts FROM lr) LATEST ON ts PARTITION BY k";
            final String expected = expectedLatestLcOrLr(40_000, 100_000L);
            final long limit = (isExplicitRead() ? 7L : 6L) << 20;
            final QueryEngine previousEngine = context.getQueryEngine();
            context.setQueryEngine(QueryEngine.BATCH);
            try (RecordCursorFactory factory = compiler.compile(sql, context).getRecordCursorFactory()) {
                final StringSink actual = new StringSink();
                for (long bytes : new long[]{limit, 0, limit}) {
                    Assert.assertNotNull("limit=" + bytes, memoryFloorRows(factory, context, bytes, actual));
                    TestUtils.assertEquals(expected, actual);
                }
            } finally {
                context.setQueryEngine(previousEngine);
            }
        });
    }

    @Test
    public void testLatestRowsRunAtEveryLimitAboveTheirFloor() throws Exception {
        // the tables of testLatestRowsCompactTheCopiesTheirKeysSupersede on 4 workers, at limits from 4 MiB in steps of
        // 256 KiB: from the first limit at which the latest rows of 40_000 and of 160_000 rows run at four steps running,
        // every limit up to twice it runs them as well. The batches of the computed payload take their share of the
        // limit, and a pooled buffer grows to what its batch needs. Before, the buffer of a batch whose payload passed
        // 256 KiB doubled to 512 KiB: the query ran from 9.25 MB and failed from 10.75 MB to 12.5 MB, and from 21.5 MB to
        // 22 MB for the larger table. Within a few steps of the floor, whether a run fits depends on how the drivers'
        // run-ahead and the copies of the latest rows interleave, which the four steps leave out
        final String sql = "SELECT * FROM (SELECT x, k, payload || '' p, ts FROM lc) LATEST ON ts PARTITION BY k";
        runParallel(4, (engine, compiler, context) -> {
            for (int rows : new int[]{40_000, 160_000}) {
                engine.execute("CREATE TABLE lc AS (SELECT x, (x % 4_000)::INT k, lpad(x::VARCHAR, 256, 'z') payload,"
                        + " timestamp_sequence('2024-01-01', " + 4_000_000_000L / rows + ") ts FROM long_sequence(" + rows + "))"
                        + " TIMESTAMP(ts) PARTITION BY HOUR", context);
                final QueryEngine previousEngine = context.getQueryEngine();
                context.setQueryEngine(QueryEngine.BATCH);
                try (RecordCursorFactory factory = compiler.compile(sql, context).getRecordCursorFactory()) {
                    final StringSink sink = new StringSink();
                    final long step = 1L << 18;
                    long floor = 0;
                    int runs = 0;
                    for (long limit = 4L << 20; floor == 0 || limit <= 2 * floor; limit += step) {
                        Assert.assertTrue(limit < 64L << 20);
                        final boolean isRun = memoryFloorRows(factory, context, limit, sink) != null;
                        if (floor > 0) {
                            Assert.assertTrue(rows + " rows ran from " + floor + " and failed at " + limit, isRun);
                        } else if (!isRun) {
                            runs = 0;
                        } else if (++runs == 4) {
                            floor = limit - 3 * step;
                        }
                    }
                } finally {
                    context.setQueryEngine(previousEngine);
                }
                engine.execute("DROP TABLE lc", context);
            }
        });
    }

    @Test
    public void testLatestRowsRunAtMultiplesOfTheirFloor() throws Exception {
        // the latest rows of a derived input over lw, and of lw read newest first, keep their rows where the batches of
        // their input read them, so a limit above the floor, which leaves the drivers larger windows, keeps no more than
        // the rows need: the query runs at twice and four times its floor, and moves no row to the copy at any limit.
        // Over explicit reads, a window that held more than twice the bytes of the rows kept of it, a payload window
        // filled to its byte limit or a recycled window that kept four times what it read, had every batch move to the
        // copy: the derived input ran at its 30 MB floor and failed at 60 MB. Explicit reads read on the driver, so that
        // every execution takes the same memory: whether the pool completed a read before the driver looked for it
        // decided whether the driver started the next window before or after the batches of the one it served, see
        // IoMorselSource#next, and a floor measured on one schedule did not hold on the next
        readOnTheDriver();
        runOnOneThread((engine, compiler, context) -> {
            engine.execute(latestRowsWide(120_000), context);
            for (int i : new int[]{0, 1, 3}) {
                final String sql = LATEST_ROWS_SCAN_SHAPES[i];
                final String expected = expectedLatestRowsWideShape(120_000, i);
                final long floor = memoryFloorOf(compiler, context, sql, QueryEngine.BATCH);
                final QueryEngine previousEngine = context.getQueryEngine();
                context.setQueryEngine(QueryEngine.BATCH);
                try (RecordCursorFactory factory = compiler.compile(sql, context).getRecordCursorFactory()) {
                    final StringSink actual = new StringSink();
                    for (long limit : new long[]{0, floor, 2 * floor, 4 * floor}) {
                        final PlanAnalysis evidence = memoryFloorRows(factory, context, limit, actual);
                        Assert.assertNotNull(sql + " at " + limit, evidence);
                        TestUtils.assertEquals(sql, expected, actual);
                    }
                } finally {
                    context.setQueryEngine(previousEngine);
                }
            }
        });
    }

    @Test
    public void testLiveViewAliasesKeepDiskOnlyWhenFenceRecovers() throws Exception {
        assertMemoryLeak(() -> {
            createLiveViewWithLead(2);
            final LiveViewInMemoryTier tier = engine.getLiveViewRegistry().getViewInstance("lv").getInMemoryTier();
            final var slot = tier.getSlot(tier.getPublishedIdx());
            final long seqTxn = slot.lvSeqTxn();
            final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            try (RecordCursorFactory factory = select("SELECT x FROM lv UNION ALL SELECT x FROM lv")) {
                slot.setLvSeqTxn(seqTxn - 1);
                LiveViewRecordCursorFactory.setOnDiskCursorOpenedHook(() ->
                        LiveViewRecordCursorFactory.setOnDiskCursorOpenedHook(() -> slot.setLvSeqTxn(seqTxn)));
                try {
                    assertFactory("x\n1\n2\n3\n1\n2\n3\n", factory);
                    Assert.assertEquals(seqTxn, slot.lvSeqTxn());
                    Assert.assertFalse(isPublishedSlotPinned(tier));
                    assertFactory("x\n1\n2\n3\n4\n5\n1\n2\n3\n4\n5\n", factory);
                } finally {
                    LiveViewRecordCursorFactory.setOnDiskCursorOpenedHook(null);
                    slot.setLvSeqTxn(seqTxn);
                }
            } finally {
                sqlExecutionContext.setQueryEngine(previousEngine);
            }
        });
    }

    @Test
    public void testLiveViewAliasesKeepLeadAcrossFlush() throws Exception {
        assertLiveViewAliasSnapshot(false, true);
    }

    @Test
    public void testLiveViewAliasesKeepLeadAcrossPublish() throws Exception {
        assertLiveViewAliasSnapshot(false, false);
    }

    @Test
    public void testLiveViewAliasesKeepRetiredTierWhileAnotherReaderOpens() throws Exception {
        assertMemoryLeak(() -> {
            createLiveViewWithLead(2);
            final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            String sql = "SELECT a.x::varchar v FROM lv a UNION ALL SELECT b.g::varchar v FROM lv b";
            try (RecordCursorFactory first = select(sql);
                 RecordCursorFactory second = select(sql);
                 RecordCursor old = first.getCursor(sqlExecutionContext)) {
                Assert.assertTrue(old.hasNext());
                TestUtils.assertEquals("1", old.getRecord().getVarcharA(0));
                execute("ALTER TABLE base DROP COLUMN g");
                drainWalQueue();
                final LiveViewInstance instance = engine.getLiveViewRegistry().getViewInstance("lv");
                Assert.assertTrue(instance.isInvalid());
                Assert.assertNull(instance.getInMemoryTier());
                assertFactory("v\n1\n2\n3\naa\nbb\naa\n", second);
                final StringSink remaining = new StringSink();
                println(first.getMetadata(), old, remaining);
                TestUtils.assertEquals("v\n2\n3\n4\n5\naa\nbb\naa\ncc\nbb\n", remaining);
            } finally {
                sqlExecutionContext.setQueryEngine(previousEngine);
            }
        });
    }

    @Test
    public void testLiveViewAliasesReleasePinOnFailure() throws Exception {
        assertMemoryLeak(() -> {
            createLiveViewWithLead(2);
            final LiveViewInMemoryTier tier = engine.getLiveViewRegistry().getViewInstance("lv").getInMemoryTier();
            final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            try (RecordCursorFactory factory = select("SELECT x FROM lv UNION ALL SELECT x FROM lv")) {
                final RuntimeException failure = new RuntimeException("failed after pin");
                LiveViewRecordCursorFactory.setOnSlotPinnedHook(() -> {
                    throw failure;
                });
                try {
                    Assert.assertSame(failure, Assert.assertThrows(RuntimeException.class, () -> factory.getCursor(sqlExecutionContext)));
                } finally {
                    LiveViewRecordCursorFactory.setOnSlotPinnedHook(null);
                }
                Assert.assertFalse(isPublishedSlotPinned(tier));
                Assert.assertEquals(0, engine.getBusyReaderCount());
                assertFactory("x\n1\n2\n3\n4\n5\n1\n2\n3\n4\n5\n", factory);
                Assert.assertFalse(isPublishedSlotPinned(tier));
            } finally {
                sqlExecutionContext.setQueryEngine(previousEngine);
            }
        });
    }

    @Test
    public void testLiveViewAliasesRetryFirstStaleReader() throws Exception {
        assertLiveViewAliasSnapshot(true, true);
    }

    @Test
    public void testLiveViewDiskOnlyRetrySnapshotBatch() throws Exception {
        assertLiveViewDiskOnlyRetrySnapshot(QueryEngine.BATCH);
    }

    @Test
    public void testLiveViewExplainNamesTier() throws Exception {
        assertMemoryLeak(() -> {
            createLiveViewWithLead(2);
            assertExplain("SELECT * FROM lv", """
                    -------------------------------------
                    | Id | Operation  | Table | Workers |
                    -------------------------------------
                    |  0 | Table Scan | lv    |       1 |
                    -------------------------------------
                    
                      0 - in memory: true
                    
                    Note
                      - output ordered by ts
                    """, 0);
            assertExplain("SELECT * FROM lv WHERE ts >= '2026-05-12T00:00:03'", """
                    ----------------------------------------
                    | Id | Operation     | Table | Workers |
                    ----------------------------------------
                    |* 0 | Interval Scan | lv    |       1 |
                    ----------------------------------------
                    
                      0 - intervals: ts in [2026-05-12T00:00:03Z, +inf)
                          in memory: true
                    
                    Note
                      - output ordered by ts
                    """, 0);
            final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            try {
                printSql("EXPLAIN SELECT * FROM lv LATEST ON ts PARTITION BY g", sink);
                TestUtils.assertContains(sink, "in memory: false");
            } finally {
                sqlExecutionContext.setQueryEngine(previousEngine);
            }
        });
    }

    @Test
    public void testLiveViewFailedOpenReleasesTierPin() throws Exception {
        assertMemoryLeak(() -> {
            createLiveViewWithLead(2);
            final LiveViewInMemoryTier tier = engine.getLiveViewRegistry().getViewInstance("lv").getInMemoryTier();
            final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            try (RecordCursorFactory factory = select("SELECT x FROM lv")) {
                LiveViewRecordCursorFactory.setOnSlotPinnedHook(() -> {
                    throw CairoException.nonCritical().put("injected open failure");
                });
                try {
                    try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                        cursor.hasNext();
                    }
                    Assert.fail();
                } catch (CairoException e) {
                    TestUtils.assertContains(e.getFlyweightMessage(), "injected open failure");
                } finally {
                    LiveViewRecordCursorFactory.setOnSlotPinnedHook(null);
                }
                Assert.assertFalse(isPublishedSlotPinned(tier));
                assertFactory("x\n1\n2\n3\n4\n5\n", factory);
                Assert.assertFalse(isPublishedSlotPinned(tier));
            } finally {
                sqlExecutionContext.setQueryEngine(previousEngine);
            }
        });
    }

    @Test
    public void testLiveViewFrontierTieAcrossReadShapesAndFlush() throws Exception {
        assertMemoryLeak(() -> {
            createLiveViewWithLead("INSERT INTO base (ts,x,g) VALUES "
                    + "('2026-05-12T00:00:03',4,'cc'),('2026-05-12T00:00:05',5,'bb')");
            execute("CREATE TABLE probe(ts TIMESTAMP, p INT) TIMESTAMP(ts) PARTITION BY DAY");
            execute("INSERT INTO probe VALUES ('2026-05-12T00:00:03', 1)");
            final LiveViewInstance instance = engine.getLiveViewRegistry().getViewInstance("lv");
            Assert.assertEquals(2, instance.getLeadRowCount());
            try (TableReader reader = engine.getReader(instance.getLiveViewToken())) {
                Assert.assertEquals(3, reader.size());
            }
            for (int pass = 0; pass < 2; pass++) {
                assertLiveViewBatch("SELECT x FROM lv", "x\n1\n2\n3\n4\n5\n");
                assertLiveViewBatch("SELECT x FROM lv ORDER BY ts DESC, x DESC", "x\n5\n4\n3\n2\n1\n");
                assertLiveViewBatch("SELECT x FROM lv WHERE ts IN '2026-05-12T00:00:03' ORDER BY x", "x\n3\n4\n");
                assertLiveViewBatch("SELECT x FROM lv LIMIT 4", "x\n1\n2\n3\n4\n");
                assertLiveViewBatch("SELECT x FROM lv LIMIT -2", "x\n4\n5\n");
                assertLiveViewBatch("SELECT g, count(*) n FROM lv WHERE g IN ('aa','cc') ORDER BY g", "g\tn\naa\t2\ncc\t1\n");
                assertLiveViewBatch("SELECT r.x FROM probe p ASOF JOIN lv r", "x\n4\n");
                assertLiveViewBatch("SELECT p.p, count(r.x) n, sum(r.x) s FROM probe p WINDOW JOIN lv r "
                        + "RANGE BETWEEN 2 seconds PRECEDING AND 2 seconds FOLLOWING EXCLUDE PREVAILING", "p\tn\ts\n1\t5\t15\n");
                assertLiveViewBatch("SELECT h.offset AS dt, r.x FROM probe p HORIZON JOIN lv r LIST (0s,2s) AS h ORDER BY dt",
                        "dt\tx\n0\t4\n2000000\t5\n");
                if (pass == 0) {
                    try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                        setCurrentMicros(1_000_000);
                        drainLiveViewJob(job);
                    }
                    drainWalQueue();
                    Assert.assertEquals(0, instance.getLeadRowCount());
                }
            }
        });
    }

    @Test
    public void testLiveViewReadReopensStaleSnapshot() throws Exception {
        assertMemoryLeak(() -> {
            createLiveViewWithLead(2);
            execute("INSERT INTO base (ts, x, g) VALUES ('2026-05-12T00:00:06.000000Z', 6, 'aa'), ('2026-05-12T00:00:07.000000Z', 7, 'dd')");
            drainWalQueue();
            final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            try (
                    LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1);
                    RecordCursorFactory factory = select("SELECT x, g FROM lv")
            ) {
                // the flush lands after the scan opens the view's table and before it pins the slot, so the slot is
                // newer than the table snapshot and the scan opens the snapshot again
                LiveViewRecordCursorFactory.setOnDiskCursorOpenedHook(() -> {
                    setCurrentMicros(2_000_000);
                    drainLiveViewJob(job);
                    drainWalQueue();
                });
                try {
                    assertFactory("""
                            x\tg
                            1\taa
                            2\tbb
                            3\taa
                            4\tcc
                            5\tbb
                            6\taa
                            7\tdd
                            """, factory);
                } finally {
                    LiveViewRecordCursorFactory.setOnDiskCursorOpenedHook(null);
                }
            } finally {
                sqlExecutionContext.setQueryEngine(previousEngine);
            }
        });
    }

    @Test
    public void testLiveViewReadsUnflushedLead() throws Exception {
        assertMemoryLeak(() -> {
            createLiveViewWithLead(2);
            final LiveViewInstance instance = engine.getLiveViewRegistry().getViewInstance("lv");
            Assert.assertEquals(2, instance.getLeadRowCount());
            try (TableReader reader = engine.getReader(instance.getLiveViewToken())) {
                Assert.assertEquals(3, reader.size());
            }
            final String all = """
                    ts\tx\tg\trn
                    2026-05-12T00:00:01.000000Z\t1\taa\t1
                    2026-05-12T00:00:02.000000Z\t2\tbb\t2
                    2026-05-12T00:00:03.000000Z\t3\taa\t3
                    2026-05-12T00:00:04.000000Z\t4\tcc\t4
                    2026-05-12T00:00:05.000000Z\t5\tbb\t5
                    """;
            assertLiveViewBatch("SELECT * FROM lv", all);
            assertLiveViewBatch("SELECT * FROM lv ORDER BY ts DESC", """
                    ts\tx\tg\trn
                    2026-05-12T00:00:05.000000Z\t5\tbb\t5
                    2026-05-12T00:00:04.000000Z\t4\tcc\t4
                    2026-05-12T00:00:03.000000Z\t3\taa\t3
                    2026-05-12T00:00:02.000000Z\t2\tbb\t2
                    2026-05-12T00:00:01.000000Z\t1\taa\t1
                    """);
            assertLiveViewBatch("SELECT g, x FROM lv", "g\tx\naa\t1\nbb\t2\naa\t3\ncc\t4\nbb\t5\n");
            // intervals cut the slot as they cut the table, forward and backward
            assertLiveViewBatch("SELECT x FROM lv WHERE ts >= '2026-05-12T00:00:03'", "x\n3\n4\n5\n");
            assertLiveViewBatch("SELECT x FROM lv WHERE ts BETWEEN '2026-05-12T00:00:02' AND '2026-05-12T00:00:04'", "x\n2\n3\n4\n");
            assertLiveViewBatch("SELECT x FROM lv WHERE ts IN '2026-05-12T00:00:05'", "x\n5\n");
            assertLiveViewBatch("SELECT x FROM lv WHERE ts < '2026-05-12T00:00:05' ORDER BY ts DESC", "x\n4\n3\n2\n1\n");
            // 'cc' exists only in the tier's symbol cache
            assertLiveViewBatch("SELECT x FROM lv WHERE g = 'cc'", "x\n4\n");
            assertLiveViewBatch("SELECT x FROM lv WHERE g IN ('cc', 'bb')", "x\n2\n4\n5\n");
            assertLiveViewBatch("SELECT g, count(*) c, sum(x) s FROM lv ORDER BY g", "g\tc\ts\naa\t2\t4\nbb\t2\t7\ncc\t1\t4\n");
            assertLiveViewBatch("SELECT count(*) FROM lv", "count\n5\n");
            assertLiveViewBatch("SELECT x FROM lv LIMIT 4", "x\n1\n2\n3\n4\n");
            assertLiveViewBatch("SELECT x FROM lv LIMIT -2", "x\n4\n5\n");
            assertLiveViewBatch("SELECT x FROM lv LIMIT 1, 4", "x\n2\n3\n4\n");
            assertLiveViewBatch("SELECT g, x FROM (SELECT * FROM lv) LATEST ON ts PARTITION BY g ORDER BY g", "g\tx\naa\t3\nbb\t5\ncc\t4\n");
            // a LATEST ON over the view reads its table alone
            assertLiveViewBatch("SELECT g, x FROM lv LATEST ON ts PARTITION BY g ORDER BY g", "g\tx\naa\t3\nbb\t2\n");
            execute("CREATE TABLE probe (ts TIMESTAMP, p INT) TIMESTAMP(ts) PARTITION BY DAY");
            execute("INSERT INTO probe VALUES ('2026-05-12T00:00:02.500000Z', 1), ('2026-05-12T00:00:04.500000Z', 2), ('2026-05-12T00:00:09.000000Z', 3)");
            assertLiveViewBatch("SELECT p, x, g FROM probe ASOF JOIN lv", "p\tx\tg\n1\t2\tbb\n2\t4\tcc\n3\t5\tbb\n");
            assertLiveViewBatch("SELECT l.x, r.x FROM lv l JOIN lv r ON l.g = r.g AND l.x < r.x ORDER BY 1", "x\tx1\n1\t3\n2\t5\n");
            assertLiveViewBatch("SELECT x FROM lv WHERE x > 3 UNION ALL SELECT x FROM lv WHERE x < 2", "x\n4\n5\n1\n");
            // the seam serves every row from the slot, one frame of four columns of less than a page each
            assertLiveViewBatch("SELECT touch(SELECT * FROM lv)", "touch\n{\"data_pages\": 4, \"index_key_pages\":0, \"index_values_pages\": 0}\n");

            final LiveViewInMemoryTier tier = instance.getInMemoryTier();
            final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            try (RecordCursorFactory factory = select("SELECT x FROM lv WHERE ts >= $1")) {
                for (int i = 0; i < 2; i++) {
                    sqlExecutionContext.getBindVariableService().setTimestamp(0, MicrosTimestampDriver.floor(i == 0 ? "2026-05-12T00:00:04" : "2026-05-12T00:00:02"));
                    try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                        Assert.assertTrue(isPublishedSlotPinned(tier));
                        TestUtils.assertCursor(i == 0 ? "x\n4\n5\n" : "x\n2\n3\n4\n5\n", cursor, factory.getMetadata(), true, sink);
                    }
                    Assert.assertFalse(isPublishedSlotPinned(tier));
                }
            } finally {
                sqlExecutionContext.setQueryEngine(previousEngine);
            }

            // after the flush the table holds every row, and the slot none the table lacks
            try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                setCurrentMicros(1_000_000);
                drainLiveViewJob(job);
            }
            drainWalQueue();
            Assert.assertEquals(0, instance.getLeadRowCount());
            assertLiveViewBatch("SELECT * FROM lv", all);
        });
    }

    @Test
    public void testLiveViewReadsUnflushedLeadParallel() throws Exception {
        // 1,000-row page frames split the lead into several slot frames, which the drivers claim like table frames
        setProperty(PropertyKey.CAIRO_SQL_PAGE_FRAME_MAX_ROWS, 1_000);
        assertMemoryLeak(() -> {
            final int leadRows = 5_000;
            createLiveViewWithLead(leadRows);
            Assert.assertEquals(leadRows, engine.getLiveViewRegistry().getViewInstance("lv").getLeadRowCount());
            final TestWorkerPool pool = new TestWorkerPool("batch-parallel", 4, Metrics.DISABLED, WorkerPoolMode.FIBER_HOST);
            WorkerPoolUtils.setupQueryJobs(pool, engine, true);
            pool.start(LOG);
            try (
                    SqlCompiler compiler = engine.getSqlCompiler();
                    SqlExecutionContextImpl context = TestUtils.createSqlExecutionCtx(engine, 4)
            ) {
                final long launches = pool.getFiberRuntime().getLaunchCount(LaunchResult.LAUNCHED);
                final long rowCount = leadRows + 3;
                long oddCount = 0;
                long oddSum = 0;
                for (long x = 1; x <= rowCount; x += 2) {
                    oddCount++;
                    oddSum += x;
                }
                final QueryEngine previousEngine = context.getQueryEngine();
                context.setQueryEngine(QueryEngine.BATCH);
                try (RecordCursorFactory factory = compiler.compile("SELECT count(*), sum(x), max(rn) FROM lv WHERE x % 2 = 1", context).getRecordCursorFactory()) {
                    for (int i = 0; i < 2; i++) {
                        try (RecordCursor cursor = factory.getCursor(context)) {
                            TestUtils.assertCursor("count\tsum\tmax\n" + oddCount + "\t" + oddSum + "\t" + rowCount + "\n", cursor, factory.getMetadata(), true, sink);
                        }
                    }
                } finally {
                    context.setQueryEngine(previousEngine);
                }
                final StringSink allRows = new StringSink();
                allRows.put("ts\tx\tg\trn\n");
                allRows.put("2026-05-12T00:00:01.000000Z\t1\taa\t1\n");
                allRows.put("2026-05-12T00:00:02.000000Z\t2\tbb\t2\n");
                allRows.put("2026-05-12T00:00:03.000000Z\t3\taa\t3\n");
                final long baseTs = MicrosTimestampDriver.floor("2026-05-12T00:00:03");
                final long[] kCounts = new long[7];
                final long[] kSums = new long[7];
                for (int i = 1; i <= leadRows; i++) {
                    final int x = i + 3;
                    final int bucket = i % 7;
                    kCounts[bucket]++;
                    kSums[bucket] += x;
                    MicrosTimestampDriver.INSTANCE.append(allRows, baseTs + i * 100_000L);
                    allRows.put('\t').put(x).put("\tk").put(bucket).put('\t').put(x).put('\n');
                }
                final StringSink grouped = new StringSink();
                grouped.put("g\tcount\tsum\n");
                grouped.put("aa\t2\t4\n");
                grouped.put("bb\t1\t2\n");
                for (int k = 0; k < 7; k++) {
                    grouped.put('k').put(k).put('\t').put(kCounts[k]).put('\t').put(kSums[k]).put('\n');
                }
                final StringSink k3Desc = new StringSink();
                k3Desc.put("x\n");
                for (int i = leadRows; i >= 1; i--) {
                    if (i % 7 == 3) {
                        k3Desc.put(i + 3).put('\n');
                    }
                }
                assertBatchParallel(compiler, context, "SELECT * FROM lv", allRows.toString());
                assertBatchParallel(compiler, context, "SELECT g, count(*), sum(x) FROM lv ORDER BY g", grouped.toString());
                assertBatchParallel(compiler, context, "SELECT x FROM lv WHERE g = 'k3' ORDER BY ts DESC", k3Desc.toString());
                Assert.assertTrue(pool.getFiberRuntime().getLaunchCount(LaunchResult.LAUNCHED) > launches);
                final String sql = "SELECT g, count(*) n, sum(x) s FROM lv WHERE g IN ('aa','k3') ORDER BY g";
                final String expected = "g\tn\ts\naa\t2\t4\nk3\t714\t1786071\n";
                for (int pass = 0; pass < 2; pass++) {
                    assertBatchParallel(compiler, context, sql, expected);
                    if (pass == 0) {
                        try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                            setCurrentMicros(1_000_000);
                            drainLiveViewJob(job);
                        }
                        drainWalQueue();
                        Assert.assertEquals(0, engine.getLiveViewRegistry().getViewInstance("lv").getLeadRowCount());
                    }
                }
            } finally {
                pool.halt();
            }
        });
    }

    @Test
    public void testLiveViewSymbolTableFollowsCursorRewind() throws Exception {
        assertMemoryLeak(() -> {
            createLiveViewWithLead(2);
            final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            try (RecordCursorFactory factory = select("SELECT g FROM lv ORDER BY ts");
                 RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                final StaticSymbolTable symbols = (StaticSymbolTable) cursor.getSymbolTable(0);
                final int disk = symbols.keyOf("aa");
                final int lead = symbols.keyOf("cc");
                for (int i = 0; i < 3; i++) {
                    cursor.toTop();
                    Assert.assertTrue(cursor.hasNext());
                    Assert.assertSame(symbols, cursor.getSymbolTable(0));
                    Assert.assertTrue(symbols.supportsKeyValueAccess());
                    TestUtils.assertEquals("aa", symbols.valueOf(disk));
                    TestUtils.assertEquals("cc", symbols.valueBOf(lead));
                    Assert.assertEquals(lead, symbols.keyOf("cc", lead));
                    Assert.assertEquals(3, symbols.getSymbolCount());
                    Assert.assertFalse(symbols.containsNullValue());
                }
            } finally {
                sqlExecutionContext.setQueryEngine(previousEngine);
            }
        });
    }

    @Test
    public void testMaterializeSymbolsOutliveSourceDictionaries() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table copy_asia (currency string)");
            execute("insert into copy_asia select case x % 3 when 1 then 'JPY' when 2 then 'USD' else null end from long_sequence(2050)");
            execute("create table copy_europe (currency symbol)");
            execute("insert into copy_europe values ('EUR'), ('JPY'), (null), ('')");
            setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 8L << 20);
            final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            try (RecordCursorFactory asia = select("select currency::symbol from copy_asia");
                 RecordCursorFactory europe = select("select currency from copy_europe");
                 MemoryTracker tracker = engine.getMemoryTrackerProvider().acquire(sqlExecutionContext.getSecurityContext(), 1, MemoryTrackerWorkload.QUERY);
                 BatchRecord record = new BatchRecord()) {
                final BatchCopier copier = new BatchCopier(asia.getMetadata());
                try (BatchView owned = new BatchView(1)) {
                    owned.open(tracker);
                    for (RecordCursorFactory factory : new RecordCursorFactory[]{asia, europe, asia}) {
                        int batches = 0;
                        try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                            final ResultBatch batch = Objects.requireNonNull(ResultBatch.of(cursor));
                            while (batch.ensureRows()) {
                                final int count = batch.remaining();
                                batch.copyTo(copier, 0, count, owned);
                                batch.skip(count);
                                batches++;
                            }
                        }
                        if (factory == asia && owned.getRowCount() == 2050) {
                            Assert.assertTrue(batches > 1);
                            execute("truncate table copy_asia");
                            execute("insert into copy_asia values ('CAD'), (null)");
                        }
                    }
                    Assert.assertEquals(2056, owned.getRowCount());
                    Assert.assertEquals(owned.getOwnedSize(), tracker.getUsed());
                    record.of(owned);
                    final String[] asiaValues = {"JPY", "USD", null};
                    final String[] tail = {"EUR", "JPY", null, "", "CAD", null};
                    for (int row = 0; row < owned.getRowCount(); row++) {
                        record.setRow(row);
                        final String expected = row < 2050 ? asiaValues[row % 3] : tail[row - 2050];
                        TestUtils.assertEquals(expected, record.getSymA(0));
                        TestUtils.assertEquals(expected, record.getSymB(0));
                    }
                    copier.clear(owned);
                    try (RecordCursor cursor = europe.getCursor(sqlExecutionContext)) {
                        final ResultBatch batch = Objects.requireNonNull(ResultBatch.of(cursor));
                        Assert.assertTrue(batch.ensureRows());
                        batch.copyTo(copier, 0, 1, owned);
                    }
                    record.setRow(0);
                    TestUtils.assertEquals("EUR", record.getSymA(0));
                    Assert.assertEquals(0, record.getInt(0));
                }
                Assert.assertEquals(0, tracker.getUsed());
            } finally {
                sqlExecutionContext.setQueryEngine(previousEngine);
            }
        });
    }

    @Test
    public void testMaterializeWideValueOutlivesSourceAndPins() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table copy_values as (select x from long_sequence(4096))");
            final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            final long limit = configuration.getQueryMemoryLimitBytes();
            final ObjList<QuietCloseable> pins = new ObjList<>();
            final GenericRecordMetadata selected = new GenericRecordMetadata();
            selected.add(new TableColumnMetadata("v", ColumnType.VARCHAR));
            final BatchCopier copier = new BatchCopier(selected);
            try (RecordCursorFactory factory = select("select x, concat('猫abcdefghijklmnop', x)::varchar v from copy_values");
                 BatchView borrowed = new BatchView(1); BatchView owned = new BatchView(1); BatchRecord value = new BatchRecord()) {
                final MemoryTracker sourceTracker;
                try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                    sourceTracker = sqlExecutionContext.getMemoryTracker();
                    final ResultBatch batch = Objects.requireNonNull(ResultBatch.of(cursor));
                    Assert.assertTrue(batch.ensureRows());
                    Assert.assertTrue(batch.remaining() > 7);
                    final ColumnView column = Objects.requireNonNull(batch.denseColumn(1));
                    pins.add(Objects.requireNonNull(column.retainData()));
                    pins.add(Objects.requireNonNull(column.retainData()));
                    borrowed.getColumn(0).copyFrom(column, 7);
                    borrowed.setRowCount(1);
                    setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 1);
                    try (MemoryTracker tracker = engine.getMemoryTrackerProvider().acquire(
                            sqlExecutionContext.getSecurityContext(), 1, MemoryTrackerWorkload.QUERY)) {
                        try (BatchView failed = new BatchView(1)) {
                            failed.open(tracker);
                            final CairoException ex = Assert.assertThrows(CairoException.class, () -> copier.append(borrowed, 0, 1, failed));
                            Assert.assertTrue(ex.isOutOfMemory());
                            Assert.assertEquals(0, failed.getRowCount());
                        }
                        Assert.assertEquals(0, tracker.getUsed());
                    }
                    copier.append(borrowed, 0, 1, owned);
                }
                final long held = sourceTracker.getUsed();
                Assert.assertTrue(held > 0);
                pins.popLast().close();
                Assert.assertEquals(held, sourceTracker.getUsed());
                value.of(borrowed);
                value.setRow(0);
                TestUtils.assertEquals("猫abcdefghijklmnop8", value.getVarcharA(0));
                pins.popLast().close();
                Assert.assertEquals(0, sourceTracker.getUsed());
                Assert.assertThrows(IllegalStateException.class, borrowed.getColumn(0)::retainData);
                value.of(owned);
                value.setRow(0);
                TestUtils.assertEquals("猫abcdefghijklmnop8", value.getVarcharA(0));
            } finally {
                Misc.freeObjListAndClear(pins);
                setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, limit);
                sqlExecutionContext.setQueryEngine(previousEngine);
            }
        });
    }

    @Test
    public void testNativeTablePagePinOutlivesCursor() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table native_pin (x long, k symbol index)");
            execute("insert into native_pin values (1, 'a'), (2, 'b'), (3, 'a')");
            final long leaks = engine.getMetrics().healthMetrics().readerLeakCounter();
            try (SqlExecutionContextImpl context = new SqlExecutionContextImpl(engine, 0).with(sqlExecutionContext.getSecurityContext())) {
                final AtomicBooleanCircuitBreaker breaker = new AtomicBooleanCircuitBreaker(engine);
                context.with(breaker);
                context.setQueryEngine(QueryEngine.BATCH);
                for (int readers = 1; readers <= 2; readers++) {
                    final long txn;
                    try (TableReader reader = engine.getReader("native_pin")) {
                        txn = reader.getTxn();
                    }
                    String sql = "select x from native_pin";
                    if (readers == 2) {
                        sql += " union all select x from native_pin where k = 'b'";
                    }
                    final long address;
                    QuietCloseable pin = null;
                    try {
                        try (RecordCursorFactory factory = select(sql, context); RecordCursor cursor = factory.getCursor(context)) {
                            final ResultBatch result = ResultBatch.of(cursor);
                            Assert.assertNotNull(result);
                            Assert.assertTrue(result.ensureRows());
                            address = result.contiguousAddress(0, 3);
                            Assert.assertNotEquals(0, address);
                            pin = result.denseColumn(0).retainData();
                            Assert.assertNotNull(pin);
                            if (readers == 2) {
                                breaker.cancel();
                                while (result.poll() == ResultBatch.Status.READY) {
                                    result.skip(result.remaining());
                                }
                                Assert.assertEquals(ResultBatch.Status.FAILED, result.poll());
                                Assert.assertTrue(((CairoException) result.getFailure()).isInterruption());
                            }
                        }
                        breaker.reset();
                        engine.releaseInactive();
                        // a pin of mapped pages holds the reader that maps them; one of explicit reads holds the memory
                        // they read into, which no reader owns
                        final int pinnedReaders = isExplicitRead() ? 0 : readers;
                        Assert.assertEquals(pinnedReaders, engine.getBusyReaderCount());
                        Assert.assertEquals(leaks, engine.getMetrics().healthMetrics().readerLeakCounter());
                        execute("insert into native_pin values (4, 'c')");
                        try (
                                RecordCursorFactory factory = select("select current_txn, last_access_timestamp from reader_pool() where table_name = 'native_pin' and owner_thread_id is not null", context);
                                RecordCursor cursor = factory.getCursor(context)
                        ) {
                            int held = 0;
                            while (cursor.hasNext()) {
                                Assert.assertEquals(txn, cursor.getRecord().getLong(0));
                                Assert.assertNotEquals(Numbers.LONG_NULL, cursor.getRecord().getTimestamp(1));
                                held++;
                            }
                            Assert.assertEquals(pinnedReaders, held);
                        }
                        try (RecordCursorFactory factory = select("select count() from native_pin", context); RecordCursor cursor = factory.getCursor(context)) {
                            Assert.assertTrue(cursor.hasNext());
                            Assert.assertEquals(3 + readers, cursor.getRecord().getLong(0));
                        }
                        Assert.assertEquals(3, Unsafe.getLong(address + 16));
                        final long readBytes = Unsafe.getMemUsedByTag(MemoryTag.NATIVE_TABLE_READER);
                        final Thread releaser = new Thread(pin::close);
                        releaser.start();
                        releaser.join();
                        Assert.assertEquals(0, engine.getBusyReaderCount());
                        if (isExplicitRead()) {
                            Assert.assertTrue(Unsafe.getMemUsedByTag(MemoryTag.NATIVE_TABLE_READER) < readBytes);
                        }
                    } finally {
                        Misc.free(pin);
                    }
                }
            }
        });
    }

    @Test
    public void testPartitionWorkersKeepLatestTiesAndFirstKeyOrder() throws Exception {
        final TestWorkerPool pool = new TestWorkerPool("batch-latest", 4, Metrics.DISABLED, WorkerPoolMode.FIBER_HOST);
        assertMemoryLeak(() -> TestUtils.execute(pool, (engine, compiler, context) -> {
            // even one driver leaves more keys than one task puts in order
            engine.execute("create table lp as (select x, case when x%13=0 then null else x%23_333 end k, "
                    + "('many shared bytes and the suffix ' || (x%3))::varchar v, "
                    + "(x/127)::timestamp ts from long_sequence(100_000)) timestamp(ts) partition by day", context);
            final String sql = "select x,k,v,ts from (select * from lp where x > 0) latest on ts partition by k,v";
            final LinkedHashMap<Long, Integer> winners = new LinkedHashMap<>();
            for (int x = 1; x <= 100_000; x++) {
                final long kKey = x % 13 == 0 ? -1L : (x % 23_333);
                final long composite = (kKey << 2) | (x % 3);
                winners.put(composite, x);
            }
            final StringSink expected = new StringSink();
            expected.put("x\tk\tv\tts\n");
            for (int x : winners.values()) {
                expected.put(x).put('\t');
                if (x % 13 == 0) {
                    expected.put("null");
                } else {
                    expected.put(x % 23_333);
                }
                expected.put("\tmany shared bytes and the suffix ").put(x % 3).put('\t');
                MicrosTimestampDriver.INSTANCE.append(expected, x / 127L);
                expected.put('\n');
            }
            final QueryEngine previousEngine = context.getQueryEngine();
            context.setQueryEngine(QueryEngine.BATCH);
            try (RecordCursorFactory factory = select(compiler, sql, context)) {
                final long launches = pool.getFiberRuntime().getLaunchCount(LaunchResult.LAUNCHED);
                for (boolean cancel : new boolean[]{true, false}) {
                    final MergeWorkerProbe probe = new MergeWorkerProbe(cancel);
                    engine.getBatchTestHooks().setMergeObserver(probe);
                    try (RecordCursor cursor = factory.getCursor(context)) {
                        TestUtils.assertCursor(expected, cursor, factory.getMetadata(), true, sink);
                        Assert.assertFalse("latest worker did not cancel the query", cancel);
                    } catch (CairoException e) {
                        Assert.assertTrue(cancel);
                        Assert.assertEquals(SqlExecutionCircuitBreaker.STATE_CANCELLED, e.getInterruptionReason());
                    } finally {
                        engine.getBatchTestHooks().setMergeObserver(null);
                    }
                    Assert.assertFalse("no worker ran a task of the merge", probe.isGuardFired());
                    Assert.assertTrue("worker did not merge latest rows", probe.hasWorkerMerged());
                }
                final StringSink plan = new StringSink();
                TestUtils.printSql(compiler, context, "explain " + sql, plan);
                TestUtils.assertContains(plan, "hash partitions choose latest rows");
                Assert.assertTrue(pool.getFiberRuntime().getLaunchCount(LaunchResult.LAUNCHED) > launches);
                Assert.assertNull(context.getMemoryTracker());
            } finally {
                context.setQueryEngine(previousEngine);
            }
        }, configuration, LOG));
    }

    @Test
    public void testPartitionedLatestCopiesOnlyBatchWinners() throws Exception {
        final TestWorkerPool pool = new TestWorkerPool("batch-latest-wide", 4, Metrics.DISABLED, WorkerPoolMode.FIBER_HOST);
        assertMemoryLeak(() -> TestUtils.execute(pool, (engine, compiler, context) -> {
            engine.execute("create table lw as (select x, (x%7)::int k, lpad(x::varchar,2048,'z') payload, "
                    + "(x/64)::timestamp ts from long_sequence(10000)) timestamp(ts) partition by day", context);
            final String sql = "select * from (select * from lw where x > 0) latest on ts partition by k";
            final StringSink expected = new StringSink();
            expected.put("x\tk\tpayload\tts\n");
            final int[] keyOrder = {1, 2, 3, 4, 5, 6, 0};
            final int[] winnerByKey = new int[7];
            for (int x = 1; x <= 10_000; x++) {
                winnerByKey[x % 7] = x;
            }
            for (int k : keyOrder) {
                final int x = winnerByKey[k];
                expected.put(x).put('\t').put(k).put('\t');
                final String digits = Integer.toString(x);
                for (int pad = digits.length(); pad < 2048; pad++) {
                    expected.put('z');
                }
                expected.put(digits).put('\t');
                MicrosTimestampDriver.INSTANCE.append(expected, x / 64L);
                expected.put('\n');
            }
            final QueryEngine previousEngine = context.getQueryEngine();
            context.setQueryEngine(QueryEngine.BATCH);
            try (RecordCursorFactory factory = select(compiler, sql, context)) {
                setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, explicitReadLimit(engine, "lw", 2L * 1024 * 1024, 4));
                try (RecordCursor cursor = factory.getCursor(context)) {
                    TestUtils.assertCursor(expected, cursor, factory.getMetadata(), true, sink);
                } finally {
                    setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 0);
                }
                Assert.assertNull(context.getMemoryTracker());
            } finally {
                context.setQueryEngine(previousEngine);
            }
        }, configuration, LOG));
    }

    @Test
    public void testPostingLatestTiesAndImplicitNullWithReboundKeys() throws Exception {
        runParallel(4, (engine, compiler, context) -> {
            engine.execute("CREATE TABLE t (id LONG, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL", context);
            engine.execute("INSERT INTO t SELECT x, 0::TIMESTAMP FROM long_sequence(1_600)", context);
            engine.execute("ALTER TABLE t ADD COLUMN k SYMBOL INDEX TYPE POSTING", context);
            engine.execute("INSERT INTO t SELECT 1_600 + x, (x / 2_000)::TIMESTAMP, "
                    + "CASE WHEN x = 1 THEN 'rare' WHEN x % 2 = 0 THEN 'even' ELSE 'odd' END FROM long_sequence(12_000)", context);
            context.changePageFrameSizes(250, 250);
            final String sql = "SELECT id FROM (SELECT id FROM t WHERE k IN ($1, 'rare', NULL) AND id <= $2 LATEST ON ts PARTITION BY k) ORDER BY id";
            final QueryEngine previousEngine = context.getQueryEngine();
            context.setQueryEngine(QueryEngine.BATCH);
            context.getBindVariableService().setStr(0, "even");
            context.getBindVariableService().setLong(1, 13_600);
            try (RecordCursorFactory factory = compiler.compile(sql, context).getRecordCursorFactory()) {
                final String[] keys = {"even", "odd", "missing", "even"};
                final long[][] expected = {{1_600, 1_601, 13_600}, {1_600, 1_601, 13_597}, {1_600, 1_601}, {1_600, 1_601, 13_598}};
                for (int i = 0; i < keys.length; i++) {
                    context.getBindVariableService().setStr(0, keys[i]);
                    context.getBindVariableService().setLong(1, i == 0 ? 13_600 : 13_598);
                    try (RecordCursor cursor = factory.getCursor(context)) {
                        for (long id : expected[i]) {
                            Assert.assertTrue(cursor.hasNext());
                            Assert.assertEquals(id, cursor.getRecord().getLong(0));
                        }
                        Assert.assertFalse(cursor.hasNext());
                    }
                }
            } finally {
                context.setQueryEngine(previousEngine);
            }
        });
    }

    @Test
    public void testPostingLatestWithoutPartitionCoverMetadata() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t (ts TIMESTAMP, k SYMBOL INDEX TYPE POSTING INCLUDE(v), v LONG) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL");
            execute("INSERT INTO t SELECT x::TIMESTAMP, CASE WHEN x < 100 THEN 'old' ELSE 'new' END, x FROM long_sequence(10_000)");
            engine.releaseAllWriters();
            engine.releaseAllReaders();
            final java.nio.file.Path partition = java.nio.file.Path.of(configuration.getDbRoot().toString(),
                    engine.verifyTableName("t").getDirName(), "1970-01-01");
            java.nio.file.Files.delete(partition.resolve("k.pci"));
            sqlExecutionContext.changePageFrameSizes(100, 100);
            assertBatch("SELECT v FROM (SELECT v FROM t WHERE k IN ('old', 'new') LATEST ON ts PARTITION BY k) ORDER BY v", "v\n99\n10000\n", null);
        });
    }

    @Test
    public void testSampleByAggregateReproducesLegacyOrder() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t (ts TIMESTAMP, s SYMBOL, a INT) TIMESTAMP(ts) PARTITION BY HOUR");
            execute("""
                    INSERT INTO t VALUES
                    ('2024-01-01T00:00:00.000000Z', 'b', 1),
                    ('2024-01-01T00:10:00.000000Z', 'a', 2),
                    ('2024-01-01T00:20:00.000000Z', 'b', 3),
                    ('2024-01-01T00:30:00.000000Z', 'c', 4),
                    ('2024-01-01T01:00:00.000000Z', 'c', 5),
                    ('2024-01-01T01:10:00.000000Z', 'a', 6),
                    ('2024-01-01T01:20:00.000000Z', 'c', 7),
                    ('2024-01-01T02:00:00.000000Z', 'a', 8),
                    ('2024-01-01T02:30:00.000000Z', 'b', 9),
                    ('2024-01-01T02:40:00.000000Z', NULL, 10)
                    """);
            // Buckets ascend; within a bucket, groups follow their first rows.
            final String expected = """
                    ts\ts\tc\tsa\tf\tl
                    2024-01-01T00:00:00.000000Z\tb\t2\t4\t1\t3
                    2024-01-01T00:00:00.000000Z\ta\t1\t2\t2\t2
                    2024-01-01T00:00:00.000000Z\tc\t1\t4\t4\t4
                    2024-01-01T01:00:00.000000Z\tc\t2\t12\t5\t7
                    2024-01-01T01:00:00.000000Z\ta\t1\t6\t6\t6
                    2024-01-01T02:00:00.000000Z\ta\t1\t8\t8\t8
                    2024-01-01T02:00:00.000000Z\tb\t1\t9\t9\t9
                    2024-01-01T02:00:00.000000Z\t\t1\t10\t10\t10
                    """;
            final String aggregates = ", s, count() c, sum(a) sa, first(a) f, last(a) l FROM t";
            // The aggregate the optimizer puts under the bucket sort of a SAMPLE BY.
            assertBatch("SELECT timestamp_floor_utc('1h', ts, null, '00:00', null) ts" + aggregates, expected, null);

            createAllTypes(10_000, "DAY");
            final TableData allTypes = readTableRows("all_types");
            final String columns = ", a_symbol, count() c, sum(a_long) s, first(a_varchar) f, last(a_int) l FROM all_types WHERE a_boolean";
            final int boolCol = allTypes.colIndex("a_boolean");
            final IntPredicate onlyTrue = r -> allTypes.longVals[r][boolCol] != 0;
            final SampleByAgg[] aggs = {
                    SampleByAgg.count("c"),
                    SampleByAgg.sumLong("s", allTypes.colIndex("a_long")),
                    SampleByAgg.first("f", allTypes.colIndex("a_varchar")),
                    SampleByAgg.last("l", allTypes.colIndex("a_int"))
            };
            final String expected1h = sampleBy(allTypes, onlyTrue, allTypes.colIndex("ts"), new int[]{allTypes.colIndex("a_symbol")},
                    aggs, SampleBySpecModel.calendar(1, 'h', null, null, null, null));
            assertBatch("SELECT timestamp_floor_utc('1h', ts, null, '00:00', null) ts" + columns, expected1h, null);
            final String expected1dBerlin = sampleBy(allTypes, onlyTrue, allTypes.colIndex("ts"), new int[]{allTypes.colIndex("a_symbol")},
                    aggs, SampleBySpecModel.calendar(1, 'd', "Europe/Berlin", null, null, null));
            assertBatch("SELECT timestamp_floor_utc('1d', ts, null, '00:00', 'Europe/Berlin') ts" + columns, expected1dBerlin, null);
        });
    }

    @Test
    public void testSampleByAlignsParallelDriversOnOneSnapshot() throws Exception {
        final TestWorkerPool pool = new TestWorkerPool("sample-anchor", 4, Metrics.DISABLED, WorkerPoolMode.FIBER_HOST);
        runParallel(pool, (engine, compiler, context) -> {
            engine.execute("create table sample_anchor (v int, ts timestamp) timestamp(ts) partition by hour bypass wal", context);
            engine.execute("insert into sample_anchor values (0,'2024-01-01'), (1,'2024-01-01T00:10'), (2,'2024-01-01T01:10')", context);
            final String sample = "select ts, count() c from sample_anchor where v > 0 sample by 1h align to ";
            assertPlanLine(compiler, context, sample + "first observation", "Sample By", 4);
            context.setQueryEngine(QueryEngine.BATCH);
            final AtomicInteger firstPartitionOpens = new AtomicInteger();
            engine.releaseAllReaders();
            engine.setReaderListener((reader, partition) -> {
                if (partition == 0 && Chars.equals(reader.getTableToken().getTableName(), "sample_anchor")) {
                    firstPartitionOpens.incrementAndGet();
                }
            });
            try (RecordCursorFactory factory = compiler.compile(sample + "first observation", context).getRecordCursorFactory()) {
                try (RecordCursor cursor = factory.getCursor(context); SqlExecutionContext writer = TestUtils.createSqlExecutionCtx(engine, 1)) {
                    engine.execute("insert into sample_anchor values (3,'2024-01-01T00:05')", writer);
                    firstPartitionOpens.set(0);
                    final long launches = pool.getFiberRuntime().getLaunchCount(LaunchResult.LAUNCHED);
                    for (String hour : new String[]{"00:10", "01:10"}) {
                        Assert.assertTrue(cursor.hasNext());
                        Assert.assertEquals(MicrosTimestampDriver.floor("2024-01-01T" + hour), cursor.getRecord().getTimestamp(0));
                        Assert.assertEquals(1, cursor.getRecord().getLong(1));
                    }
                    Assert.assertFalse(cursor.hasNext());
                    // the drivers share the pinned partition mapping, also after the O3 commit
                    Assert.assertEquals(isExplicitRead() ? 0 : 1, firstPartitionOpens.get());
                    Assert.assertTrue(pool.getFiberRuntime().getLaunchCount(LaunchResult.LAUNCHED) > launches);
                }
                try (RecordCursor reopened = factory.getCursor(context)) {
                    Assert.assertTrue(reopened.hasNext());
                    Assert.assertEquals(MicrosTimestampDriver.floor("2024-01-01T00:05"), reopened.getRecord().getTimestamp(0));
                    Assert.assertEquals(2, reopened.getRecord().getLong(1));
                }
            } finally {
                engine.setReaderListener(null);
            }
            assertBatchParallel(compiler, context, sample + "calendar", """
                    ts\tc
                    2024-01-01T00:00:00.000000Z\t2
                    2024-01-01T01:00:00.000000Z\t1
                    """);
            context.setQueryEngine(QueryEngine.BATCH);
            try (RecordCursorFactory calendar = compiler.compile(sample + "calendar", context).getRecordCursorFactory();
                 RecordCursor cursor = calendar.getCursor(context)) {
                for (String hour : new String[]{"00:00", "01:00"}) {
                    Assert.assertTrue(cursor.hasNext());
                    Assert.assertEquals(MicrosTimestampDriver.floor("2024-01-01T" + hour), cursor.getRecord().getTimestamp(0));
                }
                Assert.assertFalse(cursor.hasNext());
            }
            engine.execute("create table sample_once as (select timestamp_sequence('2024-01-01', 60_000_000) ts from long_sequence(5)) timestamp(ts)", context);
            final String volatileSample = "select ts, count() from sample_once where rnd_boolean() sample by 1m align to first observation";
            context.setQueryEngine(QueryEngine.BATCH);
            final StringSink plan = new StringSink();
            TestUtils.printSql(compiler, context, "explain " + volatileSample, plan);
            // the filter that draws reads the rows once, on one driver, and hands them to the drivers that find the groups
            Assert.assertEquals(plan.toString(), 1, countPlanLines(plan.toString(), "Filter", 1));
            Assert.assertEquals(plan.toString(), 1, countPlanLines(plan.toString(), "Sample By", 4));
            // draws true and false in turns
            final Rnd draws = new Rnd(430_002_580_003_870L, 5_522_569_220_783_276_590L);
            context.setRandom(new Rnd(draws.getSeed0(), draws.getSeed1()));
            context.setQueryEngine(QueryEngine.BATCH);
            try (RecordCursorFactory factory = compiler.compile(volatileSample, context).getRecordCursorFactory();
                 RecordCursor cursor = factory.getCursor(context)) {
                for (int minute : new int[]{0, 2, 4}) {
                    Assert.assertTrue(cursor.hasNext());
                    Assert.assertEquals(MicrosTimestampDriver.floor("2024-01-01") + minute * 60_000_000L, cursor.getRecord().getTimestamp(0));
                }
                Assert.assertFalse(cursor.hasNext());
                // the query drew once for each of the five rows
                for (int row = 0; row < 5; row++) {
                    Assert.assertEquals((row & 1) == 0, draws.nextBoolean());
                }
                Assert.assertEquals(draws.getSeed0(), context.getRandom().getSeed0());
                Assert.assertEquals(draws.getSeed1(), context.getRandom().getSeed1());
            } finally {
                context.setRandom(null);
            }
        });
    }

    @Test
    public void testSampleByArrayFillOwnsParsedConstant() throws Exception {
        assertMemoryLeak(() -> {
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            final var resolver = new FunctionResolver(configuration, engine.getFunctionFactoryCache());
            final int type = ColumnType.encodeArrayType(ColumnType.DOUBLE, 2);
            for (String text : new String[]{"{{3,4}}", "{bad", null}) {
                final Function input = new StrConstant(text) {
                    private int reads;

                    @Override
                    public CharSequence getStrA(Record rec) {
                        Assert.assertEquals("constant read again", 0, reads++);
                        return super.getStrA(rec);
                    }
                };
                try (Function fill = resolver.createImplicitCast(0, input, type, sqlExecutionContext)) {
                    Assert.assertEquals(type, fill.getType());
                    final ArrayView array = fill.getArray(null);
                    if (text == null || text.equals("{bad")) {
                        Assert.assertTrue(array.isNull());
                    } else {
                        Assert.assertEquals(2, array.getDimCount());
                        Assert.assertEquals(4, array.getDouble(1), 0);
                    }
                }
            }
        });
    }

    @Test
    public void testSampleByComputesVolatileArgumentsOncePerRow() throws Exception {
        // the batch engine computes a volatile argument once for each row ahead of the buckets, so a sequence numbers the
        // rows of the input and goes on from bucket to bucket, where legacy restarts it
        assertMemoryLeak(() -> {
            execute("CREATE TABLE nb (ts TIMESTAMP, k SYMBOL, v INT) TIMESTAMP(ts) PARTITION BY DAY");
            execute("""
                    INSERT INTO nb VALUES
                    ('2024-01-01T00:00:00.000000Z', 'a', 4),
                    ('2024-01-01T00:10:00.000000Z', 'b', 5),
                    ('2024-01-01T01:00:00.000000Z', 'a', 6),
                    ('2024-01-01T01:10:00.000000Z', 'b', 7),
                    ('2024-01-01T03:00:00.000000Z', 'a', 8)
                    """);
            final String keyed = "SELECT ts, k, first(timestamp_sequence(0, 1)::LONG) f, count() c FROM nb SAMPLE BY 1h ";
            assertBatch(keyed + "ALIGN TO FIRST OBSERVATION", """
                    ts\tk\tf\tc
                    2024-01-01T00:00:00.000000Z\ta\t0\t1
                    2024-01-01T00:00:00.000000Z\tb\t1\t1
                    2024-01-01T01:00:00.000000Z\ta\t2\t1
                    2024-01-01T01:00:00.000000Z\tb\t3\t1
                    2024-01-01T03:00:00.000000Z\ta\t4\t1
                    """, "ts");
            assertBatch(keyed + "FILL(PREV) ALIGN TO FIRST OBSERVATION", """
                    ts\tk\tf\tc
                    2024-01-01T00:00:00.000000Z\ta\t0\t1
                    2024-01-01T00:00:00.000000Z\tb\t1\t1
                    2024-01-01T01:00:00.000000Z\ta\t2\t1
                    2024-01-01T01:00:00.000000Z\tb\t3\t1
                    2024-01-01T02:00:00.000000Z\ta\t2\t1
                    2024-01-01T02:00:00.000000Z\tb\t3\t1
                    2024-01-01T03:00:00.000000Z\ta\t4\t1
                    2024-01-01T03:00:00.000000Z\tb\t3\t1
                    """, "ts");
            // each call has a sequence of its own
            final String args = "SELECT ts, first(timestamp_sequence(0, 1)::LONG) f, min(timestamp_sequence(0, 1)::LONG) m, "
                    + "string_agg(timestamp_sequence(0, 1)::LONG::VARCHAR, ',') sa, count() c FROM ";
            assertBatch(args + "nb SAMPLE BY 1h ALIGN TO FIRST OBSERVATION", """
                    ts\tf\tm\tsa\tc
                    2024-01-01T00:00:00.000000Z\t0\t0\t0,1\t2
                    2024-01-01T01:00:00.000000Z\t2\t2\t2,3\t2
                    2024-01-01T03:00:00.000000Z\t4\t4\t4\t1
                    """, "ts");
            assertBatch(args + "((SELECT * FROM nb ORDER BY ts) TIMESTAMP(ts)) SAMPLE BY 1h FILL(PREV, PREV, PREV, NULL)", """
                    ts\tf\tm\tsa\tc
                    2024-01-01T00:00:00.000000Z\t0\t0\t0,1\t2
                    2024-01-01T01:00:00.000000Z\t2\t2\t2,3\t2
                    2024-01-01T02:00:00.000000Z\t2\t2\t2,3\tnull
                    2024-01-01T03:00:00.000000Z\t4\t4\t4\t1
                    """, "ts");
        });
    }

    @Test
    public void testSampleByCursorFormsMatchLegacy() throws Exception {
        assertMemoryLeak(() -> {
            // a column named like the bucket the batch engine appends
            execute("CREATE TABLE t (ts TIMESTAMP, s SYMBOL, a INT, bucket INT) TIMESTAMP(ts) PARTITION BY DAY");
            execute("""
                    INSERT INTO t VALUES
                    ('2024-01-01T00:10:00.000000Z', 'b', 1, 7),
                    ('2024-01-01T00:20:00.000000Z', 'a', 2, 8),
                    ('2024-01-01T02:30:00.000000Z', 'b', 3, 9),
                    ('2024-01-01T05:30:00.000000Z', NULL, 4, 10)
                    """);
            // the groups of a bucket follow their first rows in it
            assertBatch("SELECT ts, s, sum(bucket) b, first(s) f, last(a::symbol) l FROM t SAMPLE BY 1h ALIGN TO FIRST OBSERVATION", """
                    ts\ts\tb\tf\tl
                    2024-01-01T00:10:00.000000Z\tb\t7\tb\t1
                    2024-01-01T00:10:00.000000Z\ta\t8\ta\t2
                    2024-01-01T02:10:00.000000Z\tb\t9\tb\t3
                    2024-01-01T05:10:00.000000Z\t\t10\t\t4
                    """, "ts");
            final TableData t = readTableRows("t");
            final SampleByAgg[] sumA = {SampleByAgg.sumInt("a", 2)};
            assertBatch("SELECT ts, sum(bucket) b, first(s) f, last(a::symbol) l FROM t SAMPLE BY 1h ALIGN TO FIRST OBSERVATION", """
                    ts\tb\tf\tl
                    2024-01-01T00:10:00.000000Z\t15\tb\t2
                    2024-01-01T02:10:00.000000Z\t9\tb\t3
                    2024-01-01T05:10:00.000000Z\t10\t\t4
                    """, "ts");
            assertBatch("SELECT ts, s, sum(a) a FROM (SELECT * FROM t WHERE a > 0) SAMPLE BY 1h FROM '2024-01-01T00:30' ALIGN TO CALENDAR TIME ZONE 'Europe/Berlin'",
                    sampleBy(t, null, 0, new int[]{1}, sumA, SampleBySpecModel.calendar(1, 'h', "Europe/Berlin", null, "2024-01-01T00:30", null)), "ts");
            assertBatch("SELECT ts, s, sum(a) a FROM (SELECT * FROM t WHERE a > 0) SAMPLE BY 1d FROM '2023-12-31T12:00' ALIGN TO CALENDAR TIME ZONE 'Europe/Berlin'",
                    sampleBy(t, null, 0, new int[]{1}, sumA, SampleBySpecModel.calendar(1, 'd', "Europe/Berlin", null, "2023-12-31T12:00", null)), "ts");
            assertBatch("SELECT ts, s, sum(a) a FROM (SELECT * FROM t WHERE a > 0) SAMPLE BY 1h FROM NULL ALIGN TO CALENDAR TIME ZONE 'Europe/Berlin'",
                    "ts\ts\ta\n", "ts");
            assertBatch("SELECT ts, s, sum(a) a FROM (SELECT * FROM t WHERE a > 0) SAMPLE BY 1h TO '2024-01-02'",
                    sampleBy(t, null, 0, new int[]{1}, sumA, SampleBySpecModel.calendar(1, 'h', null, null, null, "2024-01-02")), "ts");
            assertBatch("SELECT ts, s, sum(a) a FROM (SELECT * FROM t WHERE a > 0) SAMPLE BY 2h ALIGN TO CALENDAR TIME ZONE '+01:30'",
                    sampleBy(t, null, 0, new int[]{1}, sumA, SampleBySpecModel.calendar(2, 'h', "+01:30", null, null, null)), "ts");
            assertBatch("SELECT ts, s, sum(a) a FROM (SELECT * FROM t WHERE a > 0) SAMPLE BY 1h ALIGN TO CALENDAR WITH OFFSET '00:20'",
                    sampleBy(t, null, 0, new int[]{1}, sumA, SampleBySpecModel.calendar(1, 'h', null, "00:20", null, null)), "ts");
            assertBatch("SELECT ts, s, sum(a) a FROM (SELECT * FROM t WHERE a > 0) SAMPLE BY 1M ALIGN TO CALENDAR TIME ZONE 'Europe/Berlin'",
                    sampleBy(t, null, 0, new int[]{1}, sumA, SampleBySpecModel.calendar(1, 'M', "Europe/Berlin", null, null, null)), "ts");
            // FROM in a time zone, either bound per execution, which a LIMIT keeps out of the scan's intervals
            final String limited = "SELECT ts, s, sum(a) a FROM (SELECT * FROM t WHERE a > 0 LIMIT 100) SAMPLE BY 1h FROM ";
            for (String sql : new String[]{
                    limited + "'2024-01-01' ALIGN TO CALENDAR TIME ZONE $1",
                    limited + "$1 ALIGN TO CALENDAR TIME ZONE 'Asia/Kolkata'"
            }) {
                final boolean isZone = sql.endsWith("$1");
                bindVariableService.clear();
                if (isZone) {
                    bindVariableService.setStr(0, "Europe/Berlin");
                } else {
                    bindVariableService.setTimestamp(0, 0);
                }
                final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
                sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
                try (RecordCursorFactory factory = select(sql)) {
                    for (String value : new String[]{"Europe/Berlin", "Asia/Kolkata", "UTC"}) {
                        final String expected;
                        if (isZone) {
                            bindVariableService.setStr(0, value);
                            expected = sampleBy(t, null, 0, new int[]{1}, sumA,
                                    SampleBySpecModel.calendar(1, 'h', value, null, "2024-01-01", null));
                        } else {
                            final long fromTs = value.length() * 600_000_000L + 1_704_067_200_000_000L;
                            bindVariableService.setTimestamp(0, fromTs);
                            expected = sampleBy(t, null, 0, new int[]{1}, sumA,
                                    SampleBySpecModel.calendarBounds(1, 'h', "Asia/Kolkata", null, fromTs, Numbers.LONG_NULL));
                        }
                        assertFactory(expected, factory);
                    }
                } finally {
                    sqlExecutionContext.setQueryEngine(previousEngine);
                }
            }
            // a stride beyond the timestamp range floors cleanly to the grid
            final StringSink hugeStrideExpected = new StringSink();
            hugeStrideExpected.put("ts2\ta\n");
            MicrosTimestampDriver.INSTANCE.append(hugeStrideExpected, -2L);
            hugeStrideExpected.put("\t1.0\n");
            MicrosTimestampDriver.INSTANCE.append(hugeStrideExpected, -2L + 2_000_000_000L * 3_600_000_000L);
            hugeStrideExpected.put("\t2.0\n");
            assertBatch("""
                    SELECT ts2, avg(a) a FROM ((SELECT (CASE WHEN a = 1 THEN -2L ELSE 9_223_372_036_854_775_806L END)::TIMESTAMP ts2, a
                    FROM t WHERE a < 3 ORDER BY ts2) TIMESTAMP(ts2)) SAMPLE BY 2000000000h FILL(PREV) ALIGN TO FIRST OBSERVATION
                    """, hugeStrideExpected.toString(), "ts2");
            assertExplain("SELECT ts, sum(a) FROM (SELECT * FROM t WHERE a > 1) SAMPLE BY 1h TO '2024-01-02'", """
                    ------------------------------------------
                    | Id | Operation       | Table | Workers |
                    ------------------------------------------
                    |  0 | Sample By       |       |       1 |
                    |* 1 | └─Interval Scan | t     |       1 |
                    ------------------------------------------
                    
                      0 - stride: 1h
                          keys: [ts]
                          values: [sum(a)]
                          align: calendar
                          offset: '00:00'
                          range: [-inf, '2024-01-02')
                      1 - intervals: ts in [-inf, 2024-01-02)
                          filter: a > 1
                          read after filter: ts
                    
                    Note
                      - output ordered by ts
                    """);
        });
    }

    @Test
    public void testSampleByDriversWaitForTheFirstObservation() throws Exception {
        // the drivers that find a timestamp wait for those of the morsels before theirs, which have no row that the filter
        // keeps, none at all, or fail. Each query runs twice, and the second execution finds its first observation anew
        runParallel(4, (engine, compiler, context) -> {
            engine.execute("CREATE TABLE late AS (SELECT x v, (x % 5)::INT k, CASE WHEN x > 700 THEN timestamp_sequence('2024-01-01T00:07', 7_000_000) END t2,"
                    + " timestamp_sequence('2024-01-01T00:07', 7_000_000) ts FROM long_sequence(20_000)) TIMESTAMP(ts) PARTITION BY HOUR BYPASS WAL", context);
            context.changePageFrameSizes(256, 256);
            final String[] filters = {"v > 0", "v > 256", "v > 19_990", "v % 1_000 = 999", "v < 0"};
            final String[] fills = {"", " FILL(PREV)", " FILL(NULL)"};
            for (int f = 0; f < filters.length; f++) {
                for (int m = 0; m < fills.length; m++) {
                    final String sql = "SELECT ts, count() c, sum(v) s, first(v) f FROM late WHERE " + filters[f] + " SAMPLE BY 9m" + fills[m] + " ALIGN TO FIRST OBSERVATION";
                    assertPlanLine(compiler, context, sql, "Sample By", 4);
                    assertBatchParallel(compiler, context, sql, expectedLateFirstObservation(f, m));
                }
            }
            // rows with a NULL timestamp come first and anchor nothing
            final TableData late = readTableRows(compiler, context, "late");
            final String nulls = "SELECT t2, count() c, sum(v) s FROM (SELECT t2, v FROM late ORDER BY t2) TIMESTAMP(t2) SAMPLE BY 9m ALIGN TO FIRST OBSERVATION";
            assertPlanLine(compiler, context, nulls, "Sample By", 4);
            assertBatchParallel(compiler, context, nulls, expectedLateNullT2(late));
            // the driver of the first morsel fails before it has a row, and the others do not wait for one
            final String failing = "SELECT ts, count() c FROM late WHERE (CASE WHEN v = 100 THEN 'x' WHEN v < 300 THEN '0' ELSE '1' END)::INT > 0"
                    + " SAMPLE BY 9m ALIGN TO FIRST OBSERVATION";
            assertPlanLine(compiler, context, failing, "Sample By", 4);
            final String expected = "ts\tc\nerror: inconvertible value: x [CHAR -> INT]\n";
            for (int i = 0; i < 20; i++) {
                TestUtils.assertEquals(failing, expected, fuzzFixRows(compiler, context, failing, QueryEngine.BATCH));
            }
        });
    }

    @Test
    public void testSampleByFillBindVariablesOnReusedFactory() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t (ts TIMESTAMP, s SYMBOL, a INT) TIMESTAMP(ts) PARTITION BY DAY");
            execute("""
                    INSERT INTO t VALUES
                    ('2024-03-29T21:30:00.000000Z', 'x', 1),
                    ('2024-03-30T23:30:00.000000Z', 'y', 2),
                    ('2024-03-31T00:30:00.000000Z', 'x', 3),
                    ('2024-04-02T12:00:00.000000Z', 'y', 4)
                    """);
            final TableData t = readTableRows("t");
            final SampleByAgg[] sumA = {SampleByAgg.sumInt("sum", 2)};
            final String[] queries = {
                    "SELECT ts, s, sum(a) FROM t SAMPLE BY 1d FILL(PREV) ALIGN TO CALENDAR TIME ZONE $1",
                    "SELECT ts, sum(a) FROM t SAMPLE BY 6h FILL(NULL) ALIGN TO CALENDAR WITH OFFSET $1",
                    "SELECT ts, s, sum(a) FROM (SELECT * FROM t WHERE a > 0) SAMPLE BY 1d FILL(NULL) ALIGN TO CALENDAR TIME ZONE $1",
                    "SELECT ts, s, sum(a) FROM t SAMPLE BY 1d FILL(LINEAR) ALIGN TO CALENDAR TIME ZONE $1"
            };
            final String[][] bindings = {
                    {"Europe/Berlin", "UTC", "America/New_York", "+05:30"},
                    {"00:00", "01:30", "-02:00", "05:59"},
                    {"Europe/Berlin", "Asia/Kolkata", "UTC", "Europe/Berlin"},
                    {"UTC", "Europe/Berlin", "America/New_York", "UTC"}
            };
            for (int q = 0; q < queries.length; q++) {
                bindVariableService.clear();
                bindVariableService.setStr(0, bindings[q][0]);
                final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
                sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
                try (RecordCursorFactory factory = select(queries[q])) {
                    for (String binding : bindings[q]) {
                        bindVariableService.setStr(0, binding);
                        final String expected = switch (q) {
                            case 0 -> sampleBy(t, null, 0, new int[]{1}, sumA,
                                    SampleBySpecModel.calendar(1, 'd', binding, null, null, null).fill(FillSpecModel.prev()));
                            case 1 -> sampleBy(t, null, 0, new int[]{}, sumA,
                                    SampleBySpecModel.calendar(6, 'h', null, binding, null, null).fill(FillSpecModel.nulls()));
                            case 2 -> sampleBy(t, null, 0, new int[]{1}, sumA,
                                    SampleBySpecModel.calendar(1, 'd', binding, null, null, null).fill(FillSpecModel.nulls()));
                            default -> sampleBy(t, null, 0, new int[]{1}, sumA,
                                    SampleBySpecModel.calendar(1, 'd', binding, null, null, null).fill(FillSpecModel.singleLinear()));
                        };
                        if (q == 0 || q == 2 || q == 3) {
                            TestUtils.assertEquals(queries[q] + " [" + binding + "]", sortedBuckets(expected), sortedBuckets(print(factory)));
                        } else {
                            assertFactory(expected, factory);
                        }
                    }
                    bindVariableService.setStr(0, "not a zone");
                    final String failure = failureOf(factory);
                    Assert.assertNotNull(failure);
                    TestUtils.assertContains(failure, q == 1 ? "invalid offset: not a zone" : "invalid timezone: not a zone");
                } finally {
                    sqlExecutionContext.setQueryEngine(previousEngine);
                }
            }
            // a parameter without a type when the statement compiles
            for (String sql : new String[]{
                    "SELECT ts, sum(a) FROM t SAMPLE BY 1d FILL(PREV) ALIGN TO CALENDAR TIME ZONE $1",
                    "SELECT ts, sum(a) FROM t SAMPLE BY 1d FILL(NULL) ALIGN TO CALENDAR WITH OFFSET $1"
            }) {
                bindVariableService.clear();
                final QueryEngine previousEngine2 = sqlExecutionContext.getQueryEngine();
                sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
                try (RecordCursorFactory factory = select(sql)) {
                    final boolean isZone = sql.contains("ZONE");
                    bindVariableService.setStr(0, isZone ? "Asia/Kolkata" : "03:00");
                    final String expected = isZone
                            ? sampleBy(t, null, 0, new int[]{}, sumA, SampleBySpecModel.calendar(1, 'd', "Asia/Kolkata", null, null, null).fill(FillSpecModel.prev()))
                            : sampleBy(t, null, 0, new int[]{}, sumA, SampleBySpecModel.calendar(1, 'd', null, "03:00", null, null).fill(FillSpecModel.nulls()));
                    assertFactory(expected, factory);
                } finally {
                    sqlExecutionContext.setQueryEngine(previousEngine2);
                }
            }
            final String range = "SELECT ts, sum(a) FROM t SAMPLE BY 1h FROM $1 TO $2 FILL(NULL)";
            final String[][] bounds = {
                    {"2024-01-01", "2024-01-01T06:00"},
                    {"2023-12-31T20:00", "2024-01-01T02:00"},
                    {"2024-01-02", "2024-01-02T01:00"}
            };
            bindVariableService.clear();
            bindVariableService.setTimestamp(0, MicrosTimestampDriver.floor(bounds[0][0]));
            bindVariableService.setTimestamp(1, MicrosTimestampDriver.floor(bounds[0][1]));
            final QueryEngine previousEngine3 = sqlExecutionContext.getQueryEngine();
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            try (RecordCursorFactory factory = select(range)) {
                for (String[] bound : bounds) {
                    final long fromTs = MicrosTimestampDriver.floor(bound[0]);
                    final long toTs = MicrosTimestampDriver.floor(bound[1]);
                    bindVariableService.setTimestamp(0, fromTs);
                    bindVariableService.setTimestamp(1, toTs);
                    final String expected = sampleBy(t, null, 0, new int[]{}, sumA,
                            SampleBySpecModel.calendarBounds(1, 'h', null, null, fromTs, toTs).fill(FillSpecModel.nulls()));
                    assertFactory(expected, factory);
                }
            } finally {
                sqlExecutionContext.setQueryEngine(previousEngine3);
            }
        });
    }

    @Test
    public void testSampleByFillEveryModeAndTypeMatchesLegacy() throws Exception {
        assertMemoryLeak(() -> {
            createAllTypes(10_000, "DAY");
            final TableData allTypes = readTableRows("all_types");
            final int tsCol = allTypes.colIndex("ts");
            final int intCol = allTypes.colIndex("a_int");
            final IntPredicate gt900 = r -> !allTypes.isNull[r][intCol] && allTypes.longVals[r][intCol] > 900;
            final StringSink prev = new StringSink();
            final StringSink nulls = new StringSink();
            final ObjList<SampleByAgg> prevAggList = new ObjList<>();
            final ObjList<SampleByAgg> nullAggList = new ObjList<>();
            for (String column : SORT_KEY_COLUMNS) {
                if (!column.equals("a_long128")) {
                    prev.put(", first(").put(column).put(") f_").put(column);
                    prevAggList.add(SampleByAgg.first("f_" + column, allTypes.colIndex(column)));
                    if (!column.equals("a_boolean") && !column.equals("a_char")) {
                        nulls.put(", last(").put(column).put(") l_").put(column);
                        nullAggList.add(SampleByAgg.last("l_" + column, allTypes.colIndex(column)));
                    }
                }
            }
            final SampleByAgg[] prevAggsNoArr = toAggArray(prevAggList);
            prevAggList.add(SampleByAgg.last("l_array", allTypes.colIndex("a_array")));
            final SampleByAgg[] prevAggsWithArr = toAggArray(prevAggList);
            final SampleByAgg[] nullAggs = toAggArray(nullAggList);
            // few rows leave gaps in most buckets
            final String sparse = " FROM all_types WHERE a_int > 900";
            final String[] keyClauses = {"", ", a_symbol", ", a_boolean, a_geobyte"};
            final int[][] keyColsList = {{}, {allTypes.colIndex("a_symbol")}, {allTypes.colIndex("a_boolean"), allTypes.colIndex("a_geobyte")}};
            for (int k = 0; k < keyClauses.length; k++) {
                final String keys = keyClauses[k];
                final int[] keyCols = keyColsList[k];
                final String expCalPrev = sampleBy(allTypes, gt900, tsCol, keyCols, prevAggsWithArr, SampleBySpecModel.calendar(1, 'h', null, null, null, null).fill(FillSpecModel.prev()));
                final String expCalNull = sampleBy(allTypes, gt900, tsCol, keyCols, nullAggs, SampleBySpecModel.calendar(1, 'h', null, null, null, null).fill(FillSpecModel.nulls()));
                final String expFoPrev = sampleBy(allTypes, gt900, tsCol, keyCols, prevAggsNoArr, SampleBySpecModel.firstObs(1, 'h').fill(FillSpecModel.prev()));
                final String expFoNull = sampleBy(allTypes, gt900, tsCol, keyCols, nullAggs, SampleBySpecModel.firstObs(1, 'h').fill(FillSpecModel.nulls()));
                if (keyCols.length == 0) {
                    assertBatch("SELECT ts" + keys + prev + ", last(a_array) l_array" + sparse + " SAMPLE BY 1h FILL(PREV)", expCalPrev, "ts");
                    assertBatch("SELECT ts" + keys + nulls + sparse + " SAMPLE BY 1h FILL(NULL)", expCalNull, "ts");
                    assertBatch("SELECT ts" + keys + prev + sparse + " SAMPLE BY 1h FILL(PREV) ALIGN TO FIRST OBSERVATION", expFoPrev, "ts");
                    assertBatch("SELECT ts" + keys + nulls + sparse + " SAMPLE BY 1h FILL(NULL) ALIGN TO FIRST OBSERVATION", expFoNull, "ts");
                } else {
                    assertBatchByBucket("SELECT ts" + keys + prev + ", last(a_array) l_array" + sparse + " SAMPLE BY 1h FILL(PREV)", expCalPrev);
                    assertBatchByBucket("SELECT ts" + keys + nulls + sparse + " SAMPLE BY 1h FILL(NULL)", expCalNull);
                    assertBatchByBucket("SELECT ts" + keys + prev + sparse + " SAMPLE BY 1h FILL(PREV) ALIGN TO FIRST OBSERVATION", expFoPrev);
                    assertBatchByBucket("SELECT ts" + keys + nulls + sparse + " SAMPLE BY 1h FILL(NULL) ALIGN TO FIRST OBSERVATION", expFoNull);
                }
            }
            final String constFillSql = """
                    SELECT ts, a_symbol, sum(a_int) s, avg(a_double) d, max(a_long) m, first(a_byte) b, last(a_short) sh,
                    min(a_float) f, first(a_ipv4) ip, last(a_geoint) g, last(a_decimal64) d64, first(a_decimal256) d256,
                    first(a_uuid) u, last(a_long256) l256, last(a_varchar) v, first(a_string) str, first(a_char) ch,
                    last(a_boolean) bo, max(ts) mt, count() c
                    FROM all_types WHERE a_int > 900 SAMPLE BY 30m
                    FILL(-1, 2.5, 99, 7, 8, 1.5, '1.2.3.4', ##010010100101001010010101001010, 12.3456m, 3.141592m,
                    'a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11', 0x1234, 'fill', 'text', 'z', true, '2020-01-01T00:00:00.000000Z', 0)
                    """;
            final StringSink geo30 = new StringSink();
            GeoHashes.appendChars(0b010010100101001010010101001010L, 6, geo30);
            final SampleByAgg[] constAggs = {
                    SampleByAgg.sumInt("s", intCol),
                    SampleByAgg.avgDouble("d", allTypes.colIndex("a_double")),
                    SampleByAgg.maxLong("m", allTypes.colIndex("a_long")),
                    SampleByAgg.first("b", allTypes.colIndex("a_byte")),
                    SampleByAgg.last("sh", allTypes.colIndex("a_short")),
                    SampleByAgg.minFloat("f", allTypes.colIndex("a_float")),
                    SampleByAgg.first("ip", allTypes.colIndex("a_ipv4")),
                    SampleByAgg.last("g", allTypes.colIndex("a_geoint")),
                    SampleByAgg.last("d64", allTypes.colIndex("a_decimal64")),
                    SampleByAgg.first("d256", allTypes.colIndex("a_decimal256")),
                    SampleByAgg.first("u", allTypes.colIndex("a_uuid")),
                    SampleByAgg.last("l256", allTypes.colIndex("a_long256")),
                    SampleByAgg.last("v", allTypes.colIndex("a_varchar")),
                    SampleByAgg.first("str", allTypes.colIndex("a_string")),
                    SampleByAgg.first("ch", allTypes.colIndex("a_char")),
                    SampleByAgg.last("bo", allTypes.colIndex("a_boolean")),
                    SampleByAgg.maxLong("mt", tsCol),
                    SampleByAgg.count("c")
            };
            final FillSpecModel constFill = FillSpecModel.perColumn(
                    FillCol.constant("-1"), FillCol.constant("2.5"), FillCol.constant("99"), FillCol.constant("7"),
                    FillCol.constant("8"), FillCol.constant("1.5"), FillCol.constant("1.2.3.4"), FillCol.constant(geo30.toString()),
                    FillCol.constant("12.3456"), FillCol.constant("3.141592"), FillCol.constant("a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11"),
                    FillCol.constant("0x1234"), FillCol.constant("fill"), FillCol.constant("text"), FillCol.constant("z"),
                    FillCol.constant("true"), FillCol.constant("2020-01-01T00:00:00.000000Z"), FillCol.constant("0")
            );
            assertBatchWithinNumericRule(constFillSql,
                    sampleBy(allTypes, gt900, tsCol, new int[]{allTypes.colIndex("a_symbol")}, constAggs,
                            SampleBySpecModel.calendar(30, 'm', null, null, null, null).fill(constFill)),
                    "ts", AbstractBatchEngineTest::sortedBuckets);
            final String prevColKeyedSql = """
                    SELECT ts, a_symbol, sum(a_int) s, max(a_long) l, avg(a_double) d, max(a_double) m, first(a_varchar) v, last(a_varchar) lv
                    FROM all_types WHERE a_int > 900 SAMPLE BY 1h FILL(PREV, PREV(s), NULL, 2.5, PREV, PREV(v))
                    """;
            final SampleByAgg[] prevColAggs = {
                    SampleByAgg.sumInt("s", intCol),
                    SampleByAgg.maxLong("l", allTypes.colIndex("a_long")),
                    SampleByAgg.avgDouble("d", allTypes.colIndex("a_double")),
                    SampleByAgg.maxDouble("m", allTypes.colIndex("a_double")),
                    SampleByAgg.first("v", allTypes.colIndex("a_varchar")),
                    SampleByAgg.last("lv", allTypes.colIndex("a_varchar"))
            };
            assertBatchWithinNumericRule(prevColKeyedSql,
                    sampleBy(allTypes, gt900, tsCol, new int[]{allTypes.colIndex("a_symbol")}, prevColAggs,
                            SampleBySpecModel.calendar(1, 'h', null, null, null, null).fill(FillSpecModel.perColumn(
                                    FillCol.prev(), FillCol.prevOf(0), FillCol.nullFill(), FillCol.constant("2.5"), FillCol.prev(), FillCol.prevOf(4)))),
                    "ts", AbstractBatchEngineTest::sortedBuckets);
            final String prevColUnkeyedSql = "SELECT ts, sum(a_int) s, max(a_long) l FROM all_types WHERE a_int > 900 SAMPLE BY 1h FILL(PREV, PREV(s))";
            assertBatch(prevColUnkeyedSql,
                    sampleBy(allTypes, gt900, tsCol, new int[]{},
                            new SampleByAgg[]{SampleByAgg.sumInt("s", intCol), SampleByAgg.maxLong("l", allTypes.colIndex("a_long"))},
                            SampleBySpecModel.calendar(1, 'h', null, null, null, null).fill(FillSpecModel.perColumn(FillCol.prev(), FillCol.prevOf(0)))),
                    "ts");
        });
    }

    @Test
    public void testSampleByFillEveryUnitMatchesLegacy() throws Exception {
        // every unit of a stride on both precisions, and the parts of a year in months; the rows of a key and of all of
        // them lie two or three to a bucket of the shortest stride, with gaps between
        final String fills = "sum(v) s, max(v) m, count() c, last(v) l, min(v) n";
        assertMemoryLeak(() -> {
            for (String type : new String[]{"TIMESTAMP", "TIMESTAMP_NS"}) {
                final boolean isNano = type.equals("TIMESTAMP_NS");
                for (String[] unit : new String[][]{
                        {"n", "1", "1", "7_000"},
                        {"U", "1_000", "1", "7"},
                        {"T", "1_000_000", "5"},
                        {"s", "1_000_000_000", "7"},
                        {"m", "60_000_000_000", "15"},
                        {"h", "3_600_000_000_000", "1", "7"},
                        {"d", "86_400_000_000_000", "1", "5"},
                        {"w", "604_800_000_000_000", "1", "2"},
                        {"M", "2_629_746_000_000_000", "1", "2", "3", "4", "5", "6", "12"},
                        {"y", "31_556_952_000_000_000", "1", "3"},
                }) {
                    final long nanos = Numbers.parseLong(unit[1]);
                    final long step = isNano ? nanos : Math.max(1, nanos / 1_000);
                    execute("CREATE TABLE u AS (SELECT (" + (isNano ? "1_000 * " : "")
                            + "1_711_763_123_456_789 + (x / 6 * 5 + x % 6 / 3) * " + step + " + x)::" + type + " ts,"
                            + " (CASE WHEN x % 5 = 0 THEN 'b' ELSE 'a' END)::SYMBOL k, (x * 7 % 31)::DOUBLE v"
                            + " FROM long_sequence(60)) TIMESTAMP(ts) PARTITION BY NONE");
                    final TableData u = readTableRows("u");
                    final SampleByAgg[] aggs = {
                            SampleByAgg.sumDouble("s", 2),
                            SampleByAgg.maxDouble("m", 2),
                            SampleByAgg.count("c"),
                            SampleByAgg.last("l", 2),
                            SampleByAgg.minDouble("n", 2)
                    };
                    final char uChar = unit[0].charAt(0);
                    final FillSpecModel mixedFill = FillSpecModel.perColumn(
                            FillCol.linear(), FillCol.linear(), FillCol.constant("7"), FillCol.nullFill(), FillCol.prev());
                    final FillSpecModel keyedMixed = FillSpecModel.perColumn(
                            FillCol.prev(), FillCol.nullFill(), FillCol.constant("7"), FillCol.nullFill(), FillCol.prev());
                    for (int i = 2; i < unit.length; i++) {
                        if (!isNano && uChar == 'n' && unit[i].equals("1")) {
                            continue;
                        }
                        final long strideVal = Numbers.parseLong(unit[i]);
                        final String[][] aligns = {
                                {"ALIGN TO FIRST OBSERVATION", null, null},
                                {"ALIGN TO CALENDAR", null, null},
                                {"ALIGN TO CALENDAR WITH OFFSET '00:20'", null, "00:20"},
                                {"ALIGN TO CALENDAR WITH OFFSET '-00:20'", null, "-00:20"},
                                {"ALIGN TO CALENDAR TIME ZONE 'Europe/Berlin'", "Europe/Berlin", null},
                                {"ALIGN TO CALENDAR TIME ZONE 'Europe/Berlin' WITH OFFSET '02:30'", "Europe/Berlin", "02:30"},
                                {"ALIGN TO CALENDAR TIME ZONE '-05:30'", "-05:30", null}
                        };
                        for (int a = 0; a < aligns.length; a++) {
                            final String stride = " FROM u SAMPLE BY " + unit[i].replace("_", "") + unit[0];
                            final SampleBySpecModel baseSpec = a == 0
                                    ? SampleBySpecModel.firstObs(strideVal, uChar)
                                    : SampleBySpecModel.calendar(strideVal, uChar, aligns[a][1], aligns[a][2], null, null);
                            final String unkeyedSql = "SELECT ts, " + fills + stride + " FILL(LINEAR, LINEAR, 7, NULL, PREV) " + aligns[a][0];
                            assertBatch(unkeyedSql, sampleBy(u, null, 0, new int[]{}, aggs, baseSpec.copy().fill(mixedFill)), "ts");
                            final String[] fillClauses = {"PREV, NULL, 7, NULL, PREV", "LINEAR", "NONE"};
                            final FillSpecModel[] fillModels = {keyedMixed, FillSpecModel.singleLinear(), FillSpecModel.none()};
                            for (int f = 0; f < fillClauses.length; f++) {
                                final String keyedSql = "SELECT ts, k, " + fills + stride + " FILL(" + fillClauses[f] + ") " + aligns[a][0];
                                assertBatchByBucket(keyedSql, sampleBy(u, null, 0, new int[]{1}, aggs, baseSpec.copy().fill(fillModels[f])));
                            }
                        }
                    }
                    execute("DROP TABLE u");
                }
            }
        });
    }

    @Test
    public void testSampleByFillGapsAndRanges() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t (ts TIMESTAMP, s SYMBOL, a INT) TIMESTAMP(ts) PARTITION BY DAY");
            execute("""
                    INSERT INTO t VALUES
                    ('2024-01-01T01:10:00.000000Z', 'x', 1),
                    ('2024-01-01T01:20:00.000000Z', 'y', 2),
                    ('2024-01-01T03:30:00.000000Z', 'x', 3),
                    ('2024-01-01T03:40:00.000000Z', 'x', 4)
                    """);
            final String range = " FROM '2024-01-01' TO '2024-01-01T06:00'";
            // gaps before, between and after the rows
            assertBatch("SELECT ts, sum(a) s FROM t SAMPLE BY 1h" + range + " FILL(NULL)", """
                    ts\ts
                    2024-01-01T00:00:00.000000Z\tnull
                    2024-01-01T01:00:00.000000Z\t3
                    2024-01-01T02:00:00.000000Z\tnull
                    2024-01-01T03:00:00.000000Z\t7
                    2024-01-01T04:00:00.000000Z\tnull
                    2024-01-01T05:00:00.000000Z\tnull
                    """, "ts");
            // every key in every bucket: the data rows, then the missing keys in the order of their first rows
            assertBatch("SELECT ts, s, sum(a) s1 FROM t SAMPLE BY 1h" + range + " FILL(PREV)", """
                    ts\ts\ts1
                    2024-01-01T00:00:00.000000Z\tx\tnull
                    2024-01-01T00:00:00.000000Z\ty\tnull
                    2024-01-01T01:00:00.000000Z\tx\t1
                    2024-01-01T01:00:00.000000Z\ty\t2
                    2024-01-01T02:00:00.000000Z\tx\t1
                    2024-01-01T02:00:00.000000Z\ty\t2
                    2024-01-01T03:00:00.000000Z\tx\t7
                    2024-01-01T03:00:00.000000Z\ty\t2
                    2024-01-01T04:00:00.000000Z\tx\t7
                    2024-01-01T04:00:00.000000Z\ty\t2
                    2024-01-01T05:00:00.000000Z\tx\t7
                    2024-01-01T05:00:00.000000Z\ty\t2
                    """, "ts");
            assertBatch("SELECT ts, s, sum(a) s1 FROM t SAMPLE BY 1h FILL(NULL)", """
                    ts\ts\ts1
                    2024-01-01T01:00:00.000000Z\tx\t1
                    2024-01-01T01:00:00.000000Z\ty\t2
                    2024-01-01T02:00:00.000000Z\tx\tnull
                    2024-01-01T02:00:00.000000Z\ty\tnull
                    2024-01-01T03:00:00.000000Z\tx\t7
                    2024-01-01T03:00:00.000000Z\ty\tnull
                    """, "ts");
            assertBatch("SELECT ts, sum(a) s FROM t SAMPLE BY 1h TO '2024-01-01T05:00' FILL(10)", """
                    ts\ts
                    2024-01-01T01:00:00.000000Z\t3
                    2024-01-01T02:00:00.000000Z\t10
                    2024-01-01T03:00:00.000000Z\t7
                    2024-01-01T04:00:00.000000Z\t10
                    """, "ts");
            // without rows a keyless fill fills the whole range and a keyed one has no key to fill
            assertBatch("SELECT ts, sum(a) s FROM t WHERE a > 100 SAMPLE BY 1h FROM '2024-01-01' TO '2024-01-01T03:00' FILL(NULL)", """
                    ts\ts
                    2024-01-01T00:00:00.000000Z\tnull
                    2024-01-01T01:00:00.000000Z\tnull
                    2024-01-01T02:00:00.000000Z\tnull
                    """, "ts");
            assertBatch("SELECT ts, s, sum(a) s1 FROM t WHERE a > 100 SAMPLE BY 1h FROM '2024-01-01' TO '2024-01-01T03:00' FILL(NULL)", "ts\ts\ts1\n", "ts");
            assertBatch("SELECT ts, sum(a) s FROM t WHERE a > 100 SAMPLE BY 1h FILL(NULL)", "ts\ts\n", "ts");
            assertBatch("SELECT ts, s, sum(a) s1 FROM t WHERE a = 2 SAMPLE BY 1h FROM '2024-01-01' TO '2024-01-01T03:00' FILL(PREV)", """
                    ts\ts\ts1
                    2024-01-01T00:00:00.000000Z\ty\tnull
                    2024-01-01T01:00:00.000000Z\ty\t2
                    2024-01-01T02:00:00.000000Z\ty\t2
                    """, "ts");
            // interpolates between the rows of a key, which needs two of them
            assertBatch("SELECT ts, s, sum(a) s1 FROM t SAMPLE BY 1h FILL(LINEAR)", """
                    ts\ts\ts1
                    2024-01-01T01:00:00.000000Z\tx\t1
                    2024-01-01T01:00:00.000000Z\ty\t2
                    2024-01-01T02:00:00.000000Z\tx\t4
                    2024-01-01T02:00:00.000000Z\ty\tnull
                    2024-01-01T03:00:00.000000Z\tx\t7
                    2024-01-01T03:00:00.000000Z\ty\tnull
                    """, "ts");
            final TableData t = readTableRows("t");
            final SampleByAgg[] sumS1 = {SampleByAgg.sumInt("s1", 2)};
            final SampleByAgg[] sumS = {SampleByAgg.sumInt("s", 2)};
            assertBatchByBucket("SELECT ts, s, sum(a) s1 FROM t SAMPLE BY 1h FROM '2023-12-31T23:00' TO '2024-01-01T08:00' FILL(NULL)",
                    sampleBy(t, null, 0, new int[]{1}, sumS1, SampleBySpecModel.calendar(1, 'h', null, null, "2023-12-31T23:00", "2024-01-01T08:00").fill(FillSpecModel.nulls())));
            assertBatchByBucket("SELECT ts, s, sum(a) s1 FROM t SAMPLE BY 1h FROM '2024-01-01T02:00' FILL(PREV)",
                    sampleBy(t, null, 0, new int[]{1}, sumS1, SampleBySpecModel.calendar(1, 'h', null, null, "2024-01-01T02:00", null).fill(FillSpecModel.prev())));
            assertBatchByBucket("SELECT ts, s, sum(a) s1 FROM t SAMPLE BY 1h TO '2024-01-01T02:30' FILL(PREV)",
                    sampleBy(t, null, 0, new int[]{1}, sumS1, SampleBySpecModel.calendar(1, 'h', null, null, null, "2024-01-01T02:30").fill(FillSpecModel.prev())));
            assertBatchByBucket("SELECT ts, s, sum(a) s1 FROM t SAMPLE BY 1h FROM '2024-01-01T01:00' TO '2024-01-01T01:00' FILL(NULL)",
                    "ts\ts\ts1\n");
            assertBatch("SELECT ts, sum(a) s FROM t SAMPLE BY 1h FROM '2024-01-01T01:30' FILL(NULL)",
                    sampleBy(t, null, 0, new int[]{}, sumS, SampleBySpecModel.calendar(1, 'h', null, null, "2024-01-01T01:30", null).fill(FillSpecModel.nulls())), "ts");
            assertBatchByBucket("SELECT ts, s, sum(a) s1 FROM (SELECT * FROM t WHERE a > 0) SAMPLE BY 1h" + range + " FILL(PREV)",
                    sampleBy(t, null, 0, new int[]{1}, sumS1, SampleBySpecModel.calendar(1, 'h', null, null, "2024-01-01", "2024-01-01T06:00").fill(FillSpecModel.prev())));
            assertBatch("SELECT ts, sum(a) s FROM (SELECT * FROM t WHERE a > 0) SAMPLE BY 1h" + range + " FILL(NULL)",
                    sampleBy(t, null, 0, new int[]{}, sumS, SampleBySpecModel.calendar(1, 'h', null, null, "2024-01-01", "2024-01-01T06:00").fill(FillSpecModel.nulls())), "ts");
            assertBatchByBucket("SELECT ts, s, sum(a) s1 FROM t SAMPLE BY 1h" + range + " FILL(5)",
                    sampleBy(t, null, 0, new int[]{1}, sumS1, SampleBySpecModel.calendar(1, 'h', null, null, "2024-01-01", "2024-01-01T06:00").fill(FillSpecModel.perColumn(FillCol.constant("5")))));
            assertBatchByBucket("SELECT * FROM (SELECT ts, s, sum(a) s1 FROM t SAMPLE BY 1h" + range + " FILL(PREV)) WHERE s1 > 1", """
                    ts\ts\ts1
                    2024-01-01T01:00:00.000000Z\ty\t2
                    2024-01-01T02:00:00.000000Z\ty\t2
                    2024-01-01T03:00:00.000000Z\tx\t7
                    2024-01-01T03:00:00.000000Z\ty\t2
                    2024-01-01T04:00:00.000000Z\tx\t7
                    2024-01-01T04:00:00.000000Z\ty\t2
                    2024-01-01T05:00:00.000000Z\tx\t7
                    2024-01-01T05:00:00.000000Z\ty\t2
                    """);
            assertBatch("SELECT ts, sum(a) s1 FROM t SAMPLE BY 1h" + range + " FILL(PREV) LIMIT 5", """
                    ts\ts1
                    2024-01-01T00:00:00.000000Z\tnull
                    2024-01-01T01:00:00.000000Z\t3
                    2024-01-01T02:00:00.000000Z\t3
                    2024-01-01T03:00:00.000000Z\t7
                    2024-01-01T04:00:00.000000Z\t7
                    """, "ts");
            assertBatch("SELECT ts, sum(a) s1 FROM t SAMPLE BY 1h" + range + " FILL(PREV) LIMIT -3", """
                    ts\ts1
                    2024-01-01T03:00:00.000000Z\t7
                    2024-01-01T04:00:00.000000Z\t7
                    2024-01-01T05:00:00.000000Z\t7
                    """, "ts");
            assertBatch("SELECT ts, s, sum(a) s1 FROM t SAMPLE BY 1h" + range + " FILL(PREV) ORDER BY s, ts DESC", """
                    ts\ts\ts1
                    2024-01-01T05:00:00.000000Z\tx\t7
                    2024-01-01T04:00:00.000000Z\tx\t7
                    2024-01-01T03:00:00.000000Z\tx\t7
                    2024-01-01T02:00:00.000000Z\tx\t1
                    2024-01-01T01:00:00.000000Z\tx\t1
                    2024-01-01T00:00:00.000000Z\tx\tnull
                    2024-01-01T05:00:00.000000Z\ty\t2
                    2024-01-01T04:00:00.000000Z\ty\t2
                    2024-01-01T03:00:00.000000Z\ty\t2
                    2024-01-01T02:00:00.000000Z\ty\t2
                    2024-01-01T01:00:00.000000Z\ty\t2
                    2024-01-01T00:00:00.000000Z\ty\tnull
                    """, null);
            // Keyed SAMPLE BY FILL has unordered keys within each bucket, so test keyed LIMIT directly on batch's
            // deterministic key order (x before y) while unkeyed LIMIT above checks exact bounds.
            assertBatch("SELECT ts, s, sum(a) s1 FROM t SAMPLE BY 1h" + range + " FILL(PREV) LIMIT 5", """
                    ts\ts\ts1
                    2024-01-01T00:00:00.000000Z\tx\tnull
                    2024-01-01T00:00:00.000000Z\ty\tnull
                    2024-01-01T01:00:00.000000Z\tx\t1
                    2024-01-01T01:00:00.000000Z\ty\t2
                    2024-01-01T02:00:00.000000Z\tx\t1
                    """, "ts");
            assertBatch("SELECT ts, s, sum(a) s1 FROM t SAMPLE BY 1h" + range + " FILL(PREV) LIMIT -3", """
                    ts\ts\ts1
                    2024-01-01T04:00:00.000000Z\ty\t2
                    2024-01-01T05:00:00.000000Z\tx\t7
                    2024-01-01T05:00:00.000000Z\ty\t2
                    """, "ts");
            // leading rows with a NULL timestamp form a bucket of their own, which a fill cannot place
            final String nullTimestamps = "(SELECT CASE WHEN a < 3 THEN NULL ELSE ts END ts2, s, a FROM t) TIMESTAMP(ts2)";
            assertBatch("SELECT ts2, s, sum(a) s1 FROM " + nullTimestamps + " SAMPLE BY 1h", """
                    ts2\ts\ts1
                    \tx\t1
                    \ty\t2
                    2024-01-01T03:00:00.000000Z\tx\t7
                    """, "ts2");
            assertBatch("SELECT ts2, sum(a) s1 FROM " + nullTimestamps + " SAMPLE BY 1h ALIGN TO FIRST OBSERVATION", """
                    ts2\ts1
                    \t3
                    2024-01-01T03:30:00.000000Z\t7
                    """, "ts2");
            final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            try {
                for (String sample : new String[]{
                        "SELECT ts2, s, sum(a) s1 FROM " + nullTimestamps + " SAMPLE BY 1h FILL(NULL)",
                        "SELECT ts2, s, sum(a) s1 FROM " + nullTimestamps + " SAMPLE BY 1h FILL(PREV)",
                        "SELECT ts2, s, sum(a) s1 FROM " + nullTimestamps + " SAMPLE BY 1h FILL(LINEAR)",
                        "SELECT ts2, sum(a) s1, avg(a) a1 FROM " + nullTimestamps + " SAMPLE BY 1h FILL(PREV, LINEAR)"
                }) {
                    try (RecordCursorFactory factory = select(sample)) {
                        assertFactoryFails(factory, "SAMPLE BY designated timestamp cannot be NULL");
                    }
                }
            } finally {
                sqlExecutionContext.setQueryEngine(previousEngine);
            }
        });
    }

    @Test
    public void testSampleByFillKeysFitSmallMapPages() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t (ts TIMESTAMP, k LONG, v DOUBLE) TIMESTAMP(ts) PARTITION BY DAY");
            execute("""
                    INSERT INTO t VALUES
                    ('2024-01-01T00:00:00.000000Z', 1, 1.0),
                    ('2024-01-01T00:10:00.000000Z', 2, 2.0),
                    ('2024-01-01T02:00:00.000000Z', 1, 3.0),
                    ('2024-01-01T03:00:00.000000Z', 3, 4.0)
                    """);
            final String calendar = "SELECT * FROM (SELECT k, count() c, ts FROM t SAMPLE BY 1h FILL(0) ALIGN TO CALENDAR) ORDER BY ts, k";
            final String calendarExpected = """
                    k\tc\tts
                    1\t1\t2024-01-01T00:00:00.000000Z
                    2\t1\t2024-01-01T00:00:00.000000Z
                    3\t0\t2024-01-01T00:00:00.000000Z
                    1\t0\t2024-01-01T01:00:00.000000Z
                    2\t0\t2024-01-01T01:00:00.000000Z
                    3\t0\t2024-01-01T01:00:00.000000Z
                    1\t1\t2024-01-01T02:00:00.000000Z
                    2\t0\t2024-01-01T02:00:00.000000Z
                    3\t0\t2024-01-01T02:00:00.000000Z
                    1\t0\t2024-01-01T03:00:00.000000Z
                    2\t0\t2024-01-01T03:00:00.000000Z
                    3\t1\t2024-01-01T03:00:00.000000Z
                    """;
            final String nullsExpected = """
                    ts\tk\tc\ts
                    2024-01-01T00:00:00.000000Z\t1\t1\t1.0
                    2024-01-01T00:00:00.000000Z\t2\t1\t2.0
                    2024-01-01T00:00:00.000000Z\t3\tnull\tnull
                    2024-01-01T01:00:00.000000Z\t1\tnull\tnull
                    2024-01-01T01:00:00.000000Z\t2\tnull\tnull
                    2024-01-01T01:00:00.000000Z\t3\tnull\tnull
                    2024-01-01T02:00:00.000000Z\t1\t1\t3.0
                    2024-01-01T02:00:00.000000Z\t2\tnull\tnull
                    2024-01-01T02:00:00.000000Z\t3\tnull\tnull
                    2024-01-01T03:00:00.000000Z\t1\tnull\tnull
                    2024-01-01T03:00:00.000000Z\t2\tnull\tnull
                    2024-01-01T03:00:00.000000Z\t3\t1\t4.0
                    """;
            final String prevExpected = """
                    ts\tk\tf\tl
                    2024-01-01T00:00:00.000000Z\t1\t1.0\t1.0
                    2024-01-01T00:00:00.000000Z\t2\t2.0\t2.0
                    2024-01-01T00:00:00.000000Z\t3\tnull\tnull
                    2024-01-01T01:00:00.000000Z\t1\t1.0\t1.0
                    2024-01-01T01:00:00.000000Z\t2\t2.0\t2.0
                    2024-01-01T01:00:00.000000Z\t3\tnull\tnull
                    2024-01-01T02:00:00.000000Z\t1\t3.0\t3.0
                    2024-01-01T02:00:00.000000Z\t2\t2.0\t2.0
                    2024-01-01T02:00:00.000000Z\t3\tnull\tnull
                    2024-01-01T03:00:00.000000Z\t1\t3.0\t3.0
                    2024-01-01T03:00:00.000000Z\t2\t2.0\t2.0
                    2024-01-01T03:00:00.000000Z\t3\t4.0\t4.0
                    """;
            final String linearExpected = """
                    ts\tk\ts
                    2024-01-01T00:00:00.000000Z\t1\t1.0
                    2024-01-01T00:00:00.000000Z\t2\t2.0
                    2024-01-01T00:00:00.000000Z\t3\tnull
                    2024-01-01T01:00:00.000000Z\t1\t2.0
                    2024-01-01T01:00:00.000000Z\t2\tnull
                    2024-01-01T01:00:00.000000Z\t3\tnull
                    2024-01-01T02:00:00.000000Z\t1\t3.0
                    2024-01-01T02:00:00.000000Z\t2\tnull
                    2024-01-01T02:00:00.000000Z\t3\tnull
                    2024-01-01T03:00:00.000000Z\t1\t4.0
                    2024-01-01T03:00:00.000000Z\t2\tnull
                    2024-01-01T03:00:00.000000Z\t3\t4.0
                    """;
            setProperty(PropertyKey.CAIRO_SQL_SMALL_MAP_PAGE_SIZE, 40);
            assertBatch(calendar, calendarExpected, "ts");
            // every fill runs on every small-map page size from 40 through 64 bytes
            for (int pageSize = 40; pageSize <= 64; pageSize += 4) {
                setProperty(PropertyKey.CAIRO_SQL_SMALL_MAP_PAGE_SIZE, pageSize);
                assertBatch(calendar, calendarExpected, "ts");
                assertBatchByBucket("SELECT ts, k, count() c, sum(v) s FROM t SAMPLE BY 1h FILL(NULL) ALIGN TO FIRST OBSERVATION", nullsExpected);
                assertBatchByBucket("SELECT ts, k, first(v) f, last(v) l FROM t SAMPLE BY 1h FILL(PREV, PREV(f)) ALIGN TO FIRST OBSERVATION", prevExpected);
                assertBatchByBucket("SELECT ts, k, sum(v) s FROM t SAMPLE BY 1h FILL(LINEAR)", linearExpected);
            }
        });
    }

    @Test
    public void testSampleByFillManyKeysAcrossBatchesAndFrames() throws Exception {
        assertMemoryLeak(() -> {
            createAllTypes(10_000, "DAY");
            final TableData allTypes = readTableRows("all_types");
            final int tsCol = allTypes.colIndex("ts");
            final int intCol = allTypes.colIndex("a_int");
            final int longCol = allTypes.colIndex("a_long");
            final int shortCol = allTypes.colIndex("a_short");
            final int boolCol = allTypes.colIndex("a_boolean");
            final int symCol = allTypes.colIndex("a_symbol");
            final int dblCol = allTypes.colIndex("a_double");
            final int strCol = allTypes.colIndex("a_string");
            final int vcCol = allTypes.colIndex("a_varchar");
            final IntPredicate intPos = r -> !allTypes.isNull[r][intCol] && allTypes.longVals[r][intCol] > 0;
            final String[] byBucket = {
                    "SELECT ts, a_long, sum(a_int) s, last(a_varchar) l FROM all_types SAMPLE BY 1d FILL(PREV)",
                    "SELECT ts, a_short, a_boolean, count() c, first(a_string) f FROM all_types SAMPLE BY 1h FILL(NULL)",
                    "SELECT ts, a_long, sum(a_int) s FROM (SELECT * FROM all_types WHERE a_int > 0) SAMPLE BY 1d FILL(NULL)",
                    "SELECT ts, a_symbol, sum(a_int) s FROM all_types SAMPLE BY 7m ALIGN TO FIRST OBSERVATION"
            };
            final String[] byBucketExpected = {
                    sampleBy(allTypes, null, tsCol, new int[]{longCol},
                            new SampleByAgg[]{SampleByAgg.sumInt("s", intCol), SampleByAgg.last("l", vcCol)},
                            SampleBySpecModel.calendar(1, 'd', null, null, null, null).fill(FillSpecModel.prev())),
                    sampleBy(allTypes, null, tsCol, new int[]{shortCol, boolCol},
                            new SampleByAgg[]{SampleByAgg.count("c"), SampleByAgg.first("f", strCol)},
                            SampleBySpecModel.calendar(1, 'h', null, null, null, null).fill(FillSpecModel.nulls())),
                    sampleBy(allTypes, intPos, tsCol, new int[]{longCol},
                            new SampleByAgg[]{SampleByAgg.sumInt("s", intCol)},
                            SampleBySpecModel.calendar(1, 'd', null, null, null, null).fill(FillSpecModel.nulls())),
                    sampleBy(allTypes, null, tsCol, new int[]{symCol},
                            new SampleByAgg[]{SampleByAgg.sumInt("s", intCol)},
                            SampleBySpecModel.firstObs(7, 'm'))
            };
            final String linearWithDoubleAvg = "SELECT ts, a_short, sum(a_int) s, avg(a_double) d FROM all_types SAMPLE BY 1h FILL(LINEAR)";
            final String linearExpected = sampleBy(allTypes, null, tsCol, new int[]{shortCol},
                    new SampleByAgg[]{SampleByAgg.sumInt("s", intCol), SampleByAgg.avgDouble("d", dblCol)},
                    SampleBySpecModel.calendar(1, 'h', null, null, null, null).fill(FillSpecModel.singleLinear()));
            final String unkeyedSql = "SELECT ts, sum(a_int) s, avg(a_double) d FROM all_types SAMPLE BY 1m FILL(PREV)";
            final String unkeyedExpected = sampleBy(allTypes, null, tsCol, new int[]{},
                    new SampleByAgg[]{SampleByAgg.sumInt("s", intCol), SampleByAgg.avgDouble("d", dblCol)},
                    SampleBySpecModel.calendar(1, 'm', null, null, null, null).fill(FillSpecModel.prev()));
            for (int i = 0; i < 2; i++) {
                for (int q = 0; q < byBucket.length; q++) {
                    assertBatchByBucket(byBucket[q], byBucketExpected[q]);
                }
                assertBatchByBucketClose(linearWithDoubleAvg, linearExpected, 3, 1e-12);
                assertBatchWithinNumericRule(unkeyedSql, unkeyedExpected, "ts", UnaryOperator.identity());
                sqlExecutionContext.changePageFrameSizes(100, 1_000);
            }
            sqlExecutionContext.restoreToDefaultPageFrameSizes();
        });
    }

    @Test
    public void testSampleByFillOfAZoneThatSkipsADay() throws Exception {
        assertMemoryLeak(() -> {
            // the days of Samoa began at 10:00 UTC, before and after it skipped 2011-12-30
            execute("CREATE TABLE z (k SYMBOL, v LONG, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("INSERT INTO z VALUES ('a', 1, '2011-12-28T12:00'), ('a', 5, '2012-01-01T12:00')");
            for (String[] test : new String[][]{{"PREV", "1", "1", "1"}, {"LINEAR", "2", "3", "4"}, {"NULL", "null", "null", "null"}, {"7", "7", "7", "7"}}) {
                final String fill = " FROM z SAMPLE BY 1d FILL(" + test[0] + ") ALIGN TO CALENDAR TIME ZONE 'Pacific/Apia'";
                for (String key : new String[]{"", "a\t"}) {
                    final String sql = "SELECT ts, " + (key.isEmpty() ? "" : "k, ") + "sum(v) s" + fill;
                    final String expected = "ts\t" + (key.isEmpty() ? "" : "k\t") + "s\n"
                            + "2011-12-28T10:00:00.000000Z\t" + key + "1\n"
                            + "2011-12-29T10:00:00.000000Z\t" + key + test[1] + "\n"
                            + "2011-12-30T10:00:00.000000Z\t" + key + test[2] + "\n"
                            + "2011-12-31T10:00:00.000000Z\t" + key + test[3] + "\n"
                            + "2012-01-01T10:00:00.000000Z\t" + key + "5\n";
                    assertBatch(sql, expected, "ts");
                }
            }
        });
    }

    @Test
    public void testSampleByFillOfManyRowsOnACalendarMatchesLegacy() throws Exception {
        assertMemoryLeak(() -> {
            for (String type : new String[]{"TIMESTAMP", "TIMESTAMP_NS"}) {
                for (String[] calendar : new String[][]{
                        // Samoa skipped 2011-12-30, and had a day of 25 hours on 2012-04-01
                        {"d", "2011-12-10T12:00", "TIME ZONE 'Pacific/Apia'"},
                        {"M", "1970-01-03T12:00", ""},
                        {"M", "2003-11-03T12:00", "TIME ZONE 'Europe/Berlin'"},
                        // an hour that comes twice, and one that does not come
                        {"h", "2023-10-28T00:10", "TIME ZONE 'Europe/Berlin'"},
                        {"h", "2024-03-29T00:10", "TIME ZONE 'Europe/Berlin'"},
                }) {
                    // 131 buckets of 300 keys, whose rows take more than one part of the kernel, with gaps in between
                    execute("CREATE TABLE c AS (SELECT dateadd('" + calendar[0] + "', (x / 300)::INT, '" + calendar[1] + "'::" + type + ") ts,"
                            + " (x % 300)::INT k, x v, x * 0.5 w FROM long_sequence(39_299) WHERE x * 31 % 97 > 30) TIMESTAMP(ts)");
                    final TableData c = readTableRows("c");
                    final SampleByAgg[] aggs = {
                            SampleByAgg.sumLong("a", 2),
                            SampleByAgg.maxLong("b", 2),
                            SampleByAgg.sumDouble("c", 3),
                            SampleByAgg.maxDouble("d", 3)
                    };
                    final char unitChar = calendar[0].charAt(0);
                    final String tz = calendar[2].isEmpty() ? null : calendar[2].substring(calendar[2].indexOf('\'') + 1, calendar[2].lastIndexOf('\''));
                    final FillSpecModel[] fillModels = {
                            FillSpecModel.perColumn(FillCol.prev(), FillCol.nullFill(), FillCol.prev(), FillCol.nullFill()),
                            FillSpecModel.singleLinear()
                    };
                    final String[] fills = {"PREV, NULL, PREV, NULL", "LINEAR"};
                    for (int f = 0; f < fills.length; f++) {
                        final String sql = "SELECT ts, k, sum(v) a, max(v) b, sum(w) c, max(w) d FROM c SAMPLE BY 1" + calendar[0]
                                + " FILL(" + fills[f] + ") ALIGN TO CALENDAR " + calendar[2];
                        final String expected = sampleBy(c, null, 0, new int[]{1}, aggs,
                                SampleBySpecModel.calendar(1, unitChar, tz, null, null, null).fill(fillModels[f]));
                        assertBatchByBucket(sql, expected);
                    }
                    execute("DROP TABLE c");
                }
            }
        });
    }

    @Test
    public void testSampleByFillPlan() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t (ts TIMESTAMP, s SYMBOL, a INT, d DOUBLE) TIMESTAMP(ts) PARTITION BY DAY");
            assertExplain("SELECT ts, s, sum(a) FROM t SAMPLE BY 1h FILL(PREV)", """
                    --------------------------------------------
                    | Id | Operation         | Table | Workers |
                    --------------------------------------------
                    |  0 | Fill              |       |       1 |
                    |  1 | └─Stream Group By |       |       1 |
                    |  2 |   └─Table Scan    | t     |       1 |
                    --------------------------------------------
                    
                      0 - stride: 1h
                          fill: [PREV]
                      1 - keys: [timestamp_floor_utc('1h', ts, null, '00:00', null) AS ts, s]
                          values: [sum(a)]
                    
                    Note
                      - output ordered by ts
                    """);
            assertExplain("SELECT ts, sum(a) a, avg(d) d FROM t SAMPLE BY 1h FROM '2024-01-01' TO '2024-01-02' FILL(NULL, PREV(d))", """
                    --------------------------------------------
                    | Id | Operation         | Table | Workers |
                    --------------------------------------------
                    |  0 | Fill              |       |       1 |
                    |  1 | └─Stream Group By |       |       1 |
                    |* 2 |   └─Interval Scan | t     |       1 |
                    --------------------------------------------
                    
                      0 - stride: 1h
                          fill: [NULL, PREV]
                          range: ['2024-01-01', '2024-01-02')
                      1 - keys: [timestamp_floor_utc('1h', ts, '2024-01-01'::TIMESTAMP, '00:00', null) AS ts]
                          values: [sum(a) AS a, avg(d) AS d]
                      2 - intervals: ts in [2024-01-01, 2024-01-02)
                    
                    Note
                      - output ordered by ts
                    """);
            assertExplain("SELECT ts, sum(a) a, max(a::long) b FROM t SAMPLE BY 1h TO '2024-01-02' FILL(PREV, PREV(a))", """
                    --------------------------------------------
                    | Id | Operation         | Table | Workers |
                    --------------------------------------------
                    |  0 | Fill              |       |       1 |
                    |  1 | └─Stream Group By |       |       1 |
                    |* 2 |   └─Interval Scan | t     |       1 |
                    --------------------------------------------
                    
                      0 - stride: 1h
                          fill: [PREV, PREV(a)]
                          range: [-inf, '2024-01-02')
                      1 - keys: [timestamp_floor_utc('1h', ts, null, '00:00', null) AS ts]
                          values: [sum(a) AS a, max(a::LONG) AS b]
                      2 - intervals: ts in [-inf, 2024-01-02)
                    
                    Note
                      - output ordered by ts
                    """);
            assertExplain("SELECT ts, s, sum(a) FROM t SAMPLE BY 1h FILL(NULL) ALIGN TO FIRST OBSERVATION", """
                    -----------------------------------------
                    | Id | Operation      | Table | Workers |
                    -----------------------------------------
                    |  0 | Fill           |       |       1 |
                    |  1 | └─Sample By    |       |       1 |
                    |  2 |   └─Table Scan | t     |       1 |
                    -----------------------------------------
                    
                      0 - stride: 1h
                          fill: [NULL]
                      1 - stride: 1h
                          keys: [ts, s]
                          values: [sum(a)]
                          align: first observation
                    
                    Note
                      - output ordered by ts
                    """);
            assertExplain("SELECT ts, s, sum(a) FROM (SELECT * FROM t WHERE a > 1) SAMPLE BY 1d FROM '2024-01-01' ALIGN TO CALENDAR TIME ZONE 'Europe/Berlin' WITH OFFSET '01:00'", """
                    ------------------------------------------
                    | Id | Operation       | Table | Workers |
                    ------------------------------------------
                    |  0 | Sample By       |       |       1 |
                    |* 1 | └─Interval Scan | t     |       1 |
                    ------------------------------------------
                    
                      0 - stride: 1d
                          keys: [ts, s]
                          values: [sum(a)]
                          align: calendar
                          timezone: 'Europe/Berlin'
                          offset: '01:00'
                          range: ['2024-01-01', +inf)
                      1 - intervals: ts in [2023-12-31T23:00:00Z, +inf)
                          filter: a > 1
                          read after filter: ts, s
                    
                    Note
                      - output ordered by ts
                    """);
            assertExplain("SELECT ts, sum(a), avg(d) FROM t SAMPLE BY 1h FILL(PREV, LINEAR)", """
                    -----------------------------------------
                    | Id | Operation      | Table | Workers |
                    -----------------------------------------
                    |  0 | Fill           |       |       1 |
                    |  1 | └─Sample By    |       |       1 |
                    |  2 |   └─Table Scan | t     |       1 |
                    -----------------------------------------
                    
                      0 - fill: [PREV, LINEAR]
                      1 - stride: 1h
                          keys: [ts]
                          values: [sum(a), avg(d)]
                          align: calendar
                          offset: '00:00'
                    
                    Note
                      - output ordered by ts
                    """);
        });
    }

    @Test
    public void testSampleByFillReleasesConsumedChunks() throws Exception {
        assertMemoryLeak(() -> {
            setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 64L << 20);
            for (String fields : new String[]{"", "k,"}) {
                // with a key, a FILL gives back 256 KB of rows at a time, here of 20 bytes each
                final int rowCount = fields.isEmpty() ? 24_576 : 98_304;
                // Generate the rows directly with a proven ascending timestamp sequence so TimeOrder needs no sort
                // and query memory measures FILL retention independently of table read buffers.
                final String gaps = "(select generate_series::long / 2 x, case when generate_series::long in (4, 6) then 1 else 0 end k,"
                        + " generate_series ts from generate_series(2::timestamp, " + (2 * rowCount) + "::timestamp, 2L)) timestamp(ts)";
                for (String mode : new String[]{"prev", "linear"}) {
                    // without a key, a FILL needs the last bucket and the next one alone
                    final boolean streams = fields.isEmpty();
                    final String sql = "select ts," + fields + "sum(x) s from " + gaps + (streams ? " where test_latched_counter()" : "")
                            + " sample by 1U fill(" + mode + ") align to first observation";
                    if (streams) {
                        assertBatch(sql, expectedConsumedChunksUnkeyed(rowCount), "ts");
                    } else {
                        assertBatchByBucket(sql, expectedConsumedChunksKeyed(rowCount, "linear".equals(mode)));
                    }
                    if (streams) {
                        TestLatchedCounterFunctionFactory.reset(null);
                    }
                    final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
                    sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
                    try (RecordCursorFactory factory = select(sql); RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                        Assert.assertTrue(cursor.hasNext());
                        if (streams) {
                            // A streaming FILL emits its first bucket before it consumes the whole input.
                            final int rowsRead = TestLatchedCounterFunctionFactory.getCount();
                            Assert.assertTrue("rows read before first bucket: " + rowsRead, rowsRead > 0 && rowsRead < rowCount);
                        }
                        final MemoryTracker tracker = sqlExecutionContext.getMemoryTracker();
                        final int halfway = fields.isEmpty() ? rowCount : 2 * rowCount;
                        int n = 1;
                        // a streaming FILL starts with a small batch, after which every buffer grows to a full one
                        for (; streams && n < halfway / 3; n++) {
                            Assert.assertTrue(cursor.hasNext());
                        }
                        final long initial = tracker.getUsed();
                        for (; n < halfway; n++) {
                            Assert.assertTrue(cursor.hasNext());
                        }
                        if (streams) {
                            Assert.assertTrue("FILL held its rows [initial=" + initial + ", now=" + tracker.getUsed() + ']',
                                    tracker.getUsed() < initial + 32 * 1024);
                        } else {
                            Assert.assertTrue("FILL retained occupied buckets [initial=" + initial + ", now=" + tracker.getUsed() + ']',
                                    tracker.getUsed() + 512 * 1024 < initial);
                        }
                    } finally {
                        sqlExecutionContext.setQueryEngine(previousEngine);
                    }
                }
            }
        });
    }

    @Test
    public void testSampleByFillTimeZoneAndDst() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE d (ts TIMESTAMP, s SYMBOL, v INT) TIMESTAMP(ts) PARTITION BY DAY");
            execute("INSERT INTO d VALUES ('2024-03-29T23:00:00.000000Z', 'x', 10), ('2024-03-31T22:00:00.000000Z', 'x', 30)");
            // Berlin moves to summer time on 2024-03-31, so that local day lasts 23 hours
            assertBatch("SELECT ts, sum(v) v FROM d SAMPLE BY 1d FILL(PREV) ALIGN TO CALENDAR TIME ZONE 'Europe/Berlin'", """
                    ts\tv
                    2024-03-29T23:00:00.000000Z\t10
                    2024-03-30T23:00:00.000000Z\t10
                    2024-03-31T22:00:00.000000Z\t30
                    """, "ts");
            execute("""
                    INSERT INTO d SELECT timestamp_sequence('2024-03-30T18:00:00Z', 1_800_000_000), rnd_symbol('x', 'y', NULL), rnd_int(-100, 100, 0)
                    FROM long_sequence(40)
                    """);
            execute("""
                    INSERT INTO d SELECT timestamp_sequence('2024-10-26T20:00:00Z', 2_700_000_000), rnd_symbol('x', 'y', NULL), rnd_int(-100, 100, 0)
                    FROM long_sequence(20)
                    """);
            final TableData d = readTableRows("d");
            final SampleByAgg[] keyedAggs = {SampleByAgg.sumInt("v", 2), SampleByAgg.count("c")};
            final SampleByAgg[] sumOnly = {SampleByAgg.sumInt("v", 2)};
            final IntPredicate gtNeg50 = r -> !d.isNull[r][2] && d.longVals[r][2] > -50;
            final String[][] aligns = {
                    {"ALIGN TO CALENDAR TIME ZONE 'Europe/Berlin'", "Europe/Berlin", null},
                    {"ALIGN TO CALENDAR TIME ZONE 'Europe/Berlin' WITH OFFSET '00:30'", "Europe/Berlin", "00:30"},
                    {"ALIGN TO CALENDAR TIME ZONE 'America/New_York' WITH OFFSET '-01:00'", "America/New_York", "-01:00"},
                    {"ALIGN TO CALENDAR TIME ZONE '+03:00'", "+03:00", null},
                    {"ALIGN TO CALENDAR WITH OFFSET '02:15'", null, "02:15"}
            };
            final String[] strides = {"1h", "90m", "1d", "1w"};
            final long[] strideVals = {1, 90, 1, 1};
            final char[] strideUnits = {'h', 'm', 'd', 'w'};
            final String[] fillClauses = {"FILL(PREV)", "FILL(NULL)", "FILL(LINEAR)", ""};
            final FillSpecModel[] fillModels = {FillSpecModel.prev(), FillSpecModel.nulls(), FillSpecModel.singleLinear(), FillSpecModel.none()};
            for (String[] align : aligns) {
                for (int s = 0; s < strides.length; s++) {
                    for (int f = 0; f < fillClauses.length; f++) {
                        final SampleBySpecModel spec = SampleBySpecModel.calendar(strideVals[s], strideUnits[s], align[1], align[2], null, null).fill(fillModels[f]);
                        assertBatchByBucket("SELECT ts, s, sum(v) v, count() c FROM d SAMPLE BY " + strides[s] + " " + fillClauses[f] + " " + align[0],
                                sampleBy(d, null, 0, new int[]{1}, keyedAggs, spec));
                        assertBatch("SELECT ts, sum(v) v FROM (SELECT * FROM d WHERE v > -50) SAMPLE BY " + strides[s] + " " + fillClauses[f] + " " + align[0],
                                sampleBy(d, gtNeg50, 0, new int[]{}, sumOnly, spec), "ts");
                    }
                    final SampleBySpecModel boundedPrev = SampleBySpecModel.calendar(strideVals[s], strideUnits[s], align[1], align[2], "2024-03-30T12:00", "2024-04-02").fill(FillSpecModel.prev());
                    assertBatchByBucket("SELECT ts, s, sum(v) v FROM d SAMPLE BY " + strides[s] + " FROM '2024-03-30T12:00' TO '2024-04-02' FILL(PREV) " + align[0],
                            sampleBy(d, null, 0, new int[]{1}, sumOnly, boundedPrev));
                    final SampleBySpecModel boundedNull = SampleBySpecModel.calendar(strideVals[s], strideUnits[s], align[1], align[2], "2024-03-30T12:00", "2024-04-02").fill(FillSpecModel.nulls());
                    assertBatchByBucket("SELECT ts, s, sum(v) v FROM (SELECT * FROM d WHERE v > -50) SAMPLE BY " + strides[s] + " FROM '2024-03-30T12:00' TO '2024-04-02' FILL(NULL) " + align[0],
                            sampleBy(d, gtNeg50, 0, new int[]{1}, sumOnly, boundedNull));
                }
            }
        });
    }

    @Test
    public void testSampleByFillValuesTakeTheColumnType() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t (ts TIMESTAMP, k SYMBOL, x DOUBLE, arr DOUBLE[], c CHAR) TIMESTAMP(ts) PARTITION BY DAY");
            execute("""
                    INSERT INTO t VALUES
                    ('2024-01-01T00:00:00.000000Z', 'a', 1.0, ARRAY[1.0, 2.0], 'p'),
                    ('2024-01-01T03:00:00.000000Z', 'b', 2.0, ARRAY[3.0], 'q'),
                    ('2024-01-01T04:00:00.000000Z', 'a', 4.0, NULL, NULL)
                    """);
            // a string fills an array column as the array it spells
            final String fill9 = """
                    ts\ta
                    2024-01-01T00:00:00.000000Z\t[1.0,2.0]
                    2024-01-01T01:00:00.000000Z\t[9.0]
                    2024-01-01T02:00:00.000000Z\t[9.0]
                    2024-01-01T03:00:00.000000Z\t[3.0]
                    2024-01-01T04:00:00.000000Z\tnull
                    """;
            final String keyedFill9 = """
                    ts\tk\ta
                    2024-01-01T00:00:00.000000Z\ta\t[1.0,2.0]
                    2024-01-01T00:00:00.000000Z\tb\t[9.0]
                    2024-01-01T01:00:00.000000Z\ta\t[9.0]
                    2024-01-01T01:00:00.000000Z\tb\t[9.0]
                    2024-01-01T02:00:00.000000Z\ta\t[9.0]
                    2024-01-01T02:00:00.000000Z\tb\t[9.0]
                    2024-01-01T03:00:00.000000Z\ta\t[9.0]
                    2024-01-01T03:00:00.000000Z\tb\t[3.0]
                    2024-01-01T04:00:00.000000Z\ta\tnull
                    2024-01-01T04:00:00.000000Z\tb\t[9.0]
                    """;
            assertBatch("SELECT ts, array_elem_sum(arr) a FROM t SAMPLE BY 1h FILL('{9.0}')", fill9, "ts");
            assertBatch("DECLARE @fill := '{9.0}' SELECT ts, array_elem_sum(arr) a FROM t SAMPLE BY 1h FILL(@fill)", fill9, "ts");
            assertBatch("SELECT ts, array_elem_sum(arr) a FROM t SAMPLE BY 1h FILL(ARRAY[9.0, 8.0])", """
                    ts\ta
                    2024-01-01T00:00:00.000000Z\t[1.0,2.0]
                    2024-01-01T01:00:00.000000Z\t[9.0,8.0]
                    2024-01-01T02:00:00.000000Z\t[9.0,8.0]
                    2024-01-01T03:00:00.000000Z\t[3.0]
                    2024-01-01T04:00:00.000000Z\tnull
                    """, "ts");
            assertBatch("SELECT ts, array_elem_sum(arr) a, sum(x) s FROM t SAMPLE BY 1h FILL('{9.0}', 0) ALIGN TO FIRST OBSERVATION", """
                    ts\ta\ts
                    2024-01-01T00:00:00.000000Z\t[1.0,2.0]\t1.0
                    2024-01-01T01:00:00.000000Z\t[9.0]\t0.0
                    2024-01-01T02:00:00.000000Z\t[9.0]\t0.0
                    2024-01-01T03:00:00.000000Z\t[3.0]\t2.0
                    2024-01-01T04:00:00.000000Z\tnull\t4.0
                    """, "ts");
            assertBatchByBucket("SELECT ts, k, array_elem_sum(arr) a FROM t SAMPLE BY 1h FILL('{9.0}') ALIGN TO FIRST OBSERVATION", keyedFill9);
            assertBatch("SELECT ts, sum(x) s, array_elem_sum(arr) a FROM t SAMPLE BY 1h FILL(LINEAR, '{7.5,6.5}')", """
                    ts\ts\ta
                    2024-01-01T00:00:00.000000Z\t1.0\t[1.0,2.0]
                    2024-01-01T01:00:00.000000Z\t1.3333333333333333\t[7.5,6.5]
                    2024-01-01T02:00:00.000000Z\t1.6666666666666667\t[7.5,6.5]
                    2024-01-01T03:00:00.000000Z\t2.0\t[3.0]
                    2024-01-01T04:00:00.000000Z\t4.0\tnull
                    """, "ts");
            assertBatch("SELECT ts, array_elem_sum(arr) a FROM t SAMPLE BY 90m FROM '2023-12-31T22:00' TO '2024-01-01T07:00' FILL('{9.0}')", """
                    ts\ta
                    2023-12-31T22:00:00.000000Z\t[9.0]
                    2023-12-31T23:30:00.000000Z\t[1.0,2.0]
                    2024-01-01T01:00:00.000000Z\t[9.0]
                    2024-01-01T02:30:00.000000Z\t[3.0]
                    2024-01-01T04:00:00.000000Z\tnull
                    2024-01-01T05:30:00.000000Z\t[9.0]
                    """, "ts");
            assertBatch("SELECT ts, array_elem_sum(arr) a FROM t SAMPLE BY 1h FILL('{9.0')", """
                    ts\ta
                    2024-01-01T00:00:00.000000Z\t[1.0,2.0]
                    2024-01-01T01:00:00.000000Z\tnull
                    2024-01-01T02:00:00.000000Z\tnull
                    2024-01-01T03:00:00.000000Z\t[3.0]
                    2024-01-01T04:00:00.000000Z\tnull
                    """, "ts");
            // a string fills other types through its getters
            assertBatch("SELECT ts, sum(x) s, first(ts) f, max(x) m, first(c) c, last(k::VARCHAR) v FROM t SAMPLE BY 1h FILL('2.5', '2020-01-01T00:00:00.000000Z', 7.5, 'z', 'w')", """
                    ts\ts\tf\tm\tc\tv
                    2024-01-01T00:00:00.000000Z\t1.0\t2024-01-01T00:00:00.000000Z\t1.0\tp\ta
                    2024-01-01T01:00:00.000000Z\t2.5\t2020-01-01T00:00:00.000000Z\t7.5\tz\tw
                    2024-01-01T02:00:00.000000Z\t2.5\t2020-01-01T00:00:00.000000Z\t7.5\tz\tw
                    2024-01-01T03:00:00.000000Z\t2.0\t2024-01-01T03:00:00.000000Z\t2.0\tq\tb
                    2024-01-01T04:00:00.000000Z\t4.0\t2024-01-01T04:00:00.000000Z\t4.0\t\ta
                    """, "ts");
            assertBatchByBucket("SELECT ts, k, array_elem_sum(arr) a FROM t SAMPLE BY 1h FILL('{9.0}')", keyedFill9);
            // legacy fills with the VARCHAR, which it cannot read as an array: UnsupportedOperationException
            final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            try {
                assertException("SELECT ts, array_elem_sum(arr) a FROM t SAMPLE BY 1h FILL('{9.0}'::VARCHAR)", 65,
                        "fill value of type VARCHAR cannot fill column of type DOUBLE[]");
                assertException("SELECT ts, sum(x) s, array_elem_sum(arr) a FROM t SAMPLE BY 1h FILL(LINEAR, '{9.0}'::VARCHAR)", 83,
                        "fill value of type VARCHAR cannot fill column of type DOUBLE[]");
            } finally {
                sqlExecutionContext.setQueryEngine(previousEngine);
            }
        });
    }

    @Test
    public void testSampleByFillWithoutTimestamp() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE tab (ts TIMESTAMP, k INT, v DOUBLE) TIMESTAMP(ts) PARTITION BY DAY");
            execute("INSERT INTO tab VALUES ('2024-01-01T00:00:00Z', 0, 1.0), ('2024-01-01T02:00:00Z', 1, 2.0), ('2024-01-01T03:00:00Z', 0, 5.0)");
            // key 0 interpolates 1 + 4/3 and 1 + 8/3 between its rows; key 1, of one row, fills NULL
            assertBatch("SELECT k, sum(v) s FROM tab SAMPLE BY 1h FILL(LINEAR)", """
                    k\ts
                    0\t1.0
                    1\tnull
                    0\t2.3333333333333335
                    1\tnull
                    0\t3.6666666666666665
                    1\t2.0
                    0\t5.0
                    1\tnull
                    """, null);
            execute("INSERT INTO tab VALUES ('2024-01-01T06:30:00Z', 1, 8.0)");
            final TableData tab = readTableRows("tab");
            final SampleByAgg[] sumS = {SampleByAgg.sumDouble("s", 2)};
            final SampleByAgg[] sumAvg = {SampleByAgg.sumDouble("s", 2), SampleByAgg.avgDouble("a", 2)};
            final SampleByAgg[] sumAvgCnt = {SampleByAgg.sumDouble("s", 2), SampleByAgg.avgDouble("a", 2), SampleByAgg.count("c")};
            assertBatch("SELECT k, sum(v) s FROM tab SAMPLE BY 1h FILL(LINEAR)",
                    dropFirstColumn(sampleBy(tab, null, 0, new int[]{1}, sumS, SampleBySpecModel.calendar(1, 'h', null, null, null, null).fill(FillSpecModel.singleLinear()))), null);
            assertBatch("SELECT sum(v) s FROM tab SAMPLE BY 1h FILL(LINEAR)",
                    dropFirstColumn(sampleBy(tab, null, 0, new int[]{}, sumS, SampleBySpecModel.calendar(1, 'h', null, null, null, null).fill(FillSpecModel.singleLinear()))), null);
            assertBatch("SELECT sum(v) s, avg(v) a FROM tab SAMPLE BY 1h FILL(PREV, LINEAR)",
                    dropFirstColumn(sampleBy(tab, null, 0, new int[]{}, sumAvg, SampleBySpecModel.calendar(1, 'h', null, null, null, null).fill(FillSpecModel.perColumn(FillCol.prev(), FillCol.linear())))), null);
            assertBatch("SELECT sum(v) s, avg(v) a, count() c FROM tab SAMPLE BY 45m FILL(LINEAR, 9, NULL) ALIGN TO FIRST OBSERVATION",
                    dropFirstColumn(sampleBy(tab, null, 0, new int[]{}, sumAvgCnt, SampleBySpecModel.firstObs(45, 'm').fill(FillSpecModel.perColumn(FillCol.linear(), FillCol.constant("9.0"), FillCol.nullFill())))), null);
            assertBatch("SELECT k, sum(v) ts FROM tab SAMPLE BY 1h FILL(LINEAR)",
                    dropFirstColumn(sampleBy(tab, null, 0, new int[]{1}, new SampleByAgg[]{SampleByAgg.sumDouble("ts", 2)}, SampleBySpecModel.calendar(1, 'h', null, null, null, null).fill(FillSpecModel.singleLinear()))), null);
            assertBatch("SELECT k, sum(v) bucket FROM tab SAMPLE BY 1d FILL(LINEAR) ALIGN TO CALENDAR TIME ZONE 'Europe/Berlin'",
                    dropFirstColumn(sampleBy(tab, null, 0, new int[]{1}, new SampleByAgg[]{SampleByAgg.sumDouble("bucket", 2)}, SampleBySpecModel.calendar(1, 'd', "Europe/Berlin", null, null, null).fill(FillSpecModel.singleLinear()))), null);
            assertBatch("SELECT * FROM (SELECT k, avg(v) a FROM tab SAMPLE BY 2h FILL(LINEAR) ALIGN TO FIRST OBSERVATION) WHERE a > 2", """
                    k\ta
                    0\t5.0
                    0\t9.0
                    1\t5.0
                    0\t13.0
                    1\t8.0
                    """, null);
            assertBatch("SELECT k, avg(v) a FROM tab SAMPLE BY 1h FILL(LINEAR) ORDER BY a DESC, k LIMIT 4", """
                    k\ta
                    0\t9.0
                    1\t8.0
                    0\t7.666666666666667
                    1\t6.5
                    """, null);
            assertBatchFails("SELECT k, first(k::char) c FROM tab SAMPLE BY 1h FILL(LINEAR)", "[10] Unsupported interpolation type: CHAR");
            assertExplain("SELECT k, sum(v) s FROM tab SAMPLE BY 1h FILL(LINEAR)", """
                    -----------------------------------------
                    | Id | Operation      | Table | Workers |
                    -----------------------------------------
                    |  0 | Fill           |       |       1 |
                    |  1 | └─Sample By    |       |       1 |
                    |  2 |   └─Table Scan | tab   |       1 |
                    -----------------------------------------
                    
                      0 - fill: [LINEAR]
                      1 - stride: 1h
                          keys: [k]
                          values: [sum(v) AS s]
                          align: calendar
                          offset: '00:00'
                    """);
        });
    }

    @Test
    public void testSampleByFindsItsFirstObservationWithoutThePeriodicWake() throws Exception {
        // the drivers of a parallel SAMPLE BY find the first observation at about the same time. The one that finds it wakes
        // those that wait for it, also one that begins to wait at that moment: a lost wake, which came in a few of these
        // executions, leaves the query to the periodic wake
        final long wakeInterval = TimeUnit.SECONDS.toMillis(10);
        setProperty(PropertyKey.GRIFFIN_QUERY_CONTINUATION_WAKE_INTERVAL, wakeInterval);
        runParallel(8, (engine, compiler, context) -> {
            engine.execute("CREATE TABLE prep AS (SELECT x v, timestamp_sequence('2024-01-01', 100_000) ts FROM long_sequence(200_000))"
                    + " TIMESTAMP(ts) PARTITION BY HOUR BYPASS WAL", context);
            final String sql = "SELECT ts, first(v) f, last(v) l FROM prep SAMPLE BY 1h ALIGN TO FIRST OBSERVATION";
            assertPlanLine(compiler, context, sql, "Sample By", 8);
            assertBatchParallel(compiler, context, sql, """
                    ts\tf\tl
                    2024-01-01T00:00:00.000000Z\t1\t36000
                    2024-01-01T01:00:00.000000Z\t36001\t72000
                    2024-01-01T02:00:00.000000Z\t72001\t108000
                    2024-01-01T03:00:00.000000Z\t108001\t144000
                    2024-01-01T04:00:00.000000Z\t144001\t180000
                    2024-01-01T05:00:00.000000Z\t180001\t200000
                    """);
            final QueryEngine previousEngine = context.getQueryEngine();
            context.setQueryEngine(QueryEngine.BATCH);
            try (RecordCursorFactory factory = compiler.compile(sql, context).getRecordCursorFactory()) {
                for (int i = 0; i < 2_000; i++) {
                    final long start = System.nanoTime();
                    try (RecordCursor cursor = factory.getCursor(context)) {
                        int buckets = 0;
                        while (cursor.hasNext()) {
                            buckets++;
                        }
                        Assert.assertEquals(6, buckets);
                    }
                    final long millis = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - start);
                    Assert.assertTrue("execution " + i + " took " + millis + " ms", millis < wakeInterval);
                }
            } finally {
                context.setQueryEngine(previousEngine);
            }
        });
    }

    @Test
    public void testSampleByFindsTheFirstObservationOfParquetRowsUnderALimit() throws Exception {
        // the drivers of a parallel SAMPLE BY find the first observation behind their filter, in decode windows of the
        // Parquet frame under the query's memory limit, and anchor their grids where legacy anchors its one
        setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 64L << 20);
        runParallel(4, (engine, compiler, context) -> {
            engine.execute("CREATE TABLE prep (v LONG, s VARCHAR, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL", context);
            engine.execute("INSERT INTO prep SELECT x, rpad(x::VARCHAR, 64, 'v'), timestamp_sequence('2024-01-01', 500_000)"
                    + " FROM long_sequence(100_000)", context);
            engine.execute("INSERT INTO prep VALUES (100_001, 'last', '2024-01-02T12:00:00')", context);
            engine.execute("ALTER TABLE prep CONVERT PARTITION TO PARQUET WHERE ts < '2024-01-02'", context);
            // the filter keeps the second half of the rows, so the first windows have no observation
            final String sql = "SELECT ts, count() c, sum(v) t FROM prep WHERE v > 50_000 SAMPLE BY 1h ALIGN TO FIRST OBSERVATION";
            assertPlanLine(compiler, context, sql, "Sample By", 4);
            final StringSink expected = new StringSink();
            expected.put("ts\tc\tt\n");
            final long anchor = MicrosTimestampDriver.floor("2024-01-01") + 50_000L * 500_000L;
            for (int b = 0; b < 7; b++) {
                final long lo = 50_001L + b * 7_200L;
                final long hi = Math.min(100_000L, lo + 7_199L);
                final long cnt = hi - lo + 1;
                final long sum = (lo + hi) * cnt / 2;
                MicrosTimestampDriver.INSTANCE.append(expected, anchor + b * 3_600_000_000L);
                expected.put('\t').put(cnt).put('\t').put(sum).put('\n');
            }
            MicrosTimestampDriver.INSTANCE.append(expected, anchor + 29L * 3_600_000_000L);
            expected.put("\t1\t100001\n");
            assertBatchParallel(compiler, context, sql, expected.toString());
        });
    }

    @Test
    public void testSampleByFreesWhatItOwnsOnCompileFailures() throws Exception {
        setProperty(PropertyKey.DEV_MODE_ENABLED, "true");
        assertMemoryLeak(() -> {
            execute("CREATE TABLE s AS (SELECT x, ('k' || (x % 3))::symbol k, timestamp_sequence('2024-01-01', 600_000_000) ts FROM long_sequence(100)) TIMESTAMP(ts) PARTITION BY DAY");
            final TableData s = readTableRows("s");
            final SampleByAgg[] aggs = {SampleByAgg.sumLong("s", 0), SampleByAgg.count("c")};
            final String[] fills = {"", " FILL(PREV)", " FILL(NULL)", " FILL(LINEAR)", " FILL(7)"};
            final FillSpecModel[] fillModels = {
                    FillSpecModel.none(),
                    FillSpecModel.prev(),
                    FillSpecModel.nulls(),
                    FillSpecModel.singleLinear(),
                    FillSpecModel.perColumn(FillCol.constant("7"), FillCol.constant("7"))
            };
            for (int f = 0; f < fills.length; f++) {
                final String sql = "SELECT ts, k, sum(CASE WHEN test_fault() THEN x END) s, count() c FROM s SAMPLE BY 1h" + fills[f];
                final String expected = sampleBy(s, null, 2, new int[]{1}, aggs,
                        SampleBySpecModel.calendar(1, 'h', null, null, null, null).fill(fillModels[f]));
                final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
                sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
                try {
                    int failures = 0;
                    for (int compiles = 0; ; compiles++) {
                        TestFaultFunctionFactory.armToFailAfterCompiles(compiles);
                        try (RecordCursorFactory factory = select(sql)) {
                            TestFaultFunctionFactory.disarm();
                            TestUtils.assertEquals(sortedBuckets(expected), sortedBuckets(print(factory)));
                            break;
                        } catch (SqlException e) {
                            TestUtils.assertContains(e.getFlyweightMessage(), "test_fault: injected compile failure");
                            failures++;
                        }
                    }
                    Assert.assertTrue(sql, failures > 0);
                } finally {
                    TestFaultFunctionFactory.disarm();
                    sqlExecutionContext.setQueryEngine(previousEngine);
                }
            }
        });
    }

    @Test
    public void testSampleByFromWithAnOffsetMatchesLegacy() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE sp (ts TIMESTAMP, s SYMBOL, v INT) TIMESTAMP(ts) PARTITION BY DAY");
            execute("INSERT INTO sp VALUES ('2024-03-30T22:10:00.000000Z', 'x', 1), ('2024-03-30T22:40:00.000000Z', 'y', 2), ('2024-03-31T03:00:00.000000Z', 'x', 4)");
            // the rows between FROM and the start of its bucket, FROM and the offset, are in that bucket
            assertBatch("SELECT ts, sum(v) v FROM (SELECT * FROM sp) TIMESTAMP(ts) SAMPLE BY 2h FROM '2024-03-30T22:00:00' ALIGN TO CALENDAR WITH OFFSET '00:30'", """
                    ts\tv
                    2024-03-30T22:30:00.000000Z\t3
                    2024-03-31T02:30:00.000000Z\t4
                    """, "ts");
            execute("TRUNCATE TABLE sp");
            execute("CREATE TABLE sn (ts TIMESTAMP_NS, s SYMBOL, v INT) TIMESTAMP(ts) PARTITION BY DAY");
            insertSampleByFromRows(sqlExecutionContext);
            final TableData sp = readTableRows("sp");
            final TableData sn = readTableRows("sn");
            final SampleByAgg[] unkeyedAggs = {SampleByAgg.sumInt("v", 2), SampleByAgg.count("c")};
            final SampleByAgg[] keyedAggs = {SampleByAgg.sumInt("v", 2)};
            for (int t = 0; t < 2; t++) {
                final String table = t == 0 ? "sp" : "sn";
                final TableData data = t == 0 ? sp : sn;
                for (String sql : sampleByFromQueries(table)) {
                    final SampleBySpecModel specUnkeyed = parseSampleByFromSpec(sql, 2);
                    final SampleBySpecModel specKeyed = parseSampleByFromSpec(sql, 1);
                    assertBatch("SELECT ts, sum(v) v, count() c" + sql,
                            sampleBy(data, null, 0, new int[]{}, unkeyedAggs, specUnkeyed), "ts");
                    assertBatchByBucket("SELECT ts, s, sum(v) v" + sql,
                            sampleBy(data, null, 0, new int[]{1}, keyedAggs, specKeyed));
                }
            }
        });
    }

    @Test
    public void testSampleByFromWithAnOffsetMatchesLegacyInParallel() throws Exception {
        for (int workers : new int[]{1, 4}) {
            runParallel(workers, (engine, compiler, context) -> {
                engine.execute("CREATE TABLE sp (ts TIMESTAMP, s SYMBOL, v INT) TIMESTAMP(ts) PARTITION BY HOUR", context);
                engine.execute("CREATE TABLE sn (ts TIMESTAMP_NS, s SYMBOL, v INT) TIMESTAMP(ts) PARTITION BY HOUR", context);
                insertSampleByFromRows(context);
                final TableData sp = readTableRows(compiler, context, "sp");
                final TableData sn = readTableRows(compiler, context, "sn");
                final SampleByAgg[] unkeyedAggs = {SampleByAgg.sumInt("v", 2), SampleByAgg.count("c")};
                final SampleByAgg[] keyedAggs = {SampleByAgg.sumInt("v", 2)};
                for (int t = 0; t < 2; t++) {
                    final String table = t == 0 ? "sp" : "sn";
                    final TableData data = t == 0 ? sp : sn;
                    for (String sql : sampleByFromQueries(table)) {
                        final SampleBySpecModel specUnkeyed = parseSampleByFromSpec(sql, 2);
                        final SampleBySpecModel specKeyed = parseSampleByFromSpec(sql, 1);
                        assertBatchParallel(compiler, context, "SELECT ts, sum(v) v, count() c" + sql,
                                sampleBy(data, null, 0, new int[]{}, unkeyedAggs, specUnkeyed));
                        assertBatchParallel(compiler, context, "SELECT * FROM (SELECT ts, s, sum(v) v" + sql + ") ORDER BY ts, s",
                                sortSampleByTsAndSym(sampleBy(data, null, 0, new int[]{1}, keyedAggs, specKeyed)));
                    }
                }
                if (workers > 1) {
                    assertPlanLine(compiler, context, "SELECT ts, sum(v) v FROM (SELECT * FROM sp) SAMPLE BY 2h FROM '2024-03-30T22:00:00' "
                            + "ALIGN TO CALENDAR WITH OFFSET '00:30'", "Sample By", workers);
                }
                engine.execute("DROP TABLE sp", context);
                engine.execute("DROP TABLE sn", context);
            });
        }
    }

    @Test
    public void testSampleByHaversineBoundariesAndGaps() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE trips (ts TIMESTAMP, id SYMBOL, lon DOUBLE) TIMESTAMP(ts) PARTITION BY DAY");
            execute("INSERT INTO trips VALUES ('2024-01-01T00:30', 'a', 0), ('2024-01-01T02:30', 'a', 2), ('2024-01-01T04:00', 'b', 8)");
            assertBatchFails("SELECT ts, first(id::string) FROM trips SAMPLE BY 1h FILL(LINEAR)",
                    "support for LINEAR fill is not yet implemented");
            final String sql = "SELECT ts, id, round(h,3) h FROM (SELECT ts, id, haversine_dist_deg(0.0, lon, ts) h FROM trips SAMPLE BY 1h FILL(LINEAR)) ORDER BY ts, id";
            final String expected = """
                    ts\tid\th
                    2024-01-01T00:00:00.000000Z\ta\t55.598
                    2024-01-01T00:00:00.000000Z\tb\t0.0
                    2024-01-01T01:00:00.000000Z\ta\t111.196
                    2024-01-01T01:00:00.000000Z\tb\t0.0
                    2024-01-01T02:00:00.000000Z\ta\t55.598
                    2024-01-01T02:00:00.000000Z\tb\t0.0
                    2024-01-01T03:00:00.000000Z\ta\t111.196
                    2024-01-01T03:00:00.000000Z\tb\t0.0
                    2024-01-01T04:00:00.000000Z\ta\t111.196
                    2024-01-01T04:00:00.000000Z\tb\t0.0
                    """;
            assertBatch(sql, expected, "ts");
        });
    }

    @Test
    public void testSampleByHaversineOfManyKeysMatchesLegacy() throws Exception {
        assertMemoryLeak(() -> {
            // every key has a row in each of the 100 hours, more rows than the kernel orders at once
            execute("CREATE TABLE trips AS (SELECT timestamp_sequence('2024-01-01', 3_600_000) ts, x % 1_000 id, " +
                    "(x * 7 % 90)::DOUBLE lat, (x * 13 % 180)::DOUBLE lon FROM long_sequence(100_000)) TIMESTAMP(ts) PARTITION BY DAY");
            final String expected = expectedHaversineManyKeys();
            assertBatchByBucket("SELECT ts, id, round(h, 3) h FROM (" +
                    "SELECT ts, id, haversine_dist_deg(lat, lon, ts) h FROM trips SAMPLE BY 1h FILL(LINEAR))", expected);
        });
    }

    @Test
    public void testSampleByKeepsItsGridAfterABucketBeforeTheFirstNanosecond() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE n AS (SELECT x::INT v FROM long_sequence(40))");
            // the smallest timestamp is on 1677-09-21, whose midnight is none
            final String rows = "((SELECT (-9_223_372_036_854_775_807L + v * 20_000_000_000_000)::TIMESTAMP_NS ts, v FROM n ORDER BY ts) TIMESTAMP(ts))";
            final TableData nData = buildMinNanoTableData();
            final SampleByAgg[] sumV = {SampleByAgg.sumInt("v", 1)};
            final String[] strides = {"1h", "7h", "1d", "3d", "1w", "1M", "1y"};
            final long[] strideVals = {1, 7, 1, 3, 1, 1, 1};
            final char[] strideUnits = {'h', 'h', 'd', 'd', 'w', 'M', 'y'};
            final String[][] aligns = {
                    {"", null, null},
                    {"ALIGN TO CALENDAR WITH OFFSET '05:00'", null, "05:00"},
                    {"ALIGN TO CALENDAR TIME ZONE '+03:00'", "+03:00", null},
                    {"ALIGN TO CALENDAR TIME ZONE 'Europe/Berlin'", "Europe/Berlin", null},
                    {"ALIGN TO FIRST OBSERVATION", null, null}
            };
            for (int s = 0; s < strides.length; s++) {
                for (int a = 0; a < aligns.length; a++) {
                    final SampleBySpecModel spec = a == 4
                            ? SampleBySpecModel.firstObs(strideVals[s], strideUnits[s])
                            : SampleBySpecModel.calendar(strideVals[s], strideUnits[s], aligns[a][1], aligns[a][2], null, null).useSamplerRound();
                    assertBatch("SELECT ts, sum(v) v FROM " + rows + " SAMPLE BY " + strides[s] + " " + aligns[a][0],
                            sampleBy(nData, null, 0, new int[]{}, sumV, spec), "ts");
                }
            }
        });
    }

    @Test
    public void testSampleByKernelCellErrorsFailLikeLegacy() throws Exception {
        // a value that fails at a row fails the SAMPLE BY when the bucket of the row aggregates, after the buckets before
        // it came out; a limit that ends before that bucket reads no failure
        assertMemoryLeak(() -> {
            execute(sampleByKernelTable("sk"));
            final TableData sk = readTableRows("sk");
            final String failsAt1000 = "CASE WHEN id = 1_000 THEN 'x' ELSE '1' END::INT";
            for (String sql : new String[]{
                    "SELECT ts, count() c, sum(" + failsAt1000 + ") s FROM sk SAMPLE BY 1m ALIGN TO FIRST OBSERVATION",
                    "SELECT ts, k, sum(" + failsAt1000 + ") s, count() c FROM sk SAMPLE BY 1m ALIGN TO FIRST OBSERVATION",
                    "SELECT ts, sum(" + failsAt1000 + ") s FROM sk SAMPLE BY 1m FILL(PREV)"
            }) {
                assertBatchFails(sql, "x");
                Assert.assertEquals(sql, 0, aggregateKernelLegacyCalls(sql));
            }
            final String lim3 = limitRows(sampleBy(sk, null, 7, new int[]{},
                    new SampleByAgg[]{SampleByAgg.count("c"), SampleByAgg.count("s")},
                    SampleBySpecModel.firstObs(1, 'm')), 3);
            final String lim9 = limitRows(sampleBy(sk, null, 7, new int[]{1},
                    new SampleByAgg[]{SampleByAgg.count("s")},
                    SampleBySpecModel.firstObs(1, 'm')), 9);
            assertAggregateKernelBatch(
                    "SELECT ts, count() c, sum(" + failsAt1000 + ") s FROM sk SAMPLE BY 1m ALIGN TO FIRST OBSERVATION LIMIT 3",
                    lim3, "ts", false, false);
            assertAggregateKernelBatch(
                    "SELECT ts, k, sum(" + failsAt1000 + ") s FROM sk SAMPLE BY 1m ALIGN TO FIRST OBSERVATION LIMIT 9",
                    lim9, "ts", false, false);
        });
    }

    @Test
    public void testSampleByKernelKeylessBucketsNeedNoHashIndex() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t AS (SELECT x id, timestamp_sequence(0, 1000) ts FROM long_sequence(8192)) TIMESTAMP(ts)");
            final String sql = "SELECT ts, first(id), last(id), count() FROM t SAMPLE BY 3s ALIGN TO FIRST OBSERVATION";
            final String expected = """
                    ts\tfirst\tlast\tcount
                    1970-01-01T00:00:00.000000Z\t1\t3000\t3000
                    1970-01-01T00:00:03.000000Z\t3001\t6000\t3000
                    1970-01-01T00:00:06.000000Z\t6001\t8192\t2192
                    """;
            final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            try (RecordCursorFactory factory = select(sql)) {
                final long indexBytes = Unsafe.getMemUsedByTag(MemoryTag.NATIVE_FAST_MAP_INT_LIST);
                try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                    Assert.assertTrue(cursor.hasNext());
                    Assert.assertEquals("a single ordered bucket needs no hash index", indexBytes,
                            Unsafe.getMemUsedByTag(MemoryTag.NATIVE_FAST_MAP_INT_LIST));
                    cursor.toTop();
                    final StringSink actual = new StringSink();
                    CursorPrinter.println(cursor, factory.getMetadata(), actual);
                    TestUtils.assertEquals(expected, actual);
                }
            } finally {
                sqlExecutionContext.setQueryEngine(previousEngine);
            }
            assertBatch("SELECT ts, count() FROM t WHERE id < 0 SAMPLE BY 3s ALIGN TO FIRST OBSERVATION", "ts\tcount\n", "ts");
        });
    }

    @Test
    public void testSampleByKernelParallelRunsNoLegacyAggregate() throws Exception {
        // the partial states of the drivers of a parallel SAMPLE BY and their merge run on kernels
        runParallel(4, (engine, compiler, context) -> {
            engine.execute(sampleByKernelTable("sk"), context);
            final TableData sk = readTableRows(compiler, context, "sk");
            final IntPredicate vMod7Ne0 = r -> sk.isNull[r][2] || sk.longVals[r][2] % 7 != 0;
            final String[] queries = {
                    "SELECT ts, k, count() c, sum(v) s, min(d) mi, max(i) ma, first(v) f, last(d) l FROM sk WHERE v % 7 <> 0 SAMPLE BY 1m ALIGN TO FIRST OBSERVATION",
                    "SELECT ts, k, count() c, last(d) l FROM sk WHERE v % 7 <> 0 SAMPLE BY 1m FILL(PREV) ALIGN TO FIRST OBSERVATION",
                    "SELECT ts, count() c, count_distinct(i) cd, max(d) m FROM sk WHERE v % 7 <> 0 SAMPLE BY 10s FILL(NULL) ALIGN TO FIRST OBSERVATION"
            };
            final String[] expected = {
                    sampleBy(sk, vMod7Ne0, 7, new int[]{1}, new SampleByAgg[]{
                            SampleByAgg.count("c"), SampleByAgg.sumLong("s", 2), SampleByAgg.minDouble("mi", 3),
                            SampleByAgg.maxInt("ma", 4), SampleByAgg.first("f", 2), SampleByAgg.last("l", 3)
                    }, SampleBySpecModel.firstObs(1, 'm')),
                    sampleBy(sk, vMod7Ne0, 7, new int[]{1}, new SampleByAgg[]{
                            SampleByAgg.count("c"), SampleByAgg.last("l", 3)
                    }, SampleBySpecModel.firstObs(1, 'm').fill(FillSpecModel.prev())),
                    sampleBy(sk, vMod7Ne0, 7, new int[]{}, new SampleByAgg[]{
                            SampleByAgg.count("c"), SampleByAgg.countDistinct("cd", 4), SampleByAgg.maxDouble("m", 3)
                    }, SampleBySpecModel.firstObs(10, 's').fill(FillSpecModel.nulls()))
            };
            final AtomicInteger legacyCalls = new AtomicInteger();
            engine.getBatchTestHooks().setCompileObserver(new BatchTestHooks.CompileObserver() {
                @Override
                public void onGenerate() {
                }

                @Override
                public void onLegacyAggregate() {
                    legacyCalls.incrementAndGet();
                }
            });
            try {
                for (int i = 0; i < queries.length; i++) {
                    final String sql = queries[i];
                    assertPlanLine(compiler, context, sql, "Sample By", 4);
                    legacyCalls.set(0);
                    if (i < 2) {
                        assertBatchParallelByBucket(compiler, context, sql, expected[i]);
                    } else {
                        assertBatchParallel(compiler, context, sql, expected[i]);
                    }
                    Assert.assertEquals(sql, 0, legacyCalls.get());
                }
            } finally {
                engine.getBatchTestHooks().setCompileObserver(null);
            }
        });
    }

    @Test
    public void testSampleByKernelRejectsUnsupportedLinearInterpolationBeforeRows() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE fx (ts TIMESTAMP, d DOUBLE, a DOUBLE[], s STRING) TIMESTAMP(ts)");
            final AtomicInteger legacyCalls = countLegacyAggregateCalls();
            final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
            try {
                sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
                for (String[] test : new String[][]{
                        {"first(s)", "FirstStrGroupByFunction", "FirstStrGroupByFunction"},
                        {"array_elem_sum(a)", "DoubleArrayElemSumGroupByFunction", "DoubleArrayElemSumGroupByFunctionFactory$DoubleArrayElemSumGroupByFunction"},
                        {"sparkline(d)", "SparklineGroupByFunction", "SparklineGroupByFunction"},
                        {"sparkline(d, 0.0, 1.0, 4)", "SparklineWithParamsGroupByFunction", "SparklineGroupByFunction"},
                        {"count(), first(s), array_elem_sum(a)", "FirstStrGroupByFunction", "FirstStrGroupByFunction"}
                }) {
                    final String sql = "SELECT ts, " + test[0] + " FROM fx SAMPLE BY 1h FILL(LINEAR) ALIGN TO FIRST OBSERVATION";
                    final String compileClass = "io.questdb.griffin.engine.functions.groupby." + test[1];
                    final String runtimeClass = "io.questdb.griffin.engine.functions.groupby." + test[2];
                    setProperty(PropertyKey.CAIRO_SQL_SAMPLEBY_VALIDATE_FILL_TYPE, "true");
                    final SqlException error = Assert.assertThrows(SqlException.class, () -> select(sql).close());
                    Assert.assertEquals(sql.indexOf("LINEAR"), error.getPosition());
                    final String message = error.getFlyweightMessage().toString();
                    Assert.assertTrue(message, message.endsWith(", class=" + compileClass + ']'));
                    setProperty(PropertyKey.CAIRO_SQL_SAMPLEBY_VALIDATE_FILL_TYPE, "false");
                    final String expected = "0: interpolation is not supported for function: " + runtimeClass;
                    try (RecordCursorFactory factory = select(sql)) {
                        Assert.assertEquals(sql, expected, failureOf(factory, true));
                        Assert.assertEquals(sql, expected, failureOf(factory, true));
                    }
                }
                final String reused = "WITH x AS (SELECT ts, first(s) s FROM fx SAMPLE BY 1h FILL(LINEAR)) "
                        + "SELECT * FROM x UNION ALL SELECT * FROM x";
                try (RecordCursorFactory factory = select(reused); RecordCursorFactory intervening = select("SELECT count() FROM fx")) {
                    Assert.assertEquals("count\n0\n", print(intervening));
                    Assert.assertEquals("0: interpolation is not supported for function: io.questdb.griffin.engine.functions.groupby.FirstStrGroupByFunction",
                            failureOf(factory, true));
                }
                final String invalidType = "SELECT ts, first(s), first(ts) FROM fx SAMPLE BY 1h FILL(LINEAR)";
                assertBatchFails(invalidType, "[" + invalidType.indexOf("first(ts)") + "] Unsupported interpolation type: TIMESTAMP");
                Assert.assertEquals("unsupported interpolation must still lower the aggregate", 0, legacyCalls.get());
            } finally {
                setProperty(PropertyKey.CAIRO_SQL_SAMPLEBY_VALIDATE_FILL_TYPE, "true");
                engine.getBatchTestHooks().setCompileObserver(null);
                sqlExecutionContext.setQueryEngine(previousEngine);
            }
        });
    }

    @Test
    public void testSampleByKernelResetsItsHeapEveryBucket() throws Exception {
        // the variable-size states of a bucket's groups are freed when the next bucket starts: the sets of 400 buckets of
        // 500 distinct values each do not fit the limit, the sets of one bucket do
        assertMemoryLeak(() -> {
            execute("CREATE TABLE sh AS (SELECT x id, x % 2 k, (x * 7_919 % 500_000) v, (x * 120_000)::TIMESTAMP ts FROM long_sequence(200_000)) "
                    + "TIMESTAMP(ts) PARTITION BY DAY");
            final String[] queries = {
                    "SELECT ts, count_distinct(v) cd, count() c FROM sh SAMPLE BY 1m ALIGN TO FIRST OBSERVATION",
                    "SELECT ts, k, count_distinct(v) cd, approx_percentile(v::DOUBLE, 0.5) p FROM sh SAMPLE BY 1m FILL(PREV) ALIGN TO FIRST OBSERVATION"
            };
            final String[] expected = {
                    expectedShUnkeyed(),
                    expectedShKeyed()
            };
            for (int q = 0; q < queries.length; q++) {
                final String sql = queries[q];
                final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
                try {
                    setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 1024 * 1024);
                    sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
                    try (RecordCursorFactory factory = select(sql)) {
                        if (q == 0) {
                            TestUtils.assertEquals(expected[q], print(factory));
                        } else {
                            TestUtils.assertEquals(sortedBuckets(expected[q]), sortedBuckets(print(factory)));
                        }
                    }
                } finally {
                    setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 0);
                    sqlExecutionContext.setQueryEngine(previousEngine);
                }
                Assert.assertEquals(sql, 0, aggregateKernelLegacyCalls(sql));
            }
        });
    }

    @Test
    public void testSampleByKernelResetsTextAndArrayStatesEveryBucket() throws Exception {
        // first() and last() of a VARCHAR and of an array and arg_max() and arg_min() of a VARCHAR keep copies of their
        // values in the heap of their aggregation, which every bucket frees: the copies of 1 KiB of 333 buckets do not
        // fit the limit, those of one bucket do
        assertMemoryLeak(() -> {
            execute("CREATE TABLE st AS (SELECT x id, x % 2 k, rpad(x::VARCHAR, 1024, 'p') vc, rnd_double_array(1, 0, 0, 128) a, "
                    + "(x * 1_000_000)::TIMESTAMP ts FROM long_sequence(30_000)) TIMESTAMP(ts) PARTITION BY DAY");
            final TableData st = readTableRows("st");
            final String[] queries = {
                    "SELECT ts, k, first(vc) f, last(vc) l, arg_max(vc, id) am, first(a) fa, last(a) la FROM st SAMPLE BY 90s ALIGN TO FIRST OBSERVATION",
                    "SELECT ts, first(vc) f, last(a) la, arg_min(vc, id) an FROM st SAMPLE BY 90s FILL(PREV) ALIGN TO FIRST OBSERVATION"
            };
            final String[] expected = {
                    sampleBy(st, null, 4, new int[]{1}, new SampleByAgg[]{
                            SampleByAgg.first("f", 2), SampleByAgg.last("l", 2), SampleByAgg.argMax("am", 2, 0),
                            SampleByAgg.first("fa", 3), SampleByAgg.last("la", 3)
                    }, SampleBySpecModel.firstObs(90, 's')),
                    sampleBy(st, null, 4, new int[]{}, new SampleByAgg[]{
                            SampleByAgg.first("f", 2), SampleByAgg.last("la", 3), SampleByAgg.argMin("an", 2, 0)
                    }, SampleBySpecModel.firstObs(90, 's').fill(FillSpecModel.prev()))
            };
            for (int q = 0; q < queries.length; q++) {
                final String sql = queries[q];
                final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
                try {
                    setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 1024 * 1024);
                    sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
                    try (RecordCursorFactory factory = select(sql)) {
                        if (q == 0) {
                            TestUtils.assertEquals(sortedBuckets(expected[q]), sortedBuckets(print(factory)));
                        } else {
                            TestUtils.assertEquals(expected[q], print(factory));
                        }
                    }
                } finally {
                    setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 0);
                    sqlExecutionContext.setQueryEngine(previousEngine);
                }
                Assert.assertEquals(sql, 0, aggregateKernelLegacyCalls(sql));
            }
        });
    }

    @Test
    public void testSampleByKernelRunsNoLegacyAggregate() throws Exception {
        // a SAMPLE BY whose every call has a kernel runs no legacy function: keyless and keyed, under each fill,
        // over buckets of one row, of many and across batches, with gaps, over the rows a filter keeps,
        // with computed, fallible, some-row and variable-size arguments, and with an argument that counts the rows
        assertMemoryLeak(() -> {
            execute(sampleByKernelTable("sk"));
            final TableData sk = readTableRows("sk");
            final String counted = "SELECT ts, k, first(timestamp_sequence(0, 1)::LONG) q, count() c FROM sk SAMPLE BY 1m ALIGN TO FIRST OBSERVATION";
            final String calls = """
                    count() c, sum(v) s, min(i) mi, max(d) ma, first(v) f, last(d) l, sum(v * 2) s2, count_distinct(i) cd,
                    string_agg(st, ',') sa, min(vc) mv, approx_percentile(i::DOUBLE, 0.5) p, first((v % 100)::DECIMAL(2, 0)) fd""";
            final String sums = ", avg(d) a, ksum(d) ks";
            final String[] queries = {
                    "SELECT ts, " + calls + " FROM sk SAMPLE BY 1s ALIGN TO FIRST OBSERVATION",
                    "SELECT ts, k, " + calls + " FROM sk SAMPLE BY 1m ALIGN TO FIRST OBSERVATION",
                    "SELECT ts, k, " + calls + " FROM sk WHERE id % 3 <> 1 SAMPLE BY 7s ALIGN TO FIRST OBSERVATION LIMIT 2_500",
                    "SELECT ts, count() c, sum(v) s, avg(d) a, min(i) m FROM sk SAMPLE BY 30s FILL(NULL) ALIGN TO FIRST OBSERVATION",
                    "SELECT ts, k, count() c, sum(v) s, last(d) l FROM sk SAMPLE BY 1m FILL(PREV) ALIGN TO FIRST OBSERVATION",
                    "SELECT ts, count() c, sum(i) s, max(d) m FROM sk SAMPLE BY 30s FILL(7, 8, 9.5) ALIGN TO FIRST OBSERVATION",
                    "SELECT ts, sum(i) s, avg(d) a, first(i) f FROM sk SAMPLE BY 30s FILL(LINEAR)",
                    "SELECT ts, k, sum(i) s, avg(d) a FROM sk SAMPLE BY 5m FILL(LINEAR)",
                    "SELECT ts, haversine_dist_deg(d, d, ts) h, sum(i) s FROM sk SAMPLE BY 1m FILL(LINEAR)",
                    "SELECT ts, k, haversine_dist_deg(i, d, ts) h FROM sk SAMPLE BY 2m FILL(LINEAR)",
                    counted,
                    "SELECT ts, count() c, sum(v) s FROM sk SAMPLE BY 1h ALIGN TO FIRST OBSERVATION LIMIT -3"
            };
            for (int q = 0; q < queries.length; q++) {
                final String sql = queries[q];
                try (SqlCompiler compiler = engine.getSqlCompiler()) {
                    TestUtils.assertContains(sql, explainBatch(compiler, sqlExecutionContext, sql), "Sample By");
                }
                final boolean isByBucket = sql.contains(", k,") && !sql.contains("LIMIT");
                final boolean hasSums = sql.contains("avg(") || sql.contains("haversine_dist_deg(");
                final boolean isParallel = sqlExecutionContext.isParallelGroupByEnabled();
                sqlExecutionContext.setParallelGroupByEnabled(false);
                try {
                    if (hasSums || sql.contains(calls)) {
                        final String added = sql.replace(calls, calls + sums);
                        final String expectedAdded = expectedSampleByKernelQuery(sk, q, true);
                        assertAggregateKernelBatch(added, expectedAdded, "ts", isByBucket, true);
                    }
                    if (!hasSums) {
                        final String expected = expectedSampleByKernelQuery(sk, q, false);
                        assertAggregateKernelBatch(sql, expected, "ts", isByBucket, false);
                    }
                } finally {
                    sqlExecutionContext.setParallelGroupByEnabled(isParallel);
                }
            }
        });
    }

    @Test
    public void testSampleByKernelWideArgumentsComputeInSlicesOfTheirShare() throws Exception {
        // the buckets of a SAMPLE BY compute their arguments of text up to 1 KiB a row in the slices that fit the share of
        // a batch of the query's memory limit, as a GROUP BY does, even when the bucket spans an entire batch
        assertMemoryLeak(() -> {
            execute(MERGE_FIX_WIDE_TABLE);
            final String[] queries = {
                    "SELECT ts, k, max(rpad(id::VARCHAR, 1024, 'p')::VARCHAR) m, count(rpad(id::VARCHAR, 1024, 'q')) c FROM t SAMPLE BY 1h ALIGN TO FIRST OBSERVATION",
                    "SELECT ts, min(rpad(id::VARCHAR, 1024, 'p')) m, first(rpad(id::VARCHAR, 1024, 'r')) f FROM t SAMPLE BY 1h FILL(PREV) ALIGN TO FIRST OBSERVATION"
            };
            final String[] expected = {
                    expectedWideSampleByKeyed(),
                    expectedWideSampleByUnkeyed()
            };
            try (SqlCompiler compiler = engine.getSqlCompiler()) {
                for (int q = 0; q < queries.length; q++) {
                    final String sql = queries[q];
                    Assert.assertEquals(sql, 0, aggregateKernelLegacyCalls(sql));
                    assertBatchMemoryFloorAt(compiler, sqlExecutionContext, sql, expected[q], 1024 * 1024);
                }
            }
        });
    }

    @Test
    public void testSampleByLinearAverageOfShort() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table t (k symbol, n short, ts timestamp) timestamp(ts)");
            execute("insert into t values ('a', -4, 0), ('a', -2, 1), ('a', 2, 120000000)");
            final String sql = "select k, avg(n) n, ts from t sample by 1m fill(linear) align to calendar order by ts";
            final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            try (RecordCursorFactory factory = select(sql); RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                for (double value : new double[]{-3.0, -0.5, 2.0}) {
                    Assert.assertTrue(cursor.hasNext());
                    Assert.assertEquals(value, cursor.getRecord().getDouble(1), 0);
                }
                Assert.assertFalse(cursor.hasNext());
            } finally {
                sqlExecutionContext.setQueryEngine(previousEngine);
            }
        });
    }

    @Test
    public void testSampleByLinearFirstBucketBeforeEpoch() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table t(k timestamp, v long)");
            execute("insert into t values (-1,2),(1,4)");
            final String sql = "select k,max(v) m from (t order by k) timestamp(k) sample by 1U fill(linear) align to first observation";
            final String expected = "k\tm\n1969-12-31T23:59:59.999999Z\t2\n1970-01-01T00:00:00.000000Z\t3\n1970-01-01T00:00:00.000001Z\t4\n";
            assertBatch(sql, expected, "k");
        });
    }

    @Test
    public void testSampleByLinearMatchesLegacy() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t (ts TIMESTAMP, s SYMBOL, a INT, d DOUBLE) TIMESTAMP(ts) PARTITION BY DAY");
            execute("""
                    INSERT INTO t VALUES
                    ('2024-01-01T00:10:00.000000Z', 'b', 1, 1.5),
                    ('2024-01-01T00:20:00.000000Z', 'a', 2, NULL),
                    ('2024-01-01T02:30:00.000000Z', 'b', 3, 3.5),
                    ('2024-01-01T02:40:00.000000Z', NULL, 4, 4.5),
                    ('2024-01-01T05:00:00.000000Z', 'c', 5, 5.5),
                    ('2024-01-01T05:10:00.000000Z', 'a', 6, 6.5)
                    """);
            // b extrapolates after its last row through the interpolated bucket before it; a NULL value interpolates
            // to NULL, and a key of one row fills NULL
            assertBatch("SELECT ts, s, avg(d) d, sum(a) a FROM t SAMPLE BY 1h FILL(LINEAR)", """
                    ts\ts\td\ta
                    2024-01-01T00:00:00.000000Z\tb\t1.5\t1
                    2024-01-01T00:00:00.000000Z\ta\tnull\t2
                    2024-01-01T00:00:00.000000Z\t\tnull\tnull
                    2024-01-01T00:00:00.000000Z\tc\tnull\tnull
                    2024-01-01T01:00:00.000000Z\tb\t2.5\t2
                    2024-01-01T01:00:00.000000Z\ta\tnull\t2
                    2024-01-01T01:00:00.000000Z\t\tnull\tnull
                    2024-01-01T01:00:00.000000Z\tc\tnull\tnull
                    2024-01-01T02:00:00.000000Z\tb\t3.5\t3
                    2024-01-01T02:00:00.000000Z\ta\tnull\t3
                    2024-01-01T02:00:00.000000Z\t\t4.5\t4
                    2024-01-01T02:00:00.000000Z\tc\tnull\tnull
                    2024-01-01T03:00:00.000000Z\tb\t4.5\t4
                    2024-01-01T03:00:00.000000Z\ta\tnull\t4
                    2024-01-01T03:00:00.000000Z\t\tnull\tnull
                    2024-01-01T03:00:00.000000Z\tc\tnull\tnull
                    2024-01-01T04:00:00.000000Z\tb\t5.5\t5
                    2024-01-01T04:00:00.000000Z\ta\tnull\t5
                    2024-01-01T04:00:00.000000Z\t\tnull\tnull
                    2024-01-01T04:00:00.000000Z\tc\tnull\tnull
                    2024-01-01T05:00:00.000000Z\tb\t6.5\t6
                    2024-01-01T05:00:00.000000Z\ta\t6.5\t6
                    2024-01-01T05:00:00.000000Z\t\tnull\tnull
                    2024-01-01T05:00:00.000000Z\tc\t5.5\t5
                    """, "ts");
            // before its first row a key extrapolates through its first two
            execute("INSERT INTO t VALUES ('2024-01-01T06:00:00.000000Z', 'c', 9, 7.5)");
            final TableData t = readTableRows("t");
            final SampleByAgg[] avgSum = {SampleByAgg.avgDouble("d", 3), SampleByAgg.sumInt("a", 2)};
            final SampleByAgg[] sumAvg = {SampleByAgg.sumInt("a", 2), SampleByAgg.avgDouble("d", 3)};
            final SampleByAgg[] sumA = {SampleByAgg.sumInt("a", 2)};
            assertBatchByBucket("SELECT ts, s, avg(d) d, sum(a) a FROM t SAMPLE BY 1h FILL(LINEAR)",
                    sampleBy(t, null, 0, new int[]{1}, avgSum, SampleBySpecModel.calendar(1, 'h', null, null, null, null).fill(FillSpecModel.singleLinear())));
            assertBatch("SELECT ts, sum(a) a, avg(d) d FROM t SAMPLE BY 1h FILL(LINEAR)",
                    sampleBy(t, null, 0, new int[]{}, sumAvg, SampleBySpecModel.calendar(1, 'h', null, null, null, null).fill(FillSpecModel.singleLinear())), "ts");
            assertBatchByBucket("SELECT ts, s, sum(a) a FROM t SAMPLE BY 20m FILL(LINEAR) ALIGN TO FIRST OBSERVATION",
                    sampleBy(t, null, 0, new int[]{1}, sumA, SampleBySpecModel.firstObs(20, 'm').fill(FillSpecModel.singleLinear())));
            assertBatchByBucket("SELECT ts, s, count() c, min(a::byte) b, max(a::short) sh, first(CAST(d AS FLOAT)) f, last(a::long) l, max(d) m FROM t SAMPLE BY 30m FILL(LINEAR)",
                    sampleBy(t, null, 0, new int[]{1}, new SampleByAgg[]{
                            SampleByAgg.count("c"), SampleByAgg.minByteFromInt("b", 2), SampleByAgg.maxShortFromInt("sh", 2),
                            SampleByAgg.firstFloatFromDouble("f", 3), SampleByAgg.lastLongFromInt("l", 2), SampleByAgg.maxDouble("m", 3)
                    }, SampleBySpecModel.calendar(30, 'm', null, null, null, null).fill(FillSpecModel.singleLinear())));
            assertBatch("SELECT ts, first(a::byte) b, last(a::short) sh, min(CAST(d AS FLOAT)) mf, sum(CAST(d AS FLOAT)) sf FROM t SAMPLE BY 1h FILL(LINEAR)",
                    sampleBy(t, null, 0, new int[]{}, new SampleByAgg[]{
                            SampleByAgg.firstByteFromInt("b", 2), SampleByAgg.lastShortFromInt("sh", 2),
                            SampleByAgg.minFloatFromDouble("mf", 3), SampleByAgg.sumFloatFromDouble("sf", 3)
                    }, SampleBySpecModel.calendar(1, 'h', null, null, null, null).fill(FillSpecModel.singleLinear())), "ts");
            assertBatchByBucket("SELECT ts, s, sum(a) a FROM t SAMPLE BY 1d FROM '2023-12-30' FILL(LINEAR)",
                    sampleBy(t, null, 0, new int[]{1}, sumA, SampleBySpecModel.calendar(1, 'd', null, null, "2023-12-30", null).fill(FillSpecModel.singleLinear())));
            assertBatchByBucket("SELECT ts, s, sum(a) a FROM t SAMPLE BY 1h FROM '2024-01-01T00:30' FILL(LINEAR) ALIGN TO CALENDAR TIME ZONE 'Europe/Berlin'",
                    sampleBy(t, null, 0, new int[]{1}, sumA, SampleBySpecModel.calendar(1, 'h', "Europe/Berlin", null, "2024-01-01T00:30", null).fill(FillSpecModel.singleLinear())));
            assertBatchByBucket("SELECT ts, s, sum(a) a FROM t SAMPLE BY 1h FROM '2024-01-01T00:30' FILL(LINEAR)",
                    sampleBy(t, null, 0, new int[]{1}, sumA, SampleBySpecModel.calendar(1, 'h', null, null, "2024-01-01T00:30", null).fill(FillSpecModel.singleLinear())));
            assertBatchByBucket("SELECT ts, s, sum(a) a FROM t SAMPLE BY 1d FILL(LINEAR) ALIGN TO CALENDAR TIME ZONE '+05:00'",
                    sampleBy(t, null, 0, new int[]{1}, sumA, SampleBySpecModel.calendar(1, 'd', "+05:00", null, null, null).fill(FillSpecModel.singleLinear())));
            assertBatchByBucket("SELECT ts, s, sum(a) a FROM (SELECT * FROM t WHERE a > 1) SAMPLE BY 1h FILL(LINEAR)",
                    sampleBy(t, r -> t.longVals[r][2] > 1, 0, new int[]{1}, sumA, SampleBySpecModel.calendar(1, 'h', null, null, null, null).fill(FillSpecModel.singleLinear())));
            assertBatchByBucket("SELECT ts, s, sum(a) a FROM t WHERE a = 1 SAMPLE BY 1h FILL(LINEAR)",
                    sampleBy(t, r -> t.longVals[r][2] == 1, 0, new int[]{1}, sumA, SampleBySpecModel.calendar(1, 'h', null, null, null, null).fill(FillSpecModel.singleLinear())));
            assertBatchByBucket("SELECT ts, s, sum(a) a FROM t WHERE a > 100 SAMPLE BY 1h FILL(LINEAR)", "ts\ts\ta\n");
            // mixed fills, without keys
            assertBatch("SELECT ts, sum(a) a, avg(d) d FROM t SAMPLE BY 1h FILL(PREV, LINEAR)",
                    sampleBy(t, null, 0, new int[]{}, sumAvg, SampleBySpecModel.calendar(1, 'h', null, null, null, null).fill(FillSpecModel.perColumn(FillCol.prev(), FillCol.linear()))), "ts");
            assertBatch("SELECT ts, sum(a) a, avg(d) d, count() c, first(s) f FROM t SAMPLE BY 1h FILL(NULL, LINEAR, 7, PREV)",
                    sampleBy(t, null, 0, new int[]{}, new SampleByAgg[]{
                            SampleByAgg.sumInt("a", 2), SampleByAgg.avgDouble("d", 3), SampleByAgg.count("c"), SampleByAgg.first("f", 1)
                    }, SampleBySpecModel.calendar(1, 'h', null, null, null, null).fill(FillSpecModel.perColumn(
                            FillCol.nullFill(), FillCol.linear(), FillCol.constant("7"), FillCol.prev()))), "ts");
            assertBatch("SELECT ts, sum(a) a, avg(d) d FROM t WHERE a > 100 SAMPLE BY 1h FILL(PREV, LINEAR)", "ts\ta\td\n", "ts");
            assertBatch("SELECT ts, sum(a) a, haversine_dist_deg(d, d, ts) h FROM t SAMPLE BY 1h FILL(PREV, LINEAR)",
                    sampleBy(t, null, 0, new int[]{}, new SampleByAgg[]{
                            SampleByAgg.sumInt("a", 2), SampleByAgg.haversine("h", 3, 3, 0)
                    }, SampleBySpecModel.calendar(1, 'h', null, null, null, null).fill(FillSpecModel.perColumn(FillCol.prev(), FillCol.linear()))), "ts");
            execute("CREATE TABLE ft (ts TIMESTAMP, f FLOAT, b BYTE, sh SHORT) TIMESTAMP(ts) PARTITION BY DAY");
            execute("INSERT INTO ft SELECT ts, d, a, a FROM t");
            final TableData ft = readTableRows("ft");
            assertBatch("SELECT ts, first(f) f, last(b) b, max(sh) sh FROM ft SAMPLE BY 1h FILL(LINEAR)",
                    sampleBy(ft, null, 0, new int[]{}, new SampleByAgg[]{
                            SampleByAgg.first("f", 1), SampleByAgg.last("b", 2), SampleByAgg.maxShort("sh", 3)
                    }, SampleBySpecModel.calendar(1, 'h', null, null, null, null).fill(FillSpecModel.singleLinear())), "ts");
            assertBatch("SELECT ts, haversine_dist_deg(d, d, ts) h FROM t SAMPLE BY 1h FILL(LINEAR)",
                    sampleBy(t, null, 0, new int[]{}, new SampleByAgg[]{SampleByAgg.haversine("h", 3, 3, 0)},
                            SampleBySpecModel.calendar(1, 'h', null, null, null, null).fill(FillSpecModel.singleLinear())), "ts");
            assertBatchByBucket("SELECT ts, s, haversine_dist_deg(a, a, ts) h, sum(a) a FROM t SAMPLE BY 1h FILL(LINEAR)",
                    sampleBy(t, null, 0, new int[]{1}, new SampleByAgg[]{SampleByAgg.haversine("h", 2, 2, 0), SampleByAgg.sumInt("a", 2)},
                            SampleBySpecModel.calendar(1, 'h', null, null, null, null).fill(FillSpecModel.singleLinear())));
        });
    }

    @Test
    public void testSampleByLinearOfTypesItCannotInterpolate() throws Exception {
        assertMemoryLeak(() -> {
            execute("""
                    CREATE TABLE fx (ts TIMESTAMP, s SYMBOL, c CHAR, g GEOHASH(6c), gb GEOHASH(1c), gl GEOHASH(12c), b BOOLEAN, a INT, d DOUBLE)
                    TIMESTAMP(ts) PARTITION BY DAY
                    """);
            execute("""
                    INSERT INTO fx VALUES
                    ('2024-01-01T00:00:00.000000Z', 'x', 'a', 'u33dc0', 'u', 'u33dc0u33dc0', true, 1, 1.5),
                    ('2024-01-01T03:00:00.000000Z', 'y', 'd', 'u33dc1', 'v', 'u33dc1u33dc1', false, 4, 2.5),
                    ('2024-01-01T05:00:00.000000Z', 'x', NULL, NULL, NULL, NULL, false, NULL, NULL),
                    ('2024-01-01T08:00:00.000000Z', 'y', 'z', 'u33dc2', 'w', 'u33dc2u33dc2', true, 9, 4.5)
                    """);
            // a single LINEAR interpolates every aggregate, which legacy allows for numeric types only
            final String[][] aggregates = {
                    {"first(c)", "CHAR"},
                    {"last(g)", "GEOHASH(6c)"},
                    {"first(gb)", "GEOHASH(1c)"},
                    {"last(gl)", "GEOHASH(12c)"},
                    {"first(b)", "BOOLEAN"},
                    {"first(ts)", "TIMESTAMP"},
                    {"percentile_disc(d, ARRAY[0.5])", "DOUBLE[]"}
            };
            for (String[] aggregate : aggregates) {
                final String message = "Unsupported interpolation type: " + aggregate[1];
                assertBatchFails("SELECT ts, sum(a) a, " + aggregate[0] + " v FROM fx SAMPLE BY 1h FILL(LINEAR)", "[21] " + message);
                assertBatchFails("SELECT ts, s, " + aggregate[0] + " v, sum(a) a FROM fx SAMPLE BY 1h FILL(LINEAR)", "[14] " + message);
                assertBatchFails("SELECT " + aggregate[0] + " v FROM fx SAMPLE BY 1h FILL(LINEAR) ALIGN TO FIRST OBSERVATION", "[7] " + message);
            }
            // checks the aggregates interpolated through the buckets' values, not the others
            assertBatchFails("SELECT ts, haversine_dist_deg(d, d, ts) h, first(c) c FROM fx SAMPLE BY 1h FILL(LINEAR)", "[43] Unsupported interpolation type: CHAR");
            // a list of fills interpolates a CHAR and repeats the previous bucket's value of the other types
            final TableData fx = readTableRows("fx");
            assertBatch("SELECT ts, first(c) c, last(g) g, first(gb) gb, last(gl) gl, first(b) b, first(ts) f, sum(a) a, avg(d) d FROM fx SAMPLE BY 1h FILL(LINEAR, LINEAR, LINEAR, LINEAR, LINEAR, LINEAR, LINEAR, LINEAR)",
                    sampleBy(fx, null, 0, new int[]{}, new SampleByAgg[]{
                            SampleByAgg.first("c", 2), SampleByAgg.last("g", 3), SampleByAgg.first("gb", 4),
                            SampleByAgg.last("gl", 5), SampleByAgg.first("b", 6), SampleByAgg.first("f", 0),
                            SampleByAgg.sumInt("a", 7), SampleByAgg.avgDouble("d", 8)
                    }, SampleBySpecModel.calendar(1, 'h', null, null, null, null).fill(FillSpecModel.perColumn(
                            FillCol.linear(), FillCol.linear(), FillCol.linear(), FillCol.linear(),
                            FillCol.linear(), FillCol.linear(), FillCol.linear(), FillCol.linear()))), "ts");
            assertBatch("SELECT ts, last(c) c, sum(a) a, last(g) g FROM fx SAMPLE BY 1h FILL(PREV, LINEAR, LINEAR)",
                    sampleBy(fx, null, 0, new int[]{}, new SampleByAgg[]{
                            SampleByAgg.last("c", 2), SampleByAgg.sumInt("a", 7), SampleByAgg.last("g", 3)
                    }, SampleBySpecModel.calendar(1, 'h', null, null, null, null).fill(FillSpecModel.perColumn(
                            FillCol.prev(), FillCol.linear(), FillCol.linear()))), "ts");
            assertBatch("SELECT ts, first(c) c, sum(a) a, last(gb) gb FROM fx SAMPLE BY 50m FILL(LINEAR, NULL, LINEAR) ALIGN TO FIRST OBSERVATION",
                    sampleBy(fx, null, 0, new int[]{}, new SampleByAgg[]{
                            SampleByAgg.first("c", 2), SampleByAgg.sumInt("a", 7), SampleByAgg.last("gb", 4)
                    }, SampleBySpecModel.firstObs(50, 'm').fill(FillSpecModel.perColumn(
                            FillCol.linear(), FillCol.nullFill(), FillCol.linear()))), "ts");
            assertBatch("SELECT ts, first(c) c FROM fx WHERE c <> 'z' SAMPLE BY 1h FILL(LINEAR, LINEAR)",
                    sampleBy(fx, r -> fx.isNull[r][2] || fx.longVals[r][2] != 'z', 0, new int[]{}, new SampleByAgg[]{
                            SampleByAgg.first("c", 2)
                    }, SampleBySpecModel.calendar(1, 'h', null, null, null, null).fill(FillSpecModel.perColumn(FillCol.linear()))), "ts");
            // legacy fails with an UnsupportedOperationException when it reads the array it interpolates
            final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            try {
                assertException("SELECT ts, sum(a) a, percentile_disc(d, ARRAY[0.5]) p FROM fx SAMPLE BY 1h FILL(LINEAR, LINEAR)", 21,
                        "Unsupported interpolation type: DOUBLE[]");
            } finally {
                sqlExecutionContext.setQueryEngine(previousEngine);
            }
        });
    }

    @Test
    public void testSampleByLinearRejectsUnorderedInput() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE x (b SYMBOL, a DOUBLE, k TIMESTAMP)");
            execute("""
                    INSERT INTO x VALUES
                    ('P', 1.0, '1970-01-03T00:00:00.000000Z'),
                    ('V', 2.0, '1970-01-03T00:10:00.000000Z'),
                    ('P', 3.0, '1970-01-03T06:00:00.000000Z'),
                    ('V', -3.0, '1970-01-03T00:30:00.000000Z'),
                    ('V', -7.0, '1970-01-03T00:45:00.000000Z'),
                    ('V', 1.0, '1970-01-03T06:30:00.000000Z'),
                    ('P', 5.0, '1970-01-03T12:00:00.000000Z')
                    """);
            final String branches = "x WHERE b = 'P' UNION ALL x WHERE b = 'V' AND k >= '1970-01-03T00:18'";
            final String union = "SELECT b, max(a), k FROM (" + branches + ") TIMESTAMP(k) SAMPLE BY 3h ";
            final String fill = "FILL(LINEAR) ALIGN TO FIRST OBSERVATION ORDER BY k, b";
            final String ordered = "SELECT b, max(a), k FROM (SELECT * FROM (" + branches + ") ORDER BY k) TIMESTAMP(k) SAMPLE BY 3h ";
            final String descending = "SELECT b, max(a), k FROM (SELECT * FROM (" + branches + ") ORDER BY k DESC) TIMESTAMP(k) SAMPLE BY 3h ";
            final String expected = """
                    b\tmax\tk
                    P\t1.0\t1970-01-03T00:00:00.000000Z
                    V\t-3.0\t1970-01-03T00:00:00.000000Z
                    P\t2.0\t1970-01-03T03:00:00.000000Z
                    V\t-1.0\t1970-01-03T03:00:00.000000Z
                    P\t3.0\t1970-01-03T06:00:00.000000Z
                    V\t1.0\t1970-01-03T06:00:00.000000Z
                    P\t4.0\t1970-01-03T09:00:00.000000Z
                    V\t3.0\t1970-01-03T09:00:00.000000Z
                    P\t5.0\t1970-01-03T12:00:00.000000Z
                    V\t5.0\t1970-01-03T12:00:00.000000Z
                    """;
            final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            try {
                assertExceptionNoLeakCheck(descending + fill, 0, "base query does not provide ASC order over designated TIMESTAMP column");
                try (RecordCursorFactory valid = select(ordered + fill); RecordCursorFactory unionLinear = select(union + fill)) {
                    for (int i = 0; i < 2; i++) {
                        Assert.assertEquals(expected, print(valid));
                        // BATCH treats TIMESTAMP(k) over UNION ALL as unordered and sorts by k in TimeOrder
                        Assert.assertEquals(expected, print(unionLinear));
                    }
                }
            } finally {
                sqlExecutionContext.setQueryEngine(previousEngine);
            }
            // BATCH sorts TIMESTAMP(k) over UNION ALL for FILL(NULL) and ALIGN TO FIRST OBSERVATION, matching the ordered query
            final String[][] suffixExpectations = {
                    {
                            "FILL(NULL) ALIGN TO FIRST OBSERVATION ORDER BY 3, 2, 1",
                            """
                                    b\tmax\tk
                                    V\t-3.0\t1970-01-03T00:00:00.000000Z
                                    P\t1.0\t1970-01-03T00:00:00.000000Z
                                    P\tnull\t1970-01-03T03:00:00.000000Z
                                    V\tnull\t1970-01-03T03:00:00.000000Z
                                    V\t1.0\t1970-01-03T06:00:00.000000Z
                                    P\t3.0\t1970-01-03T06:00:00.000000Z
                                    P\tnull\t1970-01-03T09:00:00.000000Z
                                    V\tnull\t1970-01-03T09:00:00.000000Z
                                    V\tnull\t1970-01-03T12:00:00.000000Z
                                    P\t5.0\t1970-01-03T12:00:00.000000Z
                                    """
                    },
                    {
                            "ALIGN TO FIRST OBSERVATION ORDER BY 3, 2, 1",
                            """
                                    b\tmax\tk
                                    V\t-3.0\t1970-01-03T00:00:00.000000Z
                                    P\t1.0\t1970-01-03T00:00:00.000000Z
                                    V\t1.0\t1970-01-03T06:00:00.000000Z
                                    P\t3.0\t1970-01-03T06:00:00.000000Z
                                    P\t5.0\t1970-01-03T12:00:00.000000Z
                                    """
                    }
            };
            for (String[] entry : suffixExpectations) {
                final String suffix = entry[0];
                final String expectedOrdered = entry[1];
                final QueryEngine previousEngine2 = sqlExecutionContext.getQueryEngine();
                sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
                try (RecordCursorFactory orderedFactory = select(ordered + suffix); RecordCursorFactory actual = select(union + suffix)) {
                    Assert.assertEquals(suffix, expectedOrdered, print(orderedFactory));
                    Assert.assertEquals(suffix, expectedOrdered, print(actual));
                } finally {
                    sqlExecutionContext.setQueryEngine(previousEngine2);
                }
            }
            // rows out of order within one bucket are in order for the buckets
            assertBatch("SELECT b, max(a), first(a) f, k FROM (x WHERE b = 'V' AND k < '1970-01-03T03:00' UNION ALL x WHERE b = 'P') TIMESTAMP(k) SAMPLE BY 3h FILL(LINEAR) ORDER BY k, b", """
                    b\tmax\tf\tk
                    P\t1.0\t1.0\t1970-01-03T00:00:00.000000Z
                    V\t2.0\t2.0\t1970-01-03T00:00:00.000000Z
                    P\t2.0\t2.0\t1970-01-03T03:00:00.000000Z
                    V\tnull\tnull\t1970-01-03T03:00:00.000000Z
                    P\t3.0\t3.0\t1970-01-03T06:00:00.000000Z
                    V\tnull\tnull\t1970-01-03T06:00:00.000000Z
                    P\t4.0\t4.0\t1970-01-03T09:00:00.000000Z
                    V\tnull\tnull\t1970-01-03T09:00:00.000000Z
                    P\t5.0\t5.0\t1970-01-03T12:00:00.000000Z
                    V\tnull\tnull\t1970-01-03T12:00:00.000000Z
                    """, "k");
        });
    }

    @Test
    public void testSampleByMixedLinearBounds() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t (ts TIMESTAMP, v LONG) TIMESTAMP(ts) PARTITION BY DAY");
            execute("INSERT INTO t VALUES (7_200_000_000, 2), (14_400_000_000, 4)");
            final TableData t = readTableRows("t");
            final SampleByAgg[] aggs = {SampleByAgg.sumLong("p", 1), SampleByAgg.avgLong("a", 1)};
            final FillSpecModel prevLinear = FillSpecModel.perColumn(FillCol.prev(), FillCol.linear());
            final String prefix = "SELECT ts, sum(v) p, avg(v) a FROM t SAMPLE BY 1h ";
            final String[][] bounds = {
                    {"FROM '1970-01-01'", "1970-01-01", null},
                    {"TO '1970-01-01T08:00'", null, "1970-01-01T08:00"},
                    {"FROM '1970-01-01' TO '1970-01-01T08:00'", "1970-01-01", "1970-01-01T08:00"}
            };
            for (String[] bound : bounds) {
                assertBatch(prefix + bound[0] + " FILL(PREV, LINEAR)",
                        sampleBy(t, null, 0, new int[]{}, aggs,
                                SampleBySpecModel.calendar(1, 'h', null, null, bound[1], bound[2]).fill(prevLinear)), "ts");
                assertBatch(prefix.replace("FROM t ", "FROM t WHERE v < 0 ") + bound[0] + " FILL(0, LINEAR)", "ts\tp\ta\n", "ts");
            }
            bindVariableService.setTimestamp(0, 0);
            bindVariableService.setTimestamp(1, 25_200_000_000L);
            assertBatch(prefix + " FROM $1 TO $2 FILL(PREV, LINEAR) ALIGN TO CALENDAR WITH OFFSET '00:20'",
                    sampleBy(t, null, 0, new int[]{}, aggs,
                            SampleBySpecModel.calendar(1, 'h', null, "00:20", "1970-01-01", "1970-01-01T07:00").fill(prevLinear)), "ts");
            assertBatch(prefix + " FROM $1 TO $2 FILL(PREV, LINEAR) ALIGN TO CALENDAR TIME ZONE 'Europe/London'",
                    sampleBy(t, null, 0, new int[]{}, aggs,
                            SampleBySpecModel.calendar(1, 'h', "Europe/London", null, "1970-01-01", "1970-01-01T07:00").fill(prevLinear)), "ts");
        });
    }

    @Test
    public void testSampleByParallelMatchesLegacy() throws Exception {
        runParallel(4, (engine, compiler, context) -> {
            engine.execute(allTypesTable(10_000, "DAY"), context);
            final TableData allTypes = readTableRows(compiler, context, "all_types");
            final int tsCol = allTypes.colIndex("ts");
            final int intCol = allTypes.colIndex("a_int");
            final int longCol = allTypes.colIndex("a_long");
            final int doubleCol = allTypes.colIndex("a_double");
            final int boolCol = allTypes.colIndex("a_boolean");
            final int symCol = allTypes.colIndex("a_symbol");
            final int strCol = allTypes.colIndex("a_string");
            final int varCol = allTypes.colIndex("a_varchar");
            final IntPredicate intGt500 = r -> !allTypes.isNull[r][intCol] && allTypes.longVals[r][intCol] > 500;
            final IntPredicate intGt0 = r -> !allTypes.isNull[r][intCol] && allTypes.longVals[r][intCol] > 0;
            final String byBucket = "SELECT ts, a_symbol, sum(a_int) s, last(a_varchar) l FROM all_types WHERE a_int > 500 SAMPLE BY 1h FILL(PREV)";
            assertBatchParallelByBucket(compiler, context, byBucket,
                    sampleBy(allTypes, intGt500, tsCol, new int[]{symCol},
                            new SampleByAgg[]{SampleByAgg.sumInt("s", intCol), SampleByAgg.last("l", varCol)},
                            SampleBySpecModel.calendar(1, 'h', null, null, null, null).fill(FillSpecModel.prev())));
            assertBatchParallel(compiler, context,
                    "SELECT ts, sum(a_long) s FROM all_types WHERE a_int > 500 SAMPLE BY 1h FROM '2023-12-31' TO '2024-01-06' FILL(NULL)",
                    sampleBy(allTypes, intGt500, tsCol, new int[]{},
                            new SampleByAgg[]{SampleByAgg.sumLong("s", longCol)},
                            SampleBySpecModel.calendar(1, 'h', null, null, "2023-12-31", "2024-01-06").fill(FillSpecModel.nulls())));
            assertBatchParallelByBucketClose(compiler, context,
                    "SELECT ts, a_boolean, sum(a_int) s, avg(a_double) d FROM all_types WHERE a_int > 500 SAMPLE BY 1h FILL(LINEAR)",
                    sampleBy(allTypes, intGt500, tsCol, new int[]{boolCol},
                            new SampleByAgg[]{SampleByAgg.sumInt("s", intCol), SampleByAgg.avgDouble("d", doubleCol)},
                            SampleBySpecModel.calendar(1, 'h', null, null, null, null).fill(FillSpecModel.singleLinear())),
                    3, 1e-12);
            assertBatchParallelByBucket(compiler, context,
                    "SELECT ts, a_symbol, count() c, first(a_string) f FROM all_types WHERE a_int > 0 SAMPLE BY 17m ALIGN TO FIRST OBSERVATION",
                    sampleBy(allTypes, intGt0, tsCol, new int[]{symCol},
                            new SampleByAgg[]{SampleByAgg.count("c"), SampleByAgg.first("f", strCol)},
                            SampleBySpecModel.firstObs(17, 'm')));
            assertBatchParallelByBucket(compiler, context,
                    "SELECT ts, a_symbol, count() c FROM (SELECT * FROM all_types WHERE a_int > 0) SAMPLE BY 1d FILL(NULL) ALIGN TO CALENDAR TIME ZONE 'Europe/Berlin'",
                    sampleBy(allTypes, intGt0, tsCol, new int[]{symCol},
                            new SampleByAgg[]{SampleByAgg.count("c")},
                            SampleBySpecModel.calendar(1, 'd', "Europe/Berlin", null, null, null).fill(FillSpecModel.nulls())));
            assertBatchParallel(compiler, context,
                    "SELECT * FROM (SELECT * FROM all_types WHERE a_int > 0) LATEST ON ts PARTITION BY a_long",
                    latestOnRows(allTypes, allTypes.filterRows(intGt0), tsCol, new int[]{longCol}, LatestOrder.KEY_FIRST_APPEARANCE, null));
            assertBatchParallel(compiler, context,
                    "SELECT * FROM (SELECT ts, a_short, count() c FROM all_types SAMPLE BY 1h ALIGN TO FIRST OBSERVATION) LATEST ON ts PARTITION BY a_short",
                    expectedLatestOverSampleByAllTypesCount(allTypes));
        });
    }

    @Test
    public void testSampleByParquetPartitionsAndColumnTops() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t (ts TIMESTAMP, a INT) TIMESTAMP(ts) PARTITION BY HOUR");
            execute("INSERT INTO t SELECT timestamp_sequence('2024-01-01', 600_000_000), x::int FROM long_sequence(30)");
            execute("ALTER TABLE t ADD COLUMN s SYMBOL");
            execute("ALTER TABLE t ADD COLUMN v VARCHAR");
            execute("INSERT INTO t SELECT timestamp_sequence('2024-01-01T08:00', 900_000_000), x::int, rnd_symbol('p', 'q', NULL), rnd_varchar(1, 4, 1) FROM long_sequence(30)");
            final TableData t = readTableRows("t");
            execute("ALTER TABLE t CONVERT PARTITION TO PARQUET WHERE ts < '2024-01-01T10'");
            assertBatchByBucket("SELECT ts, s, sum(a) a, last(v) v FROM t SAMPLE BY 1h FILL(PREV)",
                    sampleBy(t, null, 0, new int[]{2}, new SampleByAgg[]{SampleByAgg.sumInt("a", 1), SampleByAgg.last("v", 3)},
                            SampleBySpecModel.calendar(1, 'h', null, null, null, null).fill(FillSpecModel.prev())));
            assertBatchByBucket("SELECT ts, s, sum(a) a FROM t SAMPLE BY 45m FILL(NULL) ALIGN TO FIRST OBSERVATION",
                    sampleBy(t, null, 0, new int[]{2}, new SampleByAgg[]{SampleByAgg.sumInt("a", 1)},
                            SampleBySpecModel.firstObs(45, 'm').fill(FillSpecModel.nulls())));
            assertBatchByBucket("SELECT ts, s, sum(a) a FROM t SAMPLE BY 2h FILL(LINEAR)",
                    sampleBy(t, null, 0, new int[]{2}, new SampleByAgg[]{SampleByAgg.sumInt("a", 1)},
                            SampleBySpecModel.calendar(2, 'h', null, null, null, null).fill(FillSpecModel.singleLinear())));
            assertBatch("SELECT ts, count() c, first(v) v FROM t WHERE a % 3 = 0 SAMPLE BY 30m FILL(NULL)",
                    sampleBy(t, r -> !t.isNull[r][1] && t.longVals[r][1] % 3 == 0, 0, new int[]{},
                            new SampleByAgg[]{SampleByAgg.count("c"), SampleByAgg.first("v", 3)},
                            SampleBySpecModel.calendar(30, 'm', null, null, null, null).fill(FillSpecModel.nulls())), "ts");
            assertBatch("SELECT * FROM (SELECT * FROM t WHERE a > 0) LATEST ON ts PARTITION BY s, v",
                    latestOnRows(t, t.filterRows(r -> !t.isNull[r][1] && t.longVals[r][1] > 0), 0, new int[]{2, 3},
                            LatestOrder.KEY_FIRST_APPEARANCE, null), null);
        });
    }

    @Test
    public void testSampleByPartialKernelsKeepImplicitScoreErrorsAfterCompletedBuckets() throws Exception {
        runParallel(4, (engine, compiler, context) -> {
            engine.execute("CREATE TABLE scores AS (SELECT x v, CASE WHEN x = 16_000 THEN 'oops' ELSE x::STRING END s,"
                    + " CASE WHEN x = 16_000 THEN 'oops'::VARCHAR ELSE x::VARCHAR END u, CASE WHEN x = 16_000 THEN 'x' ELSE '1' END ch,"
                    + " (x * 18_000_000)::TIMESTAMP ts FROM long_sequence(32_768)) TIMESTAMP(ts) PARTITION BY DAY", context);
            context.changePageFrameSizes(256, 256);
            for (String call : new String[]{"arg_max(v, s)", "arg_min(v, u)", "arg_max(v, ch)"}) {
                final String sql = "SELECT ts, first(v + 1), " + call + " FROM scores WHERE v % 7 <> 0 SAMPLE BY 1h ALIGN TO FIRST OBSERVATION";
                final QueryEngine previousEngine = context.getQueryEngine();
                context.setQueryEngine(QueryEngine.BATCH);
                try (RecordCursorFactory factory = compiler.compile(sql, context).getRecordCursorFactory()) {
                    for (int open = 0; open < 2; open++) {
                        try (RecordCursor cursor = factory.getCursor(context)) {
                            final Record record = cursor.getRecord();
                            for (int bucket = 0; bucket < 79; bucket++) {
                                final long lo = 1 + 200L * bucket;
                                final long first = lo % 7 == 0 ? lo + 1 : lo;
                                final long hi = lo + 199;
                                final long last = hi % 7 == 0 ? hi - 1 : hi;
                                Assert.assertTrue(sql, cursor.hasNext());
                                Assert.assertEquals(lo * 18_000_000L, record.getTimestamp(0));
                                Assert.assertEquals(first + 1, record.getLong(1));
                                Assert.assertEquals(call.equals("arg_max(v, s)") ? last : first, record.getLong(2));
                            }
                            final ImplicitCastException error = Assert.assertThrows(ImplicitCastException.class, cursor::hasNext);
                            TestUtils.assertContains(error.getFlyweightMessage(), call.endsWith("ch)")
                                    ? "inconvertible value: x [CHAR -> DOUBLE]"
                                    : call.endsWith("s)") ? "inconvertible value: `oops` [STRING -> DOUBLE]"
                                      : "inconvertible value: `oops` [VARCHAR -> DOUBLE]");
                        }
                    }
                } finally {
                    context.setQueryEngine(previousEngine);
                }
            }
        });
    }

    @Test
    public void testSampleByPartialKernelsReleaseCompletedBuckets() throws Exception {
        runParallel(4, (engine, compiler, context) -> {
            engine.execute("CREATE TABLE bounded AS (SELECT (x % 200)::INT k, x v, (x * 18_000_000)::TIMESTAMP ts "
                    + "FROM long_sequence(50_000)) TIMESTAMP(ts) PARTITION BY DAY", context);
            // Each query returns 42,858 groups. The first keeps 200 possible keys per bucket, the second one per bucket.
            final String input = " FROM bounded WHERE v % 7 <> 0 SAMPLE BY ";
            final String[] queries = {
                    "SELECT ts, k, first(v + 1), arg_max(v, v)" + input + "1h ALIGN TO FIRST OBSERVATION",
                    "SELECT ts, first(v + 1), arg_max(v, v)" + input + "1U ALIGN TO FIRST OBSERVATION"
            };
            final String[] expectedRows = {
                    expectedBoundedHourly(),
                    expectedBoundedMicros()
            };
            for (int q = 0; q < queries.length; q++) {
                final String sql = queries[q];
                assertPlanLine(compiler, context, sql, "Sample By", 4);
                final String expected = expectedRows[q];
                final QueryEngine previousEngine = context.getQueryEngine();
                context.setQueryEngine(QueryEngine.BATCH);
                try (RecordCursorFactory factory = compiler.compile(sql, context).getRecordCursorFactory()) {
                    final StringSink actual = new StringSink();
                    Assert.assertNull(sql, memoryFloorRows(factory, context, 512, actual));
                    for (long limit : new long[]{1L << 20, 0}) {
                        Assert.assertNotNull(sql, memoryFloorRows(factory, context, limit, actual));
                        TestUtils.assertEquals(sql, expected, actual);
                    }
                } finally {
                    context.setQueryEngine(previousEngine);
                }
            }

            // The filter fails on the last row of bucket 80, a row that LIMIT 1 keeps out. Without the LIMIT the query may
            // return some of the buckets before that one, and then fails.
            final String filtered = " FROM bounded WHERE v % 7 <> 0 AND (CASE WHEN v = 16_000 THEN 'x' ELSE '1' END)::LONG > 0 "
                    + "SAMPLE BY 1h ALIGN TO FIRST OBSERVATION";
            final String sql = "SELECT ts, first(v + 1), arg_max(v, v)" + filtered;
            assertPlanLine(compiler, context, sql, "Sample By", 4);
            assertBatchParallel(compiler, context, sql + " LIMIT 1", "ts\tfirst\targ_max\n1970-01-01T00:00:18.000000Z\t2\t200\n");
            final QueryEngine previousEngine2 = context.getQueryEngine();
            context.setQueryEngine(QueryEngine.BATCH);
            try (RecordCursorFactory factory = compiler.compile(sql, context).getRecordCursorFactory()) {
                for (int open = 0; open < 2; open++) {
                    try (RecordCursor cursor = factory.getCursor(context)) {
                        final Record row = cursor.getRecord();
                        final ImplicitCastException error = Assert.assertThrows(ImplicitCastException.class, () -> {
                            for (int bucket = 0; cursor.hasNext(); bucket++) {
                                Assert.assertTrue(sql, bucket < 79);
                                final long first = 1 + 200L * bucket;
                                final long last = first + 199;
                                Assert.assertEquals(first * 18_000_000L, row.getTimestamp(0));
                                Assert.assertEquals(first % 7 == 0 ? first + 2 : first + 1, row.getLong(1));
                                Assert.assertEquals(last % 7 == 0 ? last - 1 : last, row.getLong(2));
                            }
                        });
                        TestUtils.assertContains(error.getFlyweightMessage(), "inconvertible value: x [CHAR -> LONG]");
                    }
                }
            } finally {
                context.setQueryEngine(previousEngine2);
            }
        });
    }

    @Test
    public void testSampleByPartialKernelsSkipImplicitGetterOfDiscardedValues() throws Exception {
        assertSampleByPartialKernelsSkipImplicitGetter("ts, ", " SAMPLE BY 10d ALIGN TO FIRST OBSERVATION", "Sample By",
                "ts\tf\n1970-01-01T00:00:01.000000Z\t1.0\n",
                "ts\tf\n1970-01-01T00:00:01.000000Z\t32768.0\n");
    }

    @Test
    public void testSampleByPartialKernelsUseScanOrderForComputedValuesAndTies() throws Exception {
        runParallel(4, (engine, compiler, context) -> {
            engine.execute("CREATE TABLE tokens AS (SELECT x id, x v, x partial_state, (x % 11)::INT k, rnd_symbol('é', '∅', NULL) s, (x * 1_000_000)::TIMESTAMP ts "
                    + "FROM long_sequence(32_768)) TIMESTAMP(ts) PARTITION BY HOUR", context);
            final TableData tokens = readTableRows(compiler, context, "tokens");
            context.changePageFrameSizes(256, 256);
            final String samples = " FROM tokens WHERE v % 7 <> 0 SAMPLE BY 1h ALIGN TO FIRST OBSERVATION";
            final String keyed = samples + " ORDER BY ts, k";
            final String tied = "SELECT ts, k, arg_max(v + 1, id - id) hi, arg_min(v - 1, id - id) lo" + keyed;
            final String first = "SELECT ts, k, first(v + 1) hi, first(v - 1) lo" + keyed;
            final String expectedTied = expectedTokensTied();
            final String[][] queries = {
                    {"SELECT ts, arg_max(v, id) hi, arg_min(v, id) lo" + samples, expectedTokensArgMinMax()},
                    {"SELECT ts, first(partial_state + 1), count()" + samples, expectedTokensFirstCount()},
                    {"SELECT ts, s, first(v + 1), count()" + samples + " ORDER BY ts, s", expectedTokensBySymbol(tokens)},
                    {"SELECT ts, k, first_not_null(v + 1), last_not_null(-v), first(v + 1) FILTER (WHERE k % 3 = 0)" + keyed, expectedTokensKeyedAggs()},
                    // the row whose cast fails is the first of its group in no morsel
                    {"SELECT ts, k, first((CASE WHEN v = 16_000 THEN 'x' ELSE '7' END)::LONG) f" + keyed, expectedTokensConst7()},
                    {tied, expectedTied}
            };
            for (String[] entry : queries) {
                assertPlanLine(compiler, context, entry[0], "Sample By", 4);
                assertBatchParallel(compiler, context, entry[0], entry[1]);
            }
            // Every score ties, so both extremes take the first surviving scan row of each group.
            TestUtils.assertEquals(tied, expectedTied, printRows(compiler, context, first, QueryEngine.BATCH));
            TestUtils.assertEquals(tied, expectedTied, printRows(compiler, context, tied, QueryEngine.BATCH));

            final String symbol = "SELECT ts, k, first((k::STRING)::SYMBOL) f" + keyed;
            assertPlanLine(compiler, context, symbol, "Sample By", 4);
            assertBatchParallel(compiler, context, symbol, expectedTokensSymbol());
            final String draw = "SELECT ts, first(txid_current()) f" + samples;
            assertPlanLine(compiler, context, draw, "Sample By", 1);
            final long before = TxIDCurrentFunctionFactory.getTxID();
            printRows(compiler, context, draw, QueryEngine.BATCH);
            // the batch engine evaluates txid_current() for each row that WHERE lets through
            Assert.assertEquals(draw, 32_768 - 32_768 / 7, TxIDCurrentFunctionFactory.getTxID() - before);
        });
    }

    @Test
    public void testSampleByReadsChangedTimestampParameterBetweenDeliveredBuckets() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE changing_times AS (SELECT to_uuid(0L,x) score, (x*1000L)::TIMESTAMP ts"
                    + " FROM long_sequence(4096)) TIMESTAMP(ts)");
            final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
            try {
                sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
                final String seven = "1970-01-01T00:00:00.000000007Z";
                final String nine = "1970-01-01T00:00:00.000000009Z";
                for (boolean raw : new boolean[]{false, true}) {
                    final String argument = raw ? "$1" : "concat($1,'')";
                    final String sql = "SELECT ts, arg_max(" + argument + ",score) FROM changing_times SAMPLE BY 1U ALIGN TO FIRST OBSERVATION";
                    for (boolean varchar : new boolean[]{false, true}) {
                        bindVariableService.clear();
                        setTimestampTextParameter(varchar, seven);
                        try (RecordCursorFactory factory = select(sql)) {
                            for (int open = 0; open < 3; open++) {
                                final String initial = open == 0 && raw ? null : open == 2 ? nine : seven;
                                final long expected = open == 0 && raw ? Numbers.LONG_NULL : open == 2 ? 9 : 7;
                                setTimestampTextParameter(varchar, initial);
                                // Temporal text bind variables are parsed once at cursor open; mid-cursor mutation does not affect the open cursor,
                                // while reopening picks up the new bind value.
                                try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                                    for (int row = 0; row < 4096; row++) {
                                        if (row == 1025) {
                                            setTimestampTextParameter(varchar, nine);
                                        } else if (row == 2049) {
                                            setTimestampTextParameter(varchar, raw ? null : seven);
                                        }
                                        Assert.assertTrue(sql, cursor.hasNext());
                                        Assert.assertEquals(sql, expected, cursor.getRecord().getTimestamp(1));
                                    }
                                    Assert.assertFalse(sql, cursor.hasNext());
                                }
                            }
                        }
                    }
                }
            } finally {
                bindVariableService.clear();
                sqlExecutionContext.setQueryEngine(previousEngine);
            }
        });
    }

    @Test
    public void testSampleByReadsNullCaseDoubleAndStringOnlyForSelectedRows() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE null_values AS (SELECT x id, (x*1000L)::TIMESTAMP ts FROM long_sequence(6)) TIMESTAMP(ts)");
            final boolean parallel = sqlExecutionContext.isParallelGroupByEnabled();
            final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
            try {
                sqlExecutionContext.setParallelGroupByEnabled(false);
                bindVariableService.setLong(0, 0);
                sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
                for (boolean number : new boolean[]{true, false}) {
                    // All-NULL CASE folds to NULL constant without throwing.
                    final String nullValue = "CASE WHEN id>0 THEN NULL END";
                    final String nullAggregate = number ? "arg_max(" + nullValue + ",CASE WHEN id=$1 THEN id END)"
                            : "first(" + nullValue + ") FILTER (WHERE id=$1)";
                    final String nullSql = "SELECT ts," + nullAggregate + " FROM null_values SAMPLE BY 2000U ALIGN TO FIRST OBSERVATION";
                    try (RecordCursorFactory factory = select(nullSql)) {
                        for (int selected : new int[]{0, 5, 0}) {
                            bindVariableService.setLong(0, selected);
                            int rows = 0;
                            try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                                while (cursor.hasNext()) {
                                    final Record record = cursor.getRecord();
                                    Assert.assertEquals(nullSql, 1000L + 2000L * rows, record.getTimestamp(0));
                                    if (number) {
                                        Assert.assertTrue(nullSql, Double.isNaN(record.getDouble(1)));
                                    } else {
                                        Assert.assertNull(nullSql, record.getStrA(1));
                                    }
                                    rows++;
                                }
                            }
                            Assert.assertEquals(nullSql, 3, rows);
                        }
                    }
                    // A fallible CASE value getter still runs only for the selected row.
                    final String badValue = "CASE WHEN id>0 THEN ('bad_'||id)::STRING END";
                    final String badAggregate = number ? "arg_max(" + badValue + ",CASE WHEN id=$1 THEN to_uuid(0L,id) END)"
                            : "first(dateadd('s', 0, " + badValue + ")) FILTER (WHERE id=$1)";
                    final String badSql = "SELECT ts," + badAggregate + " FROM null_values SAMPLE BY 2000U ALIGN TO FIRST OBSERVATION";
                    try (RecordCursorFactory factory = select(badSql)) {
                        for (int selected : new int[]{0, 5, 0}) {
                            bindVariableService.setLong(0, selected);
                            int rows = 0;
                            try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                                while (cursor.hasNext()) {
                                    final Record record = cursor.getRecord();
                                    Assert.assertEquals(badSql, 1000L + 2000L * rows, record.getTimestamp(0));
                                    Assert.assertEquals(badSql, Numbers.LONG_NULL, record.getTimestamp(1));
                                    rows++;
                                }
                                Assert.assertEquals(badSql, 0, selected);
                            } catch (ImplicitCastException failure) {
                                Assert.assertEquals(badSql, 5, selected);
                                TestUtils.assertContains(failure.getFlyweightMessage(), "bad_5");
                            }
                            Assert.assertEquals(badSql, selected == 0 ? 3 : 2, rows);
                        }
                    }
                }
            } finally {
                bindVariableService.clear();
                sqlExecutionContext.setParallelGroupByEnabled(parallel);
                sqlExecutionContext.setQueryEngine(previousEngine);
            }
        });
    }

    @Test
    public void testSampleBySharedAnchorAcrossParquetAndNativeMorsels() throws Exception {
        runParallel(4, (engine, compiler, context) -> {
            engine.execute("create table sample_split as (select x v, cast(case x % 3 when 0 then 'a' when 1 then 'b' else null end as symbol) k, "
                    + "timestamp_sequence('2024-01-01T00:10', 420000000) ts from long_sequence(180)) timestamp(ts) partition by hour bypass wal", context);
            final TableData split = readTableRows(compiler, context, "sample_split");
            engine.execute("alter table sample_split convert partition to parquet where ts < '2024-01-01T07'", context);
            for (String fill : new String[]{"", " fill(prev)"}) {
                final String sample = "select ts, k, count() c, first(v) f, last(v) l from sample_split where v > 40 sample by 1h"
                        + fill + " align to first observation";
                assertPlanLine(compiler, context, sample, "Sample By", 4);
                final SampleBySpecModel spec = SampleBySpecModel.firstObs(1, 'h')
                        .fill(fill.isEmpty() ? FillSpecModel.none() : FillSpecModel.prev());
                assertBatchParallelByBucket(compiler, context, sample,
                        sampleBy(split, r -> split.longVals[r][0] > 40, 2, new int[]{1},
                                new SampleByAgg[]{SampleByAgg.count("c"), SampleByAgg.first("f", 0), SampleByAgg.last("l", 0)}, spec));
            }
        });
    }

    @Test
    public void testSampleByStreamsBucketByBucket() throws Exception {
        assertMemoryLeak(() -> {
            // 200 keys in each of 500 hourly buckets
            execute("CREATE TABLE t AS (SELECT ('k' || (x % 200))::SYMBOL k, x v, (x * 18_000_000)::TIMESTAMP ts FROM long_sequence(100_000)) TIMESTAMP(ts) PARTITION BY DAY");
            // holds the groups of one bucket at a time, well under the limit; the groups of all buckets take megabytes
            final String sql = "SELECT ts, k, sum(v) s, count() c FROM t SAMPLE BY 1h ALIGN TO FIRST OBSERVATION";
            final String expectedT = expectedStreamsT();
            final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
            try {
                setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 1024 * 1024);
                sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
                try (RecordCursorFactory factory = select(sql)) {
                    TestUtils.assertEquals(expectedT, print(factory));
                }
            } finally {
                setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 0);
                sqlExecutionContext.setQueryEngine(previousEngine);
            }

            // pooled string states: reuses each key's sink in every bucket
            execute("CREATE TABLE sa (k SYMBOL, s STRING, vc VARCHAR, sy SYMBOL, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("""
                    INSERT INTO sa SELECT 'k' || (x % 20), CASE WHEN x % 3 = 0 THEN 's' || (x % 7) END, CASE WHEN x % 5 = 0 THEN 'v' || (x % 4) END,
                    CASE WHEN x % 2 = 0 THEN 'y' || (x % 3) END, (x * 180_000_000)::TIMESTAMP FROM long_sequence(20_000)
                    """);
            final String strings = """
                    SELECT ts, k, string_agg(s, ',') sa, string_agg(vc, ',') va, string_distinct_agg(s, ',') sd, string_distinct_agg(vc, ',') vd,
                    string_distinct_agg(sy, ',') yd, count_distinct(s) cs, count_distinct(vc) cv FROM sa SAMPLE BY 1h FILL(PREV) ALIGN TO FIRST OBSERVATION""";
            assertBatchByBucket(strings, expectedStreamsSa());
            final QueryEngine previousEngine2 = sqlExecutionContext.getQueryEngine();
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            try (RecordCursorFactory factory = select(strings)) {
                final long sinkMemory = Unsafe.getMemUsedByTag(MemoryTag.NATIVE_DIRECT_CHAR_SINK) + Unsafe.getMemUsedByTag(MemoryTag.NATIVE_DIRECT_UTF8_SINK);
                try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                    long rowCount = 0;
                    while (cursor.hasNext()) {
                        rowCount++;
                    }
                    Assert.assertEquals(20_000, rowCount);
                    final long growth = Unsafe.getMemUsedByTag(MemoryTag.NATIVE_DIRECT_CHAR_SINK) + Unsafe.getMemUsedByTag(MemoryTag.NATIVE_DIRECT_UTF8_SINK) - sinkMemory;
                    Assert.assertTrue("native sink memory grew by " + growth + " bytes", growth < 1024 * 1024);
                }
            } finally {
                sqlExecutionContext.setQueryEngine(previousEngine2);
            }

            // 5_000 keys in each of three buckets from 2024-03-31T00:30Z, across Berlin's switch to summer time: a bucket spans
            // input batches and needs several output batches
            execute("CREATE TABLE w AS (SELECT x % 5_000 k, x v, (1_711_845_000_000_000 + (x / 5_000) * 3_600_000_000 + x)::TIMESTAMP ts FROM long_sequence(15_000)) TIMESTAMP(ts) PARTITION BY DAY");
            final TableData w = readTableRows("w");
            final long cutoff01 = MicrosTimestampDriver.floor("2024-03-31T01:00");
            final IntPredicate wGt = r -> w.longVals[r][0] % 3 != 0 || w.longVals[r][2] > cutoff01;
            final IntPredicate wLt = r -> w.longVals[r][0] % 3 != 0 || w.longVals[r][2] < cutoff01;
            final SampleByAgg[] sumCnt = {SampleByAgg.sumLong("s", 1), SampleByAgg.count("c")};
            final SampleByAgg[] sumOnly = {SampleByAgg.sumLong("s", 1)};
            final String expectedW0 = sampleBy(w, null, 2, new int[]{0}, sumCnt, SampleBySpecModel.firstObs(1, 'h'));
            final String expectedWAllSum = sampleBy(w, null, 2, new int[]{0}, sumOnly, SampleBySpecModel.firstObs(1, 'h'));
            final String[] queries = {
                    "SELECT ts, k, sum(v) s, count() c FROM w SAMPLE BY 1h ALIGN TO FIRST OBSERVATION",
                    "SELECT ts, k, sum(v) s, count() c FROM w WHERE k % 3 <> 0 OR ts > '2024-03-31T01:00' SAMPLE BY 1h FILL(NULL) ALIGN TO FIRST OBSERVATION",
                    "SELECT ts, k, last(v) l FROM w WHERE k % 3 <> 0 OR ts > '2024-03-31T01:00' SAMPLE BY 30m FILL(PREV) ALIGN TO FIRST OBSERVATION",
                    "SELECT ts, k, avg(v) a FROM w WHERE k % 3 <> 0 OR ts < '2024-03-31T01:00' SAMPLE BY 30m FILL(LINEAR)",
                    "SELECT ts, sum(v) s, count() c FROM w SAMPLE BY 7m FILL(PREV, NULL) ALIGN TO FIRST OBSERVATION",
                    "SELECT ts, k, sum(v) s FROM (SELECT * FROM w WHERE v > 0) SAMPLE BY 1h FROM '2024-03-30T23:00' ALIGN TO CALENDAR TIME ZONE 'Europe/Berlin'",
                    "SELECT ts, k, sum(v) s FROM w SAMPLE BY 1h FROM '2024-03-31' TO '2024-03-31T05:00' FILL(LINEAR) ALIGN TO CALENDAR TIME ZONE 'Europe/Berlin'",
                    "SELECT ts, k, sum(v) s FROM w SAMPLE BY 1h ALIGN TO FIRST OBSERVATION LIMIT 7_000",
                    "SELECT ts, k, sum(v) s FROM w SAMPLE BY 1h ALIGN TO FIRST OBSERVATION LIMIT -3"
            };
            final String[] expectedW = {
                    expectedW0,
                    sampleBy(w, wGt, 2, new int[]{0}, sumCnt, SampleBySpecModel.firstObs(1, 'h').fill(FillSpecModel.nulls())),
                    sampleBy(w, wGt, 2, new int[]{0}, new SampleByAgg[]{SampleByAgg.last("l", 1)}, SampleBySpecModel.firstObs(30, 'm').fill(FillSpecModel.prev())),
                    sampleBy(w, wLt, 2, new int[]{0}, new SampleByAgg[]{SampleByAgg.avgLong("a", 1)}, SampleBySpecModel.calendar(30, 'm', null, null, null, null).fill(FillSpecModel.singleLinear())),
                    sampleBy(w, null, 2, new int[]{}, sumCnt, SampleBySpecModel.firstObs(7, 'm').fill(FillSpecModel.perColumn(FillCol.prev(), FillCol.nullFill()))),
                    sampleBy(w, r -> w.longVals[r][1] > 0, 2, new int[]{0}, sumOnly, SampleBySpecModel.calendar(1, 'h', "Europe/Berlin", null, "2024-03-30T23:00", null)),
                    sampleBy(w, null, 2, new int[]{0}, sumOnly, SampleBySpecModel.calendar(1, 'h', "Europe/Berlin", null, "2024-03-31", "2024-03-31T05:00").fill(FillSpecModel.singleLinear())),
                    limitRows(expectedWAllSum, 7_000),
                    tailRows(expectedWAllSum, 3)
            };
            for (int i = 0; i < 2; i++) {
                for (int q = 0; q < queries.length; q++) {
                    final String query = queries[q];
                    if (query.contains(", k,") && !query.contains("LIMIT")) {
                        assertBatchByBucket(query, expectedW[q]);
                    } else {
                        assertBatch(query, expectedW[q], "ts");
                    }
                }
                sqlExecutionContext.changePageFrameSizes(100, 1_000);
            }
            sqlExecutionContext.restoreToDefaultPageFrameSizes();

            // the first and last values of one indexed key
            execute("CREATE TABLE ix AS (SELECT rnd_symbol('a', 'b') s, x v, (x * 600_000_000)::TIMESTAMP ts FROM long_sequence(5_000)) TIMESTAMP(ts) PARTITION BY DAY");
            execute("ALTER TABLE ix ALTER COLUMN s ADD INDEX");
            final TableData ix = readTableRows("ix");
            assertBatch("SELECT ts, first(v) f, last(v) l FROM ix WHERE s = 'a' SAMPLE BY (1+0) h",
                    sampleBy(ix, r -> "a".equals(ix.stringOrNull(r, 0)), 2, new int[]{},
                            new SampleByAgg[]{SampleByAgg.first("f", 1), SampleByAgg.last("l", 1)},
                            SampleBySpecModel.calendar(1, 'h', null, null, null, null)), "ts");

            // a cancellation reaches the stream between two output batches
            final String streamed = queries[0];
            final SqlExecutionCircuitBreaker previous = sqlExecutionContext.getCircuitBreaker();
            final AtomicBooleanCircuitBreaker breaker = new AtomicBooleanCircuitBreaker(engine);
            ((SqlExecutionContextImpl) sqlExecutionContext).with(breaker);
            final QueryEngine previousEngine3 = sqlExecutionContext.getQueryEngine();
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            try (RecordCursorFactory factory = select(streamed)) {
                long rowCount = 0;
                try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                    Assert.assertTrue(cursor.hasNext());
                    breaker.cancel();
                    while (cursor.hasNext()) {
                        rowCount++;
                    }
                    Assert.fail("expected cancellation while streaming");
                } catch (CairoException e) {
                    Assert.assertTrue(e.isInterruption());
                    Assert.assertEquals(BATCH_ROW_COUNT - 1, rowCount);
                }
                breaker.reset();
                TestUtils.assertEquals(expectedW0, print(factory));
            } finally {
                ((SqlExecutionContextImpl) sqlExecutionContext).with(previous);
                sqlExecutionContext.setQueryEngine(previousEngine3);
            }
        });
    }

    @Test
    public void testSampleByStreamsInParallel() throws Exception {
        runParallel(4, (engine, compiler, context) -> {
            engine.execute("CREATE TABLE w AS (SELECT x % 5_000 k, x v, (1_711_845_000_000_000 + (x / 5_000) * 3_600_000_000 + x)::TIMESTAMP ts FROM long_sequence(15_000)) TIMESTAMP(ts) PARTITION BY HOUR", context);
            final TableData w = readTableRows(compiler, context, "w");
            final IntPredicate notMod7 = r -> w.longVals[r][1] % 7 != 0;
            assertBatchParallelByBucket(compiler, context,
                    "SELECT ts, k, sum(v) s, count() c FROM w WHERE v % 7 <> 0 SAMPLE BY 1h ALIGN TO FIRST OBSERVATION",
                    sampleBy(w, notMod7, 2, new int[]{0}, new SampleByAgg[]{SampleByAgg.sumLong("s", 1), SampleByAgg.count("c")},
                            SampleBySpecModel.firstObs(1, 'h')));
            assertBatchParallelByBucket(compiler, context,
                    "SELECT ts, k, last(v) l FROM w WHERE v % 7 <> 0 SAMPLE BY 30m FILL(PREV) ALIGN TO FIRST OBSERVATION",
                    sampleBy(w, notMod7, 2, new int[]{0}, new SampleByAgg[]{SampleByAgg.last("l", 1)},
                            SampleBySpecModel.firstObs(30, 'm').fill(FillSpecModel.prev())));
            assertBatchParallelByBucket(compiler, context,
                    "SELECT ts, k, avg(v) a FROM w WHERE v % 7 <> 0 SAMPLE BY 30m FILL(LINEAR)",
                    sampleBy(w, notMod7, 2, new int[]{0}, new SampleByAgg[]{SampleByAgg.avgLong("a", 1)},
                            SampleBySpecModel.calendar(30, 'm', null, null, null, null).fill(FillSpecModel.singleLinear())));
        });
    }

    @Test
    public void testSampleBySymbolFill() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t (ts TIMESTAMP, s SYMBOL, v INT) TIMESTAMP(ts) PARTITION BY DAY");
            execute("INSERT INTO t VALUES (0, 'aa', 0), (10_800_000_000, NULL, 3), (14_400_000_000, 'fill', 4)");
            for (String align : new String[]{"", " ALIGN TO FIRST OBSERVATION"}) {
                String filled = "SELECT ts, first(s) s FROM t SAMPLE BY 1h FILL('fill')" + align;
                assertBatch(filled, """
                        ts\ts
                        1970-01-01T00:00:00.000000Z\taa
                        1970-01-01T01:00:00.000000Z\tfill
                        1970-01-01T02:00:00.000000Z\tfill
                        1970-01-01T03:00:00.000000Z\t
                        1970-01-01T04:00:00.000000Z\tfill
                        """, "ts");
                assertBatch("SELECT count() c FROM (" + filled + ") WHERE s = 'fill'", "c\n3\n", null);
                assertBatch("SELECT count_distinct(s) c FROM (" + filled + ")", "c\n2\n", null);
            }
            assertBatch("SELECT first(s) s, sum(v) v FROM t SAMPLE BY 1h FILL('zz', PREV)",
                    "s\tv\naa\t0\nzz\t0\nzz\t0\n\t3\nfill\t4\n", null);
            assertBatch("SELECT s FROM (SELECT ts, sum(v), first(s) s FROM t SAMPLE BY 1h FILL(LINEAR, 'zz'))",
                    "s\naa\nzz\nzz\n\nfill\n", null);
        });
    }

    @Test
    public void testSerialScanLiveViewReadsBorrowTheInputOperators() throws Exception {
        // every read of a live view's applied base, parallel or serial, projected or not, and of its bounds, borrows the
        // filter and the projections of the view's input, which the view's plan owns: no read closes a function of them,
        // so each read after another delivers the same rows, and each function closes once, with the plan
        setProperty(PropertyKey.DEV_MODE_ENABLED, "true");
        final TestWorkerPool pool = new TestWorkerPool("live-view-scan", 4, Metrics.DISABLED, WorkerPoolMode.FIBER_HOST);
        runParallel(pool, (engine, compiler, context) -> {
            context.setQueryEngine(QueryEngine.BATCH);
            engine.execute("CREATE TABLE base (ts TIMESTAMP, x DOUBLE) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL", context);
            engine.execute("INSERT INTO base SELECT (x * 30_000_000L)::TIMESTAMP, x::DOUBLE FROM long_sequence(12_000)", context);
            TestCloseCounterFunctionFactory.reset();
            context.setLiveViewCompileMode(LiveViewCompileMode.EXPLAIN);
            try (RecordCursorFactory factory = engine.select(SERIAL_SCAN_BORROWING_VIEW, context);
                 LiveViewFrameScan scan = new LiveViewFrameScan()) {
                final LiveViewCompiledPlan plan = LiveViewCompiledPlan.of(factory, 0);
                final int projected = plan.getWindowInputMetadata().getColumnIndexQuiet("p");
                // the drivers of the view's input compiled a filter and a projection, and may share the functions of
                // values that no row changes
                Assert.assertTrue(TestCloseCounterFunctionFactory.created("p") > 0);
                Assert.assertTrue(TestCloseCounterFunctionFactory.created("w") > 0);
                final int closedAtCompile = TestCloseCounterFunctionFactory.closeCalls();
                for (int round = 0; round < 2; round++) {
                    for (long budget : new long[]{Long.MAX_VALUE, 127}) {
                        final long launches = pool.getFiberRuntime().getLaunchCount(LaunchResult.LAUNCHED);
                        scan.ofAppliedRange(plan.getBatchInputProjection(), plan.getPageFrameFactory().getPageFramesInTimestampRange(context, 0,
                                Long.MAX_VALUE), true, budget, context);
                        for (int i = 2; i <= 12_000; i++) {
                            Assert.assertTrue(scan.hasNext());
                            Assert.assertEquals(i, scan.getRecord().getDouble(projected), 0.0);
                        }
                        Assert.assertFalse(scan.hasNext());
                        scan.close();
                        Assert.assertEquals(budget == Long.MAX_VALUE, pool.getFiberRuntime().getLaunchCount(LaunchResult.LAUNCHED) > launches);
                    }
                    scan.ofAppliedRange(plan.getBatchInputProjection(), plan.getPageFrameFactory().getPageFramesInTimestampRange(context, 0,
                            Long.MAX_VALUE), false, 1, context);
                    Assert.assertTrue(scan.hasNext());
                    Assert.assertEquals(2, scan.getRecord().getDouble(1), 0.0);
                    scan.close();
                    for (boolean isBackward : new boolean[]{false, true}) {
                        final LiveViewFrameScan bounds = LiveViewFrameScan.openBounds(plan.getPageFrameFactory(), context, 0, Long.MAX_VALUE,
                                isBackward, -1, 0, plan.getBatchInputProjection());
                        try {
                            for (int i = 2; i <= 12_000; i++) {
                                Assert.assertTrue(bounds.hasNext());
                                Assert.assertEquals(isBackward ? 12_002 - i : i, bounds.getRecord().getDouble(1), 0.0);
                                // the filter rejects the row of x = 1 alone, which comes first or last
                                Assert.assertEquals(isBackward ? i - 1 : i, bounds.getBoundsRowsConsumed());
                            }
                            Assert.assertFalse(bounds.hasNext());
                            Assert.assertEquals(12_000, bounds.getBoundsRowsConsumed());
                        } finally {
                            bounds.close();
                        }
                        Assert.assertEquals(12_000, bounds.getBoundsRowsConsumed());
                    }
                }
                Assert.assertEquals(closedAtCompile, TestCloseCounterFunctionFactory.closeCalls());
            } finally {
                context.setLiveViewCompileMode(LiveViewCompileMode.NONE);
            }
            Assert.assertEquals(TestCloseCounterFunctionFactory.created(), TestCloseCounterFunctionFactory.closeCalls());
            Assert.assertEquals(0, TestCloseCounterFunctionFactory.multiClosed());
        });
    }

    @Test
    public void testSerialScanLiveViewWalReadBorrowsTheInputOperators() throws Exception {
        // the read of a live view's WAL borrows the filter and the projections of the view's input too, see
        // testSerialScanLiveViewReadsBorrowTheInputOperators
        setProperty(PropertyKey.DEV_MODE_ENABLED, "true");
        assertMemoryLeak(() -> {
            execute("CREATE TABLE base (ts TIMESTAMP, x DOUBLE) TIMESTAMP(ts) PARTITION BY DAY WAL");
            final TableToken token = engine.verifyTableName("base");
            TestCloseCounterFunctionFactory.reset();
            try (SqlExecutionContextImpl context = new SqlExecutionContextImpl(engine, 0).with(AllowAllSecurityContext.INSTANCE);
                 WalWriter writer = engine.getWalWriter(token);
                 WalSegmentPageFrameCursor wal = new WalSegmentPageFrameCursor(configuration)) {
                context.setQueryEngine(QueryEngine.BATCH);
                context.setLiveViewCompileMode(LiveViewCompileMode.EXPLAIN);
                try (RecordCursorFactory factory = engine.select(SERIAL_SCAN_BORROWING_VIEW, context)) {
                    final LiveViewCompiledPlan plan = LiveViewCompiledPlan.of(factory, 0);
                    final RecordMetadata raw = plan.getBaseScanMetadata();
                    final int projected = plan.getWindowInputMetadata().getColumnIndexQuiet("p");
                    Assert.assertNotNull(plan.getWalInput());
                    final int closedAtCompile = TestCloseCounterFunctionFactory.closeCalls();
                    final IntList columns = new IntList();
                    final IntList shifts = new IntList();
                    for (int i = 0; i < raw.getColumnCount(); i++) {
                        columns.add(writer.getMetadata().getColumnIndexQuiet(raw.getColumnName(i)));
                        shifts.add(3);
                    }
                    for (int i = 0; i < 4_200; i++) {
                        final TableWriter.Row row = writer.newRow(i);
                        row.putDouble(1, i);
                        row.append();
                    }
                    writer.commit();
                    for (int open = 0; open < 2; open++) {
                        wal.of(token, writer.getWalName(), 0, 4_200, 0, 4_200, raw, columns, shifts, null);
                        try (LiveViewWalScan scan = new LiveViewWalScan(raw)) {
                            scan.ofWal(wal, plan.getWalInput(), context);
                            for (int i = 2; i < 4_200; i++) {
                                Assert.assertTrue(scan.hasNext());
                                Assert.assertEquals(i, scan.getRecord().getDouble(projected), 0.0);
                            }
                            Assert.assertFalse(scan.hasNext());
                        }
                    }
                    Assert.assertEquals(closedAtCompile, TestCloseCounterFunctionFactory.closeCalls());
                }
            }
            Assert.assertEquals(TestCloseCounterFunctionFactory.created(), TestCloseCounterFunctionFactory.closeCalls());
            Assert.assertEquals(0, TestCloseCounterFunctionFactory.multiClosed());
        });
    }

    @Test
    public void testSetLaneFanOutLanesDeliverToLocalSinks() throws Exception {
        // the lanes of a fan-out over the branches of a set operation under an aggregate, and over the input of a
        // DISTINCT under one, keep their tuples and partial groups in their drivers and deliver to local sinks: no
        // driver takes a lease, so the pool of their segments, the only segments of the execution, lends no batch
        // buffer, where each batch a driver published to a gather would take one. The union holds keys 0..36, the
        // intersection 0..12 and the difference 13..36, each once, with g = k % 5
        runParallel(4, (engine, compiler, context) -> {
            final String left = "SELECT x % 37 % 5 g, x % 37 k FROM long_sequence(20_000)";
            final String right = "SELECT x % 13 % 5 g, x % 13 k FROM long_sequence(10_000)";
            final String unionRows = """
                    g\tn\ts
                    0\t8\t140
                    1\t8\t148
                    2\t7\t119
                    3\t7\t126
                    4\t7\t133
                    """;
            // {the input of the aggregate, its groups}
            final String[][] inputs = {
                    {left + " UNION " + right, unionRows},
                    {left + " INTERSECT " + right, """
                            g\tn\ts
                            0\t3\t15
                            1\t3\t18
                            2\t3\t21
                            3\t2\t11
                            4\t2\t13
                            """},
                    {left + " EXCEPT " + right, """
                            g\tn\ts
                            0\t5\t125
                            1\t5\t130
                            2\t4\t98
                            3\t5\t115
                            4\t5\t120
                            """},
                    {"SELECT DISTINCT x % 37 % 5 g, x % 37 k, row_number() OVER (PARTITION BY x % 37) * 0 z FROM long_sequence(20_000)", unionRows}
            };
            for (String[] input : inputs) {
                final String sql = "SELECT g, count() n, sum(k) s FROM (" + input[0] + ") GROUP BY g ORDER BY g";
                final String plan = explainBatch(compiler, context, sql);
                TestUtils.assertContains(plan, "Partial Group By");
                final PlanAnalysis evidence = decodeEvidence(compiler, context, sql, input[1]);
                Assert.assertEquals(plan, 5, evidence.getMetric(PlanAnalysis.Metric.DRIVERS));
                Assert.assertEquals(plan, 0, evidence.getMetric(PlanAnalysis.Metric.HELD_BUFFERS));
                Assert.assertEquals(plan, 0, evidence.getMetric(PlanAnalysis.Metric.POOLED_BUFFER_BYTES));
            }
        });
    }

    @Test
    public void testSubsampleRowLimit() throws Exception {
        setProperty(PropertyKey.CAIRO_SQL_SUBSAMPLE_MAX_ROWS, 5);
        assertMemoryLeak(() -> {
            execute("CREATE TABLE over_cap AS (SELECT x::DOUBLE price, timestamp_sequence(0, 1) ts FROM long_sequence(6)) TIMESTAMP(ts)");
            execute("CREATE TABLE at_cap AS (SELECT x::DOUBLE price, timestamp_sequence(0, 1) ts FROM long_sequence(5)) TIMESTAMP(ts)");
            for (String method : new String[]{"uniform(2)", "cadence(2)", "lttb(price, 2)", "m4(price, 2)", "minmax(price, 2)"}) {
                final String sql = "SELECT price, ts FROM over_cap SUBSAMPLE " + method;
                final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
                sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
                try (RecordCursorFactory factory = select(sql); RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                    while (cursor.hasNext()) {
                        cursor.getRecord();
                    }
                    Assert.fail("expected the row limit: " + sql);
                } catch (CairoException e) {
                    Assert.assertEquals(sql.indexOf(method), e.getPosition());
                    TestUtils.assertEquals("SUBSAMPLE input exceeds maximum of 5 rows (raise cairo.sql.subsample.max.rows)", e.getFlyweightMessage());
                } finally {
                    sqlExecutionContext.setQueryEngine(previousEngine);
                }
                final String expected = method.equals("cadence(2)")
                        ? "price\tts\n1.0\t1970-01-01T00:00:00.000000Z\n3.0\t1970-01-01T00:00:00.000002Z\n5.0\t1970-01-01T00:00:00.000004Z\n"
                        : "price\tts\n1.0\t1970-01-01T00:00:00.000000Z\n5.0\t1970-01-01T00:00:00.000004Z\n";
                assertBatch("SELECT price, ts FROM at_cap SUBSAMPLE " + method, expected, "ts");
            }
        });
    }

    private static void assertBatchMemoryFloorAt(
            SqlCompiler compiler,
            SqlExecutionContext context,
            String sql,
            String expected,
            long limit
    ) throws Exception {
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

    private static void assertBatchParallel(
            SqlCompiler compiler,
            SqlExecutionContext context,
            String sql,
            String expected
    ) throws Exception {
        final QueryEngine previousEngine = context.getQueryEngine();
        context.setQueryEngine(QueryEngine.BATCH);
        try (RecordCursorFactory factory = compiler.compile(sql, context).getRecordCursorFactory()) {
            for (int i = 0; i < 2; i++) {
                TestUtils.assertEquals(sql, expected, print(factory, context));
            }
        } finally {
            context.setQueryEngine(previousEngine);
        }
    }

    private static void assertBatchParallelByBucket(
            SqlCompiler compiler,
            SqlExecutionContext context,
            String sql,
            String expected
    ) throws Exception {
        final String expectedSorted = sortedBuckets(expected);
        final QueryEngine previousEngine = context.getQueryEngine();
        context.setQueryEngine(QueryEngine.BATCH);
        try (RecordCursorFactory factory = compiler.compile(sql, context).getRecordCursorFactory()) {
            for (int i = 0; i < 2; i++) {
                TestUtils.assertEquals(sql, expectedSorted, sortedBuckets(print(factory, context)));
            }
        } finally {
            context.setQueryEngine(previousEngine);
        }
    }

    private static void assertBatchParallelByBucketClose(
            SqlCompiler compiler,
            SqlExecutionContext context,
            String sql,
            String expected,
            int doubleColumn,
            double tolerance
    ) throws Exception {
        final String expectedSorted = sortedBuckets(expected);
        final QueryEngine previousEngine = context.getQueryEngine();
        context.setQueryEngine(QueryEngine.BATCH);
        try (RecordCursorFactory factory = compiler.compile(sql, context).getRecordCursorFactory()) {
            for (int i = 0; i < 2; i++) {
                assertBucketsClose(sql, expectedSorted, sortedBuckets(print(factory, context)), doubleColumn, tolerance);
            }
        } finally {
            context.setQueryEngine(previousEngine);
        }
    }

    private static void assertBucketsClose(
            String sql,
            String expectedSorted,
            String actualSorted,
            int doubleColumn,
            double tolerance
    ) {
        final String[] expectedLines = expectedSorted.split("\n", -1);
        final String[] actualLines = actualSorted.split("\n", -1);
        Assert.assertEquals(sql, expectedLines.length, actualLines.length);
        TestUtils.assertEquals(expectedLines[0], actualLines[0]);
        for (int i = 1; i < expectedLines.length; i++) {
            if (expectedLines[i].equals(actualLines[i])) {
                continue;
            }
            final String[] expCols = expectedLines[i].split("\t", -1);
            final String[] actCols = actualLines[i].split("\t", -1);
            Assert.assertEquals(sql + " line " + i, expCols.length, actCols.length);
            for (int c = 0; c < expCols.length; c++) {
                if (c == doubleColumn && !"null".equals(expCols[c]) && !"null".equals(actCols[c])) {
                    Assert.assertEquals(
                            sql + " line " + i + " col " + c,
                            Double.parseDouble(expCols[c]),
                            Double.parseDouble(actCols[c]),
                            tolerance
                    );
                } else {
                    TestUtils.assertEquals(sql + " line " + i + " col " + c, expCols[c], actCols[c]);
                }
            }
        }
    }

    private static void assertLiveViewBatch(String sql, String expected) throws Exception {
        final StringSink actual = new StringSink();
        final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
        sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
        try (RecordCursorFactory factory = select(sql)) {
            for (int i = 0; i < 2; i++) {
                try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                    TestUtils.assertCursor(expected, cursor, factory.getMetadata(), true, actual);
                }
            }
        } finally {
            sqlExecutionContext.setQueryEngine(previousEngine);
        }
    }

    private static int[][] buildAnyOrderInputs(TableData t) {
        final int n = t.rowCount;
        final int xCol = t.colIndex("x");
        final int sCol = t.colIndex("s");
        final int t2Col = t.colIndex("t2");
        final int[] allAsc = new int[n];
        final int[] allDesc = new int[n];
        for (int i = 0; i < n; i++) {
            allAsc[i] = i;
            allDesc[i] = n - 1 - i;
        }
        final int[] xGt5Asc = t.filterRows(r -> t.longVals[r][xCol] > 5);
        final int[] xGt5Desc = reverseIntArray(xGt5Asc);
        final int[] sAAsc = t.filterRows(r -> "a".equals(t.stringOrNull(r, sCol)));
        final int[] sADesc = reverseIntArray(sAAsc);
        final int[] sBAsc = t.filterRows(r -> "b".equals(t.stringOrNull(r, sCol)));
        final int[] sBDesc = reverseIntArray(sBAsc);
        final int[] sABAsc = t.filterRows(r -> {
            final String s = t.stringOrNull(r, sCol);
            return "a".equals(s) || "b".equals(s);
        });
        final int[] sThenTsAsc = concatIntArrays(sAAsc, sBAsc);
        final int[] sThenTsDesc = concatIntArrays(sADesc, sBDesc);
        final int[] descLim15k = Arrays.copyOf(allDesc, Math.min(15_000, allDesc.length));
        final int[] abLim9k = Arrays.copyOf(sABAsc, Math.min(9_000, sABAsc.length));
        final int[] sortedByT2 = t.sortedRows(Comparator.comparing((Integer r) -> t.isNull[r][t2Col] ? 0 : 1)
                .thenComparingLong(r -> t.isNull[r][t2Col] ? Long.MIN_VALUE : t.longVals[r][t2Col]));
        return new int[][]{
                allAsc, xGt5Asc, allDesc, xGt5Desc,
                sAAsc, sABAsc, sADesc,
                sThenTsAsc, sThenTsDesc,
                descLim15k, abLim9k, sortedByT2
        };
    }

    private static TableData buildMinNanoTableData() {
        final int n = 40;
        final String[] names = {"ts", "v"};
        final int[] types = {ColumnType.TIMESTAMP_NANO, ColumnType.INT};
        final String[][] cells = new String[n][2];
        final boolean[][] isNull = new boolean[n][2];
        final long[][] longVals = new long[n][2];
        final double[][] doubleVals = new double[n][2];
        final Object[][] keyVals = new Object[n][2];
        final StringSink sink = new StringSink();
        for (int i = 0; i < n; i++) {
            final int v = i + 1;
            final long ts = -9_223_372_036_854_775_807L + v * 20_000_000_000_000L;
            sink.clear();
            NanosTimestampDriver.INSTANCE.append(sink, ts);
            cells[i][0] = sink.toString();
            longVals[i][0] = ts;
            doubleVals[i][0] = (double) ts;
            keyVals[i][0] = ts;
            cells[i][1] = Integer.toString(v);
            longVals[i][1] = v;
            doubleVals[i][1] = v;
            keyVals[i][1] = (long) v;
        }
        return new TableData(names, types, n, cells, isNull, longVals, doubleVals, keyVals);
    }

    private static int compareNullableStrings(@Nullable String a, @Nullable String b) {
        if (a == null) {
            return b == null ? 0 : -1;
        }
        if (b == null) {
            return 1;
        }
        return a.compareTo(b);
    }

    private static int compareUtf8(String a, String b) {
        final byte[] ab = a.getBytes(StandardCharsets.UTF_8);
        final byte[] bb = b.getBytes(StandardCharsets.UTF_8);
        final int lim = Math.min(ab.length, bb.length);
        for (int i = 0; i < lim; i++) {
            final int cmp = Integer.compare(ab[i] & 0xFF, bb[i] & 0xFF);
            if (cmp != 0) {
                return cmp;
            }
        }
        return Integer.compare(ab.length, bb.length);
    }

    private static int[] concatIntArrays(int[] a, int[] b) {
        final int[] out = new int[a.length + b.length];
        System.arraycopy(a, 0, out, 0, a.length);
        System.arraycopy(b, 0, out, a.length, b.length);
        return out;
    }

    private static String dropFirstColumn(String tsv) {
        final String[] lines = tsv.split("\n", -1);
        final StringSink sink = new StringSink();
        for (int i = 0; i < lines.length - 1; i++) {
            final int tab = lines[i].indexOf('\t');
            sink.put(tab >= 0 ? lines[i].substring(tab + 1) : lines[i]).put('\n');
        }
        return sink.toString();
    }

    private static String expectedBoundedHourly() {
        final StringSink sink = new StringSink();
        sink.put("ts\tk\tfirst\targ_max\n");
        for (int b = 0; b < 250; b++) {
            final long bucketTs = (1 + 200L * b) * 18_000_000L;
            final StringSink tsText = new StringSink();
            MicrosTimestampDriver.INSTANCE.append(tsText, bucketTs);
            final long lo = 1 + 200L * b;
            final long hi = lo + 199;
            for (long x = lo; x <= hi; x++) {
                if (x % 7 == 0) {
                    continue;
                }
                sink.put(tsText).put('\t').put(x % 200).put('\t').put(x + 1).put('\t').put(x).put('\n');
            }
        }
        return sink.toString();
    }

    private static String expectedBoundedMicros() {
        final StringSink sink = new StringSink();
        sink.put("ts\tfirst\targ_max\n");
        for (long x = 1; x <= 50_000; x++) {
            if (x % 7 == 0) {
                continue;
            }
            MicrosTimestampDriver.INSTANCE.append(sink, x * 18_000_000L);
            sink.put('\t').put(x + 1).put('\t').put(x).put('\n');
        }
        return sink.toString();
    }

    private static String expectedConsumedChunksKeyed(int rowCount, boolean isLinear) {
        final StringSink sink = new StringSink();
        sink.put("ts\tk\ts\n");
        final long maxTs = 2L * rowCount;
        for (long ts = 2; ts <= maxTs; ts++) {
            final StringSink tsText = new StringSink();
            MicrosTimestampDriver.INSTANCE.append(tsText, ts);
            // key 0: data at ts = 2 (x = 1), ts = 8 (x = 4), ts = 10 (x = 5), ..., ts = 2 * rowCount (x = rowCount)
            final long val0;
            if (ts == 2) {
                val0 = 1;
            } else if (ts >= 8) {
                val0 = ts / 2;
            } else {
                // ts in {3, 4, 5, 6, 7}: gap between (2, 1) and (8, 4)
                val0 = isLinear ? InterpolationUtil.interpolateLong(ts, 2, 1, 8, 4) : 1;
            }
            sink.put(tsText).put("\t0\t").put(val0).put('\n');
            // key 1: data at ts = 4 (x = 2) and ts = 6 (x = 3)
            sink.put(tsText).put("\t1\t");
            if (ts == 4) {
                sink.put(2);
            } else if (ts == 6) {
                sink.put(3);
            } else if (ts == 5) {
                sink.put(2);
            } else if (ts < 4) {
                if (isLinear) {
                    sink.put(InterpolationUtil.interpolateLong(ts, 4, 2, 6, 3));
                } else {
                    sink.put("null");
                }
            } else {
                // ts >= 7: trailing gap; under FILL(LINEAR) extrapolates through (near=5, y=2) and (6, 3) -> ts - 3
                sink.put(isLinear ? InterpolationUtil.interpolateLong(ts, 5, 2, 6, 3) : 3);
            }
            sink.put('\n');
        }
        return sink.toString();
    }

    private static String expectedConsumedChunksUnkeyed(int rowCount) {
        final StringSink sink = new StringSink();
        sink.put("ts\ts\n");
        final long maxTs = 2L * rowCount;
        // Data rows at ts = 2*i have sum = i. At odd ts = 2*i + 1, both PREV and LINEAR (trunc(i + 0.5)) give i.
        for (long ts = 2; ts <= maxTs; ts++) {
            MicrosTimestampDriver.INSTANCE.append(sink, ts);
            sink.put('\t').put(ts / 2).put('\n');
        }
        return sink.toString();
    }

    private static String expectedGroupingSetsSampleBy(TableData allTypes, int q) throws Exception {
        final int tsCol = allTypes.colIndex("ts");
        final int symCol = allTypes.colIndex("a_symbol");
        final int boolCol = allTypes.colIndex("a_boolean");
        final int intCol = allTypes.colIndex("a_int");
        final int longCol = allTypes.colIndex("a_long");
        final IntPredicate gt0 = r -> !allTypes.isNull[r][intCol] && allTypes.longVals[r][intCol] > 0;
        final IntPredicate gt900 = r -> !allTypes.isNull[r][intCol] && allTypes.longVals[r][intCol] > 900;
        return switch (q) {
            case 0 -> groupingSetsSampleBy(
                    allTypes, null, tsCol, new int[]{symCol}, new int[][]{{0}, {}}, "g",
                    new SampleByAgg[]{SampleByAgg.sumInt("s", intCol)},
                    SampleBySpecModel.calendar(1, 'd', null, null, null, null)
            );
            case 1 -> groupingSetsSampleBy(
                    allTypes, gt0, tsCol, new int[]{symCol, boolCol}, new int[][]{{0, 1}, {0}, {1}, {}}, "g",
                    new SampleByAgg[]{SampleByAgg.count("c")},
                    SampleBySpecModel.calendar(6, 'h', null, null, null, null)
            );
            case 2 -> groupingSetsSampleBy(
                    allTypes, null, tsCol, new int[]{symCol}, new int[][]{{0}, {}}, "g",
                    new SampleByAgg[]{SampleByAgg.sumLong("s", longCol)},
                    SampleBySpecModel.calendar(1, 'd', null, null, null, null).fill(FillSpecModel.nulls())
            );
            case 3 -> groupingSetsSampleBy(
                    allTypes, gt900, tsCol, new int[]{boolCol}, new int[][]{{0}, {}}, null,
                    new SampleByAgg[]{SampleByAgg.sumLong("s", longCol), SampleByAgg.maxInt("m", intCol)},
                    SampleBySpecModel.calendar(1, 'h', null, null, null, null)
                            .fill(FillSpecModel.perColumn(FillCol.constant("0"), FillCol.constant("7")))
            );
            case 4 -> groupingSetsSampleBy(
                    allTypes, gt900, tsCol, new int[]{boolCol}, new int[][]{{0}, {}}, null,
                    new SampleByAgg[]{SampleByAgg.count("c")},
                    SampleBySpecModel.calendar(1, 'h', null, null, "2023-12-31", "2024-01-05").fill(FillSpecModel.nulls())
            );
            case 5 -> groupingSetsSampleBy(
                    allTypes, null, tsCol, new int[]{symCol}, new int[][]{{0}, {}}, null,
                    new SampleByAgg[]{SampleByAgg.count("c")},
                    SampleBySpecModel.calendar(1, 'd', "Europe/Berlin", null, null, null)
            );
            case 6 -> groupingSetsSampleBy(
                    allTypes, gt0, tsCol, new int[]{symCol}, new int[][]{{0}, {}}, null,
                    new SampleByAgg[]{SampleByAgg.count("c")},
                    SampleBySpecModel.calendar(1, 'd', null, null, null, null)
            );
            case 7 -> groupingSetsSampleBy(
                    allTypes, gt900, tsCol, new int[]{boolCol}, new int[][]{{0}, {}}, null,
                    new SampleByAgg[]{SampleByAgg.count("c")},
                    SampleBySpecModel.calendar(1, 'd', null, null, "2023-12-31", "2024-01-03").fill(FillSpecModel.nulls())
            );
            default -> throw new IllegalArgumentException("unexpected grouping sets query: " + q);
        };
    }

    private static String expectedHaversineManyKeys() {
        final long base = MicrosTimestampDriver.floor("2024-01-01");
        final long hour = 3_600_000_000L;
        final StringSink sink = new StringSink();
        sink.put("ts\tid\th\n");
        // For x = 1..100_000: ts = base + (x - 1) * 3_600_000L. Bucket b = (x - 1) / 1000 (0..99).
        // Each id in 0..999 has exactly one row per hour b:
        //   id > 0: x(b, id) = 1000 * b + id
        //   id = 0: x(b, 0)  = 1000 * (b + 1)
        // Within each bucket there is 1 point -> own length = 0.0.
        // Because every key starts at bucket 0 (is_joined = true), each bucket b receives boundary portions
        // from (b - 1, b) (if b > 0) and (b, b + 1) (if b < 99).
        final double[] prevDist = new double[1_000];
        final double[] nextDist = new double[1_000];
        for (int b = 0; b < 100; b++) {
            final long bucketStart = base + b * hour;
            final long bucketEnd = bucketStart + hour;
            final StringSink tsText = new StringSink();
            MicrosTimestampDriver.INSTANCE.append(tsText, bucketStart);
            for (int ord = 1; ord <= 1_000; ord++) {
                final int id = ord % 1_000;
                final long x = 1_000L * b + ord;
                final long ts = base + (x - 1) * 3_600_000L;
                final double lat = (x * 7L) % 90L;
                final double lon = (x * 13L) % 180L;
                double total = 0.0;
                if (b > 0) {
                    final long prevTs = ts - hour;
                    total += ((ts - bucketStart) * prevDist[id]) / (double) (ts - prevTs);
                }
                if (b < 99) {
                    final long nextX = x + 1_000L;
                    final long nextTs = ts + hour;
                    final double nextLat = (nextX * 7L) % 90L;
                    final double nextLon = (nextX * 13L) % 180L;
                    final double d = HaversineDistDegreeGroupByFunction.calculateHaversineDistanceFromDegrees(lat, lon, nextLat, nextLon, 0.0);
                    nextDist[id] = d;
                    total += ((bucketEnd - ts) * d) / (double) (nextTs - ts);
                }
                prevDist[id] = nextDist[id];
                sink.put(tsText).put('\t').put(id).put('\t').put(Numbers.roundHalfUpPosScale(total, 3)).put('\n');
            }
        }
        return sink.toString();
    }

    private static String expectedLateFirstObservation(int filterIdx, int fillIdx) {
        final StringSink sink = new StringSink();
        sink.put("ts\tc\ts\tf\n");
        if (filterIdx == 4) {
            return sink.toString();
        }
        final long base = MicrosTimestampDriver.floor("2024-01-01T00:07");
        final long step = 7_000_000L;
        final long bucketWidth = 9L * 60_000_000L;
        long firstTs = Numbers.LONG_NULL;
        long curBucket = Numbers.LONG_NULL;
        long curCount = 0;
        long curSum = 0;
        long curFirst = 0;
        long prevCount = 0;
        long prevSum = 0;
        long prevFirst = 0;
        for (int x = 1; x <= 20_000; x++) {
            final boolean keep = switch (filterIdx) {
                case 0 -> true;
                case 1 -> x > 256;
                case 2 -> x > 19_990;
                case 3 -> x % 1_000 == 999;
                default -> false;
            };
            if (!keep) {
                continue;
            }
            final long ts = base + (x - 1L) * step;
            if (firstTs == Numbers.LONG_NULL) {
                firstTs = ts;
                curBucket = ts;
            }
            final long b = firstTs + ((ts - firstTs) / bucketWidth) * bucketWidth;
            if (b != curBucket) {
                appendLateRow(sink, curBucket, curCount, curSum, curFirst);
                prevCount = curCount;
                prevSum = curSum;
                prevFirst = curFirst;
                if (fillIdx != 0) {
                    for (long gap = curBucket + bucketWidth; gap < b; gap += bucketWidth) {
                        MicrosTimestampDriver.INSTANCE.append(sink, gap);
                        if (fillIdx == 1) {
                            sink.put('\t').put(prevCount).put('\t').put(prevSum).put('\t').put(prevFirst).put('\n');
                        } else {
                            sink.put("\tnull\tnull\tnull\n");
                        }
                    }
                }
                curBucket = b;
                curCount = 0;
                curSum = 0;
                curFirst = 0;
            }
            if (curCount == 0) {
                curFirst = x;
            }
            curCount++;
            curSum += x;
        }
        if (curCount > 0) {
            appendLateRow(sink, curBucket, curCount, curSum, curFirst);
        }
        return sink.toString();
    }

    private static void appendLateRow(StringSink sink, long bucket, long count, long sum, long first) {
        MicrosTimestampDriver.INSTANCE.append(sink, bucket);
        sink.put('\t').put(count).put('\t').put(sum).put('\t').put(first).put('\n');
    }

    private static String expectedLateNullT2(TableData late) throws Exception {
        final int vCol = late.colIndex("v");
        final int t2Col = late.colIndex("t2");
        final int[] order = late.sortedRows(Comparator.comparing((Integer r) -> late.isNull[r][t2Col] ? 0 : 1)
                .thenComparingLong(r -> late.isNull[r][t2Col] ? Long.MIN_VALUE : late.longVals[r][t2Col]));
        final long bucketWidth = 9L * 60_000_000L;
        final StringSink sink = new StringSink();
        sink.put("t2\tc\ts\n");
        long nullCount = 0;
        long nullSum = 0;
        long firstNonNull = Numbers.LONG_NULL;
        long curBucket = Numbers.LONG_NULL;
        long curCount = 0;
        long curSum = 0;
        for (int r : order) {
            final long v = late.longVals[r][vCol];
            if (late.isNull[r][t2Col]) {
                nullCount++;
                nullSum += v;
                continue;
            }
            if (nullCount > 0) {
                sink.put('\t').put(nullCount).put('\t').put(nullSum).put('\n');
                nullCount = 0;
            }
            final long ts = late.longVals[r][t2Col];
            if (firstNonNull == Numbers.LONG_NULL) {
                firstNonNull = ts;
                curBucket = ts;
            }
            final long b = firstNonNull + ((ts - firstNonNull) / bucketWidth) * bucketWidth;
            if (b != curBucket) {
                MicrosTimestampDriver.INSTANCE.append(sink, curBucket);
                sink.put('\t').put(curCount).put('\t').put(curSum).put('\n');
                curBucket = b;
                curCount = 0;
                curSum = 0;
            }
            curCount++;
            curSum += v;
        }
        if (nullCount > 0) {
            sink.put('\t').put(nullCount).put('\t').put(nullSum).put('\n');
        }
        if (curCount > 0) {
            MicrosTimestampDriver.INSTANCE.append(sink, curBucket);
            sink.put('\t').put(curCount).put('\t').put(curSum).put('\n');
        }
        return sink.toString();
    }

    private static String expectedLatestIndexQuery(
            String table,
            TableData data,
            TableData keysData,
            int queryIndex,
            String bind0
    ) {
        final int tsCol = data.colIndex("ts");
        final int symCol = data.colIndex("sym");
        final int vCol = data.colIndex("v");
        final int wCol = data.colIndex("w");
        final long ts20240102 = MicrosTimestampDriver.floor("2024-01-02");
        final long ts20240103 = MicrosTimestampDriver.floor("2024-01-03");
        final long ts20240103T19 = MicrosTimestampDriver.floor("2024-01-03T19");
        final long ts20240104T12 = MicrosTimestampDriver.floor("2024-01-04T12");
        final long ts20240105 = MicrosTimestampDriver.floor("2024-01-05");
        if (queryIndex < 80) {
            final int k = queryIndex / 10;
            final int sub = queryIndex % 10;
            final Set<String> subKeys = switch (k) {
                case 6 -> keysData.distinctStrings(0, null);
                case 7 -> keysData.distinctStrings(0, r -> !"C".equals(keysData.stringOrNull(r, 0)));
                default -> null;
            };
            final IntPredicate keyPred = r -> {
                final String sym = data.stringOrNull(r, symCol);
                return switch (k) {
                    case 0 -> "AB".equals(sym);
                    case 1 -> Objects.equals(bind0, sym);
                    case 2 -> sym == null;
                    case 3 -> "Q".equals(sym);
                    case 4 -> "AA".equals(sym) || "C".equals(sym);
                    case 5 -> "E".equals(sym) || sym == null || "Z".equals(sym);
                    case 6, 7 -> subKeys.contains(sym);
                    default -> false;
                };
            };
            final long keysCount = keysData.rowCount;
            final IntPredicate fullPred = r -> {
                if (!keyPred.test(r)) {
                    return false;
                }
                return switch (sub) {
                    case 0, 8 -> true;
                    case 1 -> !data.isNull[r][vCol] && data.longVals[r][vCol] % 7 == 0;
                    case 2 -> !data.isNull[r][vCol] && data.longVals[r][vCol] > 1_000_000;
                    case 3 -> data.longVals[r][tsCol] < ts20240104T12;
                    case 4 -> data.longVals[r][tsCol] < ts20240103T19;
                    case 5 ->
                            data.longVals[r][tsCol] < ts20240103T19 && !data.isNull[r][vCol] && data.longVals[r][vCol] % 7 == 0;
                    case 6 -> !data.isNull[r][vCol] && data.longVals[r][vCol] > keysCount;
                    case 7 -> data.longVals[r][tsCol] >= ts20240102 && data.longVals[r][tsCol] < ts20240103;
                    case 9 -> !data.isNull[r][wCol] && data.longVals[r][wCol] > 100;
                    default -> false;
                };
            };
            final int[] proj = sub == 8 ? new int[]{symCol, vCol} : sub == 9 ? new int[]{vCol, wCol} : null;
            if (sub == 8 && "pt".equals(table) && (k == 4 || k == 5)) {
                final String[] listed = k == 4 ? new String[]{"AA", "C"} : new String[]{"E", null, "Z"};
                return latestOnTableListed(data, fullPred, tsCol, symCol, listed, proj);
            }
            return latestOnTable(data, fullPred, tsCol, new int[]{symCol}, proj);
        }
        return switch (queryIndex) {
            case 80 -> latestOnTable(data, null, tsCol, new int[]{symCol}, null);
            case 81 -> latestOnTable(data, r -> data.longVals[r][tsCol] < ts20240105, tsCol, new int[]{symCol}, null);
            case 82 ->
                    latestOnTable(data, r -> data.longVals[r][tsCol] >= ts20240102 && data.longVals[r][tsCol] < ts20240103,
                            tsCol, new int[]{symCol}, new int[]{symCol, wCol});
            case 83 -> {
                final int[] winners = latestWinners(data, data.filterRows(r -> {
                    final String sym = data.stringOrNull(r, symCol);
                    return "AA".equals(sym) || "C".equals(sym) || "Q".equals(sym);
                }), tsCol, new int[]{symCol}, LatestOrder.TABLE);
                long maxV = Numbers.LONG_NULL;
                for (int r : winners) {
                    if (!data.isNull[r][vCol] && (maxV == Numbers.LONG_NULL || data.longVals[r][vCol] > maxV)) {
                        maxV = data.longVals[r][vCol];
                    }
                }
                final StringSink sink = new StringSink();
                sink.put("c\tm\n").put(winners.length).put('\t');
                putLong(sink, maxV).put('\n');
                yield sink.toString();
            }
            case 84 -> {
                final int[] winners = latestWinners(data, data.filterRows(r -> {
                    final String sym = data.stringOrNull(r, symCol);
                    return "AA".equals(sym) || "C".equals(sym) || "Q".equals(sym);
                }), tsCol, new int[]{symCol}, LatestOrder.TABLE);
                final List<int[]> pairs = new ArrayList<>();
                for (int lr : winners) {
                    final String ls = data.stringOrNull(lr, symCol);
                    for (int kr = 0; kr < keysData.rowCount; kr++) {
                        if (Objects.equals(ls, keysData.stringOrNull(kr, 0))) {
                            pairs.add(new int[]{lr, kr});
                        }
                    }
                }
                pairs.sort((a, b) -> compareNullableStrings(data.stringOrNull(a[0], symCol), data.stringOrNull(b[0], symCol)));
                final StringSink sink = new StringSink();
                sink.put("sym\tv\tk\n");
                for (int[] pair : pairs) {
                    sink.put(data.cells[pair[0]][symCol]).put('\t')
                            .put(data.cells[pair[0]][vCol]).put('\t')
                            .put(keysData.cells[pair[1]][0]).put('\n');
                }
                yield sink.toString();
            }
            case 85 -> {
                final int[] aa = latestWinners(data, data.filterRows(r -> "AA".equals(data.stringOrNull(r, symCol))), tsCol, new int[]{symCol}, LatestOrder.TABLE);
                final int[] q = latestWinners(data, data.filterRows(r -> "Q".equals(data.stringOrNull(r, symCol))), tsCol, new int[]{symCol}, LatestOrder.TABLE);
                yield formatTableRows(data, concatIntArrays(aa, q), null);
            }
            case 86 -> {
                final int[] winners = latestWinners(data, data.filterRows(r -> {
                    final String sym = data.stringOrNull(r, symCol);
                    return "AA".equals(sym) || "C".equals(sym) || "Q".equals(sym);
                }), tsCol, new int[]{symCol}, LatestOrder.TABLE);
                final Integer[] boxed = new Integer[winners.length];
                for (int i = 0; i < winners.length; i++) {
                    boxed[i] = winners[i];
                }
                Arrays.sort(boxed, (a, b) -> {
                    if (data.isNull[a][vCol] && data.isNull[b][vCol]) {
                        return 0;
                    }
                    if (data.isNull[a][vCol]) {
                        return 1;
                    }
                    if (data.isNull[b][vCol]) {
                        return -1;
                    }
                    return Long.compare(data.longVals[b][vCol], data.longVals[a][vCol]);
                });
                final int take = Math.min(2, boxed.length);
                final int[] top = new int[take];
                for (int i = 0; i < take; i++) {
                    top[i] = boxed[i];
                }
                yield formatTableRows(data, top, null);
            }
            case 87 -> {
                final int[] winners = latestWinners(data, data.filterRows(r -> {
                    final String sym = data.stringOrNull(r, symCol);
                    return "AA".equals(sym) || "C".equals(sym) || "Q".equals(sym);
                }), tsCol, new int[]{symCol}, LatestOrder.TABLE);
                final int[] last = winners.length > 0 ? new int[]{winners[winners.length - 1]} : new int[0];
                yield formatTableRows(data, last, null);
            }
            default -> throw new IllegalArgumentException("unexpected index query: " + queryIndex);
        };
    }

    private static String expectedLatestLcOrLr(int rows, long stepMicros) {
        final long base = MicrosTimestampDriver.floor("2024-01-01");
        final StringSink sink = new StringSink();
        sink.put("x\tk\tp\tts\n");
        // x = 1..rows, k = x % 4000. First appearance order of k is 1..3999, 0, which matches x = rows - 3999 .. rows.
        for (int x = rows - 3_999; x <= rows; x++) {
            sink.put(x).put('\t').put(x % 4_000).put('\t');
            appendLpad(sink, x, 256, 'z');
            sink.put('\t');
            MicrosTimestampDriver.INSTANCE.append(sink, base + (x - 1L) * stepMicros);
            sink.put('\n');
        }
        return sink.toString();
    }

    private static String expectedLatestLi(@Nullable String[] keys, long tsExclusiveUpper) {
        final long base = MicrosTimestampDriver.floor("2024-01-01");
        final long step = 10_000_000L;
        final Set<String> allowed = keys == null ? null : new HashSet<>(Arrays.asList(keys));
        final int[] winnerByKey = new int[100];
        for (int x = 1; x <= 3_000; x++) {
            final long ts = base + (x - 1L) * step;
            if (ts >= tsExclusiveUpper) {
                break;
            }
            final int k = x % 100;
            if (allowed != null && !allowed.contains("k" + k)) {
                continue;
            }
            winnerByKey[k] = x;
        }
        final IntList winners = new IntList();
        for (int x : winnerByKey) {
            if (x > 0) {
                winners.add(x);
            }
        }
        winners.sortGroups(1);
        final StringSink sink = new StringSink();
        sink.put("x\tk\tpayload\tts\n");
        for (int i = 0, n = winners.size(); i < n; i++) {
            final int x = winners.getQuick(i);
            sink.put(x).put("\tk").put(x % 100).put('\t');
            appendLpad(sink, x, 512, 'z');
            sink.put('\t');
            MicrosTimestampDriver.INSTANCE.append(sink, base + (x - 1L) * step);
            sink.put('\n');
        }
        return sink.toString();
    }

    private static String expectedLatestOnTableJoin(TableData t, TableData u, int q) {
        final int tsCol = 0;
        final int sCol = 1;
        final int aCol = 5;
        final int[] lRows = switch (q) {
            case 0, 2 -> latestWinners(t, allRowIndices(t.rowCount), tsCol, new int[]{sCol}, LatestOrder.TABLE);
            case 1 ->
                    latestWinners(t, t.filterRows(r -> t.longVals[r][aCol] > 3), tsCol, new int[]{sCol}, LatestOrder.TABLE);
            default -> throw new IllegalArgumentException("unexpected join query: " + q);
        };
        final StringSink sink = new StringSink();
        if (q == 0) {
            sink.put("a\tb\n");
            for (int lr : lRows) {
                final String ls = t.stringOrNull(lr, sCol);
                for (int ur = 0; ur < u.rowCount; ur++) {
                    if (Objects.equals(ls, u.stringOrNull(ur, 0))) {
                        sink.put(t.cells[lr][aCol]).put('\t').put(u.cells[ur][1]).put('\n');
                    }
                }
            }
        } else if (q == 1) {
            sink.put("b\ta\n");
            for (int ur = 0; ur < u.rowCount; ur++) {
                final String us = u.stringOrNull(ur, 0);
                for (int lr : lRows) {
                    if (Objects.equals(us, t.stringOrNull(lr, sCol))) {
                        sink.put(u.cells[ur][1]).put('\t').put(t.cells[lr][aCol]).put('\n');
                    }
                }
            }
        } else {
            sink.put("b\ta\n");
            for (int ur = 0; ur < u.rowCount; ur++) {
                final String us = u.stringOrNull(ur, 0);
                boolean matched = false;
                for (int lr : lRows) {
                    if (Objects.equals(us, t.stringOrNull(lr, sCol))) {
                        sink.put(u.cells[ur][1]).put('\t').put(t.cells[lr][aCol]).put('\n');
                        matched = true;
                    }
                }
                if (!matched) {
                    sink.put(u.cells[ur][1]).put("\tnull\n");
                }
            }
        }
        return sink.toString();
    }

    private static String expectedLatestOnTableQuery(TableData t, int q) {
        final int tsCol = 0;
        final int sCol = 1;
        final int kCol = 2;
        final int iCol = 3;
        final int vCol = 4;
        final int aCol = 5;
        final long ts20240102 = MicrosTimestampDriver.floor("2024-01-02");
        final long ts20240103 = MicrosTimestampDriver.floor("2024-01-03");
        final long ts20240105 = MicrosTimestampDriver.floor("2024-01-05");
        final long ts20240106 = MicrosTimestampDriver.floor("2024-01-06");
        final long ts20300101 = MicrosTimestampDriver.floor("2030-01-01");
        return switch (q) {
            case 0 -> latestOnTable(t, null, tsCol, new int[]{sCol}, null);
            case 1 -> latestOnTable(t, r -> t.longVals[r][aCol] % 3 == 0, tsCol, new int[]{sCol}, null);
            case 2 -> latestOnTable(t, r -> t.longVals[r][aCol] > 990, tsCol, new int[]{sCol}, null);
            case 3 -> latestOnTable(t, null, tsCol, new int[]{sCol, kCol}, null);
            case 4 -> latestOnTable(t, r -> "x".equals(t.stringOrNull(r, kCol)), tsCol, new int[]{sCol, kCol}, null);
            case 5 -> latestOnTable(t, r -> {
                final String k = t.stringOrNull(r, kCol);
                return ("x".equals(k) || k == null) && "A".equals(t.stringOrNull(r, sCol));
            }, tsCol, new int[]{sCol, kCol}, null);
            case 6 ->
                    latestOnTable(t, r -> "x".equals(t.stringOrNull(r, kCol)) || "A".equals(t.stringOrNull(r, sCol)), tsCol, new int[]{sCol, kCol}, null);
            case 7 -> latestOnTable(t, r -> !"x".equals(t.stringOrNull(r, kCol)), tsCol, new int[]{sCol, kCol}, null);
            case 8 -> latestOnTable(t, null, tsCol, new int[]{iCol}, null);
            case 9 -> latestOnTable(t, r -> t.longVals[r][aCol] > 500, tsCol, new int[]{iCol, sCol}, null);
            case 10 -> latestOnTable(t, null, tsCol, new int[]{vCol, sCol}, null);
            case 11 -> latestOnTable(t, r -> {
                final String s = t.stringOrNull(r, sCol);
                return "A".equals(s) || "C".equals(s);
            }, tsCol, new int[]{sCol}, null);
            case 12 -> latestOnTable(t, r -> t.longVals[r][tsCol] < ts20240103, tsCol, new int[]{sCol}, null);
            case 13 ->
                    latestOnTable(t, r -> t.longVals[r][tsCol] >= ts20240102 && t.longVals[r][tsCol] < ts20240103 && "B".equals(t.stringOrNull(r, sCol)),
                            tsCol, new int[]{sCol}, null);
            case 14 -> latestOnTable(t, r -> {
                final long ts = t.longVals[r][tsCol];
                return (ts >= ts20240102 && ts < ts20240103) || (ts >= ts20240105 && ts < ts20240106);
            }, tsCol, new int[]{sCol, kCol}, null);
            case 15 -> latestOnTable(t, r -> t.longVals[r][tsCol] > ts20300101, tsCol, new int[]{sCol}, null);
            case 16 -> latestOnTable(t, null, tsCol, new int[]{sCol}, new int[]{sCol, aCol});
            case 17 ->
                    latestOnTable(t, r -> "y".equals(t.stringOrNull(r, kCol)), tsCol, new int[]{sCol, kCol}, new int[]{aCol});
            case 18 -> {
                final int[] winners = latestWinners(t, allRowIndices(t.rowCount), tsCol, new int[]{sCol}, LatestOrder.TABLE);
                final StringSink sink = new StringSink();
                sink.put("b\ts\n");
                for (int r : winners) {
                    sink.put((int) (t.longVals[r][aCol] * 2)).put('\t').put(t.cells[r][sCol]).put('\n');
                }
                yield sink.toString();
            }
            case 19 -> {
                final int[] winners = latestWinners(t, allRowIndices(t.rowCount), tsCol, new int[]{sCol}, LatestOrder.TABLE);
                final IntList kept = new IntList();
                for (int r : winners) {
                    if (t.longVals[r][aCol] > 3) {
                        kept.add(r);
                    }
                }
                yield formatTableRows(t, toIntArray(kept), null);
            }
            case 20 -> {
                final int[] winners = latestWinners(t, t.filterRows(r -> !t.isNull[r][iCol] && t.longVals[r][iCol] > 1), tsCol, new int[]{sCol}, LatestOrder.TABLE);
                final int[] sorted = sortRowIndices(winners, (a, b) -> Long.compare(t.longVals[b][aCol], t.longVals[a][aCol]));
                yield formatTableRows(t, sorted, new int[]{sCol, aCol});
            }
            case 21 -> {
                final int[] winners = latestWinners(t, t.filterRows(r -> t.longVals[r][aCol] > 3), tsCol, new int[]{sCol}, LatestOrder.TABLE);
                final int[] sorted = sortRowIndices(winners, Comparator.comparingLong(r -> t.longVals[r][aCol]));
                yield formatTableRows(t, sorted, null);
            }
            case 22 -> {
                final int[] winners = latestWinners(t, allRowIndices(t.rowCount), tsCol, new int[]{sCol}, LatestOrder.TABLE);
                yield formatTableRows(t, Arrays.copyOf(winners, Math.min(2, winners.length)), null);
            }
            case 23 -> {
                final int[] winners = latestWinners(t, allRowIndices(t.rowCount), tsCol, new int[]{sCol}, LatestOrder.TABLE);
                final int from = Math.max(0, winners.length - 2);
                yield formatTableRows(t, Arrays.copyOfRange(winners, from, winners.length), null);
            }
            case 24 -> {
                final int[] winners = latestWinners(t, allRowIndices(t.rowCount), tsCol, new int[]{sCol, kCol}, LatestOrder.TABLE);
                int maxA = Numbers.INT_NULL;
                for (int r : winners) {
                    final int a = (int) t.longVals[r][aCol];
                    if (maxA == Numbers.INT_NULL || a > maxA) {
                        maxA = a;
                    }
                }
                final StringSink sink = new StringSink();
                sink.put("c\tm\n").put(winners.length).put('\t').put(maxA).put('\n');
                yield sink.toString();
            }
            case 25 -> {
                final int[] winners = latestWinners(t, allRowIndices(t.rowCount), tsCol, new int[]{sCol, kCol}, LatestOrder.TABLE);
                final Map<String, Long> sums = new HashMap<>();
                for (int r : winners) {
                    final String s = t.stringOrNull(r, sCol);
                    sums.merge(s, t.longVals[r][aCol], Long::sum);
                }
                final List<String> keys = new ArrayList<>(sums.keySet());
                keys.sort(BatchEngineSampleByAndFillTest::compareNullableStrings);
                final StringSink sink = new StringSink();
                sink.put("s\tsum\n");
                for (String key : keys) {
                    sink.put(key == null ? "" : key).put('\t').put(sums.get(key)).put('\n');
                }
                yield sink.toString();
            }
            case 26 -> {
                final int[] winners = latestWinners(t, allRowIndices(t.rowCount), tsCol, new int[]{sCol}, LatestOrder.TABLE);
                final int[] sorted = sortRowIndices(winners, Comparator.comparingLong(r -> t.longVals[r][aCol]));
                final StringSink sink = new StringSink();
                sink.put("s\ta\tr\n");
                for (int idx = 0; idx < sorted.length; idx++) {
                    final int r = sorted[idx];
                    sink.put(t.cells[r][sCol]).put('\t').put(t.cells[r][aCol]).put('\t').put(idx + 1).put('\n');
                }
                yield sink.toString();
            }
            case 27 -> {
                final int[] left = latestWinners(t, allRowIndices(t.rowCount), tsCol, new int[]{sCol}, LatestOrder.TABLE);
                final int[] right = latestWinners(t, t.filterRows(r -> t.longVals[r][aCol] > 990), tsCol, new int[]{sCol}, LatestOrder.TABLE);
                yield formatTableRows(t, concatIntArrays(left, right), null);
            }
            case 28 -> {
                final int[] left = latestWinners(t, allRowIndices(t.rowCount), tsCol, new int[]{sCol}, LatestOrder.TABLE);
                final int[] right = latestWinners(t, t.filterRows(r -> "x".equals(t.stringOrNull(r, kCol))), tsCol, new int[]{sCol}, LatestOrder.TABLE);
                final Set<String> rightSet = new HashSet<>();
                for (int r : right) {
                    rightSet.add(t.stringOrNull(r, sCol));
                }
                final StringSink sink = new StringSink();
                sink.put("s\n");
                final Set<String> emitted = new HashSet<>();
                for (int r : left) {
                    final String s = t.stringOrNull(r, sCol);
                    if (!rightSet.contains(s) && emitted.add(s)) {
                        sink.put(s == null ? "" : s).put('\n');
                    }
                }
                yield sink.toString();
            }
            default -> throw new IllegalArgumentException("unexpected latest query: " + q);
        };
    }

    private static String expectedLatestOnTableShape(TableData data, int shape) {
        return switch (shape) {
            case 0 -> latestOnTable(data, null, 0, new int[]{1}, null);
            case 1 ->
                    latestOnTable(data, r -> !data.isNull[r][3] && data.longVals[r][3] % 3 == 0, 0, new int[]{1}, null);
            case 2 -> latestOnTable(data, null, 0, new int[]{1, 2}, null);
            case 3 -> latestOnTable(data, null, 0, new int[]{3}, null);
            case 4 -> latestOnTable(data, r -> {
                final String s = data.stringOrNull(r, 1);
                return "A".equals(s) || "Z".equals(s);
            }, 0, new int[]{1}, null);
            case 5 -> latestOnTable(data, r -> !"A".equals(data.stringOrNull(r, 1)), 0, new int[]{1}, null);
            case 6 -> "s\ta\n";
            default -> throw new IllegalArgumentException("unexpected shape: " + shape);
        };
    }

    private static String expectedLatestOverSampleByAllTypes(
            TableData allTypes,
            String keyColName,
            String agg1Spec,
            String agg2Spec
    ) throws Exception {
        final int tsCol = allTypes.colIndex("ts");
        final int keyCol = allTypes.colIndex(keyColName);
        final int longCol = allTypes.colIndex("a_long");
        final int vcCol = allTypes.colIndex("a_varchar");
        final SampleByAgg[] aggs = {
                SampleByAgg.sumLong("s", longCol),
                SampleByAgg.last("l", vcCol)
        };
        return latestOverSampleBy1hAllTypes(allTypes, tsCol, keyCol, aggs);
    }

    private static String expectedLatestOverSampleByAllTypesCount(TableData allTypes) throws Exception {
        final int tsCol = allTypes.colIndex("ts");
        final int keyCol = allTypes.colIndex("a_short");
        return latestOverSampleBy1hAllTypes(allTypes, tsCol, keyCol, new SampleByAgg[]{SampleByAgg.count("c")});
    }

    private static String expectedLatestPt(int mod, boolean includeArray) {
        final LinkedHashMap<Long, Integer> winners = new LinkedHashMap<>();
        for (int x = 1; x <= 9_000; x++) {
            final long key = (x % 4 == 0) ? Numbers.LONG_NULL : (long) (x % mod);
            winners.put(key, x);
        }
        final StringSink sink = new StringSink();
        sink.put(includeArray ? "k\tr\ta\tts\n" : "k\tr\tts\n");
        for (Map.Entry<Long, Integer> entry : winners.entrySet()) {
            final long key = entry.getKey();
            final int x = entry.getValue();
            if (key == Numbers.LONG_NULL) {
                sink.put("null");
            } else {
                sink.put(key);
            }
            // RECORD prints empty string; text[] prints "{i,b}" for non-null i and "" for NULL i
            sink.put("\t\t");
            if (includeArray) {
                if (x % 4 != 0) {
                    sink.put('{').put(x).put(",b}");
                }
                sink.put('\t');
            }
            MicrosTimestampDriver.INSTANCE.append(sink, (x - 1L) * 1_000_000L);
            sink.put('\n');
        }
        return sink.toString();
    }

    private static String expectedLatestRowsWideShape(int rows, int shape) {
        final long base = MicrosTimestampDriver.floor("2024-01-01");
        final long step = 30_000_000_000L / rows;
        final IntList winners = new IntList();
        switch (shape) {
            case 0, 1 -> {
                for (int x = rows - 9_999; x <= rows; x++) {
                    winners.add(x);
                }
            }
            case 2 -> {
                final int[] win = new int[10_000];
                for (int x = 1; x <= rows; x++) {
                    if (x % 3 != 1) {
                        win[x % 10_000] = x;
                    }
                }
                for (int x : win) {
                    if (x > 0) {
                        winners.add(x);
                    }
                }
                winners.sortGroups(1);
            }
            case 3 -> {
                // Derived input ORDER BY ts DESC: KEY_FIRST_APPEARANCE order is rows, rows - 1, ..., rows - 9999
                for (int x = rows; x >= rows - 9_999; x--) {
                    winners.add(x);
                }
            }
            case 4 -> {
                for (int x = rows - 49; x <= rows; x++) {
                    winners.add(x);
                }
            }
            case 5 -> {
                // s3, s17, s40 in table order
                final int[] keys = {3, 17, 40};
                for (int k : keys) {
                    int x = rows - ((rows - k) % 50);
                    winners.add(x);
                }
                winners.sortGroups(1);
            }
            default -> throw new IllegalArgumentException("unexpected wide shape: " + shape);
        }
        final StringSink sink = new StringSink();
        sink.put("x\tk\ts\tpayload\tts\n");
        for (int i = 0, n = winners.size(); i < n; i++) {
            final int x = winners.getQuick(i);
            sink.put(x).put('\t').put(x % 10_000).put("\ts").put(x % 50).put('\t');
            appendLpad(sink, x, 512, 'z');
            sink.put('\t');
            MicrosTimestampDriver.INSTANCE.append(sink, base + (x - 1L) * step);
            sink.put('\n');
        }
        return sink.toString();
    }

    private static String expectedSampleByKernelQuery(TableData sk, int q, boolean withSums) throws Exception {
        final ObjList<SampleByAgg> callAggs = new ObjList<>();
        callAggs.add(SampleByAgg.count("c"));
        callAggs.add(SampleByAgg.sumLong("s", 2));
        callAggs.add(SampleByAgg.minInt("mi", 4));
        callAggs.add(SampleByAgg.maxDouble("ma", 3));
        callAggs.add(SampleByAgg.first("f", 2));
        callAggs.add(SampleByAgg.last("l", 3));
        callAggs.add(SampleByAgg.sumLongTimes2("s2", 2));
        callAggs.add(SampleByAgg.countDistinct("cd", 4));
        callAggs.add(SampleByAgg.stringAgg("sa", 5, ","));
        callAggs.add(SampleByAgg.minVarchar("mv", 6));
        callAggs.add(SampleByAgg.approxPercentileInt("p", 4, 0.5));
        callAggs.add(SampleByAgg.firstMod100Decimal("fd", 2));
        if (withSums) {
            callAggs.add(SampleByAgg.avgDouble("a", 3));
            callAggs.add(SampleByAgg.ksumDouble("ks", 3));
        }
        final SampleByAgg[] fullCalls = toAggArray(callAggs);
        return switch (q) {
            case 0 -> sampleBy(sk, null, 7, new int[]{}, fullCalls, SampleBySpecModel.firstObs(1, 's'));
            case 1 -> sampleBy(sk, null, 7, new int[]{1}, fullCalls, SampleBySpecModel.firstObs(1, 'm'));
            case 2 ->
                    limitRows(sampleBy(sk, r -> sk.longVals[r][0] % 3 != 1, 7, new int[]{1}, fullCalls, SampleBySpecModel.firstObs(7, 's')), 2_500);
            case 3 -> sampleBy(sk, null, 7, new int[]{}, new SampleByAgg[]{
                    SampleByAgg.count("c"), SampleByAgg.sumLong("s", 2), SampleByAgg.avgDouble("a", 3), SampleByAgg.minInt("m", 4)
            }, SampleBySpecModel.firstObs(30, 's').fill(FillSpecModel.nulls()));
            case 4 -> sampleBy(sk, null, 7, new int[]{1}, new SampleByAgg[]{
                    SampleByAgg.count("c"), SampleByAgg.sumLong("s", 2), SampleByAgg.last("l", 3)
            }, SampleBySpecModel.firstObs(1, 'm').fill(FillSpecModel.prev()));
            case 5 -> sampleBy(sk, null, 7, new int[]{}, new SampleByAgg[]{
                    SampleByAgg.count("c"), SampleByAgg.sumInt("s", 4), SampleByAgg.maxDouble("m", 3)
            }, SampleBySpecModel.firstObs(30, 's').fill(FillSpecModel.perColumn(FillCol.constant("7"), FillCol.constant("8"), FillCol.constant("9.5"))));
            case 6 -> sampleBy(sk, null, 7, new int[]{}, new SampleByAgg[]{
                    SampleByAgg.sumInt("s", 4), SampleByAgg.avgDouble("a", 3), SampleByAgg.first("f", 4)
            }, SampleBySpecModel.calendar(30, 's', null, null, null, null).fill(FillSpecModel.singleLinear()));
            case 7 -> sampleBy(sk, null, 7, new int[]{1}, new SampleByAgg[]{
                    SampleByAgg.sumInt("s", 4), SampleByAgg.avgDouble("a", 3)
            }, SampleBySpecModel.calendar(5, 'm', null, null, null, null).fill(FillSpecModel.singleLinear()));
            case 8 -> sampleBy(sk, null, 7, new int[]{}, new SampleByAgg[]{
                    SampleByAgg.haversine("h", 3, 3, 7), SampleByAgg.sumInt("s", 4)
            }, SampleBySpecModel.calendar(1, 'm', null, null, null, null).fill(FillSpecModel.singleLinear()));
            case 9 -> sampleBy(sk, null, 7, new int[]{1}, new SampleByAgg[]{
                    SampleByAgg.haversine("h", 4, 3, 7)
            }, SampleBySpecModel.calendar(2, 'm', null, null, null, null).fill(FillSpecModel.singleLinear()));
            case 10 -> sampleBy(sk, null, 7, new int[]{1}, new SampleByAgg[]{
                    SampleByAgg.firstRowIndex("q"), SampleByAgg.count("c")
            }, SampleBySpecModel.firstObs(1, 'm'));
            case 11 -> tailRows(sampleBy(sk, null, 7, new int[]{}, new SampleByAgg[]{
                    SampleByAgg.count("c"), SampleByAgg.sumLong("s", 2)
            }, SampleBySpecModel.firstObs(1, 'h')), 3);
            default -> throw new IllegalArgumentException("unexpected kernel query: " + q);
        };
    }

    private static String expectedShKeyed() {
        final StringSink sink = new StringSink();
        sink.put("ts\tk\tcd\tp\n");
        final HashSet<Long> s0 = new HashSet<>();
        final HashSet<Long> s1 = new HashSet<>();
        final DoubleHistogram h0 = new DoubleHistogram(1000, 1);
        final DoubleHistogram h1 = new DoubleHistogram(1000, 1);
        h0.setAutoResize(true);
        h1.setAutoResize(true);
        // 200_000 rows, ts = x * 120_000 us -> 500 rows per 1m bucket -> 400 buckets
        for (int b = 0; b < 400; b++) {
            s0.clear();
            s1.clear();
            h0.reset();
            h1.reset();
            final long bucketTs = (1L + 500L * b) * 120_000L;
            final StringSink tsText = new StringSink();
            MicrosTimestampDriver.INSTANCE.append(tsText, bucketTs);
            for (long x = 1L + 500L * b; x <= 500L * (b + 1); x++) {
                final long v = (x * 7_919L) % 500_000L;
                if ((x & 1L) == 0) {
                    s0.add(v);
                    h0.recordValue(v);
                } else {
                    s1.add(v);
                    h1.recordValue(v);
                }
            }
            sink.put(tsText).put("\t1\t").put(s1.size()).put('\t').put(h1.getValueAtPercentile(50.0)).put('\n');
            sink.put(tsText).put("\t0\t").put(s0.size()).put('\t').put(h0.getValueAtPercentile(50.0)).put('\n');
        }
        return sink.toString();
    }

    private static String expectedShUnkeyed() {
        final StringSink sink = new StringSink();
        sink.put("ts\tcd\tc\n");
        final HashSet<Long> distinct = new HashSet<>();
        for (int b = 0; b < 400; b++) {
            distinct.clear();
            final long bucketTs = (1L + 500L * b) * 120_000L;
            for (long x = 1L + 500L * b; x <= 500L * (b + 1); x++) {
                distinct.add((x * 7_919L) % 500_000L);
            }
            MicrosTimestampDriver.INSTANCE.append(sink, bucketTs);
            sink.put('\t').put(distinct.size()).put("\t500\n");
        }
        return sink.toString();
    }

    private static String expectedStreamsSa() {
        final StringSink sink = new StringSink();
        sink.put("ts\tk\tsa\tva\tsd\tvd\tyd\tcs\tcv\n");
        // 20_000 rows, ts = x * 180_000_000L (3m step) -> 20 rows per 1h bucket, each k = x % 20 appears once per bucket.
        for (int b = 0; b < 1_000; b++) {
            final long bucketTs = (1L + 20L * b) * 180_000_000L;
            final StringSink tsText = new StringSink();
            MicrosTimestampDriver.INSTANCE.append(tsText, bucketTs);
            for (long x = 1L + 20L * b; x <= 20L * (b + 1); x++) {
                final String s = (x % 3 == 0) ? ("s" + (x % 7)) : "";
                final String vc = (x % 5 == 0) ? ("v" + (x % 4)) : "";
                final String sy = (x % 2 == 0) ? ("y" + (x % 3)) : "";
                sink.put(tsText).put("\tk").put(x % 20)
                        .put('\t').put(s)
                        .put('\t').put(vc)
                        .put('\t').put(s)
                        .put('\t').put(vc)
                        .put('\t').put(sy)
                        .put('\t').put(x % 3 == 0 ? 1 : 0)
                        .put('\t').put(x % 5 == 0 ? 1 : 0)
                        .put('\n');
            }
        }
        return sink.toString();
    }

    private static String expectedStreamsT() {
        final StringSink sink = new StringSink();
        sink.put("ts\tk\ts\tc\n");
        for (int b = 0; b < 500; b++) {
            final long bucketTs = (1L + 200L * b) * 18_000_000L;
            final StringSink tsText = new StringSink();
            MicrosTimestampDriver.INSTANCE.append(tsText, bucketTs);
            for (long x = 1L + 200L * b; x <= 200L * (b + 1); x++) {
                sink.put(tsText).put("\tk").put(x % 200).put('\t').put(x).put("\t1\n");
            }
        }
        return sink.toString();
    }

    private static String expectedTokensArgMinMax() {
        final StringSink sink = new StringSink();
        sink.put("ts\thi\tlo\n");
        for (int b = 0; b < 10; b++) {
            final long lo = 1L + 3_600L * b;
            final long hi = Math.min(32_768L, lo + 3_599L);
            final long first = lo % 7 == 0 ? lo + 1 : lo;
            final long last = hi % 7 == 0 ? hi - 1 : hi;
            MicrosTimestampDriver.INSTANCE.append(sink, lo * 1_000_000L);
            sink.put('\t').put(last).put('\t').put(first).put('\n');
        }
        return sink.toString();
    }

    private static String expectedTokensBySymbol(TableData tokens) {
        final StringSink sink = new StringSink();
        sink.put("ts\ts\tfirst\tcount\n");
        for (int b = 0; b < 10; b++) {
            final int lo = 1 + 3_600 * b;
            final int hi = Math.min(32_768, lo + 3_599);
            final Map<String, long[]> agg = new HashMap<>();
            for (int x = lo; x <= hi; x++) {
                if (x % 7 == 0) {
                    continue;
                }
                final String s = tokens.stringOrNull(x - 1, 4);
                final long firstVal = x + 1L;
                final long[] state = agg.computeIfAbsent(s, ignored -> new long[]{firstVal, 0L});
                state[1]++;
            }
            final List<String> keys = new ArrayList<>(agg.keySet());
            keys.sort(BatchEngineSampleByAndFillTest::compareNullableStrings);
            final StringSink tsText = new StringSink();
            MicrosTimestampDriver.INSTANCE.append(tsText, lo * 1_000_000L);
            for (String s : keys) {
                final long[] state = agg.get(s);
                sink.put(tsText).put('\t').put(s == null ? "" : s).put('\t').put(state[0]).put('\t').put(state[1]).put('\n');
            }
        }
        return sink.toString();
    }

    private static String expectedTokensConst7() {
        final StringSink sink = new StringSink();
        sink.put("ts\tk\tf\n");
        for (int b = 0; b < 10; b++) {
            final long lo = 1L + 3_600L * b;
            final StringSink tsText = new StringSink();
            MicrosTimestampDriver.INSTANCE.append(tsText, lo * 1_000_000L);
            for (int k = 0; k < 11; k++) {
                sink.put(tsText).put('\t').put(k).put("\t7\n");
            }
        }
        return sink.toString();
    }

    private static String expectedTokensFirstCount() {
        final StringSink sink = new StringSink();
        sink.put("ts\tfirst\tcount\n");
        for (int b = 0; b < 10; b++) {
            final long lo = 1L + 3_600L * b;
            final long hi = Math.min(32_768L, lo + 3_599L);
            long first = 0;
            long count = 0;
            for (long x = lo; x <= hi; x++) {
                if (x % 7 == 0) {
                    continue;
                }
                if (count == 0) {
                    first = x + 1;
                }
                count++;
            }
            MicrosTimestampDriver.INSTANCE.append(sink, lo * 1_000_000L);
            sink.put('\t').put(first).put('\t').put(count).put('\n');
        }
        return sink.toString();
    }

    private static String expectedTokensKeyedAggs() {
        final StringSink sink = new StringSink();
        sink.put("ts\tk\tfirst_not_null\tlast_not_null\tfirst\n");
        for (int b = 0; b < 10; b++) {
            final long lo = 1L + 3_600L * b;
            final long hi = Math.min(32_768L, lo + 3_599L);
            final long[] first = new long[11];
            final long[] last = new long[11];
            for (long x = lo; x <= hi; x++) {
                if (x % 7 == 0) {
                    continue;
                }
                final int k = (int) (x % 11);
                if (first[k] == 0) {
                    first[k] = x;
                }
                last[k] = x;
            }
            final StringSink tsText = new StringSink();
            MicrosTimestampDriver.INSTANCE.append(tsText, lo * 1_000_000L);
            for (int k = 0; k < 11; k++) {
                sink.put(tsText).put('\t').put(k).put('\t').put(first[k] + 1).put('\t').put(-last[k]).put('\t');
                if (k % 3 == 0) {
                    sink.put(first[k] + 1);
                } else {
                    sink.put("null");
                }
                sink.put('\n');
            }
        }
        return sink.toString();
    }

    private static String expectedTokensSymbol() {
        final StringSink sink = new StringSink();
        sink.put("ts\tk\tf\n");
        for (int b = 0; b < 10; b++) {
            final long lo = 1L + 3_600L * b;
            final StringSink tsText = new StringSink();
            MicrosTimestampDriver.INSTANCE.append(tsText, lo * 1_000_000L);
            for (int k = 0; k < 11; k++) {
                sink.put(tsText).put('\t').put(k).put('\t').put(k).put('\n');
            }
        }
        return sink.toString();
    }

    private static String expectedTokensTied() {
        final StringSink sink = new StringSink();
        sink.put("ts\tk\thi\tlo\n");
        for (int b = 0; b < 10; b++) {
            final long lo = 1L + 3_600L * b;
            final long hi = Math.min(32_768L, lo + 3_599L);
            final long[] first = new long[11];
            for (long x = lo; x <= hi; x++) {
                if (x % 7 == 0) {
                    continue;
                }
                final int k = (int) (x % 11);
                if (first[k] == 0) {
                    first[k] = x;
                }
            }
            final StringSink tsText = new StringSink();
            MicrosTimestampDriver.INSTANCE.append(tsText, lo * 1_000_000L);
            for (int k = 0; k < 11; k++) {
                sink.put(tsText).put('\t').put(k).put('\t').put(first[k] + 1).put('\t').put(first[k] - 1).put('\n');
            }
        }
        return sink.toString();
    }

    private static String expectedWideSampleByKeyed() {
        final long base = MicrosTimestampDriver.floor("2024-01-01");
        final StringSink sink = new StringSink();
        sink.put("ts\tk\tm\tc\n");
        for (int b = 0; b < 4; b++) {
            final int lo = 1 + 3_600 * b;
            final int hi = Math.min(MEMORY_FLOOR_ROWS, lo + 3_599);
            final LinkedHashMap<Integer, String> maxByKey = new LinkedHashMap<>();
            final Map<Integer, Integer> countByKey = new HashMap<>();
            for (int id = lo; id <= hi; id++) {
                final int k = id % 11;
                final String val = rpadString(id, 1024, 'p');
                maxByKey.merge(k, val, (oldV, newV) -> newV.compareTo(oldV) > 0 ? newV : oldV);
                countByKey.merge(k, 1, Integer::sum);
            }
            final StringSink tsText = new StringSink();
            MicrosTimestampDriver.INSTANCE.append(tsText, base + (lo - 1L) * 1_000_000L);
            for (Map.Entry<Integer, String> entry : maxByKey.entrySet()) {
                sink.put(tsText).put('\t').put(entry.getKey()).put('\t').put(entry.getValue())
                        .put('\t').put(countByKey.get(entry.getKey())).put('\n');
            }
        }
        return sink.toString();
    }

    private static String expectedWideSampleByUnkeyed() {
        final long base = MicrosTimestampDriver.floor("2024-01-01");
        final StringSink sink = new StringSink();
        sink.put("ts\tm\tf\n");
        for (int b = 0; b < 4; b++) {
            final int lo = 1 + 3_600 * b;
            final int hi = Math.min(MEMORY_FLOOR_ROWS, lo + 3_599);
            String minVal = null;
            for (int id = lo; id <= hi; id++) {
                final String val = rpadString(id, 1024, 'p');
                if (minVal == null || val.compareTo(minVal) < 0) {
                    minVal = val;
                }
            }
            MicrosTimestampDriver.INSTANCE.append(sink, base + (lo - 1L) * 1_000_000L);
            sink.put('\t').put(minVal).put('\t').put(rpadString(lo, 1024, 'r')).put('\n');
        }
        return sink.toString();
    }

    private static void appendLpad(StringSink sink, long x, int len, char pad) {
        final String s = Long.toString(x);
        for (int i = s.length(); i < len; i++) {
            sink.put(pad);
        }
        sink.put(s);
    }

    private static String rpadString(long x, int len, char pad) {
        final String s = Long.toString(x);
        final StringBuilder sb = new StringBuilder(len);
        sb.append(s);
        for (int i = s.length(); i < len; i++) {
            sb.append(pad);
        }
        return sb.toString();
    }

    private static int[] allRowIndices(int n) {
        final int[] rows = new int[n];
        for (int i = 0; i < n; i++) {
            rows[i] = i;
        }
        return rows;
    }

    private static String formatTableRows(TableData data, int[] rows, @Nullable int[] proj) {
        final int colCount = proj == null ? data.colNames.length : proj.length;
        final StringSink sink = new StringSink();
        for (int c = 0; c < colCount; c++) {
            if (c > 0) {
                sink.put('\t');
            }
            sink.put(data.colNames[proj == null ? c : proj[c]]);
        }
        sink.put('\n');
        for (int r : rows) {
            for (int c = 0; c < colCount; c++) {
                if (c > 0) {
                    sink.put('\t');
                }
                sink.put(data.cells[r][proj == null ? c : proj[c]]);
            }
            sink.put('\n');
        }
        return sink.toString();
    }

    private static String groupingSetsSampleBy(
            TableData data,
            @Nullable IntPredicate filter,
            int tsCol,
            int[] allKeyCols,
            int[][] sets,
            @Nullable String groupingAlias,
            SampleByAgg[] aggs,
            SampleBySpecModel spec
    ) throws Exception {
        final GridContext grid = new GridContext(data, filter, tsCol, spec, true);
        final StringSink sink = new StringSink();
        sink.put(data.colNames[tsCol]);
        for (int kc : allKeyCols) {
            sink.put('\t').put(data.colNames[kc]);
        }
        for (SampleByAgg agg : aggs) {
            sink.put('\t').put(agg.alias);
        }
        if (groupingAlias != null) {
            sink.put('\t').put(groupingAlias);
        }
        sink.put('\n');
        if (grid.filteredRows.length == 0) {
            return sink.toString();
        }
        // Group rows per (bucket, compositeKey + groupingId)
        final LinkedHashMap<Long, LinkedHashMap<RowKey, IntList>> byBucket = new LinkedHashMap<>();
        final LinkedHashMap<RowKey, String[]> keyTexts = new LinkedHashMap<>();
        final LinkedHashMap<RowKey, Integer> keyGroupingIds = new LinkedHashMap<>();
        for (int r : grid.filteredRows) {
            final long bucket = grid.bucketOf(data.isNull[r][tsCol] ? Numbers.LONG_NULL : data.longVals[r][tsCol]);
            final LinkedHashMap<RowKey, IntList> bucketGroups = byBucket.computeIfAbsent(bucket, ignored -> new LinkedHashMap<>());
            for (int[] set : sets) {
                int mask = (1 << allKeyCols.length) - 1;
                final boolean[] active = new boolean[allKeyCols.length];
                for (int idx : set) {
                    active[idx] = true;
                    mask &= ~(1 << (allKeyCols.length - 1 - idx));
                }
                final Object[] kv = new Object[allKeyCols.length + 1];
                final String[] kt = new String[allKeyCols.length];
                for (int i = 0; i < allKeyCols.length; i++) {
                    final int col = allKeyCols[i];
                    if (active[i]) {
                        kv[i] = data.keyVals[r][col];
                        kt[i] = data.cells[r][col];
                    } else {
                        kv[i] = null;
                        kt[i] = nullTextOf(data.colTypes[col]);
                    }
                }
                kv[allKeyCols.length] = mask;
                final RowKey rk = new RowKey(kv);
                keyTexts.putIfAbsent(rk, kt);
                keyGroupingIds.putIfAbsent(rk, mask);
                bucketGroups.computeIfAbsent(rk, ignored -> new IntList()).add(r);
            }
        }
        final List<Long> dataBuckets = new ArrayList<>(byBucket.keySet());
        dataBuckets.sort(Long::compare);
        final List<Long> emittedBuckets = grid.buildEmittedBuckets(dataBuckets);
        final int aggCount = aggs.length;
        final FillCol[] fillCols = spec.fill.resolveColumns(aggCount);
        final Map<RowKey, String[]> prevValues = new HashMap<>();
        final StringSink tsSink = new StringSink();
        for (long b : emittedBuckets) {
            tsSink.clear();
            if (b != Numbers.LONG_NULL) {
                grid.driver.append(tsSink, b);
            }
            final LinkedHashMap<RowKey, IntList> bucketGroups = byBucket.get(b);
            final Iterable<RowKey> keysToEmit = spec.fill.isNone()
                    ? (bucketGroups == null ? List.of() : bucketGroups.keySet())
                    : keyTexts.keySet();
            for (RowKey rk : keysToEmit) {
                final IntList rows = bucketGroups == null ? null : bucketGroups.get(rk);
                final String[] vals = new String[aggCount];
                if (rows != null) {
                    for (int a = 0; a < aggCount; a++) {
                        vals[a] = aggs[a].compute(data, rows).text;
                    }
                    prevValues.put(rk, vals);
                } else {
                    final String[] prev = prevValues.get(rk);
                    for (int a = 0; a < aggCount; a++) {
                        final FillCol fc = fillCols[a];
                        vals[a] = switch (fc.kind) {
                            case NULL -> nullTextOf(aggs[a].resultType(data));
                            case CONSTANT -> fc.constantText;
                            case PREV -> prev == null ? nullTextOf(aggs[a].resultType(data)) : prev[a];
                            case PREV_OF ->
                                    prev == null ? nullTextOf(aggs[a].resultType(data)) : prev[fc.sourceAggIndex];
                            default -> throw new IllegalStateException("unsupported fill in grouping sets: " + fc.kind);
                        };
                    }
                }
                sink.put(tsSink);
                for (String kt : keyTexts.get(rk)) {
                    sink.put('\t').put(kt);
                }
                for (String v : vals) {
                    sink.put('\t').put(v);
                }
                if (groupingAlias != null) {
                    sink.put('\t').put(keyGroupingIds.get(rk));
                }
                sink.put('\n');
            }
        }
        return sink.toString();
    }

    private static @Nullable String latestIndexExpectedTimestamp(String table, int queryIndex) {
        if (queryIndex < 80) {
            final int sub = queryIndex % 10;
            return (sub == 8 || sub == 9) ? null : "ts";
        }
        return switch (queryIndex) {
            case 80, 81, 87 -> "ts";
            default -> null;
        };
    }

    private static String latestOnRows(
            TableData data,
            int[] inputOrder,
            int tsCol,
            int[] keyCols,
            LatestOrder order,
            @Nullable int[] proj
    ) {
        final int[] winners = latestWinners(data, inputOrder, tsCol, keyCols, order);
        return formatTableRows(data, winners, proj);
    }

    private static String latestOnTable(
            TableData data,
            @Nullable IntPredicate filter,
            int tsCol,
            int[] keyCols,
            @Nullable int[] proj
    ) {
        final int[] input = filter == null ? allRowIndices(data.rowCount) : data.filterRows(filter);
        final int[] winners = latestWinners(data, input, tsCol, keyCols, LatestOrder.TABLE);
        return formatTableRows(data, winners, proj);
    }

    private static String latestOnTableListed(
            TableData data,
            IntPredicate filter,
            int tsCol,
            int symCol,
            String[] listedKeys,
            @Nullable int[] proj
    ) {
        final int[] input = data.filterRows(filter);
        final Map<String, Integer> winnerRow = new HashMap<>();
        final Map<String, Long> winnerTs = new HashMap<>();
        for (int r : input) {
            final String key = data.stringOrNull(r, symCol);
            final long ts = data.isNull[r][tsCol] ? Numbers.LONG_NULL : data.longVals[r][tsCol];
            final Long best = winnerTs.get(key);
            if (best == null || isLatestWinner(ts, best)) {
                winnerTs.put(key, ts);
                winnerRow.put(key, r);
            }
        }
        final IntList out = new IntList();
        for (String key : listedKeys) {
            final Integer row = winnerRow.get(key);
            if (row != null) {
                out.add(row);
            }
        }
        return formatTableRows(data, toIntArray(out), proj);
    }

    private static String latestOverSampleBy1hAllTypes(
            TableData allTypes,
            int tsCol,
            int keyCol,
            SampleByAgg[] aggs
    ) throws Exception {
        final String sampled = sampleBy(allTypes, null, tsCol, new int[]{keyCol}, aggs, SampleBySpecModel.firstObs(1, 'h'));
        final String[] lines = sampled.split("\n", -1);
        final String header = lines[0];
        // SAMPLE BY produces rows in ascending bucket timestamp order; LATEST ON over SAMPLE BY (no random access)
        // emits the winning row for each key in input scan order.
        final Map<String, Integer> winnerLine = new HashMap<>();
        for (int i = 1; i < lines.length - 1; i++) {
            final String[] cols = lines[i].split("\t", -1);
            winnerLine.put(cols[1], i);
        }
        final IntList kept = new IntList(winnerLine.size());
        for (int lineIdx : winnerLine.values()) {
            kept.add(lineIdx);
        }
        kept.sortGroups(1);
        final StringSink sink = new StringSink();
        sink.put(header).put('\n');
        for (int i = 0, n = kept.size(); i < n; i++) {
            sink.put(lines[kept.getQuick(i)]).put('\n');
        }
        return sink.toString();
    }

    private static boolean isLatestWinner(long candidateTs, long currentBestTs) {
        if (currentBestTs == Numbers.LONG_NULL) {
            return true;
        }
        if (candidateTs == Numbers.LONG_NULL) {
            return false;
        }
        return candidateTs >= currentBestTs;
    }

    private static int[] latestWinners(
            TableData data,
            int[] inputOrder,
            int tsCol,
            int[] keyCols,
            LatestOrder order
    ) {
        final LinkedHashMap<RowKey, Integer> winRow = new LinkedHashMap<>();
        final HashMap<RowKey, Long> winTs = new HashMap<>();
        for (int r : inputOrder) {
            final Object[] kv = new Object[keyCols.length];
            for (int k = 0; k < keyCols.length; k++) {
                kv[k] = data.keyVals[r][keyCols[k]];
            }
            final RowKey rk = new RowKey(kv);
            final long ts = data.isNull[r][tsCol] ? Numbers.LONG_NULL : data.longVals[r][tsCol];
            final Long best = winTs.get(rk);
            if (best == null) {
                winRow.put(rk, r);
                winTs.put(rk, ts);
            } else if (isLatestWinner(ts, best)) {
                winRow.put(rk, r);
                winTs.put(rk, ts);
            }
        }
        final int[] out = new int[winRow.size()];
        int idx = 0;
        for (int r : winRow.values()) {
            out[idx++] = r;
        }
        if (order == LatestOrder.TABLE) {
            Arrays.sort(out);
        }
        return out;
    }

    private static String limitRows(String tsv, int maxRows) {
        final String[] lines = tsv.split("\n", -1);
        final int dataRows = Math.max(0, lines.length - 2);
        final int take = Math.min(maxRows, dataRows);
        final StringSink sink = new StringSink();
        sink.put(lines[0]).put('\n');
        for (int i = 1; i <= take; i++) {
            sink.put(lines[i]).put('\n');
        }
        return sink.toString();
    }

    private static String nullTextOf(int colType) {
        return switch (ColumnType.tagOf(colType)) {
            case ColumnType.BYTE, ColumnType.SHORT -> "0";
            case ColumnType.BOOLEAN -> "false";
            case ColumnType.INT, ColumnType.LONG, ColumnType.FLOAT, ColumnType.DOUBLE, ColumnType.ARRAY -> "null";
            default -> "";
        };
    }

    private static SampleBySpecModel parseSampleByFromSpec(String clause, int aggCount) {
        final int sbIdx = clause.indexOf("SAMPLE BY ") + "SAMPLE BY ".length();
        final int sbEnd = clause.indexOf(' ', sbIdx);
        final String strideTok = clause.substring(sbIdx, sbEnd);
        final char unit = strideTok.charAt(strideTok.length() - 1);
        final long stride = Long.parseLong(strideTok.substring(0, strideTok.length() - 1));
        final String from = extractQuotedAfter(clause, "FROM '");
        final String to = extractQuotedAfter(clause, "TO '");
        final String tz = extractQuotedAfter(clause, "TIME ZONE '");
        final String offset = extractQuotedAfter(clause, "WITH OFFSET '");
        final SampleBySpecModel spec = SampleBySpecModel.calendar(stride, unit, tz, offset, from, to);
        if (clause.contains("FILL(NONE)")) {
            spec.fill(FillSpecModel.none());
        } else if (clause.contains("FILL(NULL)")) {
            spec.fill(FillSpecModel.nulls());
        } else if (clause.contains("FILL(PREV)")) {
            spec.fill(FillSpecModel.prev());
        } else if (clause.contains("FILL(LINEAR)")) {
            spec.fill(FillSpecModel.singleLinear());
        } else if (clause.contains("FILL(7)")) {
            final FillCol[] cols = new FillCol[aggCount];
            Arrays.fill(cols, FillCol.constant("7"));
            spec.fill(FillSpecModel.perColumn(cols));
        }
        return spec;
    }

    private static @Nullable String extractQuotedAfter(String sql, String marker) {
        final int start = sql.indexOf(marker);
        if (start < 0) {
            return null;
        }
        final int valStart = start + marker.length();
        final int end = sql.indexOf('\'', valStart);
        return sql.substring(valStart, end);
    }

    private static TableData readTableRows(SqlCompiler compiler, SqlExecutionContext context, String table) throws SqlException {
        final QueryEngine previousEngine = context.getQueryEngine();
        context.setQueryEngine(QueryEngine.BATCH);
        try (RecordCursorFactory factory = compiler.compile("SELECT * FROM " + table, context).getRecordCursorFactory()) {
            final RecordMetadata meta = factory.getMetadata();
            final int colCount = meta.getColumnCount();
            final String[] names = new String[colCount];
            final int[] types = new int[colCount];
            for (int c = 0; c < colCount; c++) {
                names[c] = meta.getColumnName(c);
                types[c] = meta.getColumnType(c);
            }
            final List<String[]> cellList = new ArrayList<>();
            final List<boolean[]> nullList = new ArrayList<>();
            final List<long[]> longList = new ArrayList<>();
            final List<double[]> dblList = new ArrayList<>();
            final List<Object[]> keyList = new ArrayList<>();
            final StringSink sink = new StringSink();
            try (RecordCursor cursor = factory.getCursor(context)) {
                final Record rec = cursor.getRecord();
                while (cursor.hasNext()) {
                    final String[] cells = new String[colCount];
                    final boolean[] isNull = new boolean[colCount];
                    final long[] longs = new long[colCount];
                    final double[] dbls = new double[colCount];
                    final Object[] keys = new Object[colCount];
                    for (int c = 0; c < colCount; c++) {
                        sink.clear();
                        CursorPrinter.printColumn(rec, meta, c, sink, false, false);
                        final String text = sink.toString();
                        cells[c] = text;
                        final int type = types[c];
                        switch (ColumnType.tagOf(type)) {
                            case ColumnType.BOOLEAN -> {
                                final boolean b = rec.getBool(c);
                                longs[c] = b ? 1L : 0L;
                                dbls[c] = b ? 1.0 : 0.0;
                                keys[c] = b;
                            }
                            case ColumnType.BYTE -> {
                                final byte b = rec.getByte(c);
                                longs[c] = b;
                                dbls[c] = b;
                                keys[c] = (long) b;
                            }
                            case ColumnType.SHORT -> {
                                final short s = rec.getShort(c);
                                longs[c] = s;
                                dbls[c] = s;
                                keys[c] = (long) s;
                            }
                            case ColumnType.CHAR -> {
                                final char ch = rec.getChar(c);
                                isNull[c] = ch == 0;
                                longs[c] = ch;
                                dbls[c] = ch;
                                keys[c] = ch == 0 ? null : (long) ch;
                            }
                            case ColumnType.INT -> {
                                final int v = rec.getInt(c);
                                isNull[c] = v == Numbers.INT_NULL;
                                longs[c] = v;
                                dbls[c] = isNull[c] ? Double.NaN : (double) v;
                                keys[c] = isNull[c] ? null : (long) v;
                            }
                            case ColumnType.LONG -> {
                                final long v = rec.getLong(c);
                                isNull[c] = v == Numbers.LONG_NULL;
                                longs[c] = v;
                                dbls[c] = isNull[c] ? Double.NaN : (double) v;
                                keys[c] = isNull[c] ? null : v;
                            }
                            case ColumnType.DATE -> {
                                final long v = rec.getDate(c);
                                isNull[c] = v == Numbers.LONG_NULL;
                                longs[c] = v;
                                dbls[c] = isNull[c] ? Double.NaN : (double) v;
                                keys[c] = isNull[c] ? null : v;
                            }
                            case ColumnType.TIMESTAMP -> {
                                final long v = rec.getTimestamp(c);
                                isNull[c] = v == Numbers.LONG_NULL;
                                longs[c] = v;
                                dbls[c] = isNull[c] ? Double.NaN : (double) v;
                                keys[c] = isNull[c] ? null : v;
                            }
                            case ColumnType.FLOAT -> {
                                final float f = rec.getFloat(c);
                                isNull[c] = Float.isNaN(f);
                                dbls[c] = f;
                                keys[c] = isNull[c] ? null : Float.valueOf(f == 0.0f ? 0.0f : f);
                            }
                            case ColumnType.DOUBLE -> {
                                final double d = rec.getDouble(c);
                                isNull[c] = Double.isNaN(d);
                                dbls[c] = d;
                                keys[c] = isNull[c] ? null : Double.valueOf(d == 0.0 ? 0.0 : d);
                            }
                            case ColumnType.IPv4 -> {
                                final int v = rec.getIPv4(c);
                                isNull[c] = v == Numbers.IPv4_NULL;
                                longs[c] = v;
                                keys[c] = isNull[c] ? null : (long) v;
                            }
                            case ColumnType.GEOBYTE -> {
                                final byte v = rec.getGeoByte(c);
                                isNull[c] = v == GeoHashes.BYTE_NULL;
                                longs[c] = v;
                                keys[c] = isNull[c] ? null : (long) v;
                            }
                            case ColumnType.GEOSHORT -> {
                                final short v = rec.getGeoShort(c);
                                isNull[c] = v == GeoHashes.SHORT_NULL;
                                longs[c] = v;
                                keys[c] = isNull[c] ? null : (long) v;
                            }
                            case ColumnType.GEOINT -> {
                                final int v = rec.getGeoInt(c);
                                isNull[c] = v == GeoHashes.INT_NULL;
                                longs[c] = v;
                                keys[c] = isNull[c] ? null : (long) v;
                            }
                            case ColumnType.GEOLONG -> {
                                final long v = rec.getGeoLong(c);
                                isNull[c] = v == GeoHashes.NULL;
                                longs[c] = v;
                                keys[c] = isNull[c] ? null : v;
                            }
                            case ColumnType.STRING -> {
                                isNull[c] = rec.getStrA(c) == null;
                                keys[c] = isNull[c] ? null : text;
                            }
                            case ColumnType.VARCHAR -> {
                                isNull[c] = rec.getVarcharA(c) == null;
                                keys[c] = isNull[c] ? null : text;
                            }
                            case ColumnType.SYMBOL -> {
                                isNull[c] = rec.getSymA(c) == null;
                                keys[c] = isNull[c] ? null : text;
                            }
                            case ColumnType.BINARY -> {
                                isNull[c] = rec.getBin(c) == null;
                                keys[c] = isNull[c] ? null : text;
                            }
                            case ColumnType.ARRAY -> {
                                isNull[c] = rec.getArray(c, type).isNull();
                                keys[c] = isNull[c] ? null : text;
                            }
                            default -> {
                                isNull[c] = text.isEmpty();
                                keys[c] = isNull[c] ? null : text;
                            }
                        }
                    }
                    cellList.add(cells);
                    nullList.add(isNull);
                    longList.add(longs);
                    dblList.add(dbls);
                    keyList.add(keys);
                }
            }
            final int n = cellList.size();
            return new TableData(
                    names,
                    types,
                    n,
                    cellList.toArray(new String[0][]),
                    nullList.toArray(new boolean[0][]),
                    longList.toArray(new long[0][]),
                    dblList.toArray(new double[0][]),
                    keyList.toArray(new Object[0][])
            );
        } finally {
            context.setQueryEngine(previousEngine);
        }
    }

    private static int[] reverseIntArray(int[] src) {
        final int[] out = new int[src.length];
        for (int i = 0; i < src.length; i++) {
            out[i] = src[src.length - 1 - i];
        }
        return out;
    }

    private static String sampleBy(
            TableData data,
            @Nullable IntPredicate filter,
            int tsCol,
            int[] keyCols,
            SampleByAgg[] aggs,
            SampleBySpecModel spec
    ) throws Exception {
        final GridContext grid = new GridContext(data, filter, tsCol, spec, keyCols.length > 0);
        final StringSink sink = new StringSink();
        sink.put(data.colNames[tsCol]);
        for (int kc : keyCols) {
            sink.put('\t').put(data.colNames[kc]);
        }
        for (SampleByAgg agg : aggs) {
            sink.put('\t').put(agg.alias);
        }
        sink.put('\n');
        final int aggCount = aggs.length;
        final FillCol[] fillCols = spec.fill.resolveColumns(aggCount);
        if (grid.filteredRows.length == 0) {
            if (grid.canFillEmptyRange()) {
                long b = grid.emptyFirstBucket();
                final long end = grid.emptyEndBucket();
                while (b < end) {
                    grid.driver.append(sink, b);
                    for (int a = 0; a < aggCount; a++) {
                        final FillCol fc = fillCols[a];
                        final String val = fc.kind == FillCol.Kind.CONSTANT ? fc.constantText : nullTextOf(aggs[a].resultType(data));
                        sink.put('\t').put(val);
                    }
                    sink.put('\n');
                    final long next = grid.nextBucket(b);
                    if (next <= b) {
                        break;
                    }
                    b = next;
                }
            }
            return sink.toString();
        }
        // Group filtered rows into (bucket -> (key -> rows)) preserving first-appearance key order.
        final LinkedHashMap<Long, LinkedHashMap<RowKey, IntList>> byBucket = new LinkedHashMap<>();
        final LinkedHashMap<RowKey, String[]> keyTexts = new LinkedHashMap<>();
        final boolean hasKeys = keyCols.length > 0;
        final RowKey emptyKey = new RowKey(new Object[0]);
        if (!hasKeys) {
            keyTexts.put(emptyKey, new String[0]);
        }
        for (int r : grid.filteredRows) {
            final long bucket = grid.bucketOf(data.isNull[r][tsCol] ? Numbers.LONG_NULL : data.longVals[r][tsCol]);
            final LinkedHashMap<RowKey, IntList> bucketGroups = byBucket.computeIfAbsent(bucket, ignored -> new LinkedHashMap<>());
            final RowKey rk;
            if (hasKeys) {
                final Object[] kv = new Object[keyCols.length];
                final String[] kt = new String[keyCols.length];
                for (int i = 0; i < keyCols.length; i++) {
                    kv[i] = data.keyVals[r][keyCols[i]];
                    kt[i] = data.cells[r][keyCols[i]];
                }
                rk = new RowKey(kv);
                keyTexts.putIfAbsent(rk, kt);
            } else {
                rk = emptyKey;
            }
            bucketGroups.computeIfAbsent(rk, ignored -> new IntList()).add(r);
        }
        final List<Long> dataBuckets = new ArrayList<>(byBucket.keySet());
        dataBuckets.sort(Long::compare);
        final List<Long> emittedBuckets = grid.buildEmittedBuckets(dataBuckets);
        final int numBuckets = emittedBuckets.size();
        // Precompute aggregate values for each (key, bucketIndex) that has data
        final Map<Long, Integer> bucketToLine = new HashMap<>(numBuckets * 2);
        for (int i = 0; i < numBuckets; i++) {
            bucketToLine.put(emittedBuckets.get(i), i);
        }
        final Map<RowKey, List<BucketPoint>> keySeries = new HashMap<>();
        for (RowKey rk : keyTexts.keySet()) {
            keySeries.put(rk, new ArrayList<>());
        }
        for (long b : dataBuckets) {
            final Integer line = bucketToLine.get(b);
            if (line == null) {
                continue;
            }
            final LinkedHashMap<RowKey, IntList> bucketGroups = byBucket.get(b);
            for (Map.Entry<RowKey, IntList> entry : bucketGroups.entrySet()) {
                final AggValue[] vals = new AggValue[aggCount];
                for (int a = 0; a < aggCount; a++) {
                    vals[a] = aggs[a].compute(data, entry.getValue());
                }
                keySeries.get(entry.getKey()).add(new BucketPoint(line, b, vals));
            }
        }
        final boolean isSingleLinear = spec.fill.isSingleLinear;
        final StringSink tsSink = new StringSink();
        for (int line = 0; line < numBuckets; line++) {
            final long b = emittedBuckets.get(line);
            final long nextB = line + 1 < numBuckets ? emittedBuckets.get(line + 1)
                    : (b == Numbers.LONG_NULL ? Numbers.LONG_NULL : grid.nextBucket(b));
            tsSink.clear();
            if (b != Numbers.LONG_NULL) {
                grid.driver.append(tsSink, b);
            }
            final LinkedHashMap<RowKey, IntList> bucketGroups = byBucket.get(b);
            final Iterable<RowKey> keysToEmit = spec.fill.isNone()
                    ? (bucketGroups == null ? List.of() : bucketGroups.keySet())
                    : keyTexts.keySet();
            for (RowKey rk : keysToEmit) {
                final List<BucketPoint> series = keySeries.get(rk);
                final int nextIdx = findFirstAfter(series, line);
                final BucketPoint own = (nextIdx > 0 && series.get(nextIdx - 1).line == line) ? series.get(nextIdx - 1) : null;
                sink.put(tsSink);
                for (String kt : keyTexts.get(rk)) {
                    sink.put('\t').put(kt);
                }
                for (int a = 0; a < aggCount; a++) {
                    sink.put('\t');
                    if (isSingleLinear && aggs[a].kind == SampleByAgg.Kind.HAVERSINE) {
                        final double h = interpolateHaversine(series, nextIdx, line, b, nextB, a, hasKeys);
                        appendDoubleCell(sink, h);
                    } else if (own != null) {
                        sink.put(own.values[a].text);
                    } else {
                        final FillCol fc = fillCols[a];
                        final int resType = aggs[a].resultType(data);
                        switch (fc.kind) {
                            case NULL -> sink.put(nullTextOf(resType));
                            case CONSTANT -> sink.put(fc.constantText);
                            case PREV ->
                                    sink.put(nextIdx > 0 ? series.get(nextIdx - 1).values[a].text : nullTextOf(resType));
                            case PREV_OF ->
                                    sink.put(nextIdx > 0 ? series.get(nextIdx - 1).values[fc.sourceAggIndex].text : nullTextOf(resType));
                            case LINEAR ->
                                    sink.put(linearFillCell(resType, series, nextIdx, line, b, a, hasKeys, emittedBuckets));
                        }
                    }
                }
                sink.put('\n');
            }
        }
        return sink.toString();
    }

    private static int findFirstAfter(List<BucketPoint> series, int line) {
        int lo = 0;
        int hi = series.size();
        while (lo < hi) {
            final int mid = (lo + hi) >>> 1;
            if (series.get(mid).line <= line) {
                lo = mid + 1;
            } else {
                hi = mid;
            }
        }
        return lo;
    }

    private static double interpolateHaversine(
            List<BucketPoint> series,
            int nextIdx,
            int line,
            long bucketStart,
            long bucketEnd,
            int aggIdx,
            boolean hasKeys
    ) {
        if (series.isEmpty()) {
            return 0.0;
        }
        final boolean isJoined = series.get(0).line == 0;
        if (nextIdx > 0 && series.get(nextIdx - 1).line == line) {
            final AggValue own = series.get(nextIdx - 1).values[aggIdx];
            double total = own.doubleVal;
            if (isJoined && nextIdx > 1) {
                final AggValue prev = series.get(nextIdx - 2).values[aggIdx];
                final double dist = HaversineDistDegreeGroupByFunction.calculateHaversineDistanceFromDegrees(
                        prev.lastLat, prev.lastLon, own.firstLat, own.firstLon, 0.0);
                total += ((own.firstTs - bucketStart) * dist) / (double) (own.firstTs - prev.lastTs);
            }
            if (isJoined && nextIdx < series.size()) {
                final AggValue next = series.get(nextIdx).values[aggIdx];
                final double dist = HaversineDistDegreeGroupByFunction.calculateHaversineDistanceFromDegrees(
                        own.lastLat, own.lastLon, next.firstLat, next.firstLon, 0.0);
                total += ((bucketEnd - own.lastTs) * dist) / (double) (next.firstTs - own.lastTs);
            }
            return total;
        }
        final AggValue from;
        final AggValue to;
        if (nextIdx >= 1 && nextIdx < series.size()) {
            from = series.get(nextIdx - 1).values[aggIdx];
            to = series.get(nextIdx).values[aggIdx];
        } else if (!hasKeys || series.size() < 2) {
            return 0.0;
        } else if (nextIdx == 0) {
            from = series.get(0).values[aggIdx];
            to = series.get(1).values[aggIdx];
        } else {
            from = series.get(nextIdx - 2).values[aggIdx];
            to = series.get(nextIdx - 1).values[aggIdx];
        }
        final double dist = HaversineDistDegreeGroupByFunction.calculateHaversineDistanceFromDegrees(
                from.lastLat, from.lastLon, to.firstLat, to.firstLon, 0.0);
        return ((bucketEnd - bucketStart) * dist) / (double) (to.firstTs - from.lastTs);
    }

    private static String linearFillCell(
            int colType,
            List<BucketPoint> series,
            int nextIdx,
            int line,
            long x,
            int aggIdx,
            boolean hasKeys,
            List<Long> emittedBuckets
    ) {
        final short tag = ColumnType.tagOf(colType);
        final boolean isInterpolatable = switch (tag) {
            case ColumnType.BYTE, ColumnType.SHORT, ColumnType.CHAR, ColumnType.INT, ColumnType.LONG,
                 ColumnType.FLOAT, ColumnType.DOUBLE -> true;
            default -> false;
        };
        if (!isInterpolatable) {
            // Non-interpolatable types in a mixed FILL list repeat the previous bucket's value
            return nextIdx > 0 ? series.get(nextIdx - 1).values[aggIdx].text : nullTextOf(colType);
        }
        if (nextIdx >= 1 && nextIdx < series.size()) {
            return interpolateCell(colType, x, series.get(nextIdx - 1), series.get(nextIdx), aggIdx).text;
        }
        if (!hasKeys) {
            return nextIdx > 0 ? series.get(nextIdx - 1).values[aggIdx].text : nullTextOf(colType);
        }
        if (series.size() < 2) {
            return nullTextOf(colType);
        }
        if (nextIdx == 0) {
            return interpolateCell(colType, x, series.get(0), series.get(1), aggIdx).text;
        }
        final BucketPoint from = series.get(nextIdx - 2);
        final BucketPoint to = series.get(nextIdx - 1);
        final int nearLine = to.line - 1;
        if (nearLine == from.line) {
            return interpolateCell(colType, x, from, to, aggIdx).text;
        }
        final long nearTs = emittedBuckets.get(nearLine);
        final AggValue nearVal = interpolateCell(colType, nearTs, from, to, aggIdx);
        final AggValue[] tmp = new AggValue[aggIdx + 1];
        tmp[aggIdx] = nearVal;
        final BucketPoint start = new BucketPoint(nearLine, nearTs, tmp);
        return interpolateCell(colType, x, start, to, aggIdx).text;
    }

    private static AggValue interpolateCell(int colType, long x, BucketPoint p1, BucketPoint p2, int aggIdx) {
        final AggValue v1 = p1.values[aggIdx];
        final AggValue v2 = p2.values[aggIdx];
        final long x1 = p1.ts;
        final long x2 = p2.ts;
        final StringSink sink = new StringSink();
        return switch (ColumnType.tagOf(colType)) {
            case ColumnType.BYTE -> {
                final byte v = (byte) InterpolationUtil.interpolate(x, x1, (byte) v1.longVal, x2, (byte) v2.longVal);
                yield AggValue.ofLong(v, Byte.toString(v));
            }
            case ColumnType.SHORT -> {
                final short v = (short) InterpolationUtil.interpolate(x, x1, (short) v1.longVal, x2, (short) v2.longVal);
                yield AggValue.ofLong(v, Short.toString(v));
            }
            case ColumnType.CHAR -> {
                final char c1 = v1.isNull ? 0 : (char) v1.longVal;
                final char c2 = v2.isNull ? 0 : (char) v2.longVal;
                final char v = InterpolationUtil.interpolateChar(x, x1, c1, x2, c2);
                yield v == 0 ? AggValue.ofNull("") : AggValue.ofLong(v, Character.toString(v));
            }
            case ColumnType.INT -> {
                final int y1 = v1.isNull ? Numbers.INT_NULL : (int) v1.longVal;
                final int y2 = v2.isNull ? Numbers.INT_NULL : (int) v2.longVal;
                final int v = InterpolationUtil.interpolateInt(x, x1, y1, x2, y2);
                if (v == Numbers.INT_NULL) {
                    yield AggValue.ofNull("null");
                }
                yield AggValue.ofLong(v, Integer.toString(v));
            }
            case ColumnType.LONG -> {
                final long y1 = v1.isNull ? Numbers.LONG_NULL : v1.longVal;
                final long y2 = v2.isNull ? Numbers.LONG_NULL : v2.longVal;
                final long v = InterpolationUtil.interpolateLong(x, x1, y1, x2, y2);
                if (v == Numbers.LONG_NULL) {
                    yield AggValue.ofNull("null");
                }
                yield AggValue.ofLong(v, Long.toString(v));
            }
            case ColumnType.FLOAT -> {
                final float y1 = v1.isNull ? Float.NaN : (float) v1.doubleVal;
                final float y2 = v2.isNull ? Float.NaN : (float) v2.doubleVal;
                final float v = (float) InterpolationUtil.interpolate(x, x1, y1, x2, y2);
                if (!Numbers.isFinite(v)) {
                    yield AggValue.ofNull("null");
                }
                sink.put(v);
                yield AggValue.ofDouble(v, sink.toString());
            }
            case ColumnType.DOUBLE -> {
                final double y1 = v1.isNull ? Double.NaN : v1.doubleVal;
                final double y2 = v2.isNull ? Double.NaN : v2.doubleVal;
                final double v = InterpolationUtil.interpolate(x, x1, y1, x2, y2);
                if (!Numbers.isFinite(v)) {
                    yield AggValue.ofNull("null");
                }
                sink.put(v);
                yield AggValue.ofDouble(v, sink.toString());
            }
            default -> throw new IllegalStateException("unexpected interpolation type: " + ColumnType.nameOf(colType));
        };
    }

    private static void appendDoubleCell(StringSink sink, double v) {
        if (Numbers.isFinite(v)) {
            sink.put(v);
        } else {
            sink.put("null");
        }
    }

    private static String sortSampleByTsAndSym(String tsv) {
        final String[] lines = tsv.split("\n", -1);
        final String[] rows = Arrays.copyOfRange(lines, 1, lines.length - 1);
        Arrays.sort(rows, (a, b) -> {
            final String[] ac = a.split("\t", -1);
            final String[] bc = b.split("\t", -1);
            final int cmpTs = ac[0].compareTo(bc[0]);
            if (cmpTs != 0) {
                return cmpTs;
            }
            return ac[1].compareTo(bc[1]);
        });
        final StringSink sink = new StringSink();
        sink.put(lines[0]).put('\n');
        for (String r : rows) {
            sink.put(r).put('\n');
        }
        return sink.toString();
    }

    private static int[] sortRowIndices(int[] rows, Comparator<Integer> cmp) {
        final Integer[] boxed = new Integer[rows.length];
        for (int i = 0; i < rows.length; i++) {
            boxed[i] = rows[i];
        }
        Arrays.sort(boxed, cmp);
        final int[] out = new int[rows.length];
        for (int i = 0; i < rows.length; i++) {
            out[i] = boxed[i];
        }
        return out;
    }

    private static String tailRows(String tsv, int maxRows) {
        final String[] lines = tsv.split("\n", -1);
        final int dataRows = Math.max(0, lines.length - 2);
        final int start = 1 + Math.max(0, dataRows - maxRows);
        final StringSink sink = new StringSink();
        sink.put(lines[0]).put('\n');
        for (int i = start; i <= dataRows; i++) {
            sink.put(lines[i]).put('\n');
        }
        return sink.toString();
    }

    private static SampleByAgg[] toAggArray(ObjList<SampleByAgg> list) {
        final SampleByAgg[] out = new SampleByAgg[list.size()];
        for (int i = 0, n = list.size(); i < n; i++) {
            out[i] = list.getQuick(i);
        }
        return out;
    }

    private static int[] toIntArray(IntList list) {
        final int[] out = new int[list.size()];
        for (int i = 0, n = list.size(); i < n; i++) {
            out[i] = list.getQuick(i);
        }
        return out;
    }

    private void assertAggregateKernelBatch(
            String sql,
            String expected,
            @Nullable String timestamp,
            boolean byBucket,
            boolean numericRule
    ) throws Exception {
        if (numericRule) {
            assertBatchWithinNumericRule(sql, expected, timestamp, byBucket ? AbstractBatchEngineTest::sortedBuckets : UnaryOperator.identity());
        } else if (byBucket) {
            assertBatchByBucket(sql, expected);
        } else {
            assertBatch(sql, expected, timestamp);
        }
        Assert.assertEquals(sql, 0, aggregateKernelLegacyCalls(sql));
    }

    private void assertBatchByBucket(String sql, String expected) throws Exception {
        final String[] actual = new String[1];
        withQueryEngine(QueryEngine.BATCH, () -> {
            try (RecordCursorFactory batch = select(sql)) {
                actual[0] = print(batch);
            }
        });
        TestUtils.assertEquals(sql, sortedBuckets(expected), sortedBuckets(actual[0]));
        assertBatch(sql, actual[0], "ts");
    }

    private void assertBatchByBucketClose(String sql, String expected, int doubleColumn, double tolerance) throws Exception {
        final String[] actual = new String[1];
        withQueryEngine(QueryEngine.BATCH, () -> {
            try (RecordCursorFactory batch = select(sql)) {
                actual[0] = print(batch);
            }
        });
        assertBucketsClose(sql, sortedBuckets(expected), sortedBuckets(actual[0]), doubleColumn, tolerance);
        assertBatch(sql, actual[0], "ts");
    }

    private void assertBatchFails(String sql, String expectedMessage) throws Exception {
        withQueryEngine(QueryEngine.BATCH, () -> TestUtils.assertContains(failure(sql), expectedMessage));
    }

    private void assertBatchRowsBeforeError(String sql, String prefix, String error) throws Exception {
        final QueryEngine previous = sqlExecutionContext.getQueryEngine();
        sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
        try {
            assertRowsBeforeError(sql, prefix, error);
        } finally {
            sqlExecutionContext.setQueryEngine(previous);
        }
    }

    private void assertBatchWithinNumericRule(
            String sql,
            String expected,
            @Nullable String timestamp,
            UnaryOperator<String> order
    ) throws Exception {
        final String[] actual = new String[1];
        withQueryEngine(QueryEngine.BATCH, () -> {
            try (RecordCursorFactory batch = select(sql)) {
                actual[0] = print(batch);
            }
        });
        assertWithinNumericRule(order.apply(expected), order.apply(actual[0]));
        assertBatch(sql, actual[0], timestamp);
    }

    private void assertSampleByPartialKernelsSkipImplicitGetter(
            String columns,
            String clause,
            String partial,
            String expected,
            String expectedSafe
    ) throws Exception {
        class NumericArgMax extends ArgMaxDoubleLongGroupByFunctionFactory {
            @Override
            public AggregateLowering.Family getAggregateLowering() {
                return AggregateLowering.Family.ARG_MAX;
            }

            @Override
            public String getSignature() {
                return "numeric_arg_max(DL)";
            }
        }
        class NumericFirst extends FirstDoubleGroupByFunctionFactory {
            @Override
            public AggregateLowering.Family getAggregateLowering() {
                return AggregateLowering.Family.FIRST;
            }

            @Override
            public String getSignature() {
                return "numeric_first(D)";
            }
        }
        class InfallibleTextFirst extends FirstStrGroupByFunctionFactory {
            @Override
            public AggregateLowering.Family getAggregateLowering() {
                return AggregateLowering.Family.FIRST;
            }

            @Override
            public String getSignature() {
                return "text_first(S)";
            }
        }
        assertMemoryLeak(() -> {
            try (
                    CairoEngine db = engineWithAggregateFactory(new NumericArgMax(), new NumericFirst(), new InfallibleTextFirst());
                    SqlCompiler compiler = db.getSqlCompiler();
                    SqlExecutionContext context = TestUtils.createSqlExecutionCtx(db, new BindVariableServiceImpl(configuration), 4)
            ) {
                final TestWorkerPool pool = new TestWorkerPool("aggregate-getter", 4, Metrics.DISABLED, WorkerPoolMode.FIBER_HOST);
                WorkerPoolUtils.setupQueryJobs(pool, db, true);
                pool.start(LOG);
                try {
                    db.execute("CREATE TABLE IF NOT EXISTS vals AS (SELECT x v, (x%4)::INT k, (x-x) score, CASE WHEN x <= 4 THEN x::STRING ELSE 'invalid' END s,"
                            + " CASE WHEN x = 1 THEN '1' WHEN x = 2 THEN '2' WHEN x = 3 THEN '3' WHEN x = 4 THEN '4' ELSE 'x' END ch, (x * 1_000_000)::TIMESTAMP ts"
                            + " FROM long_sequence(32_768)) TIMESTAMP(ts) PARTITION BY HOUR", context);
                    final String select = "SELECT " + columns;
                    final String input = " FROM vals WHERE v % 7 <> 0" + clause;
                    final String safe = select + "numeric_arg_max(v, v) f" + input;
                    assertPlanLine(compiler, context, safe, partial, 4);
                    assertBatchParallel(compiler, context, safe, expectedSafe);
                    for (String value : new String[]{"s", "ch"}) {
                        for (String call : new String[]{"numeric_first(" + value + ")", "numeric_arg_max(" + value + ", score)"}) {
                            final String sql = select + call + " f" + input;
                            final QueryEngine previousEngine = context.getQueryEngine();
                            context.setQueryEngine(QueryEngine.BATCH);
                            try (RecordCursorFactory factory = compiler.compile(sql, context).getRecordCursorFactory()) {
                                for (int open = 0; open < 2; open++) {
                                    // a driver reads the value of the first row of its own, which may be one that fails
                                    try {
                                        TestUtils.assertEquals(sql, expected, printFactoryRows(factory, context));
                                    } catch (ImplicitCastException e) {
                                        TestUtils.assertContains(sql, e.getFlyweightMessage(), value.equals("s")
                                                ? "inconvertible value: `invalid` [STRING -> DOUBLE]" : "inconvertible value: x [CHAR -> DOUBLE]");
                                    }
                                }
                            } finally {
                                context.setQueryEngine(previousEngine);
                            }
                        }
                        final String demanded = select + "numeric_arg_max(" + value + ", v) f" + input;
                        final ImplicitCastException error = Assert.assertThrows(ImplicitCastException.class,
                                () -> printRows(compiler, context, demanded, QueryEngine.BATCH));
                        TestUtils.assertContains(error.getFlyweightMessage(), value.equals("s")
                                ? "inconvertible value: `invalid` [STRING -> DOUBLE]" : "inconvertible value: x [CHAR -> DOUBLE]");
                    }
                } finally {
                    pool.haltAndAssertCleanForTest(WorkerPool.DEFAULT_HALT_TIMEOUT_NANOS);
                }
            }
        });
    }

    private TableData readTableRows(String table) throws Exception {
        try (SqlCompiler compiler = engine.getSqlCompiler()) {
            return readTableRows(compiler, sqlExecutionContext, table);
        }
    }

    private enum LatestOrder {
        TABLE, KEY_FIRST_APPEARANCE
    }

    private static final class AggValue {
        final double doubleVal;
        final double firstLat;
        final double firstLon;
        final long firstTs;
        final boolean isNull;
        final double lastLat;
        final double lastLon;
        final long lastTs;
        final long longVal;
        final String text;

        private AggValue(
                boolean isNull,
                long longVal,
                double doubleVal,
                String text,
                double firstLat,
                double firstLon,
                long firstTs,
                double lastLat,
                double lastLon,
                long lastTs
        ) {
            this.isNull = isNull;
            this.longVal = longVal;
            this.doubleVal = doubleVal;
            this.text = text;
            this.firstLat = firstLat;
            this.firstLon = firstLon;
            this.firstTs = firstTs;
            this.lastLat = lastLat;
            this.lastLon = lastLon;
            this.lastTs = lastTs;
        }

        static AggValue ofDouble(double val, String text) {
            return new AggValue(false, 0, val, text, 0, 0, 0, 0, 0, 0);
        }

        static AggValue ofHaversine(double dist, String text, double firstLat, double firstLon, long firstTs, double lastLat, double lastLon, long lastTs) {
            return new AggValue(Double.isNaN(dist), 0, dist, text, firstLat, firstLon, firstTs, lastLat, lastLon, lastTs);
        }

        static AggValue ofLong(long val, String text) {
            return new AggValue(false, val, val, text, 0, 0, 0, 0, 0, 0);
        }

        static AggValue ofNull(String text) {
            return new AggValue(true, Numbers.LONG_NULL, Double.NaN, text, Double.NaN, Double.NaN, Numbers.LONG_NULL, Double.NaN, Double.NaN, Numbers.LONG_NULL);
        }

        static AggValue ofText(boolean isNull, long longVal, double doubleVal, String text) {
            return new AggValue(isNull, longVal, doubleVal, text, 0, 0, 0, 0, 0, 0);
        }
    }

    private static final class BucketPoint {
        final int line;
        final long ts;
        final AggValue[] values;

        BucketPoint(int line, long ts, AggValue[] values) {
            this.line = line;
            this.ts = ts;
            this.values = values;
        }
    }

    private static final class FillCol {
        final @Nullable String constantText;
        final Kind kind;
        final int sourceAggIndex;

        private FillCol(Kind kind, @Nullable String constantText, int sourceAggIndex) {
            this.kind = kind;
            this.constantText = constantText;
            this.sourceAggIndex = sourceAggIndex;
        }

        static FillCol constant(String text) {
            return new FillCol(Kind.CONSTANT, text, -1);
        }

        static FillCol linear() {
            return new FillCol(Kind.LINEAR, null, -1);
        }

        static FillCol nullFill() {
            return new FillCol(Kind.NULL, null, -1);
        }

        static FillCol prev() {
            return new FillCol(Kind.PREV, null, -1);
        }

        static FillCol prevOf(int aggIndex) {
            return new FillCol(Kind.PREV_OF, null, aggIndex);
        }

        enum Kind {
            NULL, PREV, PREV_OF, CONSTANT, LINEAR
        }
    }

    private static final class FillSpecModel {
        final @Nullable FillCol broadcast;
        final @Nullable FillCol[] columns;
        final boolean isSingleLinear;

        private FillSpecModel(@Nullable FillCol broadcast, @Nullable FillCol[] columns, boolean isSingleLinear) {
            this.broadcast = broadcast;
            this.columns = columns;
            this.isSingleLinear = isSingleLinear;
        }

        static FillSpecModel none() {
            return new FillSpecModel(null, null, false);
        }

        static FillSpecModel nulls() {
            return new FillSpecModel(FillCol.nullFill(), null, false);
        }

        static FillSpecModel perColumn(FillCol... cols) {
            return new FillSpecModel(null, cols, false);
        }

        static FillSpecModel prev() {
            return new FillSpecModel(FillCol.prev(), null, false);
        }

        static FillSpecModel singleLinear() {
            return new FillSpecModel(FillCol.linear(), null, true);
        }

        boolean hasLinear() {
            if (isSingleLinear) {
                return true;
            }
            if (columns != null) {
                for (FillCol fc : columns) {
                    if (fc.kind == FillCol.Kind.LINEAR) {
                        return true;
                    }
                }
            }
            return false;
        }

        boolean isNone() {
            return broadcast == null && columns == null;
        }

        FillCol[] resolveColumns(int aggCount) {
            final FillCol[] out = new FillCol[aggCount];
            if (columns != null) {
                for (int i = 0; i < aggCount; i++) {
                    out[i] = columns[Math.min(i, columns.length - 1)];
                }
            } else if (broadcast != null) {
                Arrays.fill(out, broadcast);
            }
            return out;
        }
    }

    private static final class GridContext {
        final long calendarOffset;
        final long clampFloor;
        final TimestampDriver driver;
        final long effTzOffset;
        final long endBucket;
        final int[] filteredRows;
        final long firstBucket;
        final TimestampDriver.TimestampFloorWithOriginMethod floorFunc;
        final long fromRaw;
        final long gridFrom;
        final boolean hasKeys;
        final boolean isSubDay;
        final long localOrigin;
        final @Nullable TimeZoneRules rules;
        final TimestampSampler sampler;
        final SampleBySpecModel spec;
        final long toRaw;
        final long toUtc;
        final boolean useSamplerRound;

        GridContext(TableData data, @Nullable IntPredicate filter, int tsCol, SampleBySpecModel spec, boolean hasKeys) throws Exception {
            this.spec = spec;
            this.hasKeys = hasKeys;
            final boolean isNano = ColumnType.isTimestampNano(data.colTypes[tsCol]);
            this.driver = isNano ? NanosTimestampDriver.INSTANCE : MicrosTimestampDriver.INSTANCE;
            this.isSubDay = CommonUtils.isSubDayUnit(spec.unit);
            this.floorFunc = driver.getTimestampFloorWithOriginMethod(spec.unit);

            TimeZoneRules parsedRules = null;
            long parsedTzOffset = 0;
            if (spec.timezone != null) {
                final long opt = Dates.parseOffset(spec.timezone);
                if (opt == Numbers.LONG_NULL) {
                    parsedRules = driver.getTimezoneRules(DateLocaleFactory.EN_LOCALE, spec.timezone);
                } else {
                    parsedTzOffset = driver.fromMinutes(Numbers.decodeLowInt(opt));
                }
            }
            this.rules = parsedRules;

            long parsedOffset = 0;
            if (spec.offset != null) {
                final long opt = Dates.parseOffset(spec.offset);
                if (opt == Numbers.LONG_NULL) {
                    throw new IllegalArgumentException("invalid offset: " + spec.offset);
                }
                parsedOffset = driver.fromMinutes(Numbers.decodeLowInt(opt));
            }
            this.calendarOffset = parsedOffset;

            this.fromRaw = spec.fromLiteral != null ? parseLiteral(isNano, spec.fromLiteral) : spec.fromRaw;
            this.toRaw = spec.toLiteral != null ? parseLiteral(isNano, spec.toLiteral) : spec.toRaw;
            final long fromUtc = fromRaw == Numbers.LONG_NULL ? Numbers.LONG_NULL
                    : spec.timezone == null ? fromRaw
                      : parsedRules != null ? driver.toUTC(fromRaw, parsedRules) : CommonUtils.shiftWithinRange(fromRaw, -parsedTzOffset);
            this.toUtc = toRaw == Numbers.LONG_NULL ? Numbers.LONG_NULL
                    : spec.timezone == null ? toRaw
                      : parsedRules != null ? driver.toUTC(toRaw, parsedRules) : CommonUtils.shiftWithinRange(toRaw, -parsedTzOffset);

            final IntList kept = new IntList();
            long firstNonNull = Numbers.LONG_NULL;
            for (int r = 0; r < data.rowCount; r++) {
                if (filter != null && !filter.test(r)) {
                    continue;
                }
                final boolean tsNull = data.isNull[r][tsCol];
                final long ts = tsNull ? Numbers.LONG_NULL : data.longVals[r][tsCol];
                if (fromUtc != Numbers.LONG_NULL && (tsNull || ts < fromUtc)) {
                    continue;
                }
                if (toUtc != Numbers.LONG_NULL && (tsNull || ts >= toUtc)) {
                    continue;
                }
                kept.add(r);
                if (!tsNull && firstNonNull == Numbers.LONG_NULL) {
                    firstNonNull = ts;
                }
            }
            this.filteredRows = toIntArray(kept);

            final TimestampSampler baseSampler = TimestampSamplerFactory.getInstance(driver, spec.stride, spec.unit, 0);
            final boolean isSingleLinear = spec.fill.isSingleLinear;
            final boolean hasLinear = spec.fill.hasLinear();
            final boolean hasFill = !spec.fill.isNone();

            if (spec.isFirstObs) {
                this.sampler = baseSampler;
                this.effTzOffset = 0;
                this.gridFrom = Numbers.LONG_NULL;
                this.localOrigin = firstNonNull;
                this.useSamplerRound = true;
                this.clampFloor = Numbers.LONG_NULL;
                if (firstNonNull != Numbers.LONG_NULL) {
                    baseSampler.setStart(firstNonNull);
                    this.firstBucket = baseSampler.round(firstNonNull);
                } else {
                    this.firstBucket = Numbers.LONG_NULL;
                }
                this.endBucket = Long.MAX_VALUE;
            } else {
                final boolean isSubDayZonedFrom = !isSingleLinear && spec.timezone != null && fromRaw != Numbers.LONG_NULL && isSubDay;
                if (isSingleLinear && fromRaw != Numbers.LONG_NULL && isSubDay) {
                    this.gridFrom = fromUtc;
                    this.effTzOffset = 0;
                    this.sampler = baseSampler;
                } else if (isSubDayZonedFrom) {
                    this.gridFrom = fromUtc;
                    this.effTzOffset = 0;
                    this.sampler = baseSampler;
                } else {
                    this.gridFrom = fromRaw;
                    if (parsedRules != null) {
                        if (isSubDay || (isSingleLinear && parsedRules.hasFixedOffset())) {
                            this.effTzOffset = parsedRules.getStandardOffset();
                            this.sampler = baseSampler;
                        } else {
                            this.effTzOffset = 0;
                            this.sampler = new TimezoneFloorTimestampSampler(baseSampler, parsedRules, spec.unit);
                        }
                    } else {
                        this.effTzOffset = parsedTzOffset;
                        this.sampler = baseSampler;
                    }
                }
                this.useSamplerRound = hasLinear || spec.isSamplerRound;
                if (fromRaw == Numbers.LONG_NULL) {
                    this.localOrigin = CommonUtils.originFromOffset(calendarOffset);
                    this.sampler.setOffset(calendarOffset);
                    this.firstBucket = firstNonNull == Numbers.LONG_NULL ? Numbers.LONG_NULL
                            : CommonUtils.shiftWithinRange(this.sampler.round(CommonUtils.shiftWithinRange(firstNonNull, effTzOffset)), -effTzOffset);
                    this.clampFloor = (!isSingleLinear && spec.unit == 'w' && localOrigin != Numbers.LONG_NULL)
                            ? CommonUtils.shiftWithinRange(this.sampler.localAnchorAsUtc(localOrigin), -effTzOffset) : Numbers.LONG_NULL;
                } else if (isSingleLinear) {
                    this.localOrigin = gridFrom;
                    this.sampler.setLocalAnchor(gridFrom);
                    this.firstBucket = firstNonNull == Numbers.LONG_NULL ? Numbers.LONG_NULL
                            : CommonUtils.shiftWithinRange(this.sampler.round(CommonUtils.shiftWithinRange(firstNonNull, effTzOffset)), -effTzOffset);
                    this.clampFloor = Numbers.LONG_NULL;
                } else {
                    final long localFrom = isSubDay ? CommonUtils.shiftWithinRange(gridFrom, effTzOffset) : gridFrom;
                    this.localOrigin = CommonUtils.shiftWithinRange(localFrom, calendarOffset);
                    final long anchor = this.sampler.anchorAtLocal(localOrigin);
                    this.firstBucket = CommonUtils.shiftWithinRange(
                            this.sampler.roundFromAnchor(anchor, this.sampler.localAnchorAsUtc(localFrom)), -effTzOffset);
                    this.clampFloor = this.firstBucket;
                }
                if (!hasFill || isSingleLinear || toRaw == Numbers.LONG_NULL) {
                    this.endBucket = Long.MAX_VALUE;
                } else {
                    final long gridTo = (spec.timezone != null && isSubDay) ? toUtc : toRaw;
                    final long localTo = isSubDay ? CommonUtils.shiftWithinRange(gridTo, effTzOffset) : gridTo;
                    final long end = CommonUtils.shiftWithinRange(this.sampler.localAnchorAsUtc(localTo), -effTzOffset);
                    this.endBucket = (firstBucket != Numbers.LONG_NULL && end <= firstBucket) ? Long.MAX_VALUE : end;
                }
            }
        }

        private static long parseLiteral(boolean isNano, String literal) throws NumericException {
            return isNano ? NanosTimestampDriver.floor(literal) : MicrosTimestampDriver.floor(literal);
        }

        long bucketOf(long ts) {
            if (ts == Numbers.LONG_NULL) {
                return Numbers.LONG_NULL;
            }
            if (useSamplerRound) {
                final long local = CommonUtils.shiftWithinRange(ts, effTzOffset);
                if (local == Numbers.LONG_NULL) {
                    return Numbers.LONG_NULL;
                }
                final long b = CommonUtils.shiftWithinRange(sampler.round(local), -effTzOffset);
                return (clampFloor != Numbers.LONG_NULL && b != Numbers.LONG_NULL && b < clampFloor) ? clampFloor : b;
            }
            final long b;
            if (rules != null && !isSubDay && !(spec.timezone != null && fromRaw != Numbers.LONG_NULL && isSubDay)) {
                final long local = CommonUtils.floorUtcToLocal(rules, ts, spec.unit);
                final long floored = floorFunc.floor(local, (int) spec.stride, localOrigin);
                b = floored != Numbers.LONG_NULL ? CommonUtils.floorLocalToUtc(rules, floored, spec.unit) : Numbers.LONG_NULL;
            } else {
                final long local = CommonUtils.shiftWithinRange(ts, effTzOffset);
                if (local == Numbers.LONG_NULL) {
                    return Numbers.LONG_NULL;
                }
                final long floored = floorFunc.floor(local, (int) spec.stride, localOrigin);
                b = CommonUtils.shiftWithinRange(floored, -effTzOffset);
            }
            return (clampFloor != Numbers.LONG_NULL && b != Numbers.LONG_NULL && b < clampFloor) ? clampFloor : b;
        }

        List<Long> buildEmittedBuckets(List<Long> dataBuckets) {
            if (spec.fill.isNone() || dataBuckets.isEmpty()) {
                return dataBuckets;
            }
            final List<Long> out = new ArrayList<>();
            long start = firstBucket != Numbers.LONG_NULL ? Math.min(firstBucket, dataBuckets.get(0)) : dataBuckets.get(0);
            if (dataBuckets.get(0) == Numbers.LONG_NULL) {
                return dataBuckets;
            }
            final long lastData = dataBuckets.get(dataBuckets.size() - 1);
            final long limit = endBucket == Long.MAX_VALUE ? lastData + 1 : Math.max(endBucket, lastData + 1);
            long b = start;
            while (b < limit) {
                out.add(b);
                if (endBucket == Long.MAX_VALUE && b >= lastData) {
                    break;
                }
                final long next = nextBucket(b);
                if (next <= b) {
                    break;
                }
                b = next;
            }
            return out;
        }

        boolean canFillEmptyRange() {
            return !spec.isFirstObs && !spec.fill.isNone() && !spec.fill.hasLinear() && !hasKeys
                    && fromRaw != Numbers.LONG_NULL && toRaw != Numbers.LONG_NULL;
        }

        long emptyEndBucket() {
            final long gridTo = (spec.timezone != null && isSubDay) ? toUtc : toRaw;
            final long localTo = isSubDay ? CommonUtils.shiftWithinRange(gridTo, effTzOffset) : gridTo;
            return CommonUtils.shiftWithinRange(sampler.localAnchorAsUtc(localTo), -effTzOffset);
        }

        long emptyFirstBucket() {
            return firstBucket;
        }

        long nextBucket(long bucket) {
            if (effTzOffset != 0) {
                return CommonUtils.shiftWithinRange(sampler.nextTimestamp(CommonUtils.shiftWithinRange(bucket, effTzOffset)), -effTzOffset);
            }
            return sampler.nextTimestamp(bucket);
        }
    }

    private static final class RowKey {
        private final int hash;
        private final Object[] values;

        RowKey(Object[] values) {
            this.values = values;
            this.hash = Arrays.hashCode(values);
        }

        @Override
        public boolean equals(Object o) {
            return o instanceof RowKey other && Arrays.equals(values, other.values);
        }

        @Override
        public int hashCode() {
            return hash;
        }
    }

    private static final class SampleByAgg {
        final String alias;
        final int col;
        final int col2;
        final int col3;
        final Kind kind;
        final double paramDouble;
        final @Nullable String paramStr;

        private SampleByAgg(Kind kind, String alias, int col, int col2, int col3, double paramDouble, @Nullable String paramStr) {
            this.kind = kind;
            this.alias = alias;
            this.col = col;
            this.col2 = col2;
            this.col3 = col3;
            this.paramDouble = paramDouble;
            this.paramStr = paramStr;
        }

        static SampleByAgg approxPercentileInt(String alias, int col, double percentile) {
            return new SampleByAgg(Kind.APPROX_PERCENTILE_INT, alias, col, -1, -1, percentile, null);
        }

        static SampleByAgg argMax(String alias, int valCol, int keyCol) {
            return new SampleByAgg(Kind.ARG_MAX, alias, valCol, keyCol, -1, 0, null);
        }

        static SampleByAgg argMin(String alias, int valCol, int keyCol) {
            return new SampleByAgg(Kind.ARG_MIN, alias, valCol, keyCol, -1, 0, null);
        }

        static SampleByAgg avgDouble(String alias, int col) {
            return new SampleByAgg(Kind.AVG_DOUBLE, alias, col, -1, -1, 0, null);
        }

        static SampleByAgg avgLong(String alias, int col) {
            return new SampleByAgg(Kind.AVG_LONG, alias, col, -1, -1, 0, null);
        }

        static SampleByAgg count(String alias) {
            return new SampleByAgg(Kind.COUNT, alias, -1, -1, -1, 0, null);
        }

        static SampleByAgg countDistinct(String alias, int col) {
            return new SampleByAgg(Kind.COUNT_DISTINCT, alias, col, -1, -1, 0, null);
        }

        static SampleByAgg first(String alias, int col) {
            return new SampleByAgg(Kind.FIRST, alias, col, -1, -1, 0, null);
        }

        static SampleByAgg firstByteFromInt(String alias, int col) {
            return new SampleByAgg(Kind.FIRST_BYTE_FROM_INT, alias, col, -1, -1, 0, null);
        }

        static SampleByAgg firstFloatFromDouble(String alias, int col) {
            return new SampleByAgg(Kind.FIRST_FLOAT_FROM_DOUBLE, alias, col, -1, -1, 0, null);
        }

        static SampleByAgg firstMod100Decimal(String alias, int col) {
            return new SampleByAgg(Kind.FIRST_MOD100_DECIMAL, alias, col, -1, -1, 0, null);
        }

        static SampleByAgg firstRowIndex(String alias) {
            return new SampleByAgg(Kind.FIRST_ROW_INDEX, alias, -1, -1, -1, 0, null);
        }

        static SampleByAgg haversine(String alias, int latCol, int lonCol, int tsCol) {
            return new SampleByAgg(Kind.HAVERSINE, alias, latCol, lonCol, tsCol, 0, null);
        }

        static SampleByAgg ksumDouble(String alias, int col) {
            return new SampleByAgg(Kind.KSUM_DOUBLE, alias, col, -1, -1, 0, null);
        }

        static SampleByAgg last(String alias, int col) {
            return new SampleByAgg(Kind.LAST, alias, col, -1, -1, 0, null);
        }

        static SampleByAgg lastLongFromInt(String alias, int col) {
            return new SampleByAgg(Kind.LAST_LONG_FROM_INT, alias, col, -1, -1, 0, null);
        }

        static SampleByAgg lastShortFromInt(String alias, int col) {
            return new SampleByAgg(Kind.LAST_SHORT_FROM_INT, alias, col, -1, -1, 0, null);
        }

        static SampleByAgg maxDouble(String alias, int col) {
            return new SampleByAgg(Kind.MAX_DOUBLE, alias, col, -1, -1, 0, null);
        }

        static SampleByAgg maxInt(String alias, int col) {
            return new SampleByAgg(Kind.MAX_INT, alias, col, -1, -1, 0, null);
        }

        static SampleByAgg maxLong(String alias, int col) {
            return new SampleByAgg(Kind.MAX_LONG, alias, col, -1, -1, 0, null);
        }

        static SampleByAgg maxShort(String alias, int col) {
            return new SampleByAgg(Kind.MAX_SHORT, alias, col, -1, -1, 0, null);
        }

        static SampleByAgg maxShortFromInt(String alias, int col) {
            return new SampleByAgg(Kind.MAX_SHORT_FROM_INT, alias, col, -1, -1, 0, null);
        }

        static SampleByAgg minByteFromInt(String alias, int col) {
            return new SampleByAgg(Kind.MIN_BYTE_FROM_INT, alias, col, -1, -1, 0, null);
        }

        static SampleByAgg minDouble(String alias, int col) {
            return new SampleByAgg(Kind.MIN_DOUBLE, alias, col, -1, -1, 0, null);
        }

        static SampleByAgg minFloat(String alias, int col) {
            return new SampleByAgg(Kind.MIN_FLOAT, alias, col, -1, -1, 0, null);
        }

        static SampleByAgg minFloatFromDouble(String alias, int col) {
            return new SampleByAgg(Kind.MIN_FLOAT_FROM_DOUBLE, alias, col, -1, -1, 0, null);
        }

        static SampleByAgg minInt(String alias, int col) {
            return new SampleByAgg(Kind.MIN_INT, alias, col, -1, -1, 0, null);
        }

        static SampleByAgg minVarchar(String alias, int col) {
            return new SampleByAgg(Kind.MIN_VARCHAR, alias, col, -1, -1, 0, null);
        }

        static SampleByAgg stringAgg(String alias, int col, String sep) {
            return new SampleByAgg(Kind.STRING_AGG, alias, col, -1, -1, 0, sep);
        }

        static SampleByAgg sumDouble(String alias, int col) {
            return new SampleByAgg(Kind.SUM_DOUBLE, alias, col, -1, -1, 0, null);
        }

        static SampleByAgg sumFloatFromDouble(String alias, int col) {
            return new SampleByAgg(Kind.SUM_FLOAT_FROM_DOUBLE, alias, col, -1, -1, 0, null);
        }

        static SampleByAgg sumInt(String alias, int col) {
            return new SampleByAgg(Kind.SUM_INT, alias, col, -1, -1, 0, null);
        }

        static SampleByAgg sumLong(String alias, int col) {
            return new SampleByAgg(Kind.SUM_LONG, alias, col, -1, -1, 0, null);
        }

        static SampleByAgg sumLongTimes2(String alias, int col) {
            return new SampleByAgg(Kind.SUM_LONG_TIMES2, alias, col, -1, -1, 0, null);
        }

        AggValue compute(TableData data, IntList rows) {
            final int n = rows.size();
            final StringSink sink = new StringSink();
            return switch (kind) {
                case COUNT -> AggValue.ofLong(n, Integer.toString(n));
                case COUNT_DISTINCT -> {
                    final Set<Object> set = new HashSet<>();
                    for (int i = 0; i < n; i++) {
                        final int r = rows.getQuick(i);
                        if (!data.isNull[r][col]) {
                            set.add(data.keyVals[r][col]);
                        }
                    }
                    yield AggValue.ofLong(set.size(), Integer.toString(set.size()));
                }
                case SUM_INT, SUM_LONG -> {
                    long sum = 0;
                    boolean any = false;
                    for (int i = 0; i < n; i++) {
                        final int r = rows.getQuick(i);
                        if (!data.isNull[r][col]) {
                            sum += data.longVals[r][col];
                            any = true;
                        }
                    }
                    yield any ? AggValue.ofLong(sum, Long.toString(sum)) : AggValue.ofNull("null");
                }
                case SUM_LONG_TIMES2 -> {
                    long sum = 0;
                    boolean any = false;
                    for (int i = 0; i < n; i++) {
                        final int r = rows.getQuick(i);
                        if (!data.isNull[r][col]) {
                            sum += data.longVals[r][col] * 2L;
                            any = true;
                        }
                    }
                    yield any ? AggValue.ofLong(sum, Long.toString(sum)) : AggValue.ofNull("null");
                }
                case SUM_DOUBLE -> {
                    double sum = 0.0;
                    boolean any = false;
                    for (int i = 0; i < n; i++) {
                        final int r = rows.getQuick(i);
                        if (!data.isNull[r][col]) {
                            sum += data.doubleVals[r][col];
                            any = true;
                        }
                    }
                    if (!any || !Numbers.isFinite(sum)) {
                        yield AggValue.ofNull("null");
                    }
                    sink.put(sum);
                    yield AggValue.ofDouble(sum, sink.toString());
                }
                case SUM_FLOAT_FROM_DOUBLE -> {
                    float sum = 0.0f;
                    boolean any = false;
                    for (int i = 0; i < n; i++) {
                        final int r = rows.getQuick(i);
                        if (!data.isNull[r][col]) {
                            sum += (float) data.doubleVals[r][col];
                            any = true;
                        }
                    }
                    if (!any || !Numbers.isFinite(sum)) {
                        yield AggValue.ofNull("null");
                    }
                    sink.put(sum);
                    yield AggValue.ofDouble(sum, sink.toString());
                }
                case KSUM_DOUBLE -> {
                    double sum = 0.0;
                    double c = 0.0;
                    boolean any = false;
                    for (int i = 0; i < n; i++) {
                        final int r = rows.getQuick(i);
                        if (!data.isNull[r][col]) {
                            final double x = data.doubleVals[r][col];
                            final double t = sum + x;
                            if (Math.abs(sum) >= Math.abs(x)) {
                                c += (sum - t) + x;
                            } else {
                                c += (x - t) + sum;
                            }
                            sum = t;
                            any = true;
                        }
                    }
                    final double res = sum + c;
                    if (!any || !Numbers.isFinite(res)) {
                        yield AggValue.ofNull("null");
                    }
                    sink.put(res);
                    yield AggValue.ofDouble(res, sink.toString());
                }
                case AVG_DOUBLE -> {
                    double sum = 0.0;
                    long cnt = 0;
                    for (int i = 0; i < n; i++) {
                        final int r = rows.getQuick(i);
                        if (!data.isNull[r][col]) {
                            sum += data.doubleVals[r][col];
                            cnt++;
                        }
                    }
                    if (cnt == 0) {
                        yield AggValue.ofNull("null");
                    }
                    final double avg = sum / cnt;
                    sink.put(avg);
                    yield AggValue.ofDouble(avg, sink.toString());
                }
                case AVG_LONG -> {
                    double sum = 0.0;
                    long cnt = 0;
                    for (int i = 0; i < n; i++) {
                        final int r = rows.getQuick(i);
                        if (!data.isNull[r][col]) {
                            sum += data.longVals[r][col];
                            cnt++;
                        }
                    }
                    if (cnt == 0) {
                        yield AggValue.ofNull("null");
                    }
                    final double avg = sum / cnt;
                    sink.put(avg);
                    yield AggValue.ofDouble(avg, sink.toString());
                }
                case MIN_INT -> {
                    int best = Integer.MAX_VALUE;
                    boolean any = false;
                    for (int i = 0; i < n; i++) {
                        final int r = rows.getQuick(i);
                        if (!data.isNull[r][col]) {
                            final int v = (int) data.longVals[r][col];
                            if (!any || v < best) {
                                best = v;
                                any = true;
                            }
                        }
                    }
                    yield any ? AggValue.ofLong(best, Integer.toString(best)) : AggValue.ofNull("null");
                }
                case MAX_INT -> {
                    int best = Integer.MIN_VALUE;
                    boolean any = false;
                    for (int i = 0; i < n; i++) {
                        final int r = rows.getQuick(i);
                        if (!data.isNull[r][col]) {
                            final int v = (int) data.longVals[r][col];
                            if (!any || v > best) {
                                best = v;
                                any = true;
                            }
                        }
                    }
                    yield any ? AggValue.ofLong(best, Integer.toString(best)) : AggValue.ofNull("null");
                }
                case MAX_LONG -> {
                    long best = Long.MIN_VALUE;
                    boolean any = false;
                    for (int i = 0; i < n; i++) {
                        final int r = rows.getQuick(i);
                        if (!data.isNull[r][col]) {
                            final long v = data.longVals[r][col];
                            if (!any || v > best) {
                                best = v;
                                any = true;
                            }
                        }
                    }
                    if (!any) {
                        yield AggValue.ofNull(nullTextOf(data.colTypes[col]));
                    }
                    if (ColumnType.isTimestamp(data.colTypes[col])) {
                        ColumnType.getTimestampDriver(data.colTypes[col]).append(sink, best);
                        yield AggValue.ofLong(best, sink.toString());
                    }
                    yield AggValue.ofLong(best, Long.toString(best));
                }
                case MAX_SHORT, MAX_SHORT_FROM_INT -> {
                    short best = Short.MIN_VALUE;
                    boolean any = false;
                    for (int i = 0; i < n; i++) {
                        final int r = rows.getQuick(i);
                        final short v = data.isNull[r][col] ? 0 : (short) data.longVals[r][col];
                        if (!any || v > best) {
                            best = v;
                            any = true;
                        }
                    }
                    yield AggValue.ofLong(best, Short.toString(best));
                }
                case MIN_BYTE_FROM_INT -> {
                    byte best = Byte.MAX_VALUE;
                    boolean any = false;
                    for (int i = 0; i < n; i++) {
                        final int r = rows.getQuick(i);
                        final byte v = data.isNull[r][col] ? 0 : (byte) data.longVals[r][col];
                        if (!any || v < best) {
                            best = v;
                            any = true;
                        }
                    }
                    yield AggValue.ofLong(best, Byte.toString(best));
                }
                case MIN_FLOAT, MIN_FLOAT_FROM_DOUBLE -> {
                    float best = Float.POSITIVE_INFINITY;
                    boolean any = false;
                    for (int i = 0; i < n; i++) {
                        final int r = rows.getQuick(i);
                        if (!data.isNull[r][col]) {
                            final float v = (float) data.doubleVals[r][col];
                            if (!any || v < best) {
                                best = v;
                                any = true;
                            }
                        }
                    }
                    if (!any) {
                        yield AggValue.ofNull("null");
                    }
                    sink.put(best);
                    yield AggValue.ofDouble(best, sink.toString());
                }
                case MIN_DOUBLE -> {
                    double best = Double.POSITIVE_INFINITY;
                    boolean any = false;
                    for (int i = 0; i < n; i++) {
                        final int r = rows.getQuick(i);
                        if (!data.isNull[r][col]) {
                            final double v = data.doubleVals[r][col];
                            if (!any || v < best) {
                                best = v;
                                any = true;
                            }
                        }
                    }
                    if (!any) {
                        yield AggValue.ofNull("null");
                    }
                    sink.put(best);
                    yield AggValue.ofDouble(best, sink.toString());
                }
                case MAX_DOUBLE -> {
                    double best = Double.NEGATIVE_INFINITY;
                    boolean any = false;
                    for (int i = 0; i < n; i++) {
                        final int r = rows.getQuick(i);
                        if (!data.isNull[r][col]) {
                            final double v = data.doubleVals[r][col];
                            if (!any || v > best) {
                                best = v;
                                any = true;
                            }
                        }
                    }
                    if (!any) {
                        yield AggValue.ofNull("null");
                    }
                    sink.put(best);
                    yield AggValue.ofDouble(best, sink.toString());
                }
                case FIRST -> {
                    final int r = rows.getQuick(0);
                    yield AggValue.ofText(data.isNull[r][col], data.longVals[r][col], data.doubleVals[r][col], data.cells[r][col]);
                }
                case LAST -> {
                    final int r = rows.getQuick(n - 1);
                    yield AggValue.ofText(data.isNull[r][col], data.longVals[r][col], data.doubleVals[r][col], data.cells[r][col]);
                }
                case FIRST_BYTE_FROM_INT -> {
                    final int r = rows.getQuick(0);
                    final byte v = data.isNull[r][col] ? 0 : (byte) data.longVals[r][col];
                    yield AggValue.ofLong(v, Byte.toString(v));
                }
                case FIRST_FLOAT_FROM_DOUBLE -> {
                    final int r = rows.getQuick(0);
                    if (data.isNull[r][col]) {
                        yield AggValue.ofNull("null");
                    }
                    final float v = (float) data.doubleVals[r][col];
                    sink.put(v);
                    yield AggValue.ofDouble(v, sink.toString());
                }
                case LAST_SHORT_FROM_INT -> {
                    final int r = rows.getQuick(n - 1);
                    final short v = data.isNull[r][col] ? 0 : (short) data.longVals[r][col];
                    yield AggValue.ofLong(v, Short.toString(v));
                }
                case LAST_LONG_FROM_INT -> {
                    final int r = rows.getQuick(n - 1);
                    if (data.isNull[r][col]) {
                        yield AggValue.ofNull("null");
                    }
                    final long v = data.longVals[r][col];
                    yield AggValue.ofLong(v, Long.toString(v));
                }
                case FIRST_MOD100_DECIMAL -> {
                    final int r = rows.getQuick(0);
                    if (data.isNull[r][col]) {
                        yield AggValue.ofNull("");
                    }
                    final long v = data.longVals[r][col] % 100L;
                    yield AggValue.ofLong(v, Long.toString(v));
                }
                case FIRST_ROW_INDEX -> {
                    final int r = rows.getQuick(0);
                    yield AggValue.ofLong(r, Integer.toString(r));
                }
                case ARG_MAX -> {
                    int bestRow = -1;
                    long bestKey = Long.MIN_VALUE;
                    for (int i = 0; i < n; i++) {
                        final int r = rows.getQuick(i);
                        if (!data.isNull[r][col2]) {
                            final long k = data.longVals[r][col2];
                            if (bestRow < 0 || k > bestKey) {
                                bestRow = r;
                                bestKey = k;
                            }
                        }
                    }
                    if (bestRow < 0) {
                        yield AggValue.ofNull(nullTextOf(data.colTypes[col]));
                    }
                    yield AggValue.ofText(data.isNull[bestRow][col], data.longVals[bestRow][col], data.doubleVals[bestRow][col], data.cells[bestRow][col]);
                }
                case ARG_MIN -> {
                    int bestRow = -1;
                    long bestKey = Long.MAX_VALUE;
                    for (int i = 0; i < n; i++) {
                        final int r = rows.getQuick(i);
                        if (!data.isNull[r][col2]) {
                            final long k = data.longVals[r][col2];
                            if (bestRow < 0 || k < bestKey) {
                                bestRow = r;
                                bestKey = k;
                            }
                        }
                    }
                    if (bestRow < 0) {
                        yield AggValue.ofNull(nullTextOf(data.colTypes[col]));
                    }
                    yield AggValue.ofText(data.isNull[bestRow][col], data.longVals[bestRow][col], data.doubleVals[bestRow][col], data.cells[bestRow][col]);
                }
                case STRING_AGG -> {
                    boolean any = false;
                    for (int i = 0; i < n; i++) {
                        final int r = rows.getQuick(i);
                        if (!data.isNull[r][col]) {
                            if (any) {
                                sink.put(paramStr);
                            }
                            sink.put(data.cells[r][col]);
                            any = true;
                        }
                    }
                    yield any ? AggValue.ofText(false, 0, 0, sink.toString()) : AggValue.ofNull("");
                }
                case MIN_VARCHAR -> {
                    String best = null;
                    for (int i = 0; i < n; i++) {
                        final int r = rows.getQuick(i);
                        if (!data.isNull[r][col]) {
                            final String v = data.cells[r][col];
                            if (best == null || compareUtf8(v, best) < 0) {
                                best = v;
                            }
                        }
                    }
                    yield best == null ? AggValue.ofNull("") : AggValue.ofText(false, 0, 0, best);
                }
                case APPROX_PERCENTILE_INT -> {
                    final DoubleHistogram hist = new DoubleHistogram(1000, 1);
                    hist.setAutoResize(true);
                    for (int i = 0; i < n; i++) {
                        final int r = rows.getQuick(i);
                        if (!data.isNull[r][col]) {
                            hist.recordValue(data.longVals[r][col]);
                        }
                    }
                    if (hist.getTotalCount() == 0) {
                        yield AggValue.ofNull("null");
                    }
                    final double v = hist.getValueAtPercentile(paramDouble * 100.0);
                    sink.put(v);
                    yield AggValue.ofDouble(v, sink.toString());
                }
                case HAVERSINE -> {
                    double firstLat = Double.NaN;
                    double firstLon = Double.NaN;
                    long firstTs = Numbers.LONG_NULL;
                    double lastLat = Double.NaN;
                    double lastLon = Double.NaN;
                    long lastTs = Numbers.LONG_NULL;
                    double total = 0.0;
                    boolean hasPoint = false;
                    for (int i = 0; i < n; i++) {
                        final int r = rows.getQuick(i);
                        final double lat = data.isNull[r][col] ? Double.NaN : data.doubleVals[r][col];
                        final double lon = data.isNull[r][col2] ? Double.NaN : data.doubleVals[r][col2];
                        final long ts = data.isNull[r][col3] ? Numbers.LONG_NULL : data.longVals[r][col3];
                        if (Numbers.isFinite(lat) && Numbers.isFinite(lon) && ts != Numbers.LONG_NULL) {
                            if (hasPoint) {
                                total = HaversineDistDegreeGroupByFunction.calculateHaversineDistanceFromDegrees(lastLat, lastLon, lat, lon, total);
                            } else {
                                firstLat = lat;
                                firstLon = lon;
                                firstTs = ts;
                                hasPoint = true;
                            }
                            lastLat = lat;
                            lastLon = lon;
                            lastTs = ts;
                        }
                    }
                    sink.put(total);
                    yield AggValue.ofHaversine(total, sink.toString(), firstLat, firstLon, firstTs, lastLat, lastLon, lastTs);
                }
            };
        }

        int resultType(TableData data) {
            return switch (kind) {
                case COUNT, COUNT_DISTINCT, SUM_INT, SUM_LONG, SUM_LONG_TIMES2, LAST_LONG_FROM_INT, FIRST_ROW_INDEX ->
                        ColumnType.LONG;
                case SUM_DOUBLE, KSUM_DOUBLE, AVG_DOUBLE, AVG_LONG, MIN_DOUBLE, MAX_DOUBLE, APPROX_PERCENTILE_INT,
                     HAVERSINE -> ColumnType.DOUBLE;
                case SUM_FLOAT_FROM_DOUBLE, MIN_FLOAT, MIN_FLOAT_FROM_DOUBLE, FIRST_FLOAT_FROM_DOUBLE ->
                        ColumnType.FLOAT;
                case MIN_INT, MAX_INT, MAX_SHORT, MAX_SHORT_FROM_INT, MIN_BYTE_FROM_INT -> ColumnType.INT;
                case LAST_SHORT_FROM_INT -> ColumnType.SHORT;
                case FIRST_BYTE_FROM_INT -> ColumnType.BYTE;
                case STRING_AGG -> ColumnType.STRING;
                case MIN_VARCHAR -> ColumnType.VARCHAR;
                case FIRST_MOD100_DECIMAL -> ColumnType.DECIMAL8;
                case MAX_LONG, FIRST, LAST, ARG_MAX, ARG_MIN -> data.colTypes[col];
            };
        }

        enum Kind {
            COUNT, COUNT_DISTINCT, SUM_INT, SUM_LONG, SUM_LONG_TIMES2, SUM_DOUBLE, SUM_FLOAT_FROM_DOUBLE, KSUM_DOUBLE,
            AVG_DOUBLE, AVG_LONG, MIN_INT, MAX_INT, MAX_LONG, MAX_SHORT, MAX_SHORT_FROM_INT, MIN_BYTE_FROM_INT,
            MIN_FLOAT, MIN_FLOAT_FROM_DOUBLE, MIN_DOUBLE, MAX_DOUBLE, FIRST, LAST, FIRST_BYTE_FROM_INT,
            FIRST_FLOAT_FROM_DOUBLE, LAST_SHORT_FROM_INT, LAST_LONG_FROM_INT, FIRST_MOD100_DECIMAL, FIRST_ROW_INDEX,
            ARG_MAX, ARG_MIN, STRING_AGG, MIN_VARCHAR, APPROX_PERCENTILE_INT, HAVERSINE
        }
    }

    private static final class SampleBySpecModel {
        final @Nullable String fromLiteral;
        final long fromRaw;
        final boolean isFirstObs;
        final @Nullable String offset;
        final long stride;
        final @Nullable String timezone;
        final @Nullable String toLiteral;
        final long toRaw;
        final char unit;
        FillSpecModel fill = FillSpecModel.none();
        boolean isSamplerRound;

        private SampleBySpecModel(
                boolean isFirstObs,
                long stride,
                char unit,
                @Nullable String timezone,
                @Nullable String offset,
                @Nullable String fromLiteral,
                @Nullable String toLiteral,
                long fromRaw,
                long toRaw
        ) {
            this.isFirstObs = isFirstObs;
            this.stride = stride;
            this.unit = unit;
            this.timezone = timezone;
            this.offset = offset;
            this.fromLiteral = fromLiteral;
            this.toLiteral = toLiteral;
            this.fromRaw = fromRaw;
            this.toRaw = toRaw;
        }

        static SampleBySpecModel calendar(
                long stride,
                char unit,
                @Nullable String timezone,
                @Nullable String offset,
                @Nullable String from,
                @Nullable String to
        ) {
            return new SampleBySpecModel(false, stride, unit, timezone, offset, from, to, Numbers.LONG_NULL, Numbers.LONG_NULL);
        }

        static SampleBySpecModel calendarBounds(
                long stride,
                char unit,
                @Nullable String timezone,
                @Nullable String offset,
                long fromRaw,
                long toRaw
        ) {
            return new SampleBySpecModel(false, stride, unit, timezone, offset, null, null, fromRaw, toRaw);
        }

        static SampleBySpecModel firstObs(long stride, char unit) {
            return new SampleBySpecModel(true, stride, unit, null, null, null, null, Numbers.LONG_NULL, Numbers.LONG_NULL);
        }

        SampleBySpecModel copy() {
            final SampleBySpecModel c = new SampleBySpecModel(isFirstObs, stride, unit, timezone, offset, fromLiteral, toLiteral, fromRaw, toRaw);
            c.fill = fill;
            c.isSamplerRound = isSamplerRound;
            return c;
        }

        SampleBySpecModel fill(FillSpecModel fill) {
            this.fill = fill;
            return this;
        }

        SampleBySpecModel useSamplerRound() {
            this.isSamplerRound = true;
            return this;
        }
    }

    private static final class TableData {
        final String[][] cells;
        final String[] colNames;
        final int[] colTypes;
        final double[][] doubleVals;
        final boolean[][] isNull;
        final Object[][] keyVals;
        final long[][] longVals;
        final int rowCount;

        TableData(
                String[] colNames,
                int[] colTypes,
                int rowCount,
                String[][] cells,
                boolean[][] isNull,
                long[][] longVals,
                double[][] doubleVals,
                Object[][] keyVals
        ) {
            this.colNames = colNames;
            this.colTypes = colTypes;
            this.rowCount = rowCount;
            this.cells = cells;
            this.isNull = isNull;
            this.longVals = longVals;
            this.doubleVals = doubleVals;
            this.keyVals = keyVals;
        }

        int colIndex(String name) {
            for (int i = 0; i < colNames.length; i++) {
                if (colNames[i].equalsIgnoreCase(name)) {
                    return i;
                }
            }
            throw new IllegalArgumentException("column not found: " + name);
        }

        Set<String> distinctStrings(int col, @Nullable IntPredicate pred) {
            final Set<String> out = new HashSet<>();
            for (int r = 0; r < rowCount; r++) {
                if (pred == null || pred.test(r)) {
                    out.add(stringOrNull(r, col));
                }
            }
            return out;
        }

        int[] filterRows(IntPredicate pred) {
            final IntList out = new IntList();
            for (int r = 0; r < rowCount; r++) {
                if (pred.test(r)) {
                    out.add(r);
                }
            }
            return toIntArray(out);
        }

        int[] sortedRows(Comparator<Integer> cmp) {
            return sortRowIndices(allRowIndices(rowCount), cmp);
        }

        @Nullable String stringOrNull(int row, int col) {
            return isNull[row][col] ? null : cells[row][col];
        }
    }
}
