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
import io.questdb.cairo.ImplicitCastException;
import io.questdb.cairo.MicrosTimestampDriver;
import io.questdb.cairo.TableColumnMetadata;
import io.questdb.cairo.TableReader;
import io.questdb.cairo.TableToken;
import io.questdb.cairo.TableWriter;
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
import io.questdb.griffin.engine.functions.catalogue.TxIDCurrentFunctionFactory;
import io.questdb.griffin.engine.functions.constants.StrConstant;
import io.questdb.griffin.engine.functions.test.TestCloseCounterFunctionFactory;
import io.questdb.griffin.engine.functions.test.TestFaultFunctionFactory;
import io.questdb.griffin.engine.functions.test.TestLatchedCounterFunctionFactory;
import io.questdb.griffin.engine.lv.LiveViewRecordCursorFactory;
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
import io.questdb.std.ObjList;
import io.questdb.std.QuietCloseable;
import io.questdb.std.Rnd;
import io.questdb.std.Unsafe;
import io.questdb.std.str.LPSZ;
import io.questdb.std.str.Path;
import io.questdb.std.str.StringSink;
import io.questdb.std.str.Utf8s;
import io.questdb.test.mp.TestWorkerPool;
import io.questdb.test.tools.TestUtils;
import org.junit.Assert;
import org.junit.Before;
import org.junit.Test;

import java.util.Objects;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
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
            assertRowsBeforeErrorOnBothEngines(sql, "1\t3\n", "sum aggregation failed: an overflow occurred");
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
            try (SqlExecutionContextImpl serial = aggregateParSerialContext(engine, context)) {
                serial.setQueryEngine(QueryEngine.LEGACY);
                try (RecordCursorFactory source = compiler.compile("SELECT ts,k,d FROM calendar_avg_runs", serial).getRecordCursorFactory();
                     RecordCursor cursor = source.getCursor(serial)) {
                    final Record row = cursor.getRecord();
                    while (cursor.hasNext()) {
                        final int bucket = (int) (row.getTimestamp(0) / 1_000_000);
                        final int key = row.getInt(1);
                        final double x = row.getDouble(2);
                        if (!Double.isNaN(x)) {
                            sums[bucket][key] += x;
                            counts[bucket][key]++;
                        }
                    }
                }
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
                            try (RecordCursor cursor = factory.getCursor(context)) {
                                long rows = 0;
                                while (cursor.hasNext()) {
                                    rows++;
                                }
                                Assert.assertEquals(200_000, rows);
                                Assert.assertTrue(metrics.get(PlanAnalysis.Metric.DRIVERS) > 1);
                                morselsBeforeClose = metrics.get(PlanAnalysis.Metric.MORSELS);
                                Assert.assertTrue(morselsBeforeClose > 0);
                            }
                            Assert.assertEquals(morselsBeforeClose, metrics.get(PlanAnalysis.Metric.MORSELS));
                            Assert.assertEquals(0, metrics.get(PlanAnalysis.Metric.DECODE_WINDOWS));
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
            for (String sql : new String[]{
                    "SELECT ts, a_symbol, sum(a_int) s, grouping(a_symbol) g FROM all_types SAMPLE BY 1d ROLLUP(a_symbol)",
                    "SELECT ts, a_symbol, a_boolean, count() c, grouping_id(a_symbol, a_boolean) g FROM all_types WHERE a_int > 0 SAMPLE BY 6h CUBE(a_symbol, a_boolean)",
                    "SELECT ts, a_symbol, sum(a_long) s, grouping(a_symbol) g FROM all_types SAMPLE BY 1d ROLLUP(a_symbol) FILL(NULL)",
                    "SELECT ts, a_boolean, sum(a_long) s, max(a_int) m FROM all_types WHERE a_int > 900 SAMPLE BY 1h ROLLUP(a_boolean) FILL(0, 7)",
                    "SELECT ts, a_boolean, count() c FROM all_types WHERE a_int > 900 SAMPLE BY 1h CUBE(a_boolean) FROM '2023-12-31' TO '2024-01-05' FILL(NULL)",
                    "SELECT ts, a_symbol, count() c FROM all_types SAMPLE BY 1d ROLLUP(a_symbol) ALIGN TO CALENDAR TIME ZONE 'Europe/Berlin'",
                    "SELECT ts, a_symbol, count() c FROM (SELECT * FROM all_types WHERE a_int > 0) SAMPLE BY 1d GROUPING SETS ((a_symbol), ())",
                    "SELECT ts, a_boolean, count() c FROM all_types WHERE a_int > 900 SAMPLE BY 1d GROUPING SETS ((a_boolean), ()) FROM '2023-12-31' TO '2024-01-03' FILL(NULL)"
            }) {
                assertBatchMatchesLegacyByBucket(sql);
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
            final String[][] queries = {
                    {"SELECT t.id, i.name FROM trades t LEFT JOIN instruments i ON t.sym = i.sym", alternating},
                    {"SELECT p.id, r.v FROM probes p JOIN ref r ON p.k = r.k", random},
                    {"SELECT p.id, r.v FROM probes p JOIN ref r ON p.k = r.k AND r.v <> 'v0'", random},
                    {"SELECT p.id, r.v, r.k + 1 j FROM probes p LEFT JOIN (SELECT k, v FROM ref WHERE k % 2 = 0) r ON p.k = r.k", random}
            };
            sqlExecutionContext.changePageFrameSizes(100_000, 100_000);
            try {
                for (String[] query : queries) {
                    assertJoinMatchesLegacy(query[0]);
                    assertBatchRowCounts(query[0], query[1]);
                }
                // the last rows read the tail of the probing input
                assertJoinMatchesLegacy("SELECT p.id, r.v FROM probes p JOIN ref r ON p.k = r.k LIMIT -3");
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
            assertRowsBeforeError(sql, prefix, error);
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            // a pair that fails keeps back none of those that a batch tests with it
            assertRowsBeforeError(sql, prefix + "8\t8\n9\t9\n10\t10\n", error);
        });
    }

    @Test
    public void testLatestByWithoutDesignatedTimestampReadsRowsBackward() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE lp (id INT, k SYMBOL, ts TIMESTAMP)");
            execute("INSERT INTO lp VALUES (1, 'a', '2024-01-02'), (2, 'b', '2024-01-01'), (3, 'a', '2024-01-01'), (4, 'b', '2024-01-03')");
            // the last row of each key in table order wins, whatever ts holds
            assertBatchMatchesLegacy("SELECT id FROM lp LATEST BY k");
            assertBatch("SELECT id FROM lp LATEST BY k", "id\n3\n4\n", null);
            assertBatchMatchesLegacy("SELECT id FROM lp LATEST BY k WHERE id < 4");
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
            assertBatchMatchesLegacy("SELECT price" + latest + " LIMIT 1");
            assertBatchMatchesLegacy("SELECT price" + latest + " LIMIT -1");
            assertBatchMatchesLegacy("SELECT sym, price" + latest);
            assertBatchMatchesLegacy("SELECT sym, price FROM t WHERE sym IN ('A', 'Z', 'A', 'absent', null) LATEST ON ts PARTITION BY sym");
            assertBatchMatchesLegacy("SELECT sym, price" + latest + " ORDER BY sym");
            assertBatchMatchesLegacy("SELECT sym, price" + latest + " ORDER BY sym DESC LIMIT 1");
            assertBatchMatchesLegacy("SELECT sym, price" + latest + " ORDER BY ts");
            assertBatchMatchesLegacy("SELECT sym, price" + latest + " ORDER BY ts DESC LIMIT 1");
            assertBatchMatchesLegacy("SELECT qty" + latest);
            assertBatchMatchesLegacy("SELECT price FROM t WHERE sym IN ('Z', 'A') AND ts IN '2024-01-02' LATEST ON ts PARTITION BY sym");

            execute("CREATE TABLE tops (ts TIMESTAMP, price INT) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL");
            execute("INSERT INTO tops VALUES ('2024-01-01', 1)");
            execute("ALTER TABLE tops ADD COLUMN sym SYMBOL");
            execute("INSERT INTO tops VALUES ('2024-01-02', 2, 'Z'), ('2024-01-02T01', 3, null), ('2024-01-03', 4, 'A')");
            execute("ALTER TABLE tops ALTER COLUMN sym ADD INDEX TYPE POSTING INCLUDE (ts, price)");
            final String keys = "SELECT sym, price FROM tops WHERE sym IN ('A', null, 'Z')";
            final String partitionBy = " LATEST ON ts PARTITION BY sym";
            assertBatchMatchesLegacy(keys + partitionBy);
            assertBatchMatchesLegacy(keys + " AND ts >= '2024-01-02'" + partitionBy);
            assertBatchMatchesLegacy(keys + " AND ts < '2024-01-02'" + partitionBy);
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
                        assertBatchMatchesLegacy(keyed[i]);
                    }
                    for (int i = 0; i < unkeyed.length; i++) {
                        assertBatchMatchesLegacy(unkeyed[i]);
                        assertBatch(unkeyed[i], unkeyedResults[i], null);
                    }
                    if (pass == 0) {
                        execute("ALTER TABLE h CONVERT PARTITION TO PARQUET WHERE ts < '2024-01-03'");
                        assertParquetPartitions("h", 2);
                    }
                }
                // the index finds the NULL key of a column whose null flag is unset, as legacy's index read does
                unsetSymbolNullFlag("h", "s");
                for (int i = 3; i < 6; i++) {
                    assertBatch(keyed[i], keyedResults[i], null);
                    assertBatchMatchesLegacy(keyed[i]);
                }
                // and so does a read of every key of a bitmap index, which intervals turn into a scan of the frames
                if ("INDEX".equals(index)) {
                    assertBatch(unkeyed[0], unkeyedResults[0], null);
                    assertBatchMatchesLegacy(unkeyed[0]);
                }
                execute("DROP TABLE h");
            }
            // NULL rows only in a partition that predates the key column: legacy's index read of every key misses them,
            // where its frame scan and its read of the NULL key find them
            execute("CREATE TABLE h (ts TIMESTAMP, v INT) TIMESTAMP(ts) PARTITION BY DAY");
            execute("INSERT INTO h VALUES ('2024-01-01T00:00', 1), ('2024-01-01T01:00', 2)");
            execute("ALTER TABLE h ADD COLUMN s SYMBOL INDEX");
            execute("INSERT INTO h VALUES ('2024-01-02T00:00', 3, 'A'), ('2024-01-02T01:00', 4, 'B')");
            assertBatch("SELECT v, s FROM h LATEST ON ts PARTITION BY s", "v\ts\n2\t\n3\tA\n4\tB\n", null);
            assertBatchMatchesLegacy("SELECT /*+ no_index */ v, s FROM h LATEST ON ts PARTITION BY s");
            assertBatch("SELECT /*+ no_index */ v, s FROM h LATEST ON ts PARTITION BY s", "v\ts\n2\t\n3\tA\n4\tB\n", null);
            assertBatchMatchesLegacy("SELECT v, s FROM h WHERE s = NULL LATEST ON ts PARTITION BY s");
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
                assertBatchMatchesLegacy(modes[i]);
            }
        });
    }

    @Test
    public void testLatestOnIndexMatchesLegacy() throws Exception {
        assertMemoryLeak(() -> {
            createIndexTables(engine, sqlExecutionContext, 5_000);
            bindVariableService.clear();
            bindVariableService.setStr(0, "Z");
            // frames of a partition, and of several partitions
            for (int pageFrameMaxRows : new int[]{1_000_000, 100}) {
                sqlExecutionContext.changePageFrameSizes(100, pageFrameMaxRows);
                for (String table : INDEX_TABLES) {
                    final ObjList<String> queries = latestIndexQueries(table);
                    for (int i = 0, n = queries.size(); i < n; i++) {
                        assertLatestIndexMatchesLegacy(queries.getQuick(i));
                    }
                }
            }
            sqlExecutionContext.restoreToDefaultPageFrameSizes();
            // the setting reads every key of a bitmap index through intervals too, which return the rows of legacy's frame
            // scan: legacy's index read misses the NULL rows of a partition that predates the key column
            setProperty(PropertyKey.QUERY_WITHIN_LATEST_BY_OPTIMISATION_ENABLED, "true");
            for (String table : new String[]{"bt", "bc"}) {
                for (String intervals : new String[]{"ts < '2024-01-05'", "ts IN '2024-01-02'", "ts < '2024-01-03T19'", "ts > '2024-01-04' AND ts < '2024-01-07T12'"}) {
                    final String latest = " * FROM " + table + " WHERE " + intervals + " LATEST ON ts PARTITION BY sym";
                    final StringSink expected = new StringSink();
                    printSql("SELECT /*+ no_index */" + latest, expected);
                    assertBatch("SELECT" + latest, expected.toString(), "ts");
                }
            }
        });
    }

    @Test
    public void testLatestOnIndexParallelMatchesLegacy() throws Exception {
        runParallel(4, (engine, compiler, context) -> {
            createIndexTables(engine, context, 60_000);
            context.getBindVariableService().clear();
            context.getBindVariableService().setStr(0, "Z");
            for (int pageFrameMaxRows : new int[]{1_000_000, 1_000}) {
                context.changePageFrameSizes(100, pageFrameMaxRows);
                for (String table : INDEX_TABLES) {
                    final ObjList<String> queries = latestIndexQueries(table);
                    for (int i = 0, n = queries.size(); i < n; i++) {
                        assertParallelLatestIndexMatchesLegacy(compiler, context, queries.getQuick(i));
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
                final StringSink expected = new StringSink();
                printSql(sql, expected);
                final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
                sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
                try (RecordCursorFactory factory = select(sql)) {
                    final StringSink actual = new StringSink();
                    try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                        // newer rows of every key, in index blocks past the published index, before the scan reads it
                        sqlExecutionContext.setQueryEngine(QueryEngine.LEGACY);
                        execute("INSERT INTO " + table + " SELECT timestamp_sequence('2024-01-09T20', 1_000_000) ts, "
                                + "rnd_symbol('AA', 'C', 'Q') sym, x v, x::INT w FROM long_sequence(3_000)");
                        sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
                        CursorPrinter.println(factory.getMetadata(), actual);
                        while (cursor.hasNext()) {
                            CursorPrinter.println(cursor.getRecord(), factory.getMetadata(), actual);
                        }
                    }
                    TestUtils.assertEquals(expected, actual);
                    sqlExecutionContext.setQueryEngine(QueryEngine.LEGACY);
                    expected.clear();
                    printSql(sql, expected);
                    assertFactory(expected, factory);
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
                final StringSink legacy = new StringSink();
                printSql(sql, legacy);
                TestUtils.assertEquals(expected, legacy);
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
            for (String sql : new String[]{
                    "SELECT id FROM pos WHERE g within(#dr5) LATEST ON ts PARTITION BY s",
                    "SELECT id FROM pos WHERE g within(#dr5) AND ts < '2021-09-03' LATEST ON ts PARTITION BY s",
                    "SELECT id FROM pos WHERE g within(#dr5, #u33) LATEST ON ts PARTITION BY s",
                    "SELECT id FROM pos WHERE g within(#u33) LATEST ON ts PARTITION BY s",
                    "SELECT id FROM pos WHERE g within(#dr5) LATEST ON ts PARTITION BY p"
            }) {
                assertBatchMatchesLegacy(sql);
            }
            assertBatch("SELECT id FROM pos WHERE g within(#dr5) LATEST ON ts PARTITION BY s", "id\n2\n4\n", null);
            assertBatch("SELECT id FROM pos WHERE g within(#dr5, #u33) LATEST ON ts PARTITION BY s", "id\n2\n3\n4\n", null);
            assertBatch("SELECT id FROM pos WHERE g within(#u33) LATEST ON ts PARTITION BY s", "id\n3\n", null);
            assertBatch("SELECT id FROM pos WHERE g within(#dr5) AND ts < '2021-09-03' LATEST ON ts PARTITION BY s", "id\n2\n", null);
            // the prefixes filter the rows of every other LATEST ON before it picks the latest one
            assertBatch("SELECT id FROM pos WHERE g within(#dr5) LATEST ON ts PARTITION BY p", "id\n1\n2\n4\n", null);
            // rows that predate the GEOHASH column hold NULL, which lies outside the prefixes; legacy's index read lets
            // such a row through, and repeats another
            execute("CREATE TABLE late (id INT, s SYMBOL INDEX, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("INSERT INTO late VALUES (1, 'a', '2021-09-01T00:00:00'), (2, 'b', '2021-09-01T01:00:00')");
            execute("ALTER TABLE late ADD COLUMN g GEOHASH(4c)");
            execute("INSERT INTO late VALUES (3, 'b', '2021-09-02T00:00:00', #dr5r), (4, 'c', '2021-09-02T00:00:01', #u33d)");
            assertBatch("SELECT id, s, g FROM late WHERE g within(#dr5) LATEST ON ts PARTITION BY s", "id\ts\tg\n3\tb\tdr5r\n", null);
            assertBatch("SELECT id, s, g FROM late WHERE g within(#zzzz) LATEST ON ts PARTITION BY s", "id\ts\tg\n", null);
            assertBatchMatchesLegacy("SELECT /*+ no_index */ id, s, g FROM late WHERE g within(#dr5) LATEST ON ts PARTITION BY s");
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
            assertBatchMatchesLegacy("SELECT count() FROM (SELECT v FROM g WHERE v <= 2_000 LATEST ON ts PARTITION BY s, t)");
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
            for (String key : SORT_KEY_COLUMNS) {
                if (!key.startsWith("a_decimal")) {
                    // light: winners in the order of their keys' first rows
                    assertBatchMatchesLegacy("SELECT * FROM (SELECT * FROM all_types WHERE a_int > 0) LATEST ON ts PARTITION BY " + key);
                }
            }
            assertBatchMatchesLegacy("SELECT * FROM (SELECT * FROM all_types WHERE a_int > 0) LATEST ON ts PARTITION BY a_symbol, a_boolean, a_char");
            assertBatchMatchesLegacy("SELECT * FROM (SELECT * FROM all_types WHERE a_int > 0) LATEST ON ts PARTITION BY a_varchar, a_long");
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
            assertBatchMatchesLegacy("SELECT * FROM (SELECT CASE WHEN a < 4 THEN NULL ELSE ts END ts2, k, v FROM t) TIMESTAMP(ts2) LATEST ON ts2 PARTITION BY k");
            for (String sql : new String[]{
                    "SELECT * FROM (SELECT * FROM t WHERE a > 0) LATEST ON ts PARTITION BY k, v",
                    "SELECT v, a FROM (SELECT * FROM t WHERE a > 0) LATEST ON ts PARTITION BY k",
                    "SELECT * FROM (SELECT ts, k, a * 2 b FROM t) LATEST ON ts PARTITION BY k",
                    "SELECT * FROM (SELECT * FROM t WHERE a > 0 LIMIT 4) LATEST ON ts PARTITION BY k",
                    "SELECT count() c FROM (SELECT * FROM (SELECT * FROM t WHERE a > 0) LATEST ON ts PARTITION BY k)",
                    "SELECT * FROM (SELECT * FROM (SELECT * FROM t WHERE a > 0) LATEST ON ts PARTITION BY k) WHERE a > 3",
                    "SELECT * FROM (SELECT * FROM (SELECT * FROM t WHERE a > 0) LATEST ON ts PARTITION BY k) ORDER BY a",
                    "SELECT * FROM (SELECT ts, k, first(v) f FROM t SAMPLE BY 1h ALIGN TO FIRST OBSERVATION) LATEST ON ts PARTITION BY k"
            }) {
                assertBatchMatchesLegacy(sql);
            }
            execute("CREATE TABLE lat_orders AS (SELECT x::int id, timestamp_sequence('2024-01-01', 3_600_000_000) ts FROM long_sequence(5)) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE lat_trades AS (SELECT (x % 5 + 1)::int order_id, x::double qty, timestamp_sequence('2024-01-01', 600_000_000) ts FROM long_sequence(3_000)) TIMESTAMP(ts) PARTITION BY DAY");
            // decorrelation leaves no key: the outer column is constant per outer row
            for (String sql : new String[]{
                    "SELECT o.id, t.qty FROM lat_orders o JOIN LATERAL (SELECT qty FROM lat_trades LATEST ON ts PARTITION BY id) t ORDER BY o.id",
                    "SELECT o.id, t.qty FROM lat_orders o JOIN LATERAL (SELECT qty FROM lat_trades WHERE order_id <= o.id LATEST ON ts PARTITION BY id) t ORDER BY o.id",
                    "SELECT o.id, t.qty FROM lat_orders o LEFT JOIN LATERAL (SELECT qty FROM lat_trades WHERE qty < o.id LATEST ON ts PARTITION BY id) t ORDER BY o.id"
            }) {
                assertBatchMatchesLegacy(sql);
            }
        });
    }

    @Test
    public void testLatestOnOrdersAcrossBatchesFramesAndParquet() throws Exception {
        assertMemoryLeak(() -> {
            createAllTypes(10_000, "DAY");
            final String[] queries = {
                    // more winners than a batch, and compaction of superseded copies
                    "SELECT * FROM (SELECT * FROM all_types WHERE a_int > -2_000) LATEST ON ts PARTITION BY a_long",
                    "SELECT * FROM (SELECT * FROM all_types ORDER BY a_double) LATEST ON ts PARTITION BY a_int",
                    "SELECT * FROM (SELECT ts, a_short, sum(a_long) s, last(a_varchar) l FROM all_types SAMPLE BY 1h ALIGN TO FIRST OBSERVATION) LATEST ON ts PARTITION BY a_short"
            };
            for (String sql : queries) {
                assertBatchMatchesLegacy(sql);
            }
            sqlExecutionContext.changePageFrameSizes(100, 1_000);
            try {
                for (String sql : queries) {
                    assertBatchMatchesLegacy(sql);
                }
            } finally {
                sqlExecutionContext.restoreToDefaultPageFrameSizes();
            }
            execute("ALTER TABLE all_types CONVERT PARTITION TO PARQUET WHERE ts < '2024-01-03'");
            assertParquetPartitions("all_types", 2);
            for (String sql : queries) {
                assertBatchMatchesLegacy(sql);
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
            context.changePageFrameSizes(256, 256);
            final String[] inputs = {
                    "t", "(SELECT * FROM t WHERE x > 5)", "(SELECT * FROM t ORDER BY ts DESC)", "(SELECT * FROM t WHERE x > 5 ORDER BY ts DESC)",
                    "(SELECT * FROM t WHERE s = 'a')", "(SELECT * FROM t WHERE s IN ('a', 'b'))", "(SELECT * FROM t WHERE s = 'a' ORDER BY ts DESC)",
                    "(SELECT * FROM t WHERE s IN ('a', 'b') ORDER BY s, ts)", "(SELECT * FROM t WHERE s IN ('a', 'b') ORDER BY s, ts DESC)",
                    "(SELECT * FROM t ORDER BY ts DESC LIMIT 15_000)", "(SELECT * FROM t WHERE s IN ('a', 'b') LIMIT 9_000)", "(SELECT * FROM t ORDER BY t2)"
            };
            for (int i = 0; i < 2; i++) {
                for (String input : inputs) {
                    for (String keys : new String[]{"k", "s", "s, k", "v"}) {
                        // many rows have the same time in t2, and the last one of them wins
                        assertParallelMatchesLegacy(compiler, context, "SELECT * FROM (SELECT * FROM " + input + ") LATEST ON ts PARTITION BY " + keys);
                        assertParallelMatchesLegacy(compiler, context, "SELECT * FROM (SELECT * FROM " + input + ") LATEST ON t2 PARTITION BY " + keys);
                    }
                }
                engine.execute("ALTER TABLE t CONVERT PARTITION TO PARQUET WHERE ts < '2024-01-08'", context);
            }
        });
    }

    @Test
    public void testLatestOnOverLazyRandomProjectionMatchesItsRows() throws Exception {
        // legacy re-evaluates a random key when it prints the winners, so the oracle is legacy over the same rows in a table
        final String[] projections = {
                "SELECT x::timestamp ts, rnd_symbol('a', 'b', 'c', NULL) k, rnd_int() r FROM long_sequence(10_000, 42, 7)",
                "SELECT (x / 3)::timestamp ts, rnd_int(0, 50, 0) k, rnd_long() r, rnd_str(2, 4, 1) s FROM long_sequence(10_000, 42, 7)",
                "SELECT x::timestamp ts, rnd_int(0, 5, 0) k, rnd_double() r FROM long_sequence(10_000, 42, 7) WHERE rnd_int(0, 3, 0) > 0"
        };
        final String[] expected = new String[projections.length];
        assertMemoryLeak(() -> {
            for (int i = 0; i < projections.length; i++) {
                execute("CREATE TABLE latest_rows" + i + " AS (" + projections[i] + ") TIMESTAMP(ts)");
                final StringSink sink = new StringSink();
                printSql("SELECT * FROM latest_rows" + i + " LATEST ON ts PARTITION BY k", sink);
                expected[i] = sink.toString();
                final String sql = "SELECT * FROM ((" + projections[i] + ") timestamp(ts)) LATEST ON ts PARTITION BY k";
                assertBatch(sql, expected[i], legacyTimestamp(sql));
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
            final String sql = "SELECT * FROM t WHERE s IN ($1, $2) AND s != $3 AND ts < $4 AND a > $5 LATEST ON ts PARTITION BY s";
            final String[][] keys = {{"A", "B", "C"}, {"A", null, "B"}, {"C", "Z", "C"}, {"B", "C", null}, {null, null, "A"}};
            final String[] bounds = {"2024-01-09", "2024-01-03T05:00", "2030-01-01", "2024-01-02", "1970-01-01"};
            final int[] values = {0, 150, 10, -5, 0};
            bindVariableService.clear();
            final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            try (RecordCursorFactory factory = select(sql)) {
                sqlExecutionContext.setQueryEngine(QueryEngine.LEGACY);
                final StringSink expected = new StringSink();
                for (int i = 0; i < keys.length; i++) {
                    for (int j = 0; j < 3; j++) {
                        bindVariableService.setStr(j, keys[i][j]);
                    }
                    bindVariableService.setTimestamp(3, MicrosTimestampDriver.floor(bounds[i]));
                    bindVariableService.setInt(4, values[i]);
                    expected.clear();
                    printSql(sql, expected);
                    assertFactory(expected, factory);
                }
            } finally {
                sqlExecutionContext.setQueryEngine(previousEngine);
            }
            // the same keys bound once more find the same rows: the key sets start empty on each execution
            bindVariableService.setStr(0, "A");
            bindVariableService.setStr(1, "B");
            bindVariableService.setStr(2, "C");
            bindVariableService.setTimestamp(3, MicrosTimestampDriver.floor("2030-01-01"));
            bindVariableService.setInt(4, 0);
            assertBatchMatchesLegacy(sql);
            bindVariableService.setLong(0, 1);
            assertBatchMatchesLegacy("SELECT * FROM t WHERE s = $1 LATEST ON ts PARTITION BY s");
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
            for (String table : new String[]{"empty", "single", "big", "wide", "w"}) {
                for (String shape : shapes) {
                    assertBatchMatchesLegacy(shape.replace("TABLE", table));
                }
            }
            sqlExecutionContext.changePageFrameSizes(100, 1_000);
            try {
                for (String shape : shapes) {
                    assertBatchMatchesLegacy(shape.replace("TABLE", "wide"));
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
            assertBatchMatchesLegacy("SELECT * FROM many LATEST ON ts PARTITION BY s1, s2, s3, s4, s5, s6, s7");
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
            for (String sql : new String[]{
                    "SELECT * FROM t WHERE s = 'A' LATEST ON ts PARTITION BY s",
                    "SELECT * FROM t WHERE s = NULL LATEST ON ts PARTITION BY s",
                    "SELECT * FROM t WHERE s = 'Z' LATEST ON ts PARTITION BY s",
                    "SELECT * FROM t WHERE s IN ('A', 'B', 'Z') LATEST ON ts PARTITION BY s",
                    "SELECT * FROM t WHERE s IN ('A', 'B') AND s != 'B' LATEST ON ts PARTITION BY s",
                    "SELECT * FROM t WHERE s IN ('A', NULL) AND a > 3 LATEST ON ts PARTITION BY s",
                    "SELECT * FROM t WHERE (s = 'A' OR s = 'B') AND ts < '2024-01-02' LATEST ON ts PARTITION BY s",
                    "SELECT * FROM t WHERE s NOT IN ('A', 'B') LATEST ON ts PARTITION BY s",
                    "SELECT * FROM t WHERE s NOT IN ('A', 'B', '1', NULL) LATEST ON ts PARTITION BY s",
                    "SELECT * FROM t WHERE s NOT IN ('Z') LATEST ON ts PARTITION BY s",
                    "SELECT * FROM t WHERE s = 'A'::char LATEST ON ts PARTITION BY s",
                    "SELECT * FROM t WHERE s = 1::long LATEST ON ts PARTITION BY s"
            }) {
                assertBatchMatchesLegacy(sql);
            }
            // excluded keys read an indexed column without its index
            execute("CREATE TABLE ix (ts TIMESTAMP, s SYMBOL INDEX, a INT) TIMESTAMP(ts) PARTITION BY DAY");
            execute("INSERT INTO ix SELECT ts, s, a FROM t");
            assertBatchMatchesLegacy("SELECT * FROM ix WHERE s != 'A' LATEST ON ts PARTITION BY s");
            assertBatchMatchesLegacy("SELECT * FROM ix WHERE s NOT IN ('A', NULL) AND a > 1 LATEST ON ts PARTITION BY s");
            // without NULL rows the null flag is unset, and a requested NULL key matches nothing
            execute("CREATE TABLE u (ts TIMESTAMP, s SYMBOL, a INT) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL");
            execute("INSERT INTO u VALUES ('2024-01-01T00:00:00.000000Z', 'A', 1), ('2024-01-02T00:00:00.000000Z', 'B', 2)");
            assertBatch("SELECT a FROM u WHERE s IN ('A', NULL) LATEST ON ts PARTITION BY s", "a\n1\n", null);
            assertBatch("SELECT a FROM u WHERE s NOT IN ('A', NULL) LATEST ON ts PARTITION BY s", "a\n2\n", null);
            assertBatch("SELECT a FROM u WHERE s NOT IN ('A', 'B') LATEST ON ts PARTITION BY s", "a\n", null);
            // a column that lost its null flag stops one group short of its NULL rows, as legacy does
            execute("CREATE TABLE f (ts TIMESTAMP, s SYMBOL, x INT) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL");
            execute("INSERT INTO f VALUES ('2024-01-01T00:00:00.000000Z', 'A', 1), ('2024-01-01T01:00:00.000000Z', NULL, 2), ('2024-01-02T00:00:00.000000Z', 'B', 3)");
            unsetSymbolNullFlag("f", "s");
            for (String sql : new String[]{
                    "SELECT x, s FROM f LATEST ON ts PARTITION BY s",
                    "SELECT x, s FROM f WHERE s IN ('A', NULL) LATEST ON ts PARTITION BY s",
                    "SELECT x, s FROM f WHERE s NOT IN ('B') LATEST ON ts PARTITION BY s",
                    "SELECT x, s FROM f WHERE s NOT IN ('A', 'B') LATEST ON ts PARTITION BY s"
            }) {
                assertBatchMatchesLegacy(sql);
            }
            assertBatch("SELECT x, s FROM f LATEST ON ts PARTITION BY s", "x\ts\n2\t\n3\tB\n", null);
            assertBatch("SELECT x, s FROM f WHERE s IN ('A', NULL) LATEST ON ts PARTITION BY s", "x\ts\n1\tA\n", null);
            assertBatch("SELECT x, s FROM f WHERE s NOT IN ('B') LATEST ON ts PARTITION BY s", "x\ts\n2\t\n", null);
            assertBatch("SELECT x, s FROM f WHERE s NOT IN ('A', 'B') LATEST ON ts PARTITION BY s", "x\ts\n2\t\n", null);
            // legacy keeps a NULL key a sub-query returns whatever the flag says
            for (String sql : new String[]{
                    "SELECT x, s FROM f WHERE s IN (SELECT NULL::STRING) LATEST ON ts PARTITION BY s",
                    "SELECT x, s FROM f WHERE s IN (SELECT NULL::STRING) AND x > 0 LATEST ON ts PARTITION BY s",
                    "SELECT x, s FROM f WHERE s IN (SELECT 'A' UNION ALL SELECT NULL::STRING) LATEST ON ts PARTITION BY s"
            }) {
                assertBatchMatchesLegacy(sql);
            }
            assertBatch("SELECT x, s FROM f WHERE s IN (SELECT NULL::STRING) AND x > 0 LATEST ON ts PARTITION BY s", "x\ts\n2\t\n", null);
            assertBatch("SELECT x, s FROM f WHERE s IN (SELECT 'A' UNION ALL SELECT NULL::STRING) LATEST ON ts PARTITION BY s",
                    "x\ts\n1\tA\n2\t\n", null);
            // with no symbol and no flag the count is zero, which leaves the read unbounded
            execute("CREATE TABLE g (ts TIMESTAMP, s SYMBOL, x INT) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL");
            execute("INSERT INTO g VALUES ('2024-01-01T00:00:00.000000Z', NULL, 1), ('2024-01-02T00:00:00.000000Z', NULL, 2)");
            unsetSymbolNullFlag("g", "s");
            assertBatchMatchesLegacy("SELECT x, s FROM g LATEST ON ts PARTITION BY s");
            assertBatch("SELECT x, s FROM g LATEST ON ts PARTITION BY s", "x\ts\n2\t\n", null);
        });
    }

    @Test
    public void testLatestOnTableKeysFromSubqueryMatchLegacy() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t AS (SELECT rnd_symbol('a', 'b', 'c', 'd', NULL) s, x::int a, timestamp_sequence('2024-01-01', 60_000_000) ts FROM long_sequence(5_000)) TIMESTAMP(ts) PARTITION BY HOUR");
            execute("CREATE TABLE u AS (SELECT rnd_symbol('b', 'd', 'z', NULL) s, rnd_varchar('a', 'c', 'y') v, rnd_str('b', 'q') str, x::int n FROM long_sequence(30))");
            for (String sql : new String[]{
                    "SELECT * FROM t WHERE s IN (SELECT s FROM u) LATEST ON ts PARTITION BY s",
                    "SELECT * FROM t WHERE s IN (SELECT v FROM u) LATEST ON ts PARTITION BY s",
                    "SELECT * FROM t WHERE s IN (SELECT str FROM u) LATEST ON ts PARTITION BY s",
                    "SELECT * FROM t WHERE s IN (SELECT s FROM u WHERE n > 1_000) LATEST ON ts PARTITION BY s",
                    "SELECT * FROM t WHERE s IN (SELECT 'zz' FROM u) LATEST ON ts PARTITION BY s",
                    "SELECT s, a FROM t WHERE s IN (SELECT s FROM u) AND a % 2 = 0 LATEST ON ts PARTITION BY s",
                    "SELECT * FROM t WHERE s IN (SELECT s FROM u) AND ts < '2024-01-03' LATEST ON ts PARTITION BY s",
                    "SELECT * FROM t WHERE a > (SELECT max(n) * 100 FROM u) LATEST ON ts PARTITION BY s"
            }) {
                assertBatchMatchesLegacy(sql);
            }
            bindVariableService.clear();
            bindVariableService.setInt(0, 10);
            final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            try (RecordCursorFactory factory = select("SELECT * FROM t WHERE s IN (SELECT s FROM u WHERE n < $1) LATEST ON ts PARTITION BY s")) {
                for (int bound : new int[]{10, 2, 0}) {
                    bindVariableService.setInt(0, bound);
                    sqlExecutionContext.setQueryEngine(QueryEngine.LEGACY);
                    final StringSink expected = new StringSink();
                    printSql("SELECT * FROM t WHERE s IN (SELECT s FROM u WHERE n < $1) LATEST ON ts PARTITION BY s", expected);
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
            for (String key : SORT_KEY_COLUMNS) {
                // LATEST ON rejects DECIMAL keys when it binds them
                if (!key.startsWith("a_decimal")) {
                    assertBatchMatchesLegacy("SELECT * FROM all_types LATEST ON ts PARTITION BY " + key);
                    assertBatchMatchesLegacy("SELECT * FROM all_types WHERE a_int > 0 LATEST ON ts PARTITION BY " + key);
                }
            }
            assertBatchMatchesLegacy("SELECT * FROM all_types LATEST ON ts PARTITION BY a_symbol, a_boolean, a_char");
            assertBatchMatchesLegacy("SELECT * FROM all_types WHERE a_long > 0 LATEST ON ts PARTITION BY a_varchar, a_long");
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
            for (String sql : new String[]{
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
            }) {
                assertBatchMatchesLegacy(sql);
            }
            for (String sql : new String[]{
                    "SELECT l.a, u.b FROM (t LATEST ON ts PARTITION BY s) l JOIN u ON l.s = u.s",
                    "SELECT u.b, l.a FROM u JOIN (t WHERE a > 3 LATEST ON ts PARTITION BY s) l ON l.s = u.s",
                    "SELECT u.b, l.a FROM u LEFT JOIN (t LATEST ON ts PARTITION BY s) l ON l.s = u.s"
            }) {
                assertBatchMatchesLegacyUnordered(sql);
            }
            execute("CREATE TABLE lp_latest (id INT, s SYMBOL INDEX, ts TIMESTAMP, k SYMBOL) TIMESTAMP(ts) PARTITION BY DAY");
            execute("INSERT INTO lp_latest VALUES (1, 'A', '2020-01-01', 'A'), (2, 'B', '2020-01-02', 'B')");
            // a predicate that is always false empties the scan, and the planner prunes the keys from its output
            for (String sql : new String[]{
                    "SELECT id FROM lp_latest WHERE 1 = 2 LATEST ON ts PARTITION BY s",
                    "SELECT id FROM lp_latest WHERE id < id LATEST ON ts PARTITION BY s",
                    "SELECT id FROM lp_latest WHERE 1 = 2 LATEST ON ts PARTITION BY k",
                    "SELECT * FROM lp_latest WHERE 1 = 2 LATEST ON ts PARTITION BY s"
            }) {
                assertBatchMatchesLegacy(sql);
            }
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
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            assertException("SELECT * FROM t WHERE s IN ('a', 'g') LATEST ON ts PARTITION BY s", 0, "could not open");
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
            for (String sql : new String[]{
                    "SELECT * FROM t LATEST ON ts PARTITION BY s",
                    "SELECT * FROM t WHERE a % 7 = 0 LATEST ON ts PARTITION BY s, k",
                    "SELECT * FROM t WHERE s IN ('A', NULL) LATEST ON ts PARTITION BY s",
                    "SELECT * FROM t WHERE s != 'B' LATEST ON ts PARTITION BY s",
                    "SELECT * FROM t LATEST ON ts PARTITION BY a",
                    "SELECT * FROM t WHERE a < 50 LATEST ON ts PARTITION BY s"
            }) {
                assertParallelMatchesLegacy(compiler, context, sql);
            }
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
            for (String sql : queries) {
                assertBatchMatchesLegacy(sql);
            }
            execute("ALTER TABLE all_types CONVERT PARTITION TO PARQUET WHERE ts < '2024-01-03'");
            assertParquetPartitions("all_types", 2);
            for (String sql : queries) {
                assertBatchMatchesLegacy(sql);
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
                        // the rows of legacy under twice the first floor, with everything released at the end, and the room the
                        // windows of the drivers take over explicit reads, which grow with the limit
                        assertMemoryFloorAt(compiler, context, sql, explicitReadLimit(engine, "lc", 2 * floor, workers));
                    }
                    engine.execute("DROP TABLE lc", context);
                }
            });
        }
    }

    @Test
    public void testLatestRowsCopyRecordAndArrayColumns() throws Exception {
        // the latest rows copy the last winner of each key of a batch, a RECORD and a text[] as any other column, on one
        // driver and in the hash partitions of 4; legacy prints the values it reads through the functions
        final String[] queries = {
                "SELECT * FROM (SELECT i % 7 k, support_record(i) r, support_text_array(i) a, ts FROM pt) LATEST ON ts PARTITION BY k",
                "SELECT * FROM (SELECT i % 3_000 k, support_record(i) r, ts FROM pt) LATEST ON ts PARTITION BY k"
        };
        final String table = "CREATE TABLE pt AS (SELECT CASE WHEN x % 4 = 0 THEN NULL ELSE x::INT END i, timestamp_sequence(0, 1_000_000) ts"
                + " FROM long_sequence(9_000)) TIMESTAMP(ts) PARTITION BY HOUR";
        assertMemoryLeak(() -> {
            execute(table);
            registerSupportSourceFunctions(engine, new SupportSourceHooks());
            try {
                for (String sql : queries) {
                    assertBatch(sql, printed(sql), legacyTimestamp(sql));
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
                for (String sql : queries) {
                    TestUtils.assertContains(explainBatch(compiler, context, sql), "hash partitions choose latest rows");
                    TestUtils.assertEquals(sql, printRows(compiler, context, sql, QueryEngine.LEGACY), printRows(compiler, context, sql, QueryEngine.BATCH));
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
                            // the rows of legacy under the bound, with everything released at the end
                            assertMemoryFloorAt(compiler, context, sql, limit);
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
            try (SqlCompiler compiler = engine.getSqlCompiler()) {
                // a LATEST ON first over a scan keeps the scan row id of the latest row of each key, or over explicit reads,
                // which keep no frames to read it by, a locator of the row and a copy of its narrow columns
                for (String sql : LATEST_ROWS_SCAN_SHAPES) {
                    TestUtils.assertEquals(sql, latestRowStores(1, 0), latestRows(compiler, sqlExecutionContext, sql));
                    assertBatchMatchesLegacy(sql);
                }
                // frames of at most 100 rows, so that the winners of an output batch lie on several frames
                sqlExecutionContext.changePageFrameSizes(10, 100);
                try {
                    for (String sql : LATEST_ROWS_SCAN_SHAPES) {
                        assertBatchMatchesLegacy(sql);
                    }
                } finally {
                    sqlExecutionContext.restoreToDefaultPageFrameSizes();
                }
                // an index read keeps the scan row ids of the rows it selects in native frames, and copies those of Parquet
                // frames, of which it decodes only those rows; an input that computes a column keeps a locator and a copy
                // of the values of each latest row
                for (String sql : new String[]{"SELECT * FROM li LATEST ON ts PARTITION BY k", "SELECT * FROM li WHERE k IN ('k3', 'k70') LATEST ON ts PARTITION BY k"}) {
                    TestUtils.assertEquals(sql, "frames=1 copies=0", latestRows(compiler, sqlExecutionContext, sql));
                    assertBatchMatchesLegacy(sql);
                }
                execute("ALTER TABLE li CONVERT PARTITION TO PARQUET WHERE ts < '2024-01-01T08'");
                for (String sql : new String[]{
                        "SELECT * FROM li LATEST ON ts PARTITION BY k",
                        "SELECT * FROM li WHERE ts < '2024-01-01T08' AND k IN ('k3', 'k70') LATEST ON ts PARTITION BY k"
                }) {
                    TestUtils.assertEquals(sql, "frames=0 copies=1", latestRows(compiler, sqlExecutionContext, sql));
                    assertBatchMatchesLegacy(sql);
                }
                TestUtils.assertEquals("frames=0 copies=1", latestRows(compiler, sqlExecutionContext,
                        "SELECT * FROM (SELECT k, payload || '' p, ts FROM lw) LATEST ON ts PARTITION BY k"));
                // over Parquet partitions too, whose frames the emission decodes once more: each frame that holds winners,
                // one a partition here, once, however the winners interleave the frames
                execute("ALTER TABLE lw CONVERT PARTITION TO PARQUET WHERE ts < '2024-01-01T08'");
                for (String sql : LATEST_ROWS_SCAN_SHAPES) {
                    TestUtils.assertEquals(sql, latestRowStores(1, 0), latestRows(compiler, sqlExecutionContext, sql));
                    assertBatchMatchesLegacy(sql);
                    // a read back from the files decodes the rows of the first batch that reads a frame, and the frame whole for
                    // the second
                    final long frames = count(compiler, sqlExecutionContext, "SELECT DISTINCT timestamp_floor('h', ts) h FROM (" + sql + ") WHERE ts < '2024-01-01T08'");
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
            for (String sql : LATEST_ROWS_SCAN_SHAPES) {
                TestUtils.assertEquals(sql, latestRowStores(1, 0), latestRows(compiler, context, sql));
                assertParallelMatchesLegacy(compiler, context, sql);
            }
            TestUtils.assertContains(explainBatch(compiler, context, LATEST_ROWS_SCAN_SHAPES[0]), "hash partitions choose latest rows");
            engine.execute("ALTER TABLE lw CONVERT PARTITION TO PARQUET WHERE ts < '2024-01-01T08'", context);
            for (String sql : LATEST_ROWS_SCAN_SHAPES) {
                TestUtils.assertEquals(sql, latestRowStores(1, 0), latestRows(compiler, context, sql));
                assertParallelMatchesLegacy(compiler, context, sql);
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
            final String expected = printRows(compiler, context, sql, QueryEngine.LEGACY);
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
                final String expected = printRows(compiler, context, sql, QueryEngine.LEGACY);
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
    public void testLiveViewDiskOnlyRetrySnapshotLegacy() throws Exception {
        assertLiveViewDiskOnlyRetrySnapshot(QueryEngine.LEGACY);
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
                assertLiveView("SELECT x FROM lv", "x\n1\n2\n3\n4\n5\n");
                assertLiveView("SELECT x FROM lv ORDER BY ts DESC, x DESC", "x\n5\n4\n3\n2\n1\n");
                assertLiveView("SELECT x FROM lv WHERE ts IN '2026-05-12T00:00:03' ORDER BY x", "x\n3\n4\n");
                assertLiveView("SELECT x FROM lv LIMIT 4", "x\n1\n2\n3\n4\n");
                assertLiveView("SELECT x FROM lv LIMIT -2", "x\n4\n5\n");
                assertLiveView("SELECT g, count(*) n FROM lv WHERE g IN ('aa','cc') ORDER BY g", "g\tn\naa\t2\ncc\t1\n");
                assertLiveView("SELECT r.x FROM probe p ASOF JOIN lv r", "x\n4\n");
                assertLiveView("SELECT p.p, count(r.x) n, sum(r.x) s FROM probe p WINDOW JOIN lv r "
                        + "RANGE BETWEEN 2 seconds PRECEDING AND 2 seconds FOLLOWING EXCLUDE PREVAILING", "p\tn\ts\n1\t5\t15\n");
                assertLiveView("SELECT h.offset AS dt, r.x FROM probe p HORIZON JOIN lv r LIST (0s,2s) AS h ORDER BY dt",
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
            assertLiveView("SELECT * FROM lv", all);
            assertLiveView("SELECT * FROM lv ORDER BY ts DESC", """
                    ts\tx\tg\trn
                    2026-05-12T00:00:05.000000Z\t5\tbb\t5
                    2026-05-12T00:00:04.000000Z\t4\tcc\t4
                    2026-05-12T00:00:03.000000Z\t3\taa\t3
                    2026-05-12T00:00:02.000000Z\t2\tbb\t2
                    2026-05-12T00:00:01.000000Z\t1\taa\t1
                    """);
            assertLiveView("SELECT g, x FROM lv", "g\tx\naa\t1\nbb\t2\naa\t3\ncc\t4\nbb\t5\n");
            // intervals cut the slot as they cut the table, forward and backward
            assertLiveView("SELECT x FROM lv WHERE ts >= '2026-05-12T00:00:03'", "x\n3\n4\n5\n");
            assertLiveView("SELECT x FROM lv WHERE ts BETWEEN '2026-05-12T00:00:02' AND '2026-05-12T00:00:04'", "x\n2\n3\n4\n");
            assertLiveView("SELECT x FROM lv WHERE ts IN '2026-05-12T00:00:05'", "x\n5\n");
            assertLiveView("SELECT x FROM lv WHERE ts < '2026-05-12T00:00:05' ORDER BY ts DESC", "x\n4\n3\n2\n1\n");
            // 'cc' exists only in the tier's symbol cache
            assertLiveView("SELECT x FROM lv WHERE g = 'cc'", "x\n4\n");
            assertLiveView("SELECT x FROM lv WHERE g IN ('cc', 'bb')", "x\n2\n4\n5\n");
            assertLiveView("SELECT g, count(*) c, sum(x) s FROM lv ORDER BY g", "g\tc\ts\naa\t2\t4\nbb\t2\t7\ncc\t1\t4\n");
            assertLiveView("SELECT count(*) FROM lv", "count\n5\n");
            assertLiveView("SELECT x FROM lv LIMIT 4", "x\n1\n2\n3\n4\n");
            assertLiveView("SELECT x FROM lv LIMIT -2", "x\n4\n5\n");
            assertLiveView("SELECT x FROM lv LIMIT 1, 4", "x\n2\n3\n4\n");
            assertLiveView("SELECT g, x FROM (SELECT * FROM lv) LATEST ON ts PARTITION BY g ORDER BY g", "g\tx\naa\t3\nbb\t5\ncc\t4\n");
            // as legacy, a LATEST ON over the view reads its table alone
            assertLiveView("SELECT g, x FROM lv LATEST ON ts PARTITION BY g ORDER BY g", "g\tx\naa\t3\nbb\t2\n");
            execute("CREATE TABLE probe (ts TIMESTAMP, p INT) TIMESTAMP(ts) PARTITION BY DAY");
            execute("INSERT INTO probe VALUES ('2026-05-12T00:00:02.500000Z', 1), ('2026-05-12T00:00:04.500000Z', 2), ('2026-05-12T00:00:09.000000Z', 3)");
            assertLiveView("SELECT p, x, g FROM probe ASOF JOIN lv", "p\tx\tg\n1\t2\tbb\n2\t4\tcc\n3\t5\tbb\n");
            assertLiveView("SELECT l.x, r.x FROM lv l JOIN lv r ON l.g = r.g AND l.x < r.x ORDER BY 1", "x\tx1\n1\t3\n2\t5\n");
            assertLiveView("SELECT x FROM lv WHERE x > 3 UNION ALL SELECT x FROM lv WHERE x < 2", "x\n4\n5\n1\n");
            // the seam serves every row from the slot, one frame of four columns of less than a page each
            assertLiveView("SELECT touch(SELECT * FROM lv)", "touch\n{\"data_pages\": 4, \"index_key_pages\":0, \"index_values_pages\": 0}\n");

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
            assertLiveView("SELECT * FROM lv", all);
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
                assertParallelMatchesLegacy(compiler, context, "SELECT * FROM lv");
                assertParallelMatchesLegacy(compiler, context, "SELECT g, count(*), sum(x) FROM lv ORDER BY g");
                assertParallelMatchesLegacy(compiler, context, "SELECT x FROM lv WHERE g = 'k3' ORDER BY ts DESC");
                Assert.assertTrue(pool.getFiberRuntime().getLaunchCount(LaunchResult.LAUNCHED) > launches);
                final String sql = "SELECT g, count(*) n, sum(x) s FROM lv WHERE g IN ('aa','k3') ORDER BY g";
                final String expected = "g\tn\ts\naa\t2\t4\nk3\t714\t1786071\n";
                for (int pass = 0; pass < 2; pass++) {
                    for (QueryEngine selected : QueryEngine.values()) {
                        context.setQueryEngine(selected);
                        try (RecordCursorFactory factory = compiler.compile(sql, context).getRecordCursorFactory();
                             RecordCursor cursor = factory.getCursor(context)) {
                            TestUtils.assertCursor(expected, cursor, factory.getMetadata(), true, sink);
                        }
                    }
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
            final QueryEngine previousEngine = context.getQueryEngine();
            context.setQueryEngine(QueryEngine.LEGACY);
            final StringSink expected = new StringSink();
            TestUtils.printSql(compiler, context, sql, expected);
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
            final QueryEngine previousEngine = context.getQueryEngine();
            context.setQueryEngine(QueryEngine.LEGACY);
            final StringSink expected = new StringSink();
            TestUtils.printSql(compiler, context, sql, expected);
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
            final StringSink legacy = new StringSink();
            printSql("SELECT ts" + aggregates + " SAMPLE BY 1h", legacy);
            TestUtils.assertEquals(expected, legacy);
            // The aggregate the optimizer puts under the bucket sort of a SAMPLE BY.
            assertBatch("SELECT timestamp_floor_utc('1h', ts, null, '00:00', null) ts" + aggregates, expected, null);

            createAllTypes(10_000, "DAY");
            final String columns = ", a_symbol, count() c, sum(a_long) s, first(a_varchar) f, last(a_int) l FROM all_types WHERE a_boolean";
            printSql("SELECT ts" + columns + " SAMPLE BY 1h", legacy);
            assertBatch("SELECT timestamp_floor_utc('1h', ts, null, '00:00', null) ts" + columns, legacy.toString(), null);
            printSql("SELECT ts" + columns + " SAMPLE BY 1d ALIGN TO CALENDAR TIME ZONE 'Europe/Berlin'", legacy);
            assertBatch("SELECT timestamp_floor_utc('1d', ts, null, '00:00', 'Europe/Berlin') ts" + columns, legacy.toString(), null);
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
            assertParallelMatchesLegacy(compiler, context, sample + "calendar");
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
            for (QueryEngine mode : new QueryEngine[]{QueryEngine.LEGACY, QueryEngine.BATCH}) {
                // draws true and false in turns
                final Rnd draws = new Rnd(430_002_580_003_870L, 5_522_569_220_783_276_590L);
                context.setRandom(new Rnd(draws.getSeed0(), draws.getSeed1()));
                context.setQueryEngine(mode);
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
            for (String sql : new String[]{
                    "SELECT ts, sum(bucket) b, first(s) f, last(a::symbol) l FROM t SAMPLE BY 1h ALIGN TO FIRST OBSERVATION",
                    "SELECT ts, s, sum(a) a FROM (SELECT * FROM t WHERE a > 0) SAMPLE BY 1h FROM '2024-01-01T00:30' ALIGN TO CALENDAR TIME ZONE 'Europe/Berlin'",
                    "SELECT ts, s, sum(a) a FROM (SELECT * FROM t WHERE a > 0) SAMPLE BY 1d FROM '2023-12-31T12:00' ALIGN TO CALENDAR TIME ZONE 'Europe/Berlin'",
                    "SELECT ts, s, sum(a) a FROM (SELECT * FROM t WHERE a > 0) SAMPLE BY 1h FROM NULL ALIGN TO CALENDAR TIME ZONE 'Europe/Berlin'",
                    "SELECT ts, s, sum(a) a FROM (SELECT * FROM t WHERE a > 0) SAMPLE BY 1h TO '2024-01-02'",
                    "SELECT ts, s, sum(a) a FROM (SELECT * FROM t WHERE a > 0) SAMPLE BY 2h ALIGN TO CALENDAR TIME ZONE '+01:30'",
                    "SELECT ts, s, sum(a) a FROM (SELECT * FROM t WHERE a > 0) SAMPLE BY 1h ALIGN TO CALENDAR WITH OFFSET '00:20'",
                    "SELECT ts, s, sum(a) a FROM (SELECT * FROM t WHERE a > 0) SAMPLE BY 1M ALIGN TO CALENDAR TIME ZONE 'Europe/Berlin'"
            }) {
                assertBatchMatchesLegacy(sql);
            }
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
                    sqlExecutionContext.setQueryEngine(QueryEngine.LEGACY);
                    for (String value : new String[]{"Europe/Berlin", "Asia/Kolkata", "UTC"}) {
                        if (isZone) {
                            bindVariableService.setStr(0, value);
                        } else {
                            bindVariableService.setTimestamp(0, value.length() * 600_000_000L + 1_704_067_200_000_000L);
                        }
                        final StringSink expected = new StringSink();
                        printSql(sql, expected);
                        assertFactory(expected, factory);
                    }
                } finally {
                    sqlExecutionContext.setQueryEngine(previousEngine);
                }
            }
            // a stride beyond the timestamp range floors cleanly to the grid on both engines
            assertBatchMatchesLegacy("""
                    SELECT ts2, avg(a) a FROM ((SELECT (CASE WHEN a = 1 THEN -2L ELSE 9_223_372_036_854_775_806L END)::TIMESTAMP ts2, a
                    FROM t WHERE a < 3 ORDER BY ts2) TIMESTAMP(ts2)) SAMPLE BY 2000000000h FILL(PREV) ALIGN TO FIRST OBSERVATION
                    """);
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
            for (String filter : new String[]{"v > 0", "v > 256", "v > 19_990", "v % 1_000 = 999", "v < 0"}) {
                for (String fill : new String[]{"", " FILL(PREV)", " FILL(NULL)"}) {
                    final String sql = "SELECT ts, count() c, sum(v) s, first(v) f FROM late WHERE " + filter + " SAMPLE BY 9m" + fill + " ALIGN TO FIRST OBSERVATION";
                    assertPlanLine(compiler, context, sql, "Sample By", 4);
                    assertParallelMatchesLegacy(compiler, context, sql);
                }
            }
            // rows with a NULL timestamp come first and anchor nothing
            final String nulls = "SELECT t2, count() c, sum(v) s FROM (SELECT t2, v FROM late ORDER BY t2) TIMESTAMP(t2) SAMPLE BY 9m ALIGN TO FIRST OBSERVATION";
            assertPlanLine(compiler, context, nulls, "Sample By", 4);
            assertParallelMatchesLegacy(compiler, context, nulls);
            // the driver of the first morsel fails before it has a row, and the others do not wait for one
            final String failing = "SELECT ts, count() c FROM late WHERE (CASE WHEN v = 100 THEN 'x' WHEN v < 300 THEN '0' ELSE '1' END)::INT > 0"
                    + " SAMPLE BY 9m ALIGN TO FIRST OBSERVATION";
            assertPlanLine(compiler, context, failing, "Sample By", 4);
            final String expected = fuzzFixRows(compiler, context, failing, QueryEngine.LEGACY);
            TestUtils.assertContains(expected, "error: inconvertible value: ");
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
                    sqlExecutionContext.setQueryEngine(QueryEngine.LEGACY);
                    for (String binding : bindings[q]) {
                        bindVariableService.setStr(0, binding);
                        final StringSink expected = new StringSink();
                        printSql(queries[q], expected);
                        assertFactory(expected, factory);
                    }
                    bindVariableService.setStr(0, "not a zone");
                    final String failure;
                    try (RecordCursorFactory legacy = select(queries[q])) {
                        failure = failureOf(legacy);
                    }
                    Assert.assertNotNull(failure);
                    TestUtils.assertEquals(failure, failureOf(factory));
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
                    sqlExecutionContext.setQueryEngine(QueryEngine.LEGACY);
                    bindVariableService.setStr(0, sql.contains("ZONE") ? "Asia/Kolkata" : "03:00");
                    final StringSink expected = new StringSink();
                    printSql(sql, expected);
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
                sqlExecutionContext.setQueryEngine(QueryEngine.LEGACY);
                for (String[] bound : bounds) {
                    bindVariableService.setTimestamp(0, MicrosTimestampDriver.floor(bound[0]));
                    bindVariableService.setTimestamp(1, MicrosTimestampDriver.floor(bound[1]));
                    final StringSink expected = new StringSink();
                    printSql(range, expected);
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
            final StringSink prev = new StringSink();
            final StringSink nulls = new StringSink();
            for (String column : SORT_KEY_COLUMNS) {
                if (!column.equals("a_long128")) {
                    prev.put(", first(").put(column).put(") f_").put(column);
                    if (!column.equals("a_boolean") && !column.equals("a_char")) {
                        nulls.put(", last(").put(column).put(") l_").put(column);
                    }
                }
            }
            // few rows leave gaps in most buckets
            final String sparse = " FROM all_types WHERE a_int > 900";
            for (String keys : new String[]{"", ", a_symbol", ", a_boolean, a_geobyte"}) {
                assertBatchMatchesLegacy("SELECT ts" + keys + prev + ", last(a_array) l_array" + sparse + " SAMPLE BY 1h FILL(PREV)");
                assertBatchMatchesLegacy("SELECT ts" + keys + nulls + sparse + " SAMPLE BY 1h FILL(NULL)");
                assertBatchMatchesLegacy("SELECT ts" + keys + prev + sparse + " SAMPLE BY 1h FILL(PREV) ALIGN TO FIRST OBSERVATION");
                assertBatchMatchesLegacy("SELECT ts" + keys + nulls + sparse + " SAMPLE BY 1h FILL(NULL) ALIGN TO FIRST OBSERVATION");
            }
            assertBatchMatchesLegacy("""
                    SELECT ts, a_symbol, sum(a_int) s, avg(a_double) d, max(a_long) m, first(a_byte) b, last(a_short) sh,
                    min(a_float) f, first(a_ipv4) ip, last(a_geoint) g, last(a_decimal64) d64, first(a_decimal256) d256,
                    first(a_uuid) u, last(a_long256) l256, last(a_varchar) v, first(a_string) str, first(a_char) ch,
                    last(a_boolean) bo, max(ts) mt, count() c
                    FROM all_types WHERE a_int > 900 SAMPLE BY 30m
                    FILL(-1, 2.5, 99, 7, 8, 1.5, '1.2.3.4', ##010010100101001010010101001010, 12.3456m, 3.141592m,
                    'a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11', 0x1234, 'fill', 'text', 'z', true, '2020-01-01T00:00:00.000000Z', 0)
                    """);
            assertBatchMatchesLegacy("""
                    SELECT ts, a_symbol, sum(a_int) s, max(a_long) l, avg(a_double) d, max(a_double) m, first(a_varchar) v, last(a_varchar) lv
                    FROM all_types WHERE a_int > 900 SAMPLE BY 1h FILL(PREV, PREV(s), NULL, 2.5, PREV, PREV(v))
                    """, "ts");
            assertBatchMatchesLegacy("SELECT ts, sum(a_int) s, max(a_long) l FROM all_types WHERE a_int > 900 SAMPLE BY 1h FILL(PREV, PREV(s))", "ts");
        });
    }

    @Test
    public void testSampleByFillEveryUnitMatchesLegacy() throws Exception {
        // every unit of a stride on both precisions, and the parts of a year in months; the rows of a key and of all of
        // them lie two or three to a bucket of the shortest stride, with gaps between
        final String fills = "sum(v) s, max(v) m, count() c, last(v) l, min(v) n";
        assertMemoryLeak(() -> {
            for (String type : new String[]{"TIMESTAMP", "TIMESTAMP_NS"}) {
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
                    final long step = type.equals("TIMESTAMP") ? Math.max(1, nanos / 1_000) : nanos;
                    execute("CREATE TABLE u AS (SELECT (" + (type.equals("TIMESTAMP") ? "" : "1_000 * ")
                            + "1_711_763_123_456_789 + (x / 6 * 5 + x % 6 / 3) * " + step + " + x)::" + type + " ts,"
                            + " (CASE WHEN x % 5 = 0 THEN 'b' ELSE 'a' END)::SYMBOL k, (x * 7 % 31)::DOUBLE v"
                            + " FROM long_sequence(60)) TIMESTAMP(ts) PARTITION BY NONE");
                    for (int i = 2; i < unit.length; i++) {
                        if (type.equals("TIMESTAMP") && unit[0].equals("n") && unit[i].equals("1")) {
                            continue;
                        }
                        for (String align : new String[]{
                                "ALIGN TO FIRST OBSERVATION",
                                "ALIGN TO CALENDAR",
                                "ALIGN TO CALENDAR WITH OFFSET '00:20'",
                                "ALIGN TO CALENDAR WITH OFFSET '-00:20'",
                                "ALIGN TO CALENDAR TIME ZONE 'Europe/Berlin'",
                                "ALIGN TO CALENDAR TIME ZONE 'Europe/Berlin' WITH OFFSET '02:30'",
                                "ALIGN TO CALENDAR TIME ZONE '-05:30'"
                        }) {
                            final String stride = " FROM u SAMPLE BY " + unit[i].replace("_", "") + unit[0];
                            assertBatchMatchesLegacy("SELECT ts, " + fills + stride + " FILL(LINEAR, LINEAR, 7, NULL, PREV) " + align);
                            // legacy fills the rows of a key by values or by lines
                            for (String fill : new String[]{"PREV, NULL, 7, NULL, PREV", "LINEAR", "NONE"}) {
                                assertBatchMatchesLegacyByBucket("SELECT ts, k, " + fills + stride + " FILL(" + fill + ") " + align);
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
            for (String sql : new String[]{
                    "SELECT ts, s, sum(a) s1 FROM t SAMPLE BY 1h FROM '2023-12-31T23:00' TO '2024-01-01T08:00' FILL(NULL)",
                    "SELECT ts, s, sum(a) s1 FROM t SAMPLE BY 1h FROM '2024-01-01T02:00' FILL(PREV)",
                    "SELECT ts, s, sum(a) s1 FROM t SAMPLE BY 1h TO '2024-01-01T02:30' FILL(PREV)",
                    "SELECT ts, s, sum(a) s1 FROM t SAMPLE BY 1h FROM '2024-01-01T01:00' TO '2024-01-01T01:00' FILL(NULL)",
                    "SELECT ts, sum(a) s FROM t SAMPLE BY 1h FROM '2024-01-01T01:30' FILL(NULL)",
                    "SELECT ts, s, sum(a) s1 FROM (SELECT * FROM t WHERE a > 0) SAMPLE BY 1h" + range + " FILL(PREV)",
                    "SELECT ts, sum(a) s FROM (SELECT * FROM t WHERE a > 0) SAMPLE BY 1h" + range + " FILL(NULL)",
                    "SELECT ts, s, sum(a) s1 FROM t SAMPLE BY 1h" + range + " FILL(5)",
                    "SELECT * FROM (SELECT ts, s, sum(a) s1 FROM t SAMPLE BY 1h" + range + " FILL(PREV)) WHERE s1 > 1",
                    "SELECT ts, sum(a) s1 FROM t SAMPLE BY 1h" + range + " FILL(PREV) LIMIT 5",
                    "SELECT ts, sum(a) s1 FROM t SAMPLE BY 1h" + range + " FILL(PREV) LIMIT -3",
                    "SELECT ts, s, sum(a) s1 FROM t SAMPLE BY 1h" + range + " FILL(PREV) ORDER BY s, ts DESC"
            }) {
                if (sql.contains("ORDER BY") || sql.contains("LIMIT") || !sql.contains(", s,")) {
                    assertBatchMatchesLegacy(sql);
                } else {
                    assertBatchMatchesLegacyByBucket(sql);
                }
            }
            // Keyed SAMPLE BY FILL has unordered keys within each bucket, so test keyed LIMIT directly on batch's
            // deterministic key order (x before y) while unkeyed LIMIT above cross-checks legacy directly.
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
            assertBatchMatchesLegacy("SELECT ts2, s, sum(a) s1 FROM " + nullTimestamps + " SAMPLE BY 1h");
            assertBatchMatchesLegacy("SELECT ts2, sum(a) s1 FROM " + nullTimestamps + " SAMPLE BY 1h ALIGN TO FIRST OBSERVATION");
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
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
            sqlExecutionContext.setQueryEngine(QueryEngine.LEGACY);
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
            // legacy keys the fill of a LONG key with 24 bytes, which the smallest page fits
            final String calendar = "SELECT * FROM (SELECT k, count() c, ts FROM t SAMPLE BY 1h FILL(0) ALIGN TO CALENDAR) ORDER BY ts, k";
            setProperty(PropertyKey.CAIRO_SQL_SMALL_MAP_PAGE_SIZE, 40);
            assertBatchMatchesLegacy(calendar, "ts");
            // every fill runs on every page legacy runs on, which includes 64 bytes
            for (int pageSize = 40; pageSize <= 64; pageSize += 4) {
                setProperty(PropertyKey.CAIRO_SQL_SMALL_MAP_PAGE_SIZE, pageSize);
                for (String sql : new String[]{
                        calendar,
                        "SELECT ts, k, count() c, sum(v) s FROM t SAMPLE BY 1h FILL(NULL) ALIGN TO FIRST OBSERVATION",
                        "SELECT ts, k, first(v) f, last(v) l FROM t SAMPLE BY 1h FILL(PREV, PREV(f)) ALIGN TO FIRST OBSERVATION",
                        "SELECT ts, k, sum(v) s FROM t SAMPLE BY 1h FILL(LINEAR)"
                }) {
                    try (RecordCursorFactory ignored = select(sql)) {
                        Assert.assertNotNull(ignored);
                    } catch (CairoException e) {
                        Assert.assertTrue(pageSize < 64);
                        TestUtils.assertContains(e.getFlyweightMessage(), "page size is too small");
                        continue;
                    }
                    if (sql.contains("ORDER BY")) {
                        assertBatchMatchesLegacy(sql);
                    } else {
                        assertBatchMatchesLegacyByBucket(sql);
                    }
                }
            }
        });
    }

    @Test
    public void testSampleByFillManyKeysAcrossBatchesAndFrames() throws Exception {
        assertMemoryLeak(() -> {
            createAllTypes(10_000, "DAY");
            // the rows of one bucket of an aggregation by bucket follow legacy's map
            final String[] byBucket = {
                    "SELECT ts, a_long, sum(a_int) s, last(a_varchar) l FROM all_types SAMPLE BY 1d FILL(PREV)",
                    "SELECT ts, a_short, a_boolean, count() c, first(a_string) f FROM all_types SAMPLE BY 1h FILL(NULL)",
                    "SELECT ts, a_long, sum(a_int) s FROM (SELECT * FROM all_types WHERE a_int > 0) SAMPLE BY 1d FILL(NULL)",
                    "SELECT ts, a_symbol, sum(a_int) s FROM all_types SAMPLE BY 7m ALIGN TO FIRST OBSERVATION"
            };
            final String linearWithDoubleAvg = "SELECT ts, a_short, sum(a_int) s, avg(a_double) d FROM all_types SAMPLE BY 1h FILL(LINEAR)";
            final String[] queries = {
                    "SELECT ts, sum(a_int) s, avg(a_double) d FROM all_types SAMPLE BY 1m FILL(PREV)"
            };
            for (int i = 0; i < 2; i++) {
                for (String sql : byBucket) {
                    assertBatchMatchesLegacyByBucket(sql);
                }
                assertBatchMatchesLegacyByBucketClose(linearWithDoubleAvg, 3, 1e-12);
                for (String sql : queries) {
                    assertBatchMatchesLegacy(sql);
                }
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
                    for (String fill : new String[]{"PREV, NULL, PREV, NULL", "LINEAR"}) {
                        assertBatchMatchesLegacyByBucket("SELECT ts, k, sum(v) a, max(v) b, sum(w) c, max(w) d FROM c SAMPLE BY 1" + calendar[0]
                                + " FILL(" + fill + ") ALIGN TO CALENDAR " + calendar[2]);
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
                    assertBatchMatchesLegacy(sql);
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
            for (String align : new String[]{
                    "ALIGN TO CALENDAR TIME ZONE 'Europe/Berlin'",
                    "ALIGN TO CALENDAR TIME ZONE 'Europe/Berlin' WITH OFFSET '00:30'",
                    "ALIGN TO CALENDAR TIME ZONE 'America/New_York' WITH OFFSET '-01:00'",
                    "ALIGN TO CALENDAR TIME ZONE '+03:00'",
                    "ALIGN TO CALENDAR WITH OFFSET '02:15'"
            }) {
                for (String stride : new String[]{"1h", "90m", "1d", "1w"}) {
                    for (String fill : new String[]{"FILL(PREV)", "FILL(NULL)", "FILL(LINEAR)", ""}) {
                        assertBatchMatchesLegacyByBucket("SELECT ts, s, sum(v) v, count() c FROM d SAMPLE BY " + stride + " " + fill + " " + align);
                        assertBatchMatchesLegacy("SELECT ts, sum(v) v FROM (SELECT * FROM d WHERE v > -50) SAMPLE BY " + stride + " " + fill + " " + align);
                    }
                    assertBatchMatchesLegacyByBucket("SELECT ts, s, sum(v) v FROM d SAMPLE BY " + stride
                            + " FROM '2024-03-30T12:00' TO '2024-04-02' FILL(PREV) " + align);
                    assertBatchMatchesLegacyByBucket("SELECT ts, s, sum(v) v FROM (SELECT * FROM d WHERE v > -50) SAMPLE BY " + stride
                            + " FROM '2024-03-30T12:00' TO '2024-04-02' FILL(NULL) " + align);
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
            assertBatch("SELECT ts, array_elem_sum(arr) a FROM t SAMPLE BY 1h FILL('{9.0}')", """
                    ts\ta
                    2024-01-01T00:00:00.000000Z\t[1.0,2.0]
                    2024-01-01T01:00:00.000000Z\t[9.0]
                    2024-01-01T02:00:00.000000Z\t[9.0]
                    2024-01-01T03:00:00.000000Z\t[3.0]
                    2024-01-01T04:00:00.000000Z\tnull
                    """, "ts");
            for (String sql : new String[]{
                    "SELECT ts, array_elem_sum(arr) a FROM t SAMPLE BY 1h FILL('{9.0}')",
                    "DECLARE @fill := '{9.0}' SELECT ts, array_elem_sum(arr) a FROM t SAMPLE BY 1h FILL(@fill)",
                    "SELECT ts, array_elem_sum(arr) a FROM t SAMPLE BY 1h FILL(ARRAY[9.0, 8.0])",
                    "SELECT ts, array_elem_sum(arr) a, sum(x) s FROM t SAMPLE BY 1h FILL('{9.0}', 0) ALIGN TO FIRST OBSERVATION",
                    "SELECT ts, k, array_elem_sum(arr) a FROM t SAMPLE BY 1h FILL('{9.0}') ALIGN TO FIRST OBSERVATION",
                    "SELECT ts, sum(x) s, array_elem_sum(arr) a FROM t SAMPLE BY 1h FILL(LINEAR, '{7.5,6.5}')",
                    "SELECT ts, array_elem_sum(arr) a FROM t SAMPLE BY 90m FROM '2023-12-31T22:00' TO '2024-01-01T07:00' FILL('{9.0}')",
                    "SELECT ts, array_elem_sum(arr) a FROM t SAMPLE BY 1h FILL('{9.0')",
                    // a string fills other types through its getters
                    "SELECT ts, sum(x) s, first(ts) f, max(x) m, first(c) c, last(k::VARCHAR) v FROM t SAMPLE BY 1h FILL('2.5', '2020-01-01T00:00:00.000000Z', 7.5, 'z', 'w')"
            }) {
                assertBatchMatchesLegacy(sql);
            }
            assertBatchMatchesLegacyByBucket("SELECT ts, k, array_elem_sum(arr) a FROM t SAMPLE BY 1h FILL('{9.0}')");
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
            for (String sql : new String[]{
                    "SELECT k, sum(v) s FROM tab SAMPLE BY 1h FILL(LINEAR)",
                    "SELECT sum(v) s FROM tab SAMPLE BY 1h FILL(LINEAR)",
                    "SELECT sum(v) s, avg(v) a FROM tab SAMPLE BY 1h FILL(PREV, LINEAR)",
                    "SELECT sum(v) s, avg(v) a, count() c FROM tab SAMPLE BY 45m FILL(LINEAR, 9, NULL) ALIGN TO FIRST OBSERVATION",
                    "SELECT k, sum(v) ts FROM tab SAMPLE BY 1h FILL(LINEAR)",
                    "SELECT k, sum(v) bucket FROM tab SAMPLE BY 1d FILL(LINEAR) ALIGN TO CALENDAR TIME ZONE 'Europe/Berlin'",
                    "SELECT * FROM (SELECT k, avg(v) a FROM tab SAMPLE BY 2h FILL(LINEAR) ALIGN TO FIRST OBSERVATION) WHERE a > 2",
                    "SELECT k, avg(v) a FROM tab SAMPLE BY 1h FILL(LINEAR) ORDER BY a DESC, k LIMIT 4"
            }) {
                assertBatchMatchesLegacy(sql);
            }
            assertBatchFailsLikeLegacy("SELECT k, first(k::char) c FROM tab SAMPLE BY 1h FILL(LINEAR)", "[10] Unsupported interpolation type: CHAR");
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
            assertParallelMatchesLegacy(compiler, context, sql);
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
            assertParallelMatchesLegacy(compiler, context, sql);
        });
    }

    @Test
    public void testSampleByFreesWhatItOwnsOnCompileFailures() throws Exception {
        setProperty(PropertyKey.DEV_MODE_ENABLED, "true");
        assertMemoryLeak(() -> {
            execute("CREATE TABLE s AS (SELECT x, ('k' || (x % 3))::symbol k, timestamp_sequence('2024-01-01', 600_000_000) ts FROM long_sequence(100)) TIMESTAMP(ts) PARTITION BY DAY");
            for (String fill : new String[]{"", " FILL(PREV)", " FILL(NULL)", " FILL(LINEAR)", " FILL(7)"}) {
                final String sql = "SELECT ts, k, sum(CASE WHEN test_fault() THEN x END) s, count() c FROM s SAMPLE BY 1h" + fill;
                final StringSink expected = new StringSink();
                printSql(sql, expected);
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
            for (String table : new String[]{"sp", "sn"}) {
                for (String sql : sampleByFromQueries(table)) {
                    assertBatchMatchesLegacy("SELECT ts, sum(v) v, count() c" + sql);
                    assertBatchMatchesLegacyByBucket("SELECT ts, s, sum(v) v" + sql);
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
                for (String table : new String[]{"sp", "sn"}) {
                    for (String sql : sampleByFromQueries(table)) {
                        assertParallelMatchesLegacy(compiler, context, "SELECT ts, sum(v) v, count() c" + sql);
                        assertParallelMatchesLegacy(compiler, context, "SELECT * FROM (SELECT ts, s, sum(v) v" + sql + ") ORDER BY ts, s");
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
            assertBatchFailsLikeLegacy("SELECT ts, first(id::string) FROM trips SAMPLE BY 1h FILL(LINEAR)",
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
            final StringSink result = new StringSink();
            printSql(sql, result);
            TestUtils.assertEquals(expected, result);
            assertBatch(sql, expected, "ts");
        });
    }

    @Test
    public void testSampleByHaversineOfManyKeysMatchesLegacy() throws Exception {
        assertMemoryLeak(() -> {
            // every key has a row in each of the 100 hours, more rows than the kernel orders at once
            execute("CREATE TABLE trips AS (SELECT timestamp_sequence('2024-01-01', 3_600_000) ts, x % 1_000 id, " +
                    "(x * 7 % 90)::DOUBLE lat, (x * 13 % 180)::DOUBLE lon FROM long_sequence(100_000)) TIMESTAMP(ts) PARTITION BY DAY");
            assertBatchMatchesLegacyByBucket("SELECT ts, id, round(h, 3) h FROM (" +
                    "SELECT ts, id, haversine_dist_deg(lat, lon, ts) h FROM trips SAMPLE BY 1h FILL(LINEAR))");
        });
    }

    @Test
    public void testSampleByKeepsItsGridAfterABucketBeforeTheFirstNanosecond() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE n AS (SELECT x::INT v FROM long_sequence(40))");
            // the smallest timestamp is on 1677-09-21, whose midnight is none
            final String rows = "((SELECT (-9_223_372_036_854_775_807L + v * 20_000_000_000_000)::TIMESTAMP_NS ts, v FROM n ORDER BY ts) TIMESTAMP(ts))";
            for (String stride : new String[]{"1h", "7h", "1d", "3d", "1w", "1M", "1y"}) {
                for (String align : new String[]{"", "ALIGN TO CALENDAR WITH OFFSET '05:00'", "ALIGN TO CALENDAR TIME ZONE '+03:00'",
                        "ALIGN TO CALENDAR TIME ZONE 'Europe/Berlin'", "ALIGN TO FIRST OBSERVATION"}) {
                    assertBatchMatchesLegacy("SELECT ts, sum(v) v FROM " + rows + " SAMPLE BY " + stride + " " + align);
                }
            }
        });
    }

    @Test
    public void testSampleByKernelCellErrorsFailLikeLegacy() throws Exception {
        // a value that fails at a row fails the SAMPLE BY when the bucket of the row aggregates, after the buckets before
        // it came out; a limit that ends before that bucket reads no failure, as legacy's does
        assertMemoryLeak(() -> {
            execute(sampleByKernelTable("sk"));
            final String failsAt1000 = "CASE WHEN id = 1_000 THEN 'x' ELSE '1' END::INT";
            for (String sql : new String[]{
                    "SELECT ts, count() c, sum(" + failsAt1000 + ") s FROM sk SAMPLE BY 1m ALIGN TO FIRST OBSERVATION",
                    "SELECT ts, k, sum(" + failsAt1000 + ") s, count() c FROM sk SAMPLE BY 1m ALIGN TO FIRST OBSERVATION",
                    "SELECT ts, sum(" + failsAt1000 + ") s FROM sk SAMPLE BY 1m FILL(PREV)"
            }) {
                assertBatchFailsLikeLegacy(sql, "x");
                Assert.assertEquals(sql, 0, aggregateKernelLegacyCalls(sql));
            }
            for (String sql : new String[]{
                    "SELECT ts, count() c, sum(" + failsAt1000 + ") s FROM sk SAMPLE BY 1m ALIGN TO FIRST OBSERVATION LIMIT 3",
                    "SELECT ts, k, sum(" + failsAt1000 + ") s FROM sk SAMPLE BY 1m ALIGN TO FIRST OBSERVATION LIMIT 9"
            }) {
                assertAggregateKernelMatchesLegacy(sql);
            }
        });
    }

    @Test
    public void testSampleByKernelKeylessBucketsNeedNoHashIndex() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t AS (SELECT x id, timestamp_sequence(0, 1000) ts FROM long_sequence(8192)) TIMESTAMP(ts)");
            final String sql = "SELECT ts, first(id), last(id), count() FROM t SAMPLE BY 3s ALIGN TO FIRST OBSERVATION";
            final StringSink expected = new StringSink();
            printSql(sql, expected);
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
            assertBatchMatchesLegacy("SELECT ts, count() FROM t WHERE id < 0 SAMPLE BY 3s ALIGN TO FIRST OBSERVATION");
        });
    }

    @Test
    public void testSampleByKernelParallelRunsNoLegacyAggregate() throws Exception {
        // the partial states of the drivers of a parallel SAMPLE BY and their merge run on kernels and return legacy's rows
        runParallel(4, (engine, compiler, context) -> {
            engine.execute(sampleByKernelTable("sk"), context);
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
                for (String sql : new String[]{
                        "SELECT ts, k, count() c, sum(v) s, min(d) mi, max(i) ma, first(v) f, last(d) l FROM sk WHERE v % 7 <> 0 SAMPLE BY 1m ALIGN TO FIRST OBSERVATION",
                        "SELECT ts, k, count() c, last(d) l FROM sk WHERE v % 7 <> 0 SAMPLE BY 1m FILL(PREV) ALIGN TO FIRST OBSERVATION",
                        "SELECT ts, count() c, count_distinct(i) cd, max(d) m FROM sk WHERE v % 7 <> 0 SAMPLE BY 10s FILL(NULL) ALIGN TO FIRST OBSERVATION"
                }) {
                    assertPlanLine(compiler, context, sql, "Sample By", 4);
                    legacyCalls.set(0);
                    assertParallelMatchesLegacy(compiler, context, sql);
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
                    String compileError = null;
                    for (QueryEngine mode : new QueryEngine[]{QueryEngine.LEGACY, QueryEngine.BATCH}) {
                        sqlExecutionContext.setQueryEngine(mode);
                        final SqlException error = Assert.assertThrows(SqlException.class, () -> select(sql).close());
                        Assert.assertEquals(sql.indexOf("LINEAR"), error.getPosition());
                        final String message = error.getFlyweightMessage().toString();
                        Assert.assertTrue(message, message.endsWith(", class=" + compileClass + ']'));
                        if (compileError != null) {
                            Assert.assertEquals(sql, compileError, message);
                        }
                        compileError = message;
                    }
                    setProperty(PropertyKey.CAIRO_SQL_SAMPLEBY_VALIDATE_FILL_TYPE, "false");
                    final String expected = "0: interpolation is not supported for function: " + runtimeClass;
                    for (QueryEngine mode : new QueryEngine[]{QueryEngine.LEGACY, QueryEngine.BATCH}) {
                        sqlExecutionContext.setQueryEngine(mode);
                        try (RecordCursorFactory factory = select(sql)) {
                            Assert.assertEquals(sql, expected, failureOf(factory, true));
                            Assert.assertEquals(sql, expected, failureOf(factory, true));
                        }
                    }
                }
                final String reused = "WITH x AS (SELECT ts, first(s) s FROM fx SAMPLE BY 1h FILL(LINEAR)) "
                        + "SELECT * FROM x UNION ALL SELECT * FROM x";
                sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
                try (RecordCursorFactory factory = select(reused); RecordCursorFactory intervening = select("SELECT count() FROM fx")) {
                    Assert.assertEquals("count\n0\n", print(intervening));
                    Assert.assertEquals("0: interpolation is not supported for function: io.questdb.griffin.engine.functions.groupby.FirstStrGroupByFunction",
                            failureOf(factory, true));
                }
                sqlExecutionContext.setQueryEngine(QueryEngine.LEGACY);
                final String invalidType = "SELECT ts, first(s), first(ts) FROM fx SAMPLE BY 1h FILL(LINEAR)";
                assertBatchFailsLikeLegacy(invalidType, "[" + invalidType.indexOf("first(ts)") + "] Unsupported interpolation type: TIMESTAMP");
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
            for (String sql : new String[]{
                    "SELECT ts, count_distinct(v) cd, count() c FROM sh SAMPLE BY 1m ALIGN TO FIRST OBSERVATION",
                    "SELECT ts, k, count_distinct(v) cd, approx_percentile(v::DOUBLE, 0.5) p FROM sh SAMPLE BY 1m FILL(PREV) ALIGN TO FIRST OBSERVATION"
            }) {
                final StringSink expected = new StringSink();
                printSql(sql, expected);
                final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
                try {
                    setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 1024 * 1024);
                    sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
                    try (RecordCursorFactory factory = select(sql)) {
                        TestUtils.assertEquals(expected, print(factory));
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
            for (String sql : new String[]{
                    "SELECT ts, k, first(vc) f, last(vc) l, arg_max(vc, id) am, first(a) fa, last(a) la FROM st SAMPLE BY 90s ALIGN TO FIRST OBSERVATION",
                    "SELECT ts, first(vc) f, last(a) la, arg_min(vc, id) an FROM st SAMPLE BY 90s FILL(PREV) ALIGN TO FIRST OBSERVATION"
            }) {
                final StringSink expected = new StringSink();
                printSql(sql, expected);
                final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
                try {
                    setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 1024 * 1024);
                    sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
                    try (RecordCursorFactory factory = select(sql)) {
                        TestUtils.assertEquals(expected, print(factory));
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
        // a SAMPLE BY whose every call has a kernel runs no legacy function and returns legacy's rows: keyless and keyed,
        // under each fill, over buckets of one row, of many and across batches, with gaps, over the rows a filter keeps,
        // with computed, fallible, some-row and variable-size arguments, and with an argument that counts the rows, which
        // legacy computes for the first row of a bucket alone, so it reads the count from the id column
        assertMemoryLeak(() -> {
            execute(sampleByKernelTable("sk"));
            final String counted = "SELECT ts, k, first(timestamp_sequence(0, 1)::LONG) q, count() c FROM sk SAMPLE BY 1m ALIGN TO FIRST OBSERVATION";
            final String calls = """
                    count() c, sum(v) s, min(i) mi, max(d) ma, first(v) f, last(d) l, sum(v * 2) s2, count_distinct(i) cd,
                    string_agg(st, ',') sa, min(vc) mv, approx_percentile(i::DOUBLE, 0.5) p, first((v % 100)::DECIMAL(2, 0)) fd""";
            final String sums = ", avg(d) a, ksum(d) ks";
            for (String sql : new String[]{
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
            }) {
                try (SqlCompiler compiler = engine.getSqlCompiler()) {
                    TestUtils.assertContains(sql, explainBatch(compiler, sqlExecutionContext, sql), "Sample By");
                }
                final boolean isByBucket = sql.contains(", k,") && !sql.contains("LIMIT");
                // the lanes add the averages and the distances in another order than legacy, which rounds the last digits
                final boolean hasSums = sql.contains("avg(") || sql.contains("haversine_dist_deg(");
                final boolean isParallel = sqlExecutionContext.isParallelGroupByEnabled();
                sqlExecutionContext.setParallelGroupByEnabled(false);
                try {
                    if (hasSums || sql.contains(calls)) {
                        final String added = sql.replace(calls, calls + sums);
                        assertBatchSumsMatchLegacy(added, isByBucket ? AbstractBatchEngineTest::sortedBuckets : UnaryOperator.identity());
                        Assert.assertEquals(added, 0, aggregateKernelLegacyCalls(added));
                    }
                    if (sql.equals(counted)) {
                        final String expected = printed(sql.replace("timestamp_sequence(0, 1)::LONG", "id - 1"));
                        final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
                        sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
                        try {
                            TestUtils.assertEquals(sortedBuckets(expected), sortedBuckets(printed(sql)));
                        } finally {
                            sqlExecutionContext.setQueryEngine(previousEngine);
                        }
                        Assert.assertEquals(sql, 0, aggregateKernelLegacyCalls(sql));
                    } else if (isByBucket && !hasSums) {
                        assertBatchMatchesLegacyByBucket(sql);
                        Assert.assertEquals(sql, 0, aggregateKernelLegacyCalls(sql));
                    } else if (!hasSums) {
                        assertAggregateKernelMatchesLegacy(sql);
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
            try (SqlCompiler compiler = engine.getSqlCompiler()) {
                for (String sql : new String[]{
                        "SELECT ts, k, max(rpad(id::VARCHAR, 1024, 'p')::VARCHAR) m, count(rpad(id::VARCHAR, 1024, 'q')) c FROM t SAMPLE BY 1h ALIGN TO FIRST OBSERVATION",
                        "SELECT ts, min(rpad(id::VARCHAR, 1024, 'p')) m, first(rpad(id::VARCHAR, 1024, 'r')) f FROM t SAMPLE BY 1h FILL(PREV) ALIGN TO FIRST OBSERVATION"
                }) {
                    Assert.assertEquals(sql, 0, aggregateKernelLegacyCalls(sql));
                    assertMemoryFloorAt(compiler, sqlExecutionContext, sql, 1024 * 1024);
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
            for (QueryEngine axis : new QueryEngine[]{QueryEngine.LEGACY, QueryEngine.BATCH}) {
                final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
                sqlExecutionContext.setQueryEngine(axis);
                try (RecordCursorFactory factory = select(sql); RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                    for (double value : new double[]{-3.0, -0.5, 2.0}) {
                        Assert.assertTrue(cursor.hasNext());
                        Assert.assertEquals(value, cursor.getRecord().getDouble(1), 0);
                    }
                    Assert.assertFalse(cursor.hasNext());
                } finally {
                    sqlExecutionContext.setQueryEngine(previousEngine);
                }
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
            try (RecordCursorFactory legacy = select(sql)) {
                Assert.assertEquals(expected, print(legacy));
            }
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
            for (String sql : new String[]{
                    "SELECT ts, s, avg(d) d, sum(a) a FROM t SAMPLE BY 1h FILL(LINEAR)",
                    "SELECT ts, sum(a) a, avg(d) d FROM t SAMPLE BY 1h FILL(LINEAR)",
                    "SELECT ts, s, sum(a) a FROM t SAMPLE BY 20m FILL(LINEAR) ALIGN TO FIRST OBSERVATION",
                    "SELECT ts, s, count() c, min(a::byte) b, max(a::short) sh, first(CAST(d AS FLOAT)) f, last(a::long) l, max(d) m FROM t SAMPLE BY 30m FILL(LINEAR)",
                    "SELECT ts, first(a::byte) b, last(a::short) sh, min(CAST(d AS FLOAT)) mf, sum(CAST(d AS FLOAT)) sf FROM t SAMPLE BY 1h FILL(LINEAR)",
                    "SELECT ts, s, sum(a) a FROM t SAMPLE BY 1d FROM '2023-12-30' FILL(LINEAR)",
                    "SELECT ts, s, sum(a) a FROM t SAMPLE BY 1h FROM '2024-01-01T00:30' FILL(LINEAR) ALIGN TO CALENDAR TIME ZONE 'Europe/Berlin'",
                    "SELECT ts, s, sum(a) a FROM t SAMPLE BY 1h FROM '2024-01-01T00:30' FILL(LINEAR)",
                    "SELECT ts, s, sum(a) a FROM t SAMPLE BY 1d FILL(LINEAR) ALIGN TO CALENDAR TIME ZONE '+05:00'",
                    "SELECT ts, s, sum(a) a FROM (SELECT * FROM t WHERE a > 1) SAMPLE BY 1h FILL(LINEAR)",
                    "SELECT ts, s, sum(a) a FROM t WHERE a = 1 SAMPLE BY 1h FILL(LINEAR)",
                    "SELECT ts, s, sum(a) a FROM t WHERE a > 100 SAMPLE BY 1h FILL(LINEAR)",
                    // mixed fills, which legacy allows without keys only
                    "SELECT ts, sum(a) a, avg(d) d FROM t SAMPLE BY 1h FILL(PREV, LINEAR)",
                    "SELECT ts, sum(a) a, avg(d) d, count() c, first(s) f FROM t SAMPLE BY 1h FILL(NULL, LINEAR, 7, PREV)",
                    "SELECT ts, sum(a) a, avg(d) d FROM t WHERE a > 100 SAMPLE BY 1h FILL(PREV, LINEAR)"
            }) {
                if (sql.contains(", s,")) {
                    assertBatchMatchesLegacyByBucket(sql);
                } else {
                    assertBatchMatchesLegacy(sql);
                }
            }
            assertBatchMatchesLegacy("SELECT ts, sum(a) a, haversine_dist_deg(d, d, ts) h FROM t SAMPLE BY 1h FILL(PREV, LINEAR)");
            execute("CREATE TABLE ft (ts TIMESTAMP, f FLOAT, b BYTE, sh SHORT) TIMESTAMP(ts) PARTITION BY DAY");
            execute("INSERT INTO ft SELECT ts, d, a, a FROM t");
            assertBatchMatchesLegacy("SELECT ts, first(f) f, last(b) b, max(sh) sh FROM ft SAMPLE BY 1h FILL(LINEAR)");
            assertBatchMatchesLegacy("SELECT ts, haversine_dist_deg(d, d, ts) h FROM t SAMPLE BY 1h FILL(LINEAR)");
            assertBatchMatchesLegacyByBucket("SELECT ts, s, haversine_dist_deg(a, a, ts) h, sum(a) a FROM t SAMPLE BY 1h FILL(LINEAR)");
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
                assertBatchFailsLikeLegacy("SELECT ts, sum(a) a, " + aggregate[0] + " v FROM fx SAMPLE BY 1h FILL(LINEAR)", "[21] " + message);
                assertBatchFailsLikeLegacy("SELECT ts, s, " + aggregate[0] + " v, sum(a) a FROM fx SAMPLE BY 1h FILL(LINEAR)", "[14] " + message);
                assertBatchFailsLikeLegacy("SELECT " + aggregate[0] + " v FROM fx SAMPLE BY 1h FILL(LINEAR) ALIGN TO FIRST OBSERVATION", "[7] " + message);
            }
            // legacy checks the aggregates it interpolates through the buckets' values, not the others
            assertBatchFailsLikeLegacy("SELECT ts, haversine_dist_deg(d, d, ts) h, first(c) c FROM fx SAMPLE BY 1h FILL(LINEAR)", "[43] Unsupported interpolation type: CHAR");
            // a list of fills interpolates a CHAR and repeats the previous bucket's value of the other types
            for (String sql : new String[]{
                    "SELECT ts, first(c) c, last(g) g, first(gb) gb, last(gl) gl, first(b) b, first(ts) f, sum(a) a, avg(d) d FROM fx SAMPLE BY 1h FILL(LINEAR, LINEAR, LINEAR, LINEAR, LINEAR, LINEAR, LINEAR, LINEAR)",
                    "SELECT ts, last(c) c, sum(a) a, last(g) g FROM fx SAMPLE BY 1h FILL(PREV, LINEAR, LINEAR)",
                    "SELECT ts, first(c) c, sum(a) a, last(gb) gb FROM fx SAMPLE BY 50m FILL(LINEAR, NULL, LINEAR) ALIGN TO FIRST OBSERVATION",
                    "SELECT ts, first(c) c FROM fx WHERE c <> 'z' SAMPLE BY 1h FILL(LINEAR, LINEAR)"
            }) {
                assertBatchMatchesLegacy(sql);
            }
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
            for (QueryEngine mode : new QueryEngine[]{QueryEngine.LEGACY, QueryEngine.BATCH}) {
                final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
                sqlExecutionContext.setQueryEngine(mode);
                try {
                    assertExceptionNoLeakCheck(descending + fill, 0, "base query does not provide ASC order over designated TIMESTAMP column");
                    try (RecordCursorFactory valid = select(ordered + fill); RecordCursorFactory unionLinear = select(union + fill)) {
                        for (int i = 0; i < 2; i++) {
                            Assert.assertEquals(expected, print(valid));
                            if (mode == QueryEngine.LEGACY) {
                                Assert.assertEquals("SAMPLE BY FILL(LINEAR) requires ascending designated timestamp order",
                                        failureOf(unionLinear));
                            } else {
                                // BATCH treats TIMESTAMP(k) over UNION ALL as unordered and sorts by k in TimeOrder
                                Assert.assertEquals(expected, print(unionLinear));
                            }
                        }
                    }
                } finally {
                    sqlExecutionContext.setQueryEngine(previousEngine);
                }
            }
            // BATCH sorts TIMESTAMP(k) over UNION ALL for FILL(NULL) and ALIGN TO FIRST OBSERVATION, matching the ordered query
            for (String suffix : new String[]{
                    "FILL(NULL) ALIGN TO FIRST OBSERVATION ORDER BY 3, 2, 1",
                    "ALIGN TO FIRST OBSERVATION ORDER BY 3, 2, 1"
            }) {
                final String expectedOrdered;
                try (RecordCursorFactory ref = select(ordered + suffix)) {
                    expectedOrdered = print(ref);
                }
                final QueryEngine previousEngine2 = sqlExecutionContext.getQueryEngine();
                sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
                try (RecordCursorFactory actual = select(union + suffix)) {
                    Assert.assertEquals(suffix, expectedOrdered, print(actual));
                } finally {
                    sqlExecutionContext.setQueryEngine(previousEngine2);
                }
            }
            // rows out of order within one bucket are in order for the buckets
            assertBatchMatchesLegacy("SELECT b, max(a), first(a) f, k FROM (x WHERE b = 'V' AND k < '1970-01-03T03:00' UNION ALL x WHERE b = 'P') TIMESTAMP(k) SAMPLE BY 3h FILL(LINEAR) ORDER BY k, b");
        });
    }

    @Test
    public void testSampleByMixedLinearBounds() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t (ts TIMESTAMP, v LONG) TIMESTAMP(ts) PARTITION BY DAY");
            execute("INSERT INTO t VALUES (7_200_000_000, 2), (14_400_000_000, 4)");
            String prefix = "SELECT ts, sum(v) p, avg(v) a FROM t SAMPLE BY 1h ";
            for (String bounds : new String[]{"FROM '1970-01-01'", "TO '1970-01-01T08:00'", "FROM '1970-01-01' TO '1970-01-01T08:00'"}) {
                assertBatchMatchesLegacy(prefix + bounds + " FILL(PREV, LINEAR)");
                assertBatchMatchesLegacy(prefix.replace("FROM t ", "FROM t WHERE v < 0 ") + bounds + " FILL(0, LINEAR)");
            }
            bindVariableService.setTimestamp(0, 0);
            bindVariableService.setTimestamp(1, 25_200_000_000L);
            assertBatchMatchesLegacy(prefix + " FROM $1 TO $2 FILL(PREV, LINEAR) ALIGN TO CALENDAR WITH OFFSET '00:20'");
            assertBatchMatchesLegacy(prefix + " FROM $1 TO $2 FILL(PREV, LINEAR) ALIGN TO CALENDAR TIME ZONE 'Europe/London'");
        });
    }

    @Test
    public void testSampleByParallelMatchesLegacy() throws Exception {
        runParallel(4, (engine, compiler, context) -> {
            engine.execute(allTypesTable(10_000, "DAY"), context);
            // the rows of one bucket of a parallel aggregation follow legacy's merge
            final String byBucket = "SELECT ts, a_symbol, sum(a_int) s, last(a_varchar) l FROM all_types WHERE a_int > 500 SAMPLE BY 1h FILL(PREV)";
            final QueryEngine previousEngine = context.getQueryEngine();
            context.setQueryEngine(QueryEngine.LEGACY);
            final String expected;
            try (RecordCursorFactory legacy = compiler.compile(byBucket, context).getRecordCursorFactory()) {
                expected = print(legacy, context);
            }
            context.setQueryEngine(QueryEngine.BATCH);
            try (RecordCursorFactory batch = compiler.compile(byBucket, context).getRecordCursorFactory()) {
                TestUtils.assertEquals(sortedBuckets(expected), sortedBuckets(print(batch, context)));
            } finally {
                context.setQueryEngine(previousEngine);
            }
            for (String sql : new String[]{
                    "SELECT ts, sum(a_long) s FROM all_types WHERE a_int > 500 SAMPLE BY 1h FROM '2023-12-31' TO '2024-01-06' FILL(NULL)",
                    "SELECT ts, a_boolean, sum(a_int) s, avg(a_double) d FROM all_types WHERE a_int > 500 SAMPLE BY 1h FILL(LINEAR)",
                    "SELECT ts, a_symbol, count() c, first(a_string) f FROM all_types WHERE a_int > 0 SAMPLE BY 17m ALIGN TO FIRST OBSERVATION",
                    "SELECT ts, a_symbol, count() c FROM (SELECT * FROM all_types WHERE a_int > 0) SAMPLE BY 1d FILL(NULL) ALIGN TO CALENDAR TIME ZONE 'Europe/Berlin'",
                    "SELECT * FROM (SELECT * FROM all_types WHERE a_int > 0) LATEST ON ts PARTITION BY a_long",
                    "SELECT * FROM (SELECT ts, a_short, count() c FROM all_types SAMPLE BY 1h ALIGN TO FIRST OBSERVATION) LATEST ON ts PARTITION BY a_short"
            }) {
                assertParallelMatchesLegacy(compiler, context, sql);
            }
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
            execute("ALTER TABLE t CONVERT PARTITION TO PARQUET WHERE ts < '2024-01-01T10'");
            final String[] queries = {
                    "SELECT ts, s, sum(a) a, last(v) v FROM t SAMPLE BY 1h FILL(PREV)",
                    "SELECT ts, s, sum(a) a FROM t SAMPLE BY 45m FILL(NULL) ALIGN TO FIRST OBSERVATION",
                    "SELECT ts, s, sum(a) a FROM t SAMPLE BY 2h FILL(LINEAR)",
                    "SELECT ts, count() c, first(v) v FROM t WHERE a % 3 = 0 SAMPLE BY 30m FILL(NULL)",
                    "SELECT * FROM (SELECT * FROM t WHERE a > 0) LATEST ON ts PARTITION BY s, v"
            };
            for (String sql : queries) {
                if (sql.contains("SAMPLE BY") && sql.contains(", s,")) {
                    assertBatchMatchesLegacyByBucket(sql);
                } else {
                    assertBatchMatchesLegacy(sql);
                }
            }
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
                for (QueryEngine mode : new QueryEngine[]{QueryEngine.LEGACY, QueryEngine.BATCH}) {
                    final QueryEngine previousEngine = context.getQueryEngine();
                    context.setQueryEngine(mode);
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
            for (String sql : new String[]{
                    "SELECT ts, k, first(v + 1), arg_max(v, v)" + input + "1h ALIGN TO FIRST OBSERVATION",
                    "SELECT ts, first(v + 1), arg_max(v, v)" + input + "1U ALIGN TO FIRST OBSERVATION"
            }) {
                assertPlanLine(compiler, context, sql, "Sample By", 4);
                final String expected = printRows(compiler, context, sql, QueryEngine.LEGACY);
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
            assertParallelMatchesLegacy(compiler, context, sql + " LIMIT 1");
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
        assertPartialKernelsSkipImplicitGetter("ts, ", " SAMPLE BY 10d ALIGN TO FIRST OBSERVATION", "Sample By",
                "ts\tf\n1970-01-01T00:00:01.000000Z\t1.0\n");
    }

    @Test
    public void testSampleByPartialKernelsUseScanOrderForComputedValuesAndTies() throws Exception {
        runParallel(4, (engine, compiler, context) -> {
            engine.execute("CREATE TABLE tokens AS (SELECT x id, x v, x partial_state, (x % 11)::INT k, rnd_symbol('é', '∅', NULL) s, (x * 1_000_000)::TIMESTAMP ts "
                    + "FROM long_sequence(32_768)) TIMESTAMP(ts) PARTITION BY HOUR", context);
            context.changePageFrameSizes(256, 256);
            final String samples = " FROM tokens WHERE v % 7 <> 0 SAMPLE BY 1h ALIGN TO FIRST OBSERVATION";
            final String keyed = samples + " ORDER BY ts, k";
            final String tied = "SELECT ts, k, arg_max(v + 1, id - id) hi, arg_min(v - 1, id - id) lo" + keyed;
            final String first = "SELECT ts, k, first(v + 1) hi, first(v - 1) lo" + keyed;
            for (String sql : new String[]{
                    "SELECT ts, arg_max(v, id) hi, arg_min(v, id) lo" + samples,
                    "SELECT ts, first(partial_state + 1), count()" + samples,
                    "SELECT ts, s, first(v + 1), count()" + samples + " ORDER BY ts, s",
                    "SELECT ts, k, first_not_null(v + 1), last_not_null(-v), first(v + 1) FILTER (WHERE k % 3 = 0)" + keyed,
                    // the row whose cast fails is the first of its group in no morsel
                    "SELECT ts, k, first((CASE WHEN v = 16_000 THEN 'x' ELSE '7' END)::LONG) f" + keyed,
                    tied
            }) {
                assertPlanLine(compiler, context, sql, "Sample By", 4);
                assertParallelMatchesLegacy(compiler, context, sql);
            }
            // Every score ties, so both extremes take the first surviving scan row of each group.
            TestUtils.assertEquals(tied, printRows(compiler, context, first, QueryEngine.LEGACY), printRows(compiler, context, tied, QueryEngine.BATCH));

            final String symbol = "SELECT ts, k, first((k::STRING)::SYMBOL) f" + keyed;
            assertPlanLine(compiler, context, symbol, "Sample By", 4);
            assertParallelMatchesLegacy(compiler, context, symbol);
            final String draw = "SELECT ts, first(txid_current()) f" + samples;
            assertPlanLine(compiler, context, draw, "Sample By", 1);
            for (QueryEngine mode : new QueryEngine[]{QueryEngine.LEGACY, QueryEngine.BATCH}) {
                final long before = TxIDCurrentFunctionFactory.getTxID();
                printRows(compiler, context, draw, mode);
                // legacy draws for the first row of each bucket, and the batch engine for each row that WHERE lets through
                Assert.assertEquals(draw, mode == QueryEngine.LEGACY ? 10 : 32_768 - 32_768 / 7, TxIDCurrentFunctionFactory.getTxID() - before);
            }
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
                for (QueryEngine mode : new QueryEngine[]{QueryEngine.LEGACY, QueryEngine.BATCH}) {
                    sqlExecutionContext.setQueryEngine(mode);
                    for (boolean number : new boolean[]{true, false}) {
                        // All-NULL CASE folds to NULL constant on both engines without throwing.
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
            engine.execute("alter table sample_split convert partition to parquet where ts < '2024-01-01T07'", context);
            for (String fill : new String[]{"", " fill(prev)"}) {
                final String sample = "select ts, k, count() c, first(v) f, last(v) l from sample_split where v > 40 sample by 1h"
                        + fill + " align to first observation";
                assertPlanLine(compiler, context, sample, "Sample By", 4);
                assertParallelMatchesLegacy(compiler, context, sample);
            }
        });
    }

    @Test
    public void testSampleByStreamsBucketByBucket() throws Exception {
        assertMemoryLeak(() -> {
            // 200 keys in each of 500 hourly buckets
            execute("CREATE TABLE t AS (SELECT ('k' || (x % 200))::SYMBOL k, x v, (x * 18_000_000)::TIMESTAMP ts FROM long_sequence(100_000)) TIMESTAMP(ts) PARTITION BY DAY");
            // legacy holds the groups of one bucket at a time, well under the limit; the groups of all buckets take megabytes
            final String sql = "SELECT ts, k, sum(v) s, count() c FROM t SAMPLE BY 1h ALIGN TO FIRST OBSERVATION";
            final StringSink expected = new StringSink();
            final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
            try {
                setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 1024 * 1024);
                printSql(sql, expected);
                sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
                try (RecordCursorFactory factory = select(sql)) {
                    TestUtils.assertEquals(expected, print(factory));
                }
            } finally {
                setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 0);
                sqlExecutionContext.setQueryEngine(previousEngine);
            }

            // pooled string states: legacy reuses each key's sink in every bucket
            execute("CREATE TABLE sa (k SYMBOL, s STRING, vc VARCHAR, sy SYMBOL, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("""
                    INSERT INTO sa SELECT 'k' || (x % 20), CASE WHEN x % 3 = 0 THEN 's' || (x % 7) END, CASE WHEN x % 5 = 0 THEN 'v' || (x % 4) END,
                    CASE WHEN x % 2 = 0 THEN 'y' || (x % 3) END, (x * 180_000_000)::TIMESTAMP FROM long_sequence(20_000)
                    """);
            final String strings = """
                    SELECT ts, k, string_agg(s, ',') sa, string_agg(vc, ',') va, string_distinct_agg(s, ',') sd, string_distinct_agg(vc, ',') vd,
                    string_distinct_agg(sy, ',') yd, count_distinct(s) cs, count_distinct(vc) cv FROM sa SAMPLE BY 1h FILL(PREV) ALIGN TO FIRST OBSERVATION""";
            assertBatchMatchesLegacy(strings);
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
            for (int i = 0; i < 2; i++) {
                for (String query : queries) {
                    if (query.contains(", k,") && !query.contains("LIMIT")) {
                        assertBatchMatchesLegacyByBucket(query);
                    } else {
                        assertBatchMatchesLegacy(query);
                    }
                }
                sqlExecutionContext.changePageFrameSizes(100, 1_000);
            }
            sqlExecutionContext.restoreToDefaultPageFrameSizes();

            // the first and last values of one indexed key, which legacy reads through the index
            execute("CREATE TABLE ix AS (SELECT rnd_symbol('a', 'b') s, x v, (x * 600_000_000)::TIMESTAMP ts FROM long_sequence(5_000)) TIMESTAMP(ts) PARTITION BY DAY");
            execute("ALTER TABLE ix ALTER COLUMN s ADD INDEX");
            assertBatchMatchesLegacy("SELECT ts, first(v) f, last(v) l FROM ix WHERE s = 'a' SAMPLE BY (1+0) h");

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
                sqlExecutionContext.setQueryEngine(QueryEngine.LEGACY);
                final StringSink legacy = new StringSink();
                printSql(streamed, legacy);
                TestUtils.assertEquals(legacy, print(factory));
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
            for (String sql : new String[]{
                    "SELECT ts, k, sum(v) s, count() c FROM w WHERE v % 7 <> 0 SAMPLE BY 1h ALIGN TO FIRST OBSERVATION",
                    "SELECT ts, k, last(v) l FROM w WHERE v % 7 <> 0 SAMPLE BY 30m FILL(PREV) ALIGN TO FIRST OBSERVATION",
                    "SELECT ts, k, avg(v) a FROM w WHERE v % 7 <> 0 SAMPLE BY 30m FILL(LINEAR)"
            }) {
                assertParallelMatchesLegacy(compiler, context, sql);
            }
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
                assertParallelMatchesLegacy(compiler, context, sql);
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
                for (QueryEngine queryEngine : new QueryEngine[]{QueryEngine.LEGACY, QueryEngine.BATCH}) {
                    final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
                    sqlExecutionContext.setQueryEngine(queryEngine);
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
                }
                assertBatchMatchesLegacy("SELECT price, ts FROM at_cap SUBSAMPLE " + method);
            }
        });
    }
}
