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
import io.questdb.cairo.ImplicitCastException;
import io.questdb.cairo.ParquetMetaFileReader;
import io.questdb.cairo.TableReader;
import io.questdb.cairo.read.FileReadPool;
import io.questdb.cairo.read.IoFdCache;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.griffin.QueryEngine;
import io.questdb.griffin.SqlCompiler;
import io.questdb.griffin.SqlCompilerImpl;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.SqlExecutionContextImpl;
import io.questdb.griffin.batch.PlanAnalysis;
import io.questdb.griffin.engine.table.ParquetFilterState;
import io.questdb.griffin.plan.logical.LogicalPlan;
import io.questdb.griffin.plan.logical.ScanPlan;
import io.questdb.mp.WorkerPoolMode;
import io.questdb.std.Files;
import io.questdb.std.LongList;
import io.questdb.std.ObjList;
import io.questdb.std.Os;
import io.questdb.std.datetime.microtime.MicrosFormatUtils;
import io.questdb.std.str.Path;
import io.questdb.std.str.StringSink;
import io.questdb.test.mp.TestWorkerPool;
import io.questdb.test.tools.TestUtils;
import org.jetbrains.annotations.Nullable;
import org.junit.After;
import org.junit.Assert;
import org.junit.Test;

import java.util.TreeMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;

/**
 * End-to-end verification and metric checks for pure-Java Parquet scan optimizations:
 * <ol>
 *   <li>Multi-partition row-group counting and interval-aware slicing suppression (#3).</li>
 *   <li>Two-phase late filter splitting for Parquet tables and read_parquet() (#4).</li>
 *   <li>Dead designated timestamp pruning after AccessPathPlanning absorbs intervals (#5).</li>
 *   <li>Synchronous IoFdCache + bounded Parquet metadata and FilePageIndex caching (#8).</li>
 * </ol>
 */
public class ParquetScanPlanAndCacheTest extends AbstractBatchEngineTest {
    private static final String[] READ_MODES = {"mmap", "io", "direct_io"};

    @Override
    @After
    public void tearDown() throws Exception {
        setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_MODE, "mmap");
        setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_WORKER_COUNT, 4);
        setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_LATE_MATERIALIZATION_ENABLED, "true");
        setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_ROW_GROUP_SIZE, 100_000);
        setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_DATA_PAGE_SIZE, 1_048_576);
        setProperty(PropertyKey.CAIRO_PARQUET_PAGE_INDEX_MIN_SLICE_ROWS, ParquetMetaFileReader.DEFAULT_MIN_SLICE_ROWS);
        setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 0);
        super.tearDown();
    }

    @Test
    public void testDeadDesignatedTimestampPruningAfterAccessPathPlanning() throws Exception {
        setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_ROW_GROUP_SIZE, 1_000);
        runParallel(4, (e, compiler, ctx) -> {
            // 10 daily Parquet partitions x 4 RGs/day = 40_000 rows, plus a companion table for temporal joins.
            e.execute("""
                    CREATE TABLE hits_ts AS (
                        SELECT (x % 50)::INT CounterID,
                               (x * 7)::LONG UserID,
                               rpad('u_' || x::VARCHAR, 64, 'a')::VARCHAR URL,
                               ('2024-01-01'::TIMESTAMP + ((x - 1) / 4_000) * 86_400_000_000L
                                   + ((x - 1) % 4_000) * 20_000_000L)::TIMESTAMP EventTime
                        FROM long_sequence(40_000)
                    ) TIMESTAMP(EventTime) PARTITION BY DAY BYPASS WAL""", ctx);
            e.execute("INSERT INTO hits_ts VALUES (1, 1, 'tail', '2024-01-11T00:00:00.000000Z')", ctx);
            e.execute("ALTER TABLE hits_ts CONVERT PARTITION TO PARQUET WHERE EventTime < '2024-01-11'", ctx);
            e.execute("ALTER TABLE hits_ts DROP PARTITION LIST '2024-01-11'", ctx);

            e.execute("""
                    CREATE TABLE quotes_ts AS (
                        SELECT (x % 50)::INT CounterID,
                               (x * 1.5)::DOUBLE Price,
                               ('2024-01-01'::TIMESTAMP + ((x - 1) / 400) * 86_400_000_000L
                                   + ((x - 1) % 400) * 200_000_000L)::TIMESTAMP EventTime
                        FROM long_sequence(4_000)
                    ) TIMESTAMP(EventTime) PARTITION BY DAY BYPASS WAL""", ctx);
            e.execute("INSERT INTO quotes_ts VALUES (1, 1.0, '2024-01-11T00:00:00.000000Z')", ctx);
            e.execute("ALTER TABLE quotes_ts CONVERT PARTITION TO PARQUET WHERE EventTime < '2024-01-11'", ctx);
            e.execute("ALTER TABLE quotes_ts DROP PARTITION LIST '2024-01-11'", ctx);

            final String staticNoTs = "SELECT sum(UserID), count() FROM hits_ts WHERE EventTime >= '2024-01-02' AND EventTime < '2024-01-09'";
            final String staticWithTs = "SELECT sum(UserID), count(), max(EventTime) FROM hits_ts WHERE EventTime >= '2024-01-02' AND EventTime < '2024-01-09'";
            final String boundaryNoTs = "SELECT sum(UserID), count() FROM hits_ts WHERE EventTime >= '2024-01-02T03:17:00' AND EventTime <= '2024-01-08T19:43:00'";
            final String zeroColCount = "SELECT count() FROM hits_ts WHERE EventTime >= '2024-01-02T03:17:00' AND EventTime <= '2024-01-08T19:43:00'";
            final String runtimeParamSql = "SELECT sum(UserID), count() FROM hits_ts WHERE EventTime >= $1 AND EventTime <= $2";
            final String monotonicSql = "SELECT sum(UserID), count() FROM hits_ts WHERE timestamp_floor('1h', EventTime) = '2024-01-03T02:00:00Z'";

            // 1. Inspect logical ScanPlan output directly: EventTime MUST be pruned when unused downstream
            //    and retained when projected or used in a residual filter.
            try (SqlCompilerImpl rawCompiler = new SqlCompilerImpl(e)) {
                assertScanHasColumn(rawCompiler, ctx, staticNoTs, "EventTime", false);
                assertScanHasColumn(rawCompiler, ctx, boundaryNoTs, "EventTime", false);
                assertScanHasColumn(rawCompiler, ctx, zeroColCount, "EventTime", false);
                assertScanHasColumn(rawCompiler, ctx, monotonicSql, "EventTime", false);
                assertScanHasColumn(rawCompiler, ctx, staticWithTs, "EventTime", true);
                assertScanHasColumn(rawCompiler, ctx,
                        "SELECT sum(UserID) FROM hits_ts WHERE EventTime >= '2024-01-02' AND extract(hour from EventTime) = 5",
                        "EventTime", true);

                // Runtime parameter interval: pruned in ScanPlan AND EXPLAIN still prints EventTime cleanly.
                ctx.getBindVariableService().clear();
                ctx.getBindVariableService().setTimestamp(0, 1_704_153_600_000_000L); // 2024-01-02T00:00:00Z
                ctx.getBindVariableService().setTimestamp(1, 1_704_672_000_000_000L); // 2024-01-08T00:00:00Z
                assertScanHasColumn(rawCompiler, ctx, runtimeParamSql, "EventTime", false);
            }
            final String runtimeExplain = explainBatch(compiler, ctx, runtimeParamSql);
            TestUtils.assertContains(runtimeExplain, "EventTime");

            // 2. Across mmap, io, and direct_io: exact expected results and verified READ_BYTES drop.
            final String expectedStaticNoTs = "sum\tcount\n3528098000\t28000\n";
            final String expectedStaticWithTs = "sum\tcount\tmax\n3528098000\t28000\t2024-01-08T22:13:00.000000Z\n";
            final String expectedBoundaryNoTs = "sum\tcount\n3410232623\t26959\n";
            final String expectedZeroColCount = "count\n26959\n";
            final String expectedMonotonic = "sum\tcount\n10647630\t180\n";
            final String expectedRuntime1 = "sum\tcount\n840154007\t12001\n";
            final String expectedRuntime2 = "sum\tcount\n2659744507\t14041\n";

            for (String mode : READ_MODES) {
                setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_MODE, mode);
                final PlanAnalysis noTsMetrics = assertBatchResultWithMetrics(compiler, ctx, staticNoTs, expectedStaticNoTs);
                final PlanAnalysis withTsMetrics = assertBatchResultWithMetrics(compiler, ctx, staticWithTs, expectedStaticWithTs);
                if (!"mmap".equals(mode)) {
                    final long noTsBytes = noTsMetrics.getMetric(PlanAnalysis.Metric.READ_BYTES);
                    final long withTsBytes = withTsMetrics.getMetric(PlanAnalysis.Metric.READ_BYTES);
                    LOG.info().$("METRIC #5 dead EventTime pruning [mode=").$(mode)
                            .$(", prunedBytes=").$(noTsBytes)
                            .$(", withTsBytes=").$(withTsBytes).I$();
                    Assert.assertTrue(
                            "pruning dead EventTime must reduce Parquet READ_BYTES [mode=" + mode
                                    + ", pruned=" + noTsBytes + ", withTs=" + withTsBytes + "]",
                            noTsBytes < withTsBytes
                    );
                }

                // Boundary-row partial-partition & partial-RG intervals and 0-column count().
                assertBatchResultWithMetrics(compiler, ctx, boundaryNoTs, expectedBoundaryNoTs);
                assertBatchResultWithMetrics(compiler, ctx, zeroColCount, expectedZeroColCount);
                assertBatchResultWithMetrics(compiler, ctx, monotonicSql, expectedMonotonic);

                // Runtime bind variables re-executed twice on the SAME compiled factory with DIFFERENT intervals!
                ctx.getBindVariableService().clear();
                ctx.getBindVariableService().setTimestamp(0, 1_704_153_600_000_000L); // 2024-01-02
                ctx.getBindVariableService().setTimestamp(1, 1_704_412_800_000_000L); // 2024-01-05
                final QueryEngine prev = ctx.getQueryEngine();
                ctx.setQueryEngine(QueryEngine.BATCH);
                try (RecordCursorFactory factory = compiler.compile(runtimeParamSql, ctx).getRecordCursorFactory()) {
                    final StringSink batchRange1 = new StringSink();
                    printCursor(factory, ctx, batchRange1);
                    TestUtils.assertEquals("runtime range 1 (" + mode + ")", expectedRuntime1, batchRange1);

                    // Second execution with shifted bind range on the same compiled factory
                    ctx.getBindVariableService().clear();
                    ctx.getBindVariableService().setTimestamp(0, 1_704_500_000_000_000L);
                    ctx.getBindVariableService().setTimestamp(1, 1_704_800_000_000_000L);
                    final StringSink batchRange2 = new StringSink();
                    printCursor(factory, ctx, batchRange2);
                    TestUtils.assertEquals("runtime range 2 (" + mode + ")", expectedRuntime2, batchRange2);
                } finally {
                    ctx.setQueryEngine(prev);
                }
            }

            // 3. Preservation matrix: every SQL context that still needs EventTime MUST keep it and match expected output.
            final String[][] preservedCases = {
                    {"SELECT EventTime, UserID FROM hits_ts WHERE EventTime >= '2024-01-02T01:00:00' AND EventTime <= '2024-01-02T02:00:00' ORDER BY EventTime LIMIT 20",
                            expectedHitsTsRangeAsc20()},
                    {"SELECT UserID FROM hits_ts WHERE EventTime >= '2024-01-02' AND EventTime < '2024-01-05' ORDER BY EventTime DESC LIMIT 20",
                            expectedHitsTsUserIdDesc20()},
                    {"SELECT EventTime, count(), sum(UserID) FROM hits_ts WHERE EventTime >= '2024-01-02' AND EventTime < '2024-01-06' SAMPLE BY 6h",
                            expectedHitsTsSampleBy6h()},
                    {"SELECT CounterID, UserID FROM hits_ts WHERE EventTime >= '2024-01-02' AND EventTime < '2024-01-06' LATEST ON EventTime PARTITION BY CounterID ORDER BY CounterID",
                            expectedHitsTsLatestOn()},
                    {"SELECT count(), sum(h.UserID), sum(q.Price) FROM (SELECT * FROM hits_ts WHERE EventTime >= '2024-01-02' AND EventTime < '2024-01-05') h ASOF JOIN quotes_ts q ON (CounterID)",
                            "count\tsum\tsum1\n12000\t840042000\t1.7568E7\n"},
                    {"SELECT count(), sum(h.UserID), sum(q.Price) FROM (SELECT * FROM hits_ts WHERE EventTime >= '2024-01-02' AND EventTime < '2024-01-05') h LT JOIN quotes_ts q ON (CounterID)",
                            "count\tsum\tsum1\n12000\t840042000\t1.75662E7\n"},
                    {"SELECT count() FROM (SELECT * FROM hits_ts WHERE EventTime >= '2024-01-02' AND EventTime < '2024-01-03') h SPLICE JOIN (SELECT * FROM quotes_ts WHERE EventTime >= '2024-01-02' AND EventTime < '2024-01-03') q ON (CounterID)",
                            "count\n4392\n"},
                    {"SELECT count(), sum(s) FROM (SELECT h.UserID, sum(q.Price) s FROM (SELECT * FROM hits_ts WHERE EventTime >= '2024-01-02' AND EventTime < '2024-01-03') h WINDOW JOIN quotes_ts q ON h.CounterID = q.CounterID RANGE BETWEEN 1 MINUTE PRECEDING AND CURRENT ROW)",
                            "count\tsum\n4000\t3475332.0\n"},
                    // Joined master where right-hand b.EventTime is dead and pruned after interval absorption;
                    // exercises JoinPlan and WindowJoinStep masterScope/scope propagation.
                    {"SELECT count(), sum(s) FROM (SELECT m.CounterID, sum(q.Price) s FROM (SELECT * FROM hits_ts a JOIN hits_ts b ON a.CounterID = b.CounterID WHERE a.EventTime >= '2024-01-02T00:00:00' AND a.EventTime < '2024-01-02T00:03:00' AND b.EventTime >= '2024-01-02T00:00:00' AND b.EventTime < '2024-01-02T00:03:00') m WINDOW JOIN quotes_ts q ON m.CounterID = q.CounterID RANGE BETWEEN 1 MINUTE PRECEDING AND CURRENT ROW)",
                            "count\tsum\n9\t5394.0\n"},
                    // Aggregated and non-aggregated HORIZON JOIN over interval-filtered Parquet master & slave tables.
                    {"SELECT h.offset, count(), sum(q.Price) FROM (SELECT * FROM hits_ts WHERE EventTime >= '2024-01-02T00:00:00' AND EventTime < '2024-01-02T00:03:00') m HORIZON JOIN (SELECT * FROM quotes_ts WHERE EventTime >= '2024-01-02T00:00:00' AND EventTime < '2024-01-02T00:10:00') q ON (CounterID) LIST (0s, 30s) AS h ORDER BY h.offset",
                            "offset\tcount\tsum\n0\t9\t601.5\n30000000\t9\t601.5\n"},
                    {"SELECT m.EventTime, m.CounterID, m.UserID, h.offset, q.Price FROM (SELECT * FROM hits_ts WHERE EventTime >= '2024-01-02T00:00:00' AND EventTime < '2024-01-02T00:03:00') m HORIZON JOIN (SELECT * FROM quotes_ts WHERE EventTime >= '2024-01-02T00:00:00' AND EventTime < '2024-01-02T00:10:00') q ON (CounterID) LIST (0s, 30s) AS h ORDER BY m.EventTime, m.CounterID, m.UserID, h.offset LIMIT 50",
                            expectedHorizonRows()},
                    {"SELECT CounterID FROM hits_ts WHERE EventTime >= '2024-01-02' AND EventTime < '2024-01-03' UNION SELECT CounterID FROM hits_ts WHERE EventTime >= '2024-01-04' AND EventTime < '2024-01-05' ORDER BY CounterID",
                            expectedCounterIds0To49()},
                    {"SELECT DISTINCT CounterID FROM hits_ts WHERE EventTime >= '2024-01-02' AND EventTime < '2024-01-05' ORDER BY CounterID",
                            expectedCounterIds0To49()},
                    {"WITH cte AS (SELECT CounterID, UserID FROM hits_ts WHERE EventTime >= '2024-01-02T00:00:00' AND EventTime < '2024-01-02T00:10:00') SELECT count() FROM cte a JOIN cte b ON a.CounterID = b.CounterID",
                            "count\n30\n"},
                    {"SELECT count(), sum(UserID) FROM hits_ts WHERE EventTime >= '2024-01-02' AND EventTime < '2024-01-08' AND extract(hour from EventTime) = 5",
                            "count\tsum\n1080\t113328180\n"}
            };
            // Correlated EXISTS referencing outer h.EventTime (BATCH-only feature).
            final String correlatedExistsSql =
                    "SELECT count() FROM hits_ts h WHERE h.EventTime >= '2024-01-02T00:00:00' AND h.EventTime < '2024-01-02T00:05:00'"
                            + " AND EXISTS (SELECT 1 FROM quotes_ts q WHERE q.CounterID = h.CounterID AND q.EventTime = h.EventTime)";
            final String expectedCorrelated = "count\n1\n";
            for (String mode : new String[]{"mmap", "io"}) {
                setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_MODE, mode);
                for (String[] pc : preservedCases) {
                    assertBatchResultWithMetrics(compiler, ctx, pc[0], pc[1]);
                }
                TestUtils.assertEquals("correlated EXISTS (" + mode + ")", expectedCorrelated,
                        printBatch(compiler, ctx, correlatedExistsSql));
            }
        });
    }

    @Test
    public void testMultiPartitionSlicingSuppressionAndSinglePartitionParallelSlicing() throws Exception {
        setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_ROW_GROUP_SIZE, 1_000);
        setProperty(PropertyKey.CAIRO_PARQUET_PAGE_INDEX_MIN_SLICE_ROWS, 250);
        runParallel(4, (e, compiler, ctx) -> {
            // Table A: 10 daily Parquet partitions x 4 RGs/day = 40 RGs (>= 2 * 4 = 8 and >= 2 * 8 = 16).
            e.execute("""
                    CREATE TABLE mp_pq AS (
                        SELECT x,
                               (x % 100)::INT k,
                               ('payload_' || x)::VARCHAR v,
                               ('2024-01-01'::TIMESTAMP + ((x - 1) / 4_000) * 86_400_000_000L
                                   + ((x - 1) % 4_000) * 20_000_000L)::TIMESTAMP ts
                        FROM long_sequence(40_000)
                    ) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL""", ctx);
            e.execute("INSERT INTO mp_pq VALUES (99_999, 1, 'tail', '2024-01-11T00:00:00.000000Z')", ctx);
            e.execute("ALTER TABLE mp_pq CONVERT PARTITION TO PARQUET WHERE ts < '2024-01-11'", ctx);
            e.execute("ALTER TABLE mp_pq DROP PARTITION LIST '2024-01-11'", ctx);

            // Table B: 1 daily Parquet partition x 1 huge RG (8_000 rows, multi-page) -> MUST slice for parallel workers.
            setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_ROW_GROUP_SIZE, 100_000);
            setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_DATA_PAGE_SIZE, 4_096);
            e.execute("""
                    CREATE TABLE sp_pq AS (
                        SELECT x,
                               (x % 100)::INT k,
                               ('single_' || x)::VARCHAR v,
                               ('2024-01-01'::TIMESTAMP + x * 1_000_000L)::TIMESTAMP ts
                        FROM long_sequence(8_000)
                    ) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL""", ctx);
            e.execute("INSERT INTO sp_pq VALUES (99_999, 1, 'tail', '2024-01-02T00:00:00.000000Z')", ctx);
            e.execute("ALTER TABLE sp_pq CONVERT PARTITION TO PARQUET LIST '2024-01-01'", ctx);
            e.execute("ALTER TABLE sp_pq DROP PARTITION LIST '2024-01-02'", ctx);

            // 1. Direct ParquetFilterState.shouldSliceRowGroup unit verification across full, wide, narrow, and 1-RG tables.
            final ParquetMetaFileReader p0Meta = new ParquetMetaFileReader();
            try (TableReader mpReader = e.getReader("mp_pq")) {
                mpReader.openPartition(0);
                p0Meta.of(mpReader.getParquetMetadataAddr(0), mpReader.getParquetMetadataSize(0));
                Assert.assertTrue(p0Meta.resolveFooter(mpReader.getTxFile().getPartitionParquetFileSize(0)));
                Assert.assertEquals(4, p0Meta.getRowGroupCount());

                // Full scan with 8 workers (threshold = 16): 40 RGs >= 16 -> MUST NOT slice!
                Assert.assertFalse("40 RGs across 10 partitions must suppress slicing at 8 workers",
                        ParquetFilterState.shouldSliceRowGroup(p0Meta, mpReader, 0, null, false, 8));
                // High worker count (threshold = 64 > 40 RGs): MUST slice!
                Assert.assertTrue("40 RGs < 64 threshold must retain slicing",
                        ParquetFilterState.shouldSliceRowGroup(p0Meta, mpReader, 0, null, false, 32));

                // Wide interval covering all 10 days (40 RGs >= 16): MUST NOT slice!
                final LongList wideAll = new LongList();
                wideAll.add(1_704_067_200_000_000L); // 2024-01-01T00:00:00Z
                wideAll.add(1_704_931_199_999_999L); // 2024-01-10T23:59:59.999999Z
                Assert.assertFalse("wide 10-day interval (40 RGs >= 16) must suppress slicing",
                        ParquetFilterState.shouldSliceRowGroup(p0Meta, mpReader, 0, wideAll, true, 8));

                // Narrow interval covering only day 1 (4 RGs < 16): MUST slice!
                final LongList narrowOneDay = new LongList();
                narrowOneDay.add(1_704_067_200_000_000L); // 2024-01-01T00:00:00Z
                narrowOneDay.add(1_704_153_599_999_999L); // 2024-01-01T23:59:59.999999Z
                Assert.assertTrue("narrow 1-day interval (4 RGs < 16) must retain slicing",
                        ParquetFilterState.shouldSliceRowGroup(p0Meta, mpReader, 0, narrowOneDay, true, 8));

                // Narrow cross-boundary interval spanning two adjacent day boundaries only -> MUST slice!
                final LongList crossBoundary = new LongList();
                crossBoundary.add(1_704_150_000_000_000L); // 2024-01-01T23:00:00Z
                crossBoundary.add(1_704_157_200_000_000L); // 2024-01-02T01:00:00Z
                Assert.assertTrue("narrow cross-boundary interval must retain slicing",
                        ParquetFilterState.shouldSliceRowGroup(p0Meta, mpReader, 0, crossBoundary, true, 8));
            } finally {
                p0Meta.clear();
            }

            final ParquetMetaFileReader spMeta = new ParquetMetaFileReader();
            try (TableReader spReader = e.getReader("sp_pq")) {
                spReader.openPartition(0);
                spMeta.of(spReader.getParquetMetadataAddr(0), spReader.getParquetMetadataSize(0));
                Assert.assertTrue(spMeta.resolveFooter(spReader.getTxFile().getPartitionParquetFileSize(0)));
                Assert.assertEquals(1, spMeta.getRowGroupCount());
                Assert.assertTrue("1 partition x 1 huge RG must slice for 4 workers",
                        ParquetFilterState.shouldSliceRowGroup(spMeta, spReader, 0, null, false, 4));
                Assert.assertFalse("1 worker never slices",
                        ParquetFilterState.shouldSliceRowGroup(spMeta, spReader, 0, null, false, 1));
            } finally {
                spMeta.clear();
            }

            // 2. End-to-end execution across mmap, io, direct_io: verify both expected results and decode-window count!
            final String fullMpSql = "SELECT count(), sum(x) FROM mp_pq WHERE k < 50";
            final String wideIntervalSql = "SELECT count(), sum(x) FROM mp_pq WHERE ts >= '2024-01-01' AND ts < '2024-01-11' AND k < 50";
            final String narrowIntervalSql = "SELECT count(), sum(x) FROM mp_pq WHERE ts >= '2024-01-03' AND ts < '2024-01-04' AND k < 50";
            final String bwdSql = "SELECT x, v FROM mp_pq WHERE ts >= '2024-01-01' AND ts < '2024-01-10' ORDER BY ts DESC LIMIT 25";
            final String singleRgSql = "SELECT count(), sum(x) FROM sp_pq WHERE k < 50";

            final String expectedFullMp = "count\tsum\n20000\t399530000\n";
            final String expectedNarrow = "count\tsum\n2000\t19953000\n";
            final String expectedSingleRg = "count\tsum\n4000\t15906000\n";
            final StringSink expectedBwd = new StringSink();
            expectedBwd.put("x\tv\n");
            for (int x = 36_000; x > 36_000 - 25; x--) {
                expectedBwd.put(x).put("\tpayload_").put(x).put('\n');
            }

            for (String mode : READ_MODES) {
                setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_MODE, mode);
                final PlanAnalysis fullMetrics = assertBatchResultWithMetrics(compiler, ctx, fullMpSql, expectedFullMp);
                final PlanAnalysis wideMetrics = assertBatchResultWithMetrics(compiler, ctx, wideIntervalSql, expectedFullMp);
                assertBatchResultWithMetrics(compiler, ctx, narrowIntervalSql, expectedNarrow);
                assertBatchResultWithMetrics(compiler, ctx, bwdSql, expectedBwd);
                final PlanAnalysis singleMetrics = assertBatchResultWithMetrics(compiler, ctx, singleRgSql, expectedSingleRg);

                if (!"mmap".equals(mode)) {
                    final long fullMorsels = fullMetrics.getMetric(PlanAnalysis.Metric.MORSELS);
                    final long wideMorsels = wideMetrics.getMetric(PlanAnalysis.Metric.MORSELS);
                    final long singleMorsels = singleMetrics.getMetric(PlanAnalysis.Metric.MORSELS);
                    LOG.info().$("METRIC #3 slicing [mode=").$(mode)
                            .$(", mpFullMorsels=").$(fullMorsels)
                            .$(", mpWideIntervalMorsels=").$(wideMorsels)
                            .$(", sp1RgMorsels=").$(singleMorsels).I$();
                    // 40 RGs unsliced => exactly 40 morsels (not 160+ sub-RG slices!)
                    Assert.assertTrue("10x4 RG full scan must stay unsliced [mode=" + mode + ", morsels=" + fullMorsels + "]",
                            fullMorsels <= 45);
                    Assert.assertTrue("10x4 RG wide interval scan must stay unsliced [mode=" + mode + ", morsels=" + wideMorsels + "]",
                            wideMorsels <= 45);
                    // 1 RG of 8_000 rows with minSliceRows=250 & 4 workers => sliced into > 1 morsel!
                    Assert.assertTrue("1 huge RG must slice for 4 parallel workers [mode=" + mode + ", morsels=" + singleMorsels + "]",
                            singleMorsels > 1);
                }
            }

            // 3. Mixed native + Parquet partitions return exact expected results identically.
            e.execute("ALTER TABLE mp_pq CONVERT PARTITION TO NATIVE LIST '2024-01-02', '2024-01-05'", ctx);
            for (String mode : READ_MODES) {
                setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_MODE, mode);
                assertBatchResultWithMetrics(compiler, ctx, fullMpSql, expectedFullMp);
                assertBatchResultWithMetrics(compiler, ctx, wideIntervalSql, expectedFullMp);
                assertBatchResultWithMetrics(compiler, ctx, bwdSql, expectedBwd);
            }
        });
    }

    @Test
    public void testParquetLateFilterSplitTableAndReadParquet() throws Exception {
        setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_ROW_GROUP_SIZE, 2_000);
        setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_DATA_PAGE_SIZE, 8_192);
        runParallel(4, (e, compiler, ctx) -> {
            // Wide table with selective fixed-width columns (CounterID, UserID, Flag) and wide VARCHAR columns (URL, SearchPhrase).
            // Include CounterID = 10 (< 62) and 100..298 (> 62) in every row group so row-group min/max [10, 298] cannot prune
            // any row group, while CounterID = 62 only occurs in rows x <= 2_400; two-phase late filter skipping then skips
            // reading and decompressing URL across all non-matching row groups and pages.
            e.execute("""
                    CREATE TABLE pq_hits AS (
                        SELECT CASE WHEN x <= 2_400 AND x % 40 = 0 THEN 62
                                    WHEN x % 50 = 0 THEN 10
                                    ELSE (1_000 + x)::INT END CounterID,
                               x::LONG UserID,
                               (x % 4)::BYTE Flag,
                               CASE WHEN x % 25 = 0 THEN NULL
                                    WHEN x % 25 = 1 THEN ''
                                    WHEN x <= 2_400 AND x % 40 = 0 AND x % 3 = 0 THEN
                                        'https://www.google.com/search?q='
                                        || ((x * 2654435761L) % 999999937L)::VARCHAR || '/'
                                        || ((x * 2246822519L) % 999999893L)::VARCHAR || '/'
                                        || ((x * 3266489917L) % 999999797L)::VARCHAR || '/'
                                        || ((x * 668265263L) % 999999761L)::VARCHAR
                                    ELSE
                                        'https://example.org/item/'
                                        || ((x * 2654435761L) % 999999937L)::VARCHAR || '/'
                                        || ((x * 2246822519L) % 999999893L)::VARCHAR || '/'
                                        || ((x * 3266489917L) % 999999797L)::VARCHAR || '/'
                                        || ((x * 668265263L) % 999999761L)::VARCHAR || '/'
                                        || ((x * 374761393L) % 999999757L)::VARCHAR END::VARCHAR URL,
                               CASE WHEN x % 20 = 0 THEN NULL
                                    WHEN x % 20 = 1 THEN ''
                                    WHEN x % 17 = 0 THEN 'breaking news ' || rpad(x::VARCHAR, 80, 'n')
                                    ELSE 'other ' || rpad(x::VARCHAR, 80, 'p') END::VARCHAR SearchPhrase,
                               CAST(NULL AS VARCHAR) AllNullStr,
                               ('2024-01-01'::TIMESTAMP + ((x - 1) / 8_000) * 86_400_000_000L
                                   + ((x - 1) % 8_000) * 10_000_000L)::TIMESTAMP EventTime
                        FROM long_sequence(24_000)
                    ) TIMESTAMP(EventTime) PARTITION BY DAY BYPASS WAL""", ctx);
            final String pqFile = "pq_hits_late_split.parquet";
            writeCompressedParquet(e, "pq_hits", pqFile, 2_000, 8_192);
            e.execute("INSERT INTO pq_hits VALUES (1, 1, 1, 'tail', 'tail', NULL, '2024-01-04T00:00:00.000000Z')", ctx);
            e.execute("ALTER TABLE pq_hits CONVERT PARTITION TO PARQUET WHERE EventTime < '2024-01-04'", ctx);
            e.execute("ALTER TABLE pq_hits DROP PARTITION LIST '2024-01-04'", ctx);

            // Fallible predicate table: row id=1 has a valid decimal string; other rows have non-numeric text.
            e.execute("""
                    CREATE TABLE pq_fallible AS (
                        SELECT x::INT id,
                               CASE WHEN x = 1 THEN '1.00' ELSE 'not_a_decimal_' || x::VARCHAR END::VARCHAR bad_text,
                               ('2024-01-01'::TIMESTAMP + x * 1_000_000L)::TIMESTAMP ts
                        FROM long_sequence(1_000)
                    ) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL""", ctx);
            e.execute("INSERT INTO pq_fallible VALUES (9999, 'tail', '2024-01-02T00:00:00.000000Z')", ctx);
            e.execute("ALTER TABLE pq_fallible CONVERT PARTITION TO PARQUET LIST '2024-01-01'", ctx);
            e.execute("ALTER TABLE pq_fallible DROP PARTITION LIST '2024-01-02'", ctx);

            final String expectedCase1 = "count\tsum\n16\t19200\n";
            final String expectedCase3 = "count\tsum\n16\t19200\n";
            final String expectedCase4 = "count\tsum\n1\t1234\n";
            final String expectedStage1Count = "count\n16\n";
            final String expectedTopK10 = expectedPqHitsTopK10();
            final String expectedZeroSurv = "count\tsum\n0\tnull\n";

            final String[] sources = {"pq_hits", "read_parquet('" + pqFile + "', true)"};
            for (String mode : READ_MODES) {
                setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_MODE, mode);
                for (String src : sources) {
                    // writeCompressedParquet exports partition 0 (8_000 rows); pq_hits table holds all 3 partitions (24_000 rows).
                    final int maxX = src.startsWith("read_parquet") ? 8_000 : 24_000;
                    long case2Count = 0;
                    long case2Sum = 0;
                    long allSurvCount = 0;
                    long allSurvSum = 0;
                    for (long x = 1; x <= maxX; x++) {
                        final boolean urlIsNull = (x % 25 == 0);
                        if (!urlIsNull) {
                            allSurvCount++;
                            allSurvSum += x;
                        }
                        final boolean urlIsGoogle = !urlIsNull && x <= 2_400 && x % 40 == 0 && x % 3 == 0 && x % 25 != 1;
                        final boolean spIsNews = x % 20 != 0 && x % 20 != 1 && x % 17 == 0;
                        if (spIsNews && !urlIsGoogle) {
                            case2Count++;
                            case2Sum += x;
                        }
                    }
                    final String expectedCase2 = "count\tsum\n" + case2Count + '\t' + case2Sum + '\n';
                    final String expectedAllSurv = "count\tsum\n" + allSurvCount + '\t' + allSurvSum + '\n';
                    // Case 1: fixed-width ahead of wide VARCHAR LIKE (both written orders!)
                    final String case1Fwd = "SELECT count(), sum(UserID) FROM " + src + " WHERE CounterID = 62 AND URL LIKE '%google%'";
                    final String case1Rev = "SELECT count(), sum(UserID) FROM " + src + " WHERE URL LIKE '%google%' AND CounterID = 62";

                    // Verify EXPLAIN shows late materialization split in explicit IO modes
                    // (and dictionary filter on CounterID alone in mmap mode).
                    final String explain1 = explainBatch(compiler, ctx, case1Fwd);
                    final String explain1Rev = explainBatch(compiler, ctx, case1Rev);
                    if (!"mmap".equals(mode)) {
                        TestUtils.assertContains(explain1, "read after filter");
                        TestUtils.assertContains(explain1, "URL");
                        TestUtils.assertContains(explain1Rev, "read after filter");
                        TestUtils.assertContains(explain1Rev, "URL");
                    } else if (!src.startsWith("read_parquet")) {
                        TestUtils.assertContains(explain1, "dictionary filter: CounterID = 62");
                        TestUtils.assertContains(explain1Rev, "dictionary filter: CounterID = 62");
                    }

                    // A/B: late split ON vs OFF -> strictly fewer READ_BYTES and DECOMPRESSED_PAGES when ON!
                    // Clear FD/meta cache symmetrically before each arm so neither arm pays asymmetric cold page-index IO.
                    e.getIoFdCache().clear();
                    setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_LATE_MATERIALIZATION_ENABLED, "true");
                    final PlanAnalysis splitOn = assertBatchResultWithMetrics(compiler, ctx, case1Fwd, expectedCase1);
                    assertBatchResultWithMetrics(compiler, ctx, case1Rev, expectedCase1);

                    e.getIoFdCache().clear();
                    setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_LATE_MATERIALIZATION_ENABLED, "false");
                    final PlanAnalysis splitOff = assertBatchResultWithMetrics(compiler, ctx, case1Fwd, expectedCase1);
                    setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_LATE_MATERIALIZATION_ENABLED, "true");

                    final long onPages = splitOn.getMetric(PlanAnalysis.Metric.DECOMPRESSED_PAGES)
                            + splitOn.getMetric(PlanAnalysis.Metric.DICTIONARY_PAGES);
                    final long offPages = splitOff.getMetric(PlanAnalysis.Metric.DECOMPRESSED_PAGES)
                            + splitOff.getMetric(PlanAnalysis.Metric.DICTIONARY_PAGES);
                    final long onBytes = splitOn.getMetric(PlanAnalysis.Metric.READ_BYTES);
                    final long offBytes = splitOff.getMetric(PlanAnalysis.Metric.READ_BYTES);
                    LOG.info().$("METRIC #4 late filter split [mode=").$(mode)
                            .$(", src=").$(src.startsWith("read_parquet") ? "read_parquet" : "table")
                            .$(", onPages=").$(onPages).$(", offPages=").$(offPages)
                            .$(", onBytes=").$(onBytes).$(", offBytes=").$(offBytes).I$();
                    Assert.assertTrue(
                            "Parquet late filter split must reduce decompressed pages [mode=" + mode + ", src=" + src
                                    + ", on=" + onPages + ", off=" + offPages + "]",
                            onPages < offPages
                    );
                    if (!"mmap".equals(mode)) {
                        Assert.assertTrue(
                                "Parquet late filter split must reduce READ_BYTES [mode=" + mode + ", src=" + src
                                        + ", on=" + onBytes + ", off=" + offBytes + "]",
                                onBytes < offBytes
                        );
                    }

                    // Case 2: positive varlen ahead of negated NOT LIKE
                    assertBatchResultWithMetrics(compiler, ctx,
                            "SELECT count(), sum(UserID) FROM " + src + " WHERE SearchPhrase LIKE '%news%' AND URL NOT LIKE '%google%'",
                            expectedCase2);

                    // Case 3: aux-only SearchPhrase <> '' ahead of URL LIKE
                    assertBatchResultWithMetrics(compiler, ctx,
                            "SELECT count(), sum(UserID) FROM " + src + " WHERE SearchPhrase <> '' AND URL LIKE '%google%'",
                            expectedCase3);

                    // Case 4: wide fixed eq ahead of narrow Flag & range
                    assertBatchResultWithMetrics(compiler, ctx,
                            "SELECT count(), sum(UserID) FROM " + src + " WHERE UserID = 1234 AND Flag = 2 AND CounterID > 10",
                            expectedCase4);

                    // Dictionary filter + Stage-1 count() (Stage 1 column URL must stay in consumedColumns!)
                    assertBatchResultWithMetrics(compiler, ctx,
                            "SELECT count() FROM " + src + " WHERE CounterID = 62 AND URL LIKE '%google%'",
                            expectedStage1Count);

                    // Coexistence with Top-K earlyColumns
                    assertBatchResultWithMetrics(compiler, ctx,
                            "SELECT CounterID, UserID, URL, EventTime FROM " + src
                                    + " WHERE CounterID = 62 AND URL LIKE '%google%' ORDER BY EventTime LIMIT 10",
                            expectedTopK10);

                    // 0-row survival, 100%-row survival, and all-NULL VARCHAR column
                    assertBatchResultWithMetrics(compiler, ctx,
                            "SELECT count(), sum(UserID) FROM " + src + " WHERE CounterID = 999_999 AND URL LIKE '%google%'",
                            expectedZeroSurv);
                    assertBatchResultWithMetrics(compiler, ctx,
                            "SELECT count(), sum(UserID) FROM " + src + " WHERE CounterID >= 0 AND URL IS NOT NULL",
                            expectedAllSurv);
                    assertBatchResultWithMetrics(compiler, ctx,
                            "SELECT count() FROM " + src + " WHERE CounterID = 62 AND AllNullStr LIKE '%abc%'",
                            "count\n0\n");
                }

                // Fallibility order preservation:
                // 1) id = 1 BEFORE fallible cast -> filters out non-numeric rows first, succeeds with count = 1.
                assertBatchResultWithMetrics(compiler, ctx,
                        "SELECT count() FROM pq_fallible WHERE id = 1 AND bad_text::DECIMAL(4,2) = 1.00m",
                        "count\n1\n");

                // 2) fallible cast BEFORE id = 1 -> MUST NOT reorder id = 1 ahead of cast; must fail on invalid cast!
                final QueryEngine prev = ctx.getQueryEngine();
                ctx.setQueryEngine(QueryEngine.BATCH);
                try {
                    printBatch(compiler, ctx,
                            "SELECT count() FROM pq_fallible WHERE bad_text::DECIMAL(4,2) = 1.00m AND id = 1");
                    Assert.fail("expected cast error when fallible predicate precedes fixed predicate (" + mode + ")");
                } catch (CairoException | ImplicitCastException expected) {
                    // Expected fallibility preservation
                } finally {
                    ctx.setQueryEngine(prev);
                }
            }
        });
    }

    @Test
    public void testWarmParquetFdMetaAndPageIndexCache() throws Exception {
        // 1. Warm repeat multi-partition Parquet queries in io and direct_io:
        //    0 FD misses, 0 _pm metadata misses, and 0 FileReadPool submit locks on warm io pass!
        assertMemoryLeak(() -> {
            final TestWorkerPool workerPool = new TestWorkerPool("pq-warm-cache", 4, Metrics.DISABLED, WorkerPoolMode.FIBER_HOST);
            setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_MODE, "io");
            setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_WORKER_COUNT, 2);
            setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_ROW_GROUP_SIZE, 1_000);
            TestUtils.execute(workerPool, (e, compiler, ctx) -> {
                // Insert 5 full days plus a 6th-day tail partition so all 5 days can be converted to Parquet.
                e.execute("""
                        CREATE TABLE pq_warm AS (
                            SELECT x,
                                   (x % 50)::INT k,
                                   ('v_' || x)::VARCHAR v,
                                   ('2024-01-01'::TIMESTAMP + ((x - 1) / 2_000) * 86_400_000_000L
                                       + ((x - 1) % 2_000) * 40_000_000L)::TIMESTAMP ts
                            FROM long_sequence(10_000)
                        ) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL""", ctx);
                e.execute("INSERT INTO pq_warm VALUES (99_999, 1, 'tail', '2024-01-06T00:00:00.000000Z')", ctx);
                e.execute("ALTER TABLE pq_warm CONVERT PARTITION TO PARQUET WHERE ts < '2024-01-06'", ctx);
                e.execute("ALTER TABLE pq_warm DROP PARTITION LIST '2024-01-06'", ctx);

                final IoFdCache fdCache = e.getIoFdCache();
                final FileReadPool pool = e.getFileReadPool();
                final String fullSql = "SELECT count(), sum(x), max(v) FROM pq_warm";
                final String selectiveSql = "SELECT count(), sum(x), max(v) FROM pq_warm WHERE k = 7 AND v LIKE 'v_%'";
                final String expectedFull = "count\tsum\tmax\n10000\t50005000\tv_9999\n";
                final String expectedSel = "count\tsum\tmax\n200\t996400\tv_9957\n";

                for (String mode : new String[]{"io", "direct_io"}) {
                    setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_MODE, mode);
                    fdCache.clear();

                    // Cold pass: populates FD cache + CachedParquetMeta + shared Arc<FilePageIndex>.
                    final long locksBeforeCold = pool.getSubmitLockCount();
                    TestUtils.assertEquals(expectedFull, printBatch(compiler, ctx, fullSql));
                    TestUtils.assertEquals(expectedSel, printBatch(compiler, ctx, selectiveSql));
                    final long coldLocks = pool.getSubmitLockCount() - locksBeforeCold;
                    if (!Os.isWindows()) {
                        Assert.assertEquals("expected 5 cached Parquet FDs (" + mode + ")", 5, fdCache.getSize());
                        Assert.assertEquals("expected 5 cached Parquet _pm entries (" + mode + ")", 5, fdCache.getParquetMetaSize());
                        Assert.assertTrue("expected cached _pm bytes > 0 (" + mode + ")", fdCache.getParquetMetaBytes() > 0);
                    }

                    // Warm pass: ZERO FD misses, ZERO _pm metadata misses; on buffered io with NowaitReader -> ZERO submit locks!
                    final boolean isBufferedIo = "io".equals(mode);
                    if (isBufferedIo && !Os.isLinux()) {
                        pool.setNowaitReaderForTesting(Files::read);
                    }
                    try {
                        final long fdHitsBefore = fdCache.getHits();
                        final long fdMissesBefore = fdCache.getMisses();
                        final long metaHitsBefore = fdCache.getParquetMetaHits();
                        final long metaMissesBefore = fdCache.getParquetMetaMisses();
                        final long locksBeforeWarm = pool.getSubmitLockCount();

                        for (int iter = 0; iter < 3; iter++) {
                            TestUtils.assertEquals(expectedFull, printBatch(compiler, ctx, fullSql));
                            TestUtils.assertEquals(expectedSel, printBatch(compiler, ctx, selectiveSql));
                        }

                        final long warmLocks = pool.getSubmitLockCount() - locksBeforeWarm;
                        final long fdHitsDelta = fdCache.getHits() - fdHitsBefore;
                        final long metaHitsDelta = fdCache.getParquetMetaHits() - metaHitsBefore;
                        LOG.info().$("METRIC #8 warm Parquet cache [mode=").$(mode)
                                .$(", coldSubmitLocks=").$(coldLocks)
                                .$(", warmSubmitLocks=").$(warmLocks)
                                .$(", fdHits=").$(fdHitsDelta)
                                .$(", metaHits=").$(metaHitsDelta)
                                .$(", metaBytes=").$(fdCache.getParquetMetaBytes()).I$();
                        if (!Os.isWindows()) {
                            Assert.assertEquals("warm Parquet queries must incur 0 FD misses (" + mode + ")", fdMissesBefore, fdCache.getMisses());
                            Assert.assertEquals("warm Parquet queries must incur 0 _pm misses (" + mode + ")", metaMissesBefore, fdCache.getParquetMetaMisses());
                            Assert.assertTrue("warm Parquet queries must hit FD cache (" + mode + ")", fdHitsDelta >= 30);
                            Assert.assertTrue("warm Parquet queries must hit _pm cache (" + mode + ")", metaHitsDelta >= 30);
                            if (isBufferedIo) {
                                Assert.assertEquals("warm buffered io Parquet queries must incur 0 FileReadPool submit locks", 0L, warmLocks);
                            }
                        }
                    } finally {
                        if (isBufferedIo && !Os.isLinux()) {
                            pool.setNowaitReaderForTesting(null);
                        }
                    }
                }

                // 2. Concurrent multi-thread queries sharing CachedParquetMeta + Arc<FilePageIndex>
                //    alongside periodic releaseInactive() -> zero errors, exact results, zero leaks.
                setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_MODE, "io");
                final int threadCount = 6;
                final CountDownLatch start = new CountDownLatch(1);
                final CountDownLatch done = new CountDownLatch(threadCount);
                final AtomicReference<Throwable> concErr = new AtomicReference<>();
                final ObjList<Thread> threads = new ObjList<>(threadCount);
                for (int t = 0; t < threadCount; t++) {
                    final int tid = t;
                    final Thread worker = new Thread(() -> {
                        try (SqlCompiler localCompiler = e.getSqlCompiler();
                             SqlExecutionContextImpl localCtx = new SqlExecutionContextImpl(e, 1)
                                     .with(ctx.getSecurityContext())) {
                            Assert.assertTrue(start.await(10, TimeUnit.SECONDS));
                            for (int i = 0; i < 15; i++) {
                                final String sql = ((tid + i) & 1) == 0 ? fullSql : selectiveSql;
                                final String expected = ((tid + i) & 1) == 0 ? expectedFull : expectedSel;
                                TestUtils.assertEquals(expected, printBatch(localCompiler, localCtx, sql));
                                if (tid == 0 && (i % 5) == 0) {
                                    e.getIoFdCache().releaseInactive();
                                }
                            }
                        } catch (Throwable th) {
                            concErr.compareAndSet(null, th);
                        } finally {
                            Path.clearThreadLocals();
                            done.countDown();
                        }
                    }, "pq-meta-conc-" + tid);
                    threads.add(worker);
                    worker.start();
                }
                start.countDown();
                Assert.assertTrue("concurrent Parquet cache readers timed out", done.await(60, TimeUnit.SECONDS));
                for (int t = 0; t < threadCount; t++) {
                    threads.getQuick(t).join(5_000);
                }
                if (concErr.get() != null) {
                    throw new AssertionError("concurrent Parquet cache reader failed", concErr.get());
                }

                // 3. Tight per-query memory limit OOM resilience: no leaks, subsequent query remains healthy.
                setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 16L << 10);
                try {
                    printBatch(compiler, ctx, selectiveSql);
                } catch (CairoException expected) {
                    // Tight query memory limit may reject the scan cleanly
                } finally {
                    setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 0);
                }
                TestUtils.assertEquals(expectedSel, printBatch(compiler, ctx, selectiveSql));

                e.execute("DROP TABLE pq_warm", ctx);
            }, configuration, LOG);
        });

        // 4. Full Parquet DDL/DML staleness matrix across BOTH BYPASS WAL and WAL tables!
        for (boolean isWal : new boolean[]{false, true}) {
            final String walClause = isWal ? "WAL" : "BYPASS WAL";
            final String tbl = isWal ? "pq_stale_wal" : "pq_stale_nowal";
            setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_MODE, "io");
            setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_WORKER_COUNT, 2);
            assertMemoryLeak(() -> {
                final QueryEngine prev = sqlExecutionContext.getQueryEngine();
                sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
                try (SqlCompiler compiler = engine.getSqlCompiler()) {
                    execute("CREATE TABLE " + tbl + " (x LONG, v VARCHAR, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY " + walClause);
                    execute("INSERT INTO " + tbl + " SELECT x, 'v1_' || x, ('2024-01-01'::TIMESTAMP + ((x - 1) / 200) * 86_400_000_000L + ((x - 1) % 200) * 1_000_000L)::TIMESTAMP FROM long_sequence(600)");
                    drainWalIfNeeded(isWal);
                    execute("ALTER TABLE " + tbl + " CONVERT PARTITION TO PARQUET LIST '2024-01-01', '2024-01-02', '2024-01-03'");
                    drainWalIfNeeded(isWal);

                    // Populate cache and verify warm hit.
                    assertBatchResultWithMetrics(compiler, sqlExecutionContext, "SELECT count(), sum(x), max(v) FROM " + tbl, "count\tsum\tmax\n600\t180300\tv1_99\n");
                    assertBatchResultWithMetrics(compiler, sqlExecutionContext, "SELECT count(), sum(x), max(v) FROM " + tbl, "count\tsum\tmax\n600\t180300\tv1_99\n");
                    if (!Os.isWindows()) {
                        Assert.assertTrue("expected Parquet meta cache hits", engine.getIoFdCache().getParquetMetaHits() > 0);
                    }

                    // O3 INSERT into existing Parquet partition (rewrites Parquet partition) -> must see new row!
                    execute("INSERT INTO " + tbl + " VALUES (77_777, 'o3_pq_row', '2024-01-02T00:00:00.500000Z')");
                    drainWalIfNeeded(isWal);
                    assertBatchResultWithMetrics(compiler, sqlExecutionContext, "SELECT count(), sum(x), max(v) FROM " + tbl, "count\tsum\tmax\n601\t258077\tv1_99\n");

                    // ALTER TABLE ADD COLUMN + insert + convert new partition to Parquet
                    execute("ALTER TABLE " + tbl + " ADD COLUMN extra DOUBLE");
                    execute("INSERT INTO " + tbl + " VALUES (88_888, 'with_extra', '2024-01-04T00:00:00.000000Z', 12.5)");
                    drainWalIfNeeded(isWal);
                    execute("ALTER TABLE " + tbl + " CONVERT PARTITION TO PARQUET LIST '2024-01-04'");
                    drainWalIfNeeded(isWal);
                    assertBatchResultWithMetrics(compiler, sqlExecutionContext, "SELECT count(), sum(x), sum(extra), max(v) FROM " + tbl, "count\tsum\tsum1\tmax\n602\t346965\t12.5\twith_extra\n");

                    // ALTER TABLE DROP COLUMN
                    execute("ALTER TABLE " + tbl + " DROP COLUMN extra");
                    drainWalIfNeeded(isWal);
                    assertBatchResultWithMetrics(compiler, sqlExecutionContext, "SELECT count(), sum(x), max(v) FROM " + tbl, "count\tsum\tmax\n602\t346965\twith_extra\n");

                    // CONVERT PARTITION TO NATIVE and back TO PARQUET
                    execute("ALTER TABLE " + tbl + " CONVERT PARTITION TO NATIVE LIST '2024-01-01'");
                    drainWalIfNeeded(isWal);
                    assertBatchResultWithMetrics(compiler, sqlExecutionContext, "SELECT count(), sum(x), max(v) FROM " + tbl, "count\tsum\tmax\n602\t346965\twith_extra\n");
                    execute("ALTER TABLE " + tbl + " CONVERT PARTITION TO PARQUET LIST '2024-01-01'");
                    drainWalIfNeeded(isWal);
                    assertBatchResultWithMetrics(compiler, sqlExecutionContext, "SELECT count(), sum(x), max(v) FROM " + tbl, "count\tsum\tmax\n602\t346965\twith_extra\n");

                    // DROP PARTITION + re-insert into exact same day + convert to Parquet
                    execute("ALTER TABLE " + tbl + " DROP PARTITION LIST '2024-01-02'");
                    drainWalIfNeeded(isWal);
                    assertBatchResultWithMetrics(compiler, sqlExecutionContext, "SELECT count(), sum(x), max(v) FROM " + tbl, "count\tsum\tmax\n401\t209088\twith_extra\n");
                    execute("INSERT INTO " + tbl + " SELECT x + 50_000, 'reborn_' || x, ('2024-01-02'::TIMESTAMP + x * 1_000_000L)::TIMESTAMP FROM long_sequence(50)");
                    drainWalIfNeeded(isWal);
                    execute("ALTER TABLE " + tbl + " CONVERT PARTITION TO PARQUET LIST '2024-01-02'");
                    drainWalIfNeeded(isWal);
                    assertBatchResultWithMetrics(compiler, sqlExecutionContext, "SELECT count(), sum(x), max(v) FROM " + tbl, "count\tsum\tmax\n451\t2710363\twith_extra\n");

                    // TRUNCATE TABLE + re-insert + convert to Parquet
                    execute("TRUNCATE TABLE " + tbl);
                    drainWalIfNeeded(isWal);
                    assertBatchResultWithMetrics(compiler, sqlExecutionContext, "SELECT count(), sum(x) FROM " + tbl, "count\tsum\n0\tnull\n");
                    execute("INSERT INTO " + tbl + " SELECT x * 9, 'after_trunc_' || x, ('2024-01-01'::TIMESTAMP + x * 1_000_000L)::TIMESTAMP FROM long_sequence(40)");
                    drainWalIfNeeded(isWal);
                    execute("ALTER TABLE " + tbl + " CONVERT PARTITION TO PARQUET LIST '2024-01-01'");
                    drainWalIfNeeded(isWal);
                    assertBatchResultWithMetrics(compiler, sqlExecutionContext, "SELECT count(), sum(x), max(v) FROM " + tbl, "count\tsum\tmax\n40\t7380\tafter_trunc_9\n");

                    // DROP TABLE + recreate with same name and different schema/data + convert to Parquet
                    execute("DROP TABLE " + tbl);
                    drainWalIfNeeded(isWal);
                    execute("CREATE TABLE " + tbl + " (x DOUBLE, v VARCHAR, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY " + walClause);
                    execute("INSERT INTO " + tbl + " SELECT x * 0.5, 'recreated_' || x, ('2024-01-01'::TIMESTAMP + x * 1_000_000L)::TIMESTAMP FROM long_sequence(30)");
                    drainWalIfNeeded(isWal);
                    execute("ALTER TABLE " + tbl + " CONVERT PARTITION TO PARQUET LIST '2024-01-01'");
                    drainWalIfNeeded(isWal);
                    assertBatchResultWithMetrics(compiler, sqlExecutionContext, "SELECT count(), sum(x), max(v) FROM " + tbl, "count\tsum\tmax\n30\t232.5\trecreated_9\n");

                    execute("DROP TABLE " + tbl);
                    drainWalIfNeeded(isWal);
                } finally {
                    sqlExecutionContext.setQueryEngine(prev);
                }
            });
        }
    }

    private static PlanAnalysis assertBatchResultWithMetrics(
            SqlCompiler compiler,
            SqlExecutionContext context,
            String sql,
            CharSequence expected
    ) throws Exception {
        final StringSink batchOut1 = new StringSink();
        final StringSink batchOut2 = new StringSink();
        final QueryEngine prev = context.getQueryEngine();
        try {
            context.setQueryEngine(QueryEngine.BATCH);
            final PlanAnalysis metrics;
            try (RecordCursorFactory factory = compiler.compile(sql, context).getRecordCursorFactory()) {
                try (BatchMetrics batchMetrics = BatchMetrics.open()) {
                    printCursor(factory, context, batchOut1);
                    metrics = batchMetrics.metrics();
                }
                // Re-execute the same compiled factory to verify renew() and cached-state resets.
                printCursor(factory, context, batchOut2);
            }
            TestUtils.assertEquals(sql + " (run 1)", expected, batchOut1);
            TestUtils.assertEquals(sql + " (run 2)", expected, batchOut2);
            return metrics;
        } finally {
            context.setQueryEngine(prev);
        }
    }

    private static String expectedCounterIds0To49() {
        final StringSink sink = new StringSink();
        sink.put("CounterID\n");
        for (int i = 0; i < 50; i++) {
            sink.put(i).put('\n');
        }
        return sink.toString();
    }

    private static String expectedHitsTsLatestOn() {
        final StringSink sink = new StringSink();
        sink.put("CounterID\tUserID\n");
        for (int cid = 0; cid < 50; cid++) {
            final long x = cid == 0 ? 20_000L : 19_950L + cid;
            sink.put(cid).put('\t').put(x * 7L).put('\n');
        }
        return sink.toString();
    }

    private static String expectedHitsTsRangeAsc20() throws Exception {
        final long base = MicrosFormatUtils.parseTimestamp("2024-01-01T00:00:00.000000Z");
        final StringSink sink = new StringSink();
        sink.put("EventTime\tUserID\n");
        // 2024-01-02T01:00:00 starts at x = 4001 + 180 = 4181
        for (int i = 0; i < 20; i++) {
            final long x = 4_181L + i;
            final long ts = base + 86_400_000_000L + (180L + i) * 20_000_000L;
            MicrosFormatUtils.appendDateTimeUSec(sink, ts);
            sink.put('\t').put(x * 7L).put('\n');
        }
        return sink.toString();
    }

    private static String expectedHitsTsSampleBy6h() throws Exception {
        final long base = MicrosFormatUtils.parseTimestamp("2024-01-01T00:00:00.000000Z");
        final long sixHours = 6L * 3_600_000_000L;
        final TreeMap<Long, long[]> buckets = new TreeMap<>();
        for (int x = 4_001; x <= 20_000; x++) {
            final long ts = base + ((x - 1) / 4_000L) * 86_400_000_000L + ((x - 1) % 4_000L) * 20_000_000L;
            final long bucket = (ts / sixHours) * sixHours;
            final long[] acc = buckets.computeIfAbsent(bucket, _ -> new long[2]);
            acc[0]++;
            acc[1] += x * 7L;
        }
        final StringSink sink = new StringSink();
        sink.put("EventTime\tcount\tsum\n");
        for (var e : buckets.entrySet()) {
            MicrosFormatUtils.appendDateTimeUSec(sink, e.getKey());
            sink.put('\t').put(e.getValue()[0]).put('\t').put(e.getValue()[1]).put('\n');
        }
        return sink.toString();
    }

    private static String expectedHitsTsUserIdDesc20() {
        final StringSink sink = new StringSink();
        sink.put("UserID\n");
        for (long x = 16_000; x > 16_000 - 20; x--) {
            sink.put(x * 7L).put('\n');
        }
        return sink.toString();
    }

    private static String expectedHorizonRows() throws Exception {
        final long jan2 = MicrosFormatUtils.parseTimestamp("2024-01-02T00:00:00.000000Z");
        final StringSink sink = new StringSink();
        sink.put("EventTime\tCounterID\tUserID\toffset\tPrice\n");
        // 9 rows in [2024-01-02T00:00:00, 00:03:00): x = 4001..4009; only x=4001 (CounterID=1) matches q_x=401 (Price=601.5).
        for (int i = 0; i < 9; i++) {
            final long x = 4_001L + i;
            final long ts = jan2 + i * 20_000_000L;
            final int cid = (int) (x % 50);
            for (long offset : new long[]{0L, 30_000_000L}) {
                MicrosFormatUtils.appendDateTimeUSec(sink, ts);
                sink.put('\t').put(cid).put('\t').put(x * 7L).put('\t').put(offset).put('\t');
                if (x == 4_001L) {
                    sink.put(601.5);
                } else {
                    sink.put("null");
                }
                sink.put('\n');
            }
        }
        return sink.toString();
    }

    private static String expectedPqHitsTopK10() throws Exception {
        final long base = MicrosFormatUtils.parseTimestamp("2024-01-01T00:00:00.000000Z");
        final StringSink sink = new StringSink();
        sink.put("CounterID\tUserID\tURL\tEventTime\n");
        int emitted = 0;
        for (long x = 1; x <= 2_400 && emitted < 10; x++) {
            if (x % 40 == 0 && x % 3 == 0 && x % 25 != 0 && x % 25 != 1) {
                final String url = "https://www.google.com/search?q="
                        + ((x * 2_654_435_761L) % 999_999_937L) + '/'
                        + ((x * 2_246_822_519L) % 999_999_893L) + '/'
                        + ((x * 3_266_489_917L) % 999_999_797L) + '/'
                        + ((x * 668_265_263L) % 999_999_761L);
                final long et = base + ((x - 1) / 8_000L) * 86_400_000_000L + ((x - 1) % 8_000L) * 10_000_000L;
                sink.put(62).put('\t').put(x).put('\t').put(url).put('\t');
                MicrosFormatUtils.appendDateTimeUSec(sink, et);
                sink.put('\n');
                emitted++;
            }
        }
        return sink.toString();
    }

    private static void assertScanHasColumn(
            SqlCompilerImpl compiler,
            SqlExecutionContext context,
            String sql,
            String columnName,
            boolean isExpected
    ) throws Exception {
        final QueryEngine prev = context.getQueryEngine();
        context.setQueryEngine(QueryEngine.BATCH);
        try (RecordCursorFactory ignored = compiler.compile(sql, context).getRecordCursorFactory()) {
            final ScanPlan scan = findFirstScan(compiler.getPlanForTesting());
            Assert.assertNotNull("expected ScanPlan for: " + sql, scan);
            final boolean isPresent = scan.getOutput().getColumnIndexQuiet(columnName) >= 0;
            Assert.assertEquals("ScanPlan column presence mismatch for " + columnName + " in: " + sql, isExpected, isPresent);
        } finally {
            context.setQueryEngine(prev);
        }
    }

    private static @Nullable ScanPlan findFirstScan(@Nullable LogicalPlan plan) {
        if (plan == null) {
            return null;
        }
        if (plan instanceof ScanPlan scan) {
            return scan;
        }
        for (int i = 0, n = plan.inputCount(); i < n; i++) {
            final ScanPlan found = findFirstScan(plan.inputAt(i));
            if (found != null) {
                return found;
            }
        }
        return null;
    }

    private static void printCursor(RecordCursorFactory factory, SqlExecutionContext context, StringSink sink) throws Exception {
        sink.clear();
        try (RecordCursor cursor = factory.getCursor(context)) {
            CursorPrinter.println(factory.getMetadata(), sink);
            while (cursor.hasNext()) {
                CursorPrinter.println(cursor.getRecord(), factory.getMetadata(), sink);
            }
        }
    }

    private static StringSink printBatch(
            SqlCompiler compiler,
            SqlExecutionContext context,
            String sql
    ) throws Exception {
        final StringSink sink = new StringSink();
        final QueryEngine prev = context.getQueryEngine();
        context.setQueryEngine(QueryEngine.BATCH);
        try (RecordCursorFactory factory = compiler.compile(sql, context).getRecordCursorFactory()) {
            printCursor(factory, context, sink);
            return sink;
        } finally {
            context.setQueryEngine(prev);
        }
    }

    private void drainWalIfNeeded(boolean isWal) {
        if (isWal) {
            drainWalQueue();
        }
    }
}
