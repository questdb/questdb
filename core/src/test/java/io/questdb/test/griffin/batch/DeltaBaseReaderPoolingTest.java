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
import io.questdb.cairo.CairoConfigurationWrapper;
import io.questdb.cairo.CairoEngine;
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.PartitionBy;
import io.questdb.cairo.TableReader;
import io.questdb.cairo.TableToken;
import io.questdb.cairo.TableWriter;
import io.questdb.cairo.sql.PartitionFrameDecoder;
import io.questdb.cairo.sql.PartitionFrameSource;
import io.questdb.cairo.sql.PartitionFrameStateFactory;
import io.questdb.griffin.QueryEngine;
import io.questdb.mp.WorkerPoolMode;
import io.questdb.std.MemoryTracker;
import io.questdb.std.MemoryTrackerWorkload;
import io.questdb.std.ObjList;
import io.questdb.std.datetime.microtime.MicrosFormatUtils;
import io.questdb.std.str.StringSink;
import io.questdb.test.AbstractCairoTest;
import io.questdb.test.cairo.sql.TestDeltaHarness;
import io.questdb.test.mp.TestWorkerPool;
import io.questdb.test.tools.TestUtils;
import org.junit.Assert;
import org.junit.Test;

import java.nio.file.Path;

/**
 * Targeted regression tests for Stream S1.4 ({@code DeltaBaseReader} and {@code IoDeltaMorselSource}
 * pooling, Native/Parquet switching, column-top fallback, recycled {@code NativeWindowOwner} OOM
 * safety, and deferred cross-thread {@code SubframeLease}/{@code WindowPin} teardown under a bounded
 * {@link MemoryTracker}).
 */
public class DeltaBaseReaderPoolingTest extends AbstractCairoTest {
    private static final long DAY1_TS = MicrosFormatUtils.parseTimestamp("2024-01-01T00:00:00.000000Z");
    private static final long DAY2_TS = MicrosFormatUtils.parseTimestamp("2024-01-02T00:00:00.000000Z");
    private static final long DAY3_TS = MicrosFormatUtils.parseTimestamp("2024-01-03T00:00:00.000000Z");

    @Test
    public void testDeferredCrossThreadReleaseAfterSourceReleaseAndCloseUnderMemoryLimit() throws Exception {
        runDeferredCrossThreadReleaseTest("delta_s14_deferred", "s14_def_run.bin", null);
    }

    @Test
    public void testDeferredReleaseWithPrimaryFailureAfterSourceClose() throws Exception {
        runDeferredCrossThreadReleaseTest(
                "delta_s14_def_fail",
                "s14_def_fail_run.bin",
                new IllegalStateException("primary-failure")
        );
    }

    private void runDeferredCrossThreadReleaseTest(
            String table,
            String runFileName,
            Throwable primaryFailure
    ) throws Exception {
        assertMemoryLeak(() -> {
            setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_MODE, "io");
            setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_WORKER_COUNT, 0);
            setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 4L << 20);

            final TestDeltaHarness harness = new TestDeltaHarness()
                    .setExplicitIo(true)
                    .setPreinstalledExtentsRequired(true);
            final CairoConfiguration wrappedCfg = wrapWithHarness(harness, table);
            final TestWorkerPool pool = new TestWorkerPool("delta-s14-def", 1, Metrics.DISABLED, WorkerPoolMode.FIBER_HOST);
            engine.closeNameRegistry();
            try {
                TestUtils.execute(pool, (deltaEng, compiler, ctx) -> {
                    deltaEng.execute("CREATE TABLE " + table + " (k LONG, v LONG, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY", ctx);
                    deltaEng.execute("INSERT INTO " + table + " SELECT x, x * 10, timestamp_sequence('2024-01-01T00:00:00', 10_000_000) FROM long_sequence(120)", ctx);

                    final TableToken token = deltaEng.verifyTableName(table);
                    final long baseNameTxn;
                    final long colVer;
                    final int[] colIds = new int[3];
                    final int[] colTypes = new int[3];
                    try (TableReader r = deltaEng.getReader(token)) {
                        Assert.assertEquals(120, r.openPartition(0));
                        baseNameTxn = r.getTxFile().getPartitionNameTxn(0);
                        colVer = r.getColumnVersionReader().getVersion();
                        for (int c = 0; c < 3; c++) {
                            colIds[c] = r.getMetadata().getOriginalWriterIndex(c);
                            colTypes[c] = r.getMetadata().getColumnType(c);
                        }
                    }
                    // Register a materialized window with a Run extent so Phase 1 exercises DeltaExtentReads + WindowPin + SubframeLease.
                    final Path runPath = Path.of(wrappedCfg.getDbRoot(), token.getDirName(), runFileName);
                    final TestDeltaHarness.RunFileSpec runSpec = TestDeltaHarness.writeRunFile(
                            runPath,
                            0,
                            4,
                            colIds,
                            colTypes,
                            new byte[][]{
                                    TestDeltaHarness.packLongColumn(new long[]{901L, 902L, 903L, 904L}),
                                    TestDeltaHarness.packLongColumn(new long[]{9010L, 9020L, 9030L, 9040L}),
                                    TestDeltaHarness.packLongColumn(new long[]{
                                            DAY1_TS + 5_000_000L, DAY1_TS + 15_000_000L,
                                            DAY1_TS + 25_000_000L, DAY1_TS + 35_000_000L
                                    })
                            }
                    );
                    final ObjList<TestDeltaHarness.RunFileSpec> runs = new ObjList<>();
                    runs.add(runSpec);
                    final ObjList<TestDeltaHarness.WindowSpec> windows = new ObjList<>();
                    windows.add(new TestDeltaHarness.WindowSpec(0L, 120L, false, false, runs));
                    harness.registerPartition(new TestDeltaHarness.PartitionSpec(
                            DAY1_TS, PartitionBy.DAY, ColumnType.TIMESTAMP, colIds[2],
                            PartitionFrameSource.NATIVE, baseNameTxn, colVer, 0, 120L, 64, new int[0], new int[0], windows
                    ));
                    markDeltaPartition(deltaEng, table, 0, DAY1_TS);

                    try (MemoryTracker tracker = deltaEng.getMemoryTrackerProvider().acquire(ctx.getSecurityContext(), 0, MemoryTrackerWorkload.QUERY);
                         TableReader reader = deltaEng.getReader(token)) {
                        ctx.setMemoryTracker(tracker);
                        try {
                            BatchOperatorWhiteBoxVerifiers.verifyDeltaMorselSourceDeferredCrossThreadRelease(
                                    ctx,
                                    reader,
                                    TestUtils.tableDescriptor(reader.getMetadata()),
                                    primaryFailure
                            );
                        } finally {
                            ctx.setMemoryTracker(null);
                        }
                        Assert.assertEquals(0L, tracker.getUsed());
                    }
                }, wrappedCfg, LOG);
            } finally {
                setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 0);
                engine.reloadTableNames();
            }
            harness.assertNoLeaks();
        });
    }

    @Test
    public void testMultiWindowPoolReuseNativeParquetAndColumnTopFallback() throws Exception {
        assertMemoryLeak(() -> {
            setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_MODE, "io");
            setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_WORKER_COUNT, 1);

            final String table = "delta_s14_reuse";
            final String refTable = "delta_s14_reuse_ref";
            final TestDeltaHarness harness = new TestDeltaHarness()
                    .setExplicitIo(true)
                    .setPreinstalledExtentsRequired(true);
            final CairoConfiguration wrappedCfg = wrapWithHarness(harness, table);
            final TestWorkerPool pool = new TestWorkerPool("delta-s14-reuse", 1, Metrics.DISABLED, WorkerPoolMode.FIBER_HOST);
            engine.closeNameRegistry();
            try {
                TestUtils.execute(pool, (deltaEng, compiler, ctx) -> {
                    deltaEng.getBatchTestHooks().setSmallDataShared(true);
                    deltaEng.execute("CREATE TABLE " + table + " (k LONG, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY", ctx);
                    deltaEng.execute("CREATE TABLE " + refTable + " (k LONG, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY", ctx);

                    // Day 1 (Native) first 100 rows before adding column v -> creates a column top strictly inside Day 1!
                    deltaEng.execute("INSERT INTO " + table + " SELECT x, timestamp_sequence('2024-01-01T00:00:00', 10_000_000) FROM long_sequence(100)", ctx);
                    deltaEng.execute("INSERT INTO " + refTable + " SELECT x, timestamp_sequence('2024-01-01T00:00:00', 10_000_000) FROM long_sequence(100)", ctx);

                    deltaEng.execute("ALTER TABLE " + table + " ADD COLUMN v VARCHAR", ctx);
                    deltaEng.execute("ALTER TABLE " + refTable + " ADD COLUMN v VARCHAR", ctx);

                    // Day 1 remaining 300 rows (with non-null v -> column top = 100 inside Day 1).
                    deltaEng.execute("INSERT INTO " + table + " SELECT x + 100, timestamp_sequence('2024-01-01T01:00:00', 10_000_000), rpad('d1_' || x, 64, 'a') FROM long_sequence(300)", ctx);
                    deltaEng.execute("INSERT INTO " + refTable + " SELECT x + 100, timestamp_sequence('2024-01-01T01:00:00', 10_000_000), rpad('d1_' || x, 64, 'a') FROM long_sequence(300)", ctx);

                    // Day 2 (Parquet) 400 rows.
                    deltaEng.execute("INSERT INTO " + table + " SELECT x + 1_000, timestamp_sequence('2024-01-02T00:00:00', 10_000_000), rpad('d2_' || x, 64, 'b') FROM long_sequence(400)", ctx);
                    deltaEng.execute("INSERT INTO " + refTable + " SELECT x + 1_000, timestamp_sequence('2024-01-02T00:00:00', 10_000_000), rpad('d2_' || x, 64, 'b') FROM long_sequence(400)", ctx);

                    // Day 3 (Native, no mid-window top) 400 rows.
                    deltaEng.execute("INSERT INTO " + table + " SELECT x + 2_000, timestamp_sequence('2024-01-03T00:00:00', 10_000_000), rpad('d3_' || x, 64, 'c') FROM long_sequence(400)", ctx);
                    deltaEng.execute("INSERT INTO " + refTable + " SELECT x + 2_000, timestamp_sequence('2024-01-03T00:00:00', 10_000_000), rpad('d3_' || x, 64, 'c') FROM long_sequence(400)", ctx);

                    // Convert Day 2 to Parquet so DeltaBaseReader pools cycle Native -> Parquet -> Native!
                    deltaEng.execute("ALTER TABLE " + table + " CONVERT PARTITION TO PARQUET LIST '2024-01-02'", ctx);

                    final TableToken token = deltaEng.verifyTableName(table);
                    final long[] txns = new long[3];
                    final long colVer;
                    final int tsColId;
                    try (TableReader r = deltaEng.getReader(token)) {
                        for (int p = 0; p < 3; p++) {
                            Assert.assertEquals(400, r.openPartition(p));
                            txns[p] = r.getTxFile().getPartitionNameTxn(p);
                        }
                        colVer = r.getColumnVersionReader().getVersion();
                        tsColId = r.getMetadata().getOriginalWriterIndex(1);
                    }

                    // Partition 0 (Day 1, Native): window 0 spans [0, 150) so column top 100 lies strictly inside (0, 150),
                    // triggering selected -> contiguous fallback, followed by 5 windows of 50 rows.
                    final ObjList<TestDeltaHarness.WindowSpec> day1Wins = new ObjList<>();
                    day1Wins.add(new TestDeltaHarness.WindowSpec(0L, 150L, false, false, new ObjList<>()));
                    for (int w = 0; w < 5; w++) {
                        day1Wins.add(new TestDeltaHarness.WindowSpec(150L + w * 50L, 50L, false, false, new ObjList<>()));
                    }
                    harness.registerPartition(new TestDeltaHarness.PartitionSpec(
                            DAY1_TS, PartitionBy.DAY, ColumnType.TIMESTAMP, tsColId,
                            PartitionFrameSource.NATIVE, txns[0], colVer, 0, 400L, 64, new int[0], new int[0], day1Wins
                    ));

                    // Partition 1 (Day 2, Parquet): 1 base-only window covering the Parquet row group.
                    final ObjList<TestDeltaHarness.WindowSpec> day2Wins = new ObjList<>();
                    day2Wins.add(new TestDeltaHarness.WindowSpec(0L, 400L, false, false, new ObjList<>()));
                    harness.registerPartition(new TestDeltaHarness.PartitionSpec(
                            DAY2_TS, PartitionBy.DAY, ColumnType.TIMESTAMP, tsColId,
                            PartitionFrameSource.PARQUET, txns[1], colVer, 0, 400L, 64, new int[0], new int[0], day2Wins
                    ));

                    // Partition 2 (Day 3, Native, no top): 16 windows of 25 rows -> >20 windows total exercising pool cap & selected mode!
                    final ObjList<TestDeltaHarness.WindowSpec> day3Wins = new ObjList<>();
                    for (int w = 0; w < 16; w++) {
                        day3Wins.add(new TestDeltaHarness.WindowSpec(w * 25L, 25L, false, false, new ObjList<>()));
                    }
                    harness.registerPartition(new TestDeltaHarness.PartitionSpec(
                            DAY3_TS, PartitionBy.DAY, ColumnType.TIMESTAMP, tsColId,
                            PartitionFrameSource.NATIVE, txns[2], colVer, 0, 400L, 64, new int[0], new int[0], day3Wins
                    ));

                    markDeltaPartition(deltaEng, table, 0, DAY1_TS);
                    markDeltaPartition(deltaEng, table, 1, DAY2_TS);
                    markDeltaPartition(deltaEng, table, 2, DAY3_TS);

                    // Sparse filter (<50% survivors) exercises Native selected->contiguous fallback (Day 1),
                    // Parquet filtered decode (Day 2), and Native selected compaction (Day 3) in both scan directions.
                    final String[][] checks = {
                            {"SELECT k, v FROM %s WHERE k % 11 = 0 ORDER BY k", expectedMultiWindowMod11Asc()},
                            {"SELECT k, v FROM %s WHERE k % 13 = 1 ORDER BY ts DESC", expectedMultiWindowMod13Desc()},
                            {"SELECT count(), sum(k), count(v) FROM %s", "count\tsum\tcount1\n1200\t1440600\t1100\n"}
                    };
                    for (String[] check : checks) {
                        final String template = check[0];
                        final String expected = check[1];
                        final StringSink actualRef = new StringSink();
                        final StringSink actualDelta = new StringSink();
                        withQueryEngine(QueryEngine.BATCH, ctx, () -> {
                            TestUtils.printSql(compiler, ctx, template.replace("%s", refTable), actualRef);
                            TestUtils.printSql(compiler, ctx, template.replace("%s", table), actualDelta);
                        });
                        TestUtils.assertEquals(template + " (ref)", expected, actualRef);
                        TestUtils.assertEquals(template + " (delta)", expected, actualDelta);
                    }
                }, wrappedCfg, LOG);
            } finally {
                engine.reloadTableNames();
            }
            harness.assertNoLeaks();
        });
    }

    @Test
    public void testRecycledNativeWindowOwnerOomInSelectedAndMultiTopModes() throws Exception {
        assertMemoryLeak(() -> {
            setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_MODE, "io");
            setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_WORKER_COUNT, 0);

            final String table = "delta_s14_oom";
            final TestDeltaHarness harness = new TestDeltaHarness()
                    .setExplicitIo(true)
                    .setPreinstalledExtentsRequired(true);
            final CairoConfiguration wrappedCfg = wrapWithHarness(harness, table);
            final TestWorkerPool pool = new TestWorkerPool("delta-s14-oom", 1, Metrics.DISABLED, WorkerPoolMode.FIBER_HOST);
            engine.closeNameRegistry();
            try {
                TestUtils.execute(pool, (deltaEng, compiler, ctx) -> {
                    deltaEng.execute("CREATE TABLE " + table + " (k LONG, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY", ctx);
                    deltaEng.execute("INSERT INTO " + table + " SELECT x, timestamp_sequence('2024-01-01T00:00:00', 10_000_000) FROM long_sequence(50)", ctx);
                    deltaEng.execute("ALTER TABLE " + table + " ADD COLUMN v LONG", ctx);
                    deltaEng.execute("INSERT INTO " + table + " SELECT x + 50, timestamp_sequence('2024-01-01T01:00:00', 10_000_000), x * 7 FROM long_sequence(150)", ctx);

                    final TableToken token = deltaEng.verifyTableName(table);
                    final long baseNameTxn;
                    final long colVer;
                    final int tsColId;
                    try (TableReader r = deltaEng.getReader(token)) {
                        Assert.assertEquals(200, r.openPartition(0));
                        baseNameTxn = r.getTxFile().getPartitionNameTxn(0);
                        colVer = r.getColumnVersionReader().getVersion();
                        tsColId = r.getMetadata().getOriginalWriterIndex(1);
                    }
                    final ObjList<TestDeltaHarness.WindowSpec> windows = new ObjList<>();
                    windows.add(new TestDeltaHarness.WindowSpec(0, 200, false, false, new ObjList<>()));
                    harness.registerPartition(new TestDeltaHarness.PartitionSpec(
                            DAY1_TS, PartitionBy.DAY, ColumnType.TIMESTAMP, tsColId,
                            PartitionFrameSource.NATIVE, baseNameTxn, colVer, 0, 200L, 64, new int[0], new int[0], windows
                    ));
                    markDeltaPartition(deltaEng, table, 0, DAY1_TS);

                    // Tight tracker limit (16 bytes) guarantees OOM inside winOwner.rows.ensureCapacity(16) (64 bytes).
                    setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 16L);
                    try (MemoryTracker tightTracker = deltaEng.getMemoryTrackerProvider().acquire(ctx.getSecurityContext(), 0, MemoryTrackerWorkload.QUERY);
                         TableReader reader = deltaEng.getReader(token)) {
                        setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 0L);
                        BatchOperatorWhiteBoxVerifiers.verifyDeltaBaseReaderRecycledNativeWindowOwnerOomCleanup(
                                ctx,
                                reader,
                                TestUtils.tableDescriptor(reader.getMetadata()),
                                tightTracker
                        );
                        Assert.assertEquals(0L, tightTracker.getUsed());
                    } finally {
                        setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 0L);
                    }
                }, wrappedCfg, LOG);
            } finally {
                engine.reloadTableNames();
            }
            harness.assertNoLeaks();
        });
    }

    private static void appendMultiWindowRow(StringSink sink, int k) {
        sink.put(k).put('\t');
        if (k > 100 && k <= 400) {
            appendRpad(sink, "d1_" + (k - 100), 64, 'a');
        } else if (k > 1_000 && k <= 1_400) {
            appendRpad(sink, "d2_" + (k - 1_000), 64, 'b');
        } else if (k > 2_000 && k <= 2_400) {
            appendRpad(sink, "d3_" + (k - 2_000), 64, 'c');
        }
        sink.put('\n');
    }

    private static void appendRpad(StringSink sink, String prefix, int len, char pad) {
        sink.put(prefix);
        for (int i = prefix.length(); i < len; i++) {
            sink.put(pad);
        }
    }

    private static String expectedMultiWindowMod11Asc() {
        final StringSink sink = new StringSink();
        sink.put("k\tv\n");
        for (int[] range : new int[][]{{1, 400}, {1_001, 1_400}, {2_001, 2_400}}) {
            for (int k = range[0]; k <= range[1]; k++) {
                if (k % 11 == 0) {
                    appendMultiWindowRow(sink, k);
                }
            }
        }
        return sink.toString();
    }

    private static String expectedMultiWindowMod13Desc() {
        final StringSink sink = new StringSink();
        sink.put("k\tv\n");
        for (int[] range : new int[][]{{2_400, 2_001}, {1_400, 1_001}, {400, 1}}) {
            for (int k = range[0]; k >= range[1]; k--) {
                if (k % 13 == 1) {
                    appendMultiWindowRow(sink, k);
                }
            }
        }
        return sink.toString();
    }

    private static void markDeltaPartition(CairoEngine eng, String tableName, int partitionIndex, long partitionTs) {
        eng.releaseAllReaders();
        eng.releaseAllWriters();
        try (TableWriter writer = TestUtils.newOffPoolWriter(eng.getConfiguration(), eng.verifyTableName(tableName), eng)) {
            writer.getTxWriter().setPartitionDeltaActiveByTimestamp(partitionTs);
            writer.getTxWriter().setPartitionHasDelta(partitionIndex, true);
            writer.bumpPartitionTableVersion();
        }
    }

    private static CairoConfiguration wrapWithHarness(TestDeltaHarness harness, String targetTable) {
        return new CairoConfigurationWrapper(configuration) {
            @Override
            public PartitionFrameDecoder newPartitionFrameDecoder() {
                return harness.newDecoder(this);
            }

            @Override
            public PartitionFrameStateFactory newPartitionFrameStateFactory(TableToken tableToken) {
                if (targetTable.equals(tableToken.getTableName())) {
                    return harness.newStateFactory(this, tableToken);
                }
                return null;
            }
        };
    }
}
