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
import io.questdb.cairo.AbstractPartitionFrameCursorFactory;
import io.questdb.cairo.CairoConfiguration;
import io.questdb.cairo.CairoConfigurationWrapper;
import io.questdb.cairo.CairoEngine;
import io.questdb.cairo.CairoException;
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.CursorPrinter;
import io.questdb.cairo.FullPartitionFrameCursorFactory;
import io.questdb.cairo.PartitionBy;
import io.questdb.cairo.TableReader;
import io.questdb.cairo.TableToken;
import io.questdb.cairo.TableWriter;
import io.questdb.cairo.read.FileReadPool;
import io.questdb.cairo.read.FileReadQueue;
import io.questdb.cairo.read.FileTask;
import io.questdb.cairo.read.IoPartition;
import io.questdb.cairo.read.IoTableReader;
import io.questdb.cairo.sql.AtomicBooleanCircuitBreaker;
import io.questdb.cairo.sql.BindVariableService;
import io.questdb.cairo.sql.PartitionFrameCursorFactory;
import io.questdb.cairo.sql.PartitionFrameDecoder;
import io.questdb.cairo.sql.PartitionFrameSource;
import io.questdb.cairo.sql.PartitionFrameStateFactory;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.cairo.sql.SqlExecutionCircuitBreaker;
import io.questdb.griffin.QueryEngine;
import io.questdb.griffin.batch.BatchRecordCursorFactory;
import io.questdb.griffin.SqlCompiler;
import io.questdb.griffin.SqlExecutionContextImpl;
import io.questdb.griffin.batch.BatchTestHooks;
import io.questdb.griffin.batch.PlanAnalysis.Metric;
import io.questdb.griffin.batch.scan.DeltaLocators;
import io.questdb.griffin.batch.scan.ReadPathPolicy;
import io.questdb.griffin.engine.functions.bind.BindVariableServiceImpl;
import io.questdb.mp.WorkerPoolMode;
import io.questdb.std.FilesFacade;
import io.questdb.std.IntList;
import io.questdb.std.ObjList;
import io.questdb.std.Rows;
import io.questdb.std.datetime.microtime.MicrosFormatUtils;
import io.questdb.std.str.LPSZ;
import io.questdb.std.str.StringSink;
import io.questdb.test.AbstractCairoTest;
import io.questdb.test.cairo.sql.TestDeltaHarness;
import io.questdb.test.mp.TestWorkerPool;
import io.questdb.test.std.TestFilesFacadeImpl;
import io.questdb.test.tools.TestUtils;
import org.jetbrains.annotations.NotNull;
import org.junit.Assert;
import org.junit.Test;

import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

/**
 * End-to-end tests for OSS Phase B-2 Step 3: {@link ReadPathPolicy} explicit-IO
 * selection for Delta tables, fiber-safe async {@code IoDeltaMorselSource} /
 * {@code DeltaExtentReads} window scanning, Phase-1/Phase-2 late materialization
 * with adaptive coalescing and zero-copy borrowed base views, and post-TopK/Sort
 * {@code IoDeltaRowFetch} + {@link DeltaLocators} O(K) Run locator fetching.
 */
public class DeltaExplicitIoBatchTest extends AbstractCairoTest {
    private static final long DAY1_TS = MicrosFormatUtils.parseTimestamp("2024-01-01T00:00:00.000000Z");
    private static final long DAY2_TS = MicrosFormatUtils.parseTimestamp("2024-01-02T00:00:00.000000Z");
    private static final long DAY3_TS = MicrosFormatUtils.parseTimestamp("2024-01-03T00:00:00.000000Z");

    @Test
    public void testBatchExplicitIoDeltaDropPartitionPinningAndCancellation() throws Exception {
        for (boolean isDirect : new boolean[]{false, true}) {
            assertMemoryLeak(() -> runDropPartitionAndCancellationTest(isDirect));
        }
    }

    @Test
    public void testBatchExplicitIoDeltaLocalParquetAcrossModes() throws Exception {
        for (String mode : new String[]{"mmap", "io", "direct_io"}) {
            assertMemoryLeak(() -> runBatchDeltaEndToEnd(true, mode));
        }
    }

    @Test
    public void testBatchExplicitIoDeltaNativeAcrossModes() throws Exception {
        for (String mode : new String[]{"mmap", "io", "direct_io"}) {
            assertMemoryLeak(() -> runBatchDeltaEndToEnd(false, mode));
        }
    }

    @Test
    public void testBatchExplicitIoMultiWindowNativeAndMixedBaseOnlyWindows() throws Exception {
        for (boolean isParquet : new boolean[]{false, true}) {
            for (boolean isDirect : new boolean[]{false, true}) {
                assertMemoryLeak(() -> runMultiWindowAndBaseOnlyTest(isParquet, isDirect));
            }
        }
    }

    @Test
    public void testBatchExplicitIoSchemaEvolutionAndHistoricalDedupKeys() throws Exception {
        for (boolean isDirect : new boolean[]{false, true}) {
            assertMemoryLeak(() -> runSchemaEvolutionAndHistoricalDedupTest(isDirect));
        }
    }

    @Test
    public void testBatchExplicitIoDeltaActiveZeroVisibleDeltaAndBaseRowsZeroRowFetch() throws Exception {
        for (boolean isDirect : new boolean[]{false, true}) {
            assertMemoryLeak(() -> runDeltaActiveZeroDeltaAndBaseRowsZeroTest(isDirect));
        }
    }

    @Test
    public void testBatchExplicitIoMultiWorkerContentionAndReleaseObserverCancellation() throws Exception {
        assertMemoryLeak(this::runMultiWorkerContentionAndReleaseObserverTest);
    }

    @Test
    public void testBatchExplicitIoMemoryTrackerOomMidPhasesAndRowFetch() throws Exception {
        for (boolean isParquet : new boolean[]{false, true}) {
            assertMemoryLeak(() -> runMemoryTrackerOomMidPhasesTest(isParquet));
        }
    }

    @Test
    public void testBatchExplicitIoCorruptTruncatedRunFileFaultInjectionAndUnalignedEof() throws Exception {
        for (boolean isDirect : new boolean[]{false, true}) {
            assertMemoryLeak(() -> runCorruptRunFaultInjectionAndUnalignedEofTest(isDirect));
        }
    }

    @Test
    public void testBatchExplicitIoCursorReuseAndBindVariablesZeroTrackerLeak() throws Exception {
        for (boolean isParquet : new boolean[]{false, true}) {
            assertMemoryLeak(() -> runCursorReuseAndBindVariablesTest(isParquet));
        }
    }

    @Test
    public void testDeltaLocatorsBitEncodingRoundTrip() {
        // PhysicalBase rows: bit 43 == 0.
        Assert.assertFalse(DeltaLocators.isRunLocator(0L));
        Assert.assertEquals(0L, DeltaLocators.encodeLocalRowId(0L));
        Assert.assertEquals(0L, DeltaLocators.decodeSourceRowRef(0L));

        final long maxBase = (1L << 43) - 1L;
        Assert.assertFalse(DeltaLocators.isRunLocator(DeltaLocators.encodeLocalRowId(maxBase)));
        Assert.assertEquals(maxBase, DeltaLocators.decodeSourceRowRef(DeltaLocators.encodeLocalRowId(maxBase)));

        // Out-of-range base row must throw CairoException.
        Assert.assertThrows(CairoException.class, () -> DeltaLocators.encodeLocalRowId(1L << 43));

        // Run rows: [bit43=1][15-bit slot][28-bit row].
        final long[] slots = {0L, 1L, 17L, 32_767L};
        final long[] rows = {0L, 1L, 42_000L, (1L << 28) - 1L};
        for (long slot : slots) {
            for (long row : rows) {
                final long ref = TestDeltaHarness.makeRunSourceRef((int) slot, row);
                final long local = DeltaLocators.encodeLocalRowId(ref);
                Assert.assertTrue(DeltaLocators.isRunLocator(local));
                Assert.assertEquals(ref, DeltaLocators.decodeSourceRowRef(local));
                final long fullId = DeltaLocators.encodeRowId(5, ref);
                Assert.assertEquals(5, Rows.toPartitionIndex(fullId) - 1);
                Assert.assertEquals(local, Rows.toLocalRowID(fullId));
                Assert.assertEquals(ref, DeltaLocators.decodeSourceRowRef(Rows.toLocalRowID(fullId)));
            }
        }

        // Out-of-range Run row (>= 2^28) must throw CairoException.
        final long overflowRef = TestDeltaHarness.makeRunSourceRef(0, 1L << 28);
        Assert.assertThrows(CairoException.class, () -> DeltaLocators.encodeLocalRowId(overflowRef));
    }

    @Test
    public void testReadPathPolicyForDeltaTables() throws Exception {
        assertMemoryLeak(() -> {
            setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_MODE, "io");
            setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_WORKER_COUNT, 2);

            // 1. Local Delta table with supportsExplicitIo() == true -> EXPLICIT READ_MODE (both direct=false & direct=true).
            for (boolean isDirect : new boolean[]{false, true}) {
                setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_MODE, isDirect ? "direct_io" : "io");
                assertDeltaReadPath(true, false, "io", isDirect, "EXPLICIT READ_MODE");
            }

            // 2. Local Delta table with supportsExplicitIo() == false -> MAPPED CATALOG_PARTITIONS.
            setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_MODE, "io");
            assertDeltaReadPath(false, false, "io", false, "MAPPED CATALOG_PARTITIONS");

            // 3. Delta table with a remote partition -> MAPPED CATALOG_PARTITIONS even if supportsExplicitIo() == true.
            assertDeltaReadPath(true, true, "io", false, "MAPPED CATALOG_PARTITIONS");

            // 4. Local Delta table under read mode mmap -> MAPPED READ_MODE.
            setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_MODE, "mmap");
            assertDeltaReadPath(true, false, "mmap", false, "MAPPED READ_MODE");
        });
    }

    private static void markDeltaPartition(CairoEngine eng, String tableName, int partitionIndex, long partitionTs, boolean isRemote) {
        eng.releaseAllReaders();
        eng.releaseAllWriters();
        try (TableWriter writer = TestUtils.newOffPoolWriter(eng.getConfiguration(), eng.verifyTableName(tableName), eng)) {
            writer.getTxWriter().setPartitionDeltaActiveByTimestamp(partitionTs);
            writer.getTxWriter().setPartitionHasDelta(partitionIndex, true);
            if (isRemote) {
                writer.getTxWriter().setPartitionRemote(partitionIndex, true);
            }
            writer.bumpPartitionTableVersion();
        }
    }

    private void assertDeltaReadPath(
            boolean isExplicitSupported,
            boolean isRemotePartition,
            String readMode,
            boolean isDirect,
            String expectedDecision
    ) throws Exception {
        final String table = "delta_pol_" + isExplicitSupported + "_" + isRemotePartition + "_" + readMode + "_" + isDirect;
        final TestDeltaHarness harness = new TestDeltaHarness()
                .setExplicitIo(!"mmap".equals(readMode))
                .setExplicitIoSupported(isExplicitSupported);
        final CairoConfiguration wrappedCfg = wrapWithHarness(harness, table);
        final TestWorkerPool pool = new TestWorkerPool("delta-policy", 2, Metrics.DISABLED, WorkerPoolMode.FIBER_HOST);
        engine.closeNameRegistry();
        try {
            TestUtils.execute(pool, (deltaEng, compiler, ctx) -> {
                deltaEng.getBatchTestHooks().setSmallDataShared(true);
                deltaEng.execute("CREATE TABLE " + table + " (k LONG, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY", ctx);
                deltaEng.execute("INSERT INTO " + table + " SELECT x, timestamp_sequence('2024-01-01T00:00:00', 10_000_000) FROM long_sequence(20)", ctx);
                final TableToken token = deltaEng.verifyTableName(table);
                final long baseNameTxn;
                final long colVer;
                final int tsColId;
                try (TableReader r = deltaEng.getReader(token)) {
                    Assert.assertEquals(20, r.openPartition(0));
                    baseNameTxn = r.getTxFile().getPartitionNameTxn(0);
                    colVer = r.getColumnVersionReader().getVersion();
                    tsColId = r.getMetadata().getOriginalWriterIndex(1);
                }
                final ObjList<TestDeltaHarness.WindowSpec> windows = new ObjList<>();
                windows.add(new TestDeltaHarness.WindowSpec(0, 20, false, false, new ObjList<>()));
                harness.registerPartition(new TestDeltaHarness.PartitionSpec(
                        DAY1_TS, PartitionBy.DAY, ColumnType.TIMESTAMP, tsColId,
                        isRemotePartition ? PartitionFrameSource.REMOTE_PARQUET : PartitionFrameSource.NATIVE,
                        baseNameTxn, colVer, 0, 20L, 64, new int[0], new int[0], windows
                ));
                markDeltaPartition(deltaEng, table, 0, DAY1_TS, isRemotePartition);

                final List<String> built = Collections.synchronizedList(new ArrayList<>());
                deltaEng.getBatchTestHooks().setCompileObserver(new PolicyObserver(built));
                final QueryEngine previousEngine = ctx.getQueryEngine();
                ctx.setQueryEngine(QueryEngine.BATCH);
                try {
                    try (RecordCursorFactory factory = compiler.compile("SELECT k FROM " + table, ctx).getRecordCursorFactory()) {
                        Assert.assertEquals(List.of(expectedDecision), built);
                        if (!isRemotePartition) {
                            try (RecordCursor cursor = factory.getCursor(ctx)) {
                                int rows = 0;
                                while (cursor.hasNext()) {
                                    rows++;
                                }
                                Assert.assertEquals(20, rows);
                            }
                        }
                    }
                } finally {
                    deltaEng.getBatchTestHooks().setCompileObserver(null);
                    ctx.setQueryEngine(previousEngine);
                }
            }, wrappedCfg, LOG);
        } finally {
            engine.reloadTableNames();
        }
        harness.assertNoLeaks();
    }

    private void runBatchDeltaEndToEnd(boolean isParquet, String mode) throws Exception {
        final boolean isExplicitMode = !"mmap".equals(mode);
        final boolean isDirect = "direct_io".equals(mode);
        setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_ROW_GROUP_SIZE, 50);
        // Batch engine reads Delta partitions via Path.EXPLICIT (IoTableScan / IoDeltaMorselSource / IoDeltaRowFetch)
        // across all three Delta state modes: mmap (delta state maps base, batch uses explicit extent pipeline),
        // io (direct=false), and direct_io (direct=true). In mmap mode we also assert mapped PartitionFrameWindowContext parity!
        setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_MODE, isDirect ? "direct_io" : "io");
        setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_WORKER_COUNT, 2);
        setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_COMPRESSION_CODEC, "uncompressed");

        final String table = "delta_b2_" + (isParquet ? "pq_" : "nat_") + mode;
        final String refTable = "ref_b2_" + (isParquet ? "pq_" : "nat_") + mode;
        final TestDeltaHarness harness = new TestDeltaHarness()
                .setExplicitIo(isExplicitMode)
                .setDirectIo(isDirect)
                .setExplicitIoSupported(true)
                .setPreinstalledExtentsRequired(true);
        final CairoConfiguration wrappedCfg = wrapWithHarness(harness, table);
        final TestWorkerPool pool = new TestWorkerPool("delta-b2-" + mode, 4, Metrics.DISABLED, WorkerPoolMode.FIBER_HOST);
        engine.closeNameRegistry();
        try {
            TestUtils.execute(pool, (deltaEng, compiler, ctx) -> {
                deltaEng.getBatchTestHooks().setSmallDataShared(true);
                // Schema: k LONG, f INT, d DOUBLE, sym SYMBOL, vc VARCHAR, ts TIMESTAMP (+ ALTER TABLE ADD COLUMN added LONG).
                final String ddl = "CREATE TABLE %s (k LONG, f INT, d DOUBLE, sym SYMBOL, vc VARCHAR, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY";
                deltaEng.execute(ddl.replace("%s", table), ctx);
                deltaEng.execute(ddl.replace("%s", refTable), ctx);

                // Partition 0 (DAY1): 150 base rows (3 windows of 50 rows each in Parquet/Native).
                final String day1Insert = """
                        INSERT INTO %s
                        SELECT x,
                               (x % 10)::INT,
                               x * 1.5,
                               ('S' || (x % 4))::SYMBOL,
                               CASE WHEN x % 7 = 0 THEN NULL WHEN x % 11 = 0 THEN 's' || x ELSE rpad('base-varchar-payload-' || x, 96, '.') END,
                               timestamp_sequence('2024-01-01T00:00:00', 10_000_000)
                        FROM long_sequence(150)
                        """;
                deltaEng.execute(day1Insert.replace("%s", table), ctx);
                deltaEng.execute(day1Insert.replace("%s", refTable), ctx);

                // ALTER TABLE ADD COLUMN `added LONG` AFTER Partition 0 base exists!
                // Partition 0 base has NULL column top for `added`, while Partition 1 has partial column top!
                deltaEng.execute("ALTER TABLE " + table + " ADD COLUMN added LONG", ctx);
                deltaEng.execute("ALTER TABLE " + refTable + " ADD COLUMN added LONG", ctx);

                // Partition 1 (DAY2): 40 base rows (testing multi-partition + non-null `added` + Delta-only window).
                final String day2Insert = """
                        INSERT INTO %s
                        SELECT 1_000 + x,
                               (x % 10)::INT,
                               (1_000 + x) * 1.5,
                               ('S' || (x % 4))::SYMBOL,
                               rpad('day2-base-' || x, 96, '.'),
                               timestamp_sequence('2024-01-02T00:00:00', 10_000_000),
                               x * 100
                        FROM long_sequence(40)
                        """;
                deltaEng.execute(day2Insert.replace("%s", table), ctx);
                deltaEng.execute(day2Insert.replace("%s", refTable), ctx);

                // Partition 2 (DAY3): placeholder partition that we configure as Delta-only (baseRows == 0)!
                deltaEng.execute("INSERT INTO " + table + " VALUES (999_999, 0, 0.0, 'S0', 'placeholder', '2024-01-03T00:00:00', 0)", ctx);

                if (isParquet) {
                    deltaEng.execute("ALTER TABLE " + table + " CONVERT PARTITION TO PARQUET LIST '2024-01-01'", ctx);
                    deltaEng.execute("ALTER TABLE " + table + " CONVERT PARTITION TO PARQUET LIST '2024-01-02'", ctx);
                }

                // Read metadata & symbol key map so Run files use exact column writer IDs & symbol keys.
                final TableToken token = deltaEng.verifyTableName(table);
                final long d1Txn;
                final long d2Txn;
                final long d3Txn;
                final long colVer;
                final int kId;
                final int fId;
                final int dId;
                final int symId;
                final int vcId;
                final int tsId;
                final int addedId;
                final int[] symKeys = new int[4];
                try (TableReader r = deltaEng.getReader(token)) {
                    Assert.assertEquals(150, r.openPartition(0));
                    Assert.assertEquals(40, r.openPartition(1));
                    Assert.assertEquals(1, r.openPartition(2));
                    d1Txn = r.getTxFile().getPartitionNameTxn(0);
                    d2Txn = r.getTxFile().getPartitionNameTxn(1);
                    d3Txn = r.getTxFile().getPartitionNameTxn(2);
                    colVer = r.getColumnVersionReader().getVersion();
                    kId = r.getMetadata().getOriginalWriterIndex(0);
                    fId = r.getMetadata().getOriginalWriterIndex(1);
                    dId = r.getMetadata().getOriginalWriterIndex(2);
                    symId = r.getMetadata().getOriginalWriterIndex(3);
                    vcId = r.getMetadata().getOriginalWriterIndex(4);
                    tsId = r.getMetadata().getOriginalWriterIndex(5);
                    addedId = r.getMetadata().getOriginalWriterIndex(6);
                    for (int s = 0; s < 4; s++) {
                        symKeys[s] = r.getSymbolMapReader(3).keyOf("S" + s);
                        Assert.assertTrue(symKeys[s] >= 0);
                    }
                }

                final int[] allColIds = {kId, fId, dId, symId, vcId, tsId, addedId};
                final int[] allColTypes = {
                        ColumnType.LONG, ColumnType.INT, ColumnType.DOUBLE,
                        ColumnType.SYMBOL, ColumnType.VARCHAR, ColumnType.TIMESTAMP, ColumnType.LONG
                };

                // Build Partition 0 (DAY1):
                // - Parquet: 3 windows (50 base rows each, matching 3 Parquet row groups), window 1 tests cross-window dedup.
                // - Native: 1 window (150 base rows, matching real QuestDB single-window native layout;
                //   multi-window native windowIndex > 0 is tested separately in testBatchExplicitIoMultiWindowNativeAndMixedBaseOnlyWindows).
                final ObjList<TestDeltaHarness.WindowSpec> day1Windows = new ObjList<>();
                final ObjList<TestDeltaHarness.RunFileSpec> allDay1Runs = new ObjList<>();
                final StringBuilder refInsertSql = new StringBuilder();
                for (int w = 0; w < 3; w++) {
                    final int runRows = 12;
                    final long[] rk = new long[runRows];
                    final int[] rf = new int[runRows];
                    final double[] rd = new double[runRows];
                    final int[] rsym = new int[runRows];
                    final String[] rvc = new String[runRows];
                    final long[] rts = new long[runRows];
                    final long[] radded = new long[runRows];
                    for (int i = 0; i < runRows; i++) {
                        rk[i] = 20_000L + w * 100L + i;
                        rf[i] = i % 10; // includes f=1 for selective & TopK tests!
                        rd[i] = 5_000.0 + w * 100.0 + i * 3.25;
                        rsym[i] = symKeys[i % 4];
                        rvc[i] = i % 5 == 0 ? null : padPayload("run-d1-w" + w + "-row-payload-" + i);
                        rts[i] = DAY1_TS + ((long) w * 50L + i * 4L) * 10_000_000L + 2_500_000L;
                        radded[i] = 7_000L + w * 100L + i;
                        appendRefInsert(refInsertSql, refTable, rk[i], rf[i], rd[i], "S" + (i % 4), rvc[i], rts[i], radded[i]);
                    }
                    final Path runPath = Path.of(wrappedCfg.getDbRoot(), token.getDirName(), "b2_d1_run_" + w + ".bin");
                    final TestDeltaHarness.RunFileSpec runSpec = TestDeltaHarness.writeRunFile(
                            runPath, w, runRows, allColIds, allColTypes,
                            new byte[][]{
                                    TestDeltaHarness.packLongColumn(rk),
                                    TestDeltaHarness.packIntColumn(rf),
                                    TestDeltaHarness.packDoubleColumn(rd),
                                    TestDeltaHarness.packIntColumn(rsym),
                                    TestDeltaHarness.packVarcharColumn(rvc),
                                    TestDeltaHarness.packLongColumn(rts),
                                    TestDeltaHarness.packLongColumn(radded)
                            }
                    );
                    if (isParquet) {
                        final ObjList<TestDeltaHarness.RunFileSpec> runList = new ObjList<>();
                        runList.add(runSpec);
                        // Window 1 exercises cross-window dedup (`requiresPreviousWindow = true`) and inexact dedup!
                        day1Windows.add(new TestDeltaHarness.WindowSpec(w * 50L, 50L, w == 1, w == 1, runList));
                    } else {
                        allDay1Runs.add(runSpec);
                    }
                }
                if (!isParquet) {
                    day1Windows.add(new TestDeltaHarness.WindowSpec(0, 150L, true, false, allDay1Runs));
                }

                // Partition 1 (DAY2): 1 window of 40 base rows + 1 Run of 8 rows (slot 10).
                final int d2RunRows = 8;
                final long[] d2k = new long[d2RunRows];
                final int[] d2f = new int[d2RunRows];
                final double[] d2d = new double[d2RunRows];
                final int[] d2sym = new int[d2RunRows];
                final String[] d2vc = new String[d2RunRows];
                final long[] d2ts = new long[d2RunRows];
                final long[] d2added = new long[d2RunRows];
                for (int i = 0; i < d2RunRows; i++) {
                    d2k[i] = 30_000L + i;
                    d2f[i] = i % 5;
                    d2d[i] = 9_000.0 + i * 7.5;
                    d2sym[i] = symKeys[(i + 1) % 4];
                    d2vc[i] = padPayload("run-d2-long-payload-" + i);
                    d2ts[i] = DAY2_TS + (long) i * 40_000_000L + 5_000_000L;
                    d2added[i] = 8_000L + i;
                    appendRefInsert(refInsertSql, refTable, d2k[i], d2f[i], d2d[i], "S" + ((i + 1) % 4), d2vc[i], d2ts[i], d2added[i]);
                }
                final Path d2RunPath = Path.of(wrappedCfg.getDbRoot(), token.getDirName(), "b2_d2_run_10.bin");
                final TestDeltaHarness.RunFileSpec d2RunSpec = TestDeltaHarness.writeRunFile(
                        d2RunPath, 10, d2RunRows, allColIds, allColTypes,
                        new byte[][]{
                                TestDeltaHarness.packLongColumn(d2k),
                                TestDeltaHarness.packIntColumn(d2f),
                                TestDeltaHarness.packDoubleColumn(d2d),
                                TestDeltaHarness.packIntColumn(d2sym),
                                TestDeltaHarness.packVarcharColumn(d2vc),
                                TestDeltaHarness.packLongColumn(d2ts),
                                TestDeltaHarness.packLongColumn(d2added)
                        }
                );
                final ObjList<TestDeltaHarness.RunFileSpec> d2Runs = new ObjList<>();
                d2Runs.add(d2RunSpec);
                final ObjList<TestDeltaHarness.WindowSpec> day2Windows = new ObjList<>();
                day2Windows.add(new TestDeltaHarness.WindowSpec(0, 40L, false, false, d2Runs));

                // Partition 2 (DAY3): Delta-only partition (`baseRowCount == 0`) with 6 Run rows (slot 20)!
                final int d3RunRows = 6;
                final long[] d3k = new long[d3RunRows];
                final int[] d3f = new int[d3RunRows];
                final double[] d3d = new double[d3RunRows];
                final int[] d3sym = new int[d3RunRows];
                final String[] d3vc = new String[d3RunRows];
                final long[] d3ts = new long[d3RunRows];
                final long[] d3added = new long[d3RunRows];
                for (int i = 0; i < d3RunRows; i++) {
                    d3k[i] = 40_000L + i;
                    d3f[i] = i == 0 ? 1 : 3;
                    d3d[i] = 12_000.0 + i * 11.0;
                    d3sym[i] = symKeys[i % 4];
                    d3vc[i] = padPayload("delta-only-p2-" + i);
                    d3ts[i] = DAY3_TS + (long) i * 30_000_000L;
                    d3added[i] = 9_000L + i;
                    appendRefInsert(refInsertSql, refTable, d3k[i], d3f[i], d3d[i], "S" + (i % 4), d3vc[i], d3ts[i], d3added[i]);
                }
                final Path d3RunPath = Path.of(wrappedCfg.getDbRoot(), token.getDirName(), "b2_d3_run_20.bin");
                final TestDeltaHarness.RunFileSpec d3RunSpec = TestDeltaHarness.writeRunFile(
                        d3RunPath, 20, d3RunRows, allColIds, allColTypes,
                        new byte[][]{
                                TestDeltaHarness.packLongColumn(d3k),
                                TestDeltaHarness.packIntColumn(d3f),
                                TestDeltaHarness.packDoubleColumn(d3d),
                                TestDeltaHarness.packIntColumn(d3sym),
                                TestDeltaHarness.packVarcharColumn(d3vc),
                                TestDeltaHarness.packLongColumn(d3ts),
                                TestDeltaHarness.packLongColumn(d3added)
                        }
                );
                final ObjList<TestDeltaHarness.RunFileSpec> d3Runs = new ObjList<>();
                d3Runs.add(d3RunSpec);
                final ObjList<TestDeltaHarness.WindowSpec> day3Windows = new ObjList<>();
                day3Windows.add(new TestDeltaHarness.WindowSpec(0, 0L, false, false, d3Runs));

                // Insert matching Run rows into reference table.
                for (String stmt : refInsertSql.toString().split(";\n")) {
                    if (!stmt.isBlank()) {
                        deltaEng.execute(stmt, ctx);
                    }
                }

                // Register all 3 Delta partitions on harness and flag them in txFile!
                final int baseKind = isParquet ? PartitionFrameSource.PARQUET : PartitionFrameSource.NATIVE;
                harness.registerPartition(new TestDeltaHarness.PartitionSpec(
                        DAY1_TS, PartitionBy.DAY, ColumnType.TIMESTAMP, tsId,
                        baseKind, d1Txn, colVer, 0, 150L, 64,
                        new int[]{kId}, new int[]{ColumnType.LONG}, day1Windows
                ));
                harness.registerPartition(new TestDeltaHarness.PartitionSpec(
                        DAY2_TS, PartitionBy.DAY, ColumnType.TIMESTAMP, tsId,
                        baseKind, d2Txn, colVer, 0, 40L, 64,
                        new int[0], new int[0], day2Windows
                ));
                harness.registerPartition(new TestDeltaHarness.PartitionSpec(
                        DAY3_TS, PartitionBy.DAY, ColumnType.TIMESTAMP, tsId,
                        PartitionFrameSource.NATIVE, d3Txn, colVer, 0, 0L, 64,
                        new int[0], new int[0], day3Windows
                ));
                markDeltaPartition(deltaEng, table, 0, DAY1_TS, false);
                markDeltaPartition(deltaEng, table, 1, DAY2_TS, false);
                markDeltaPartition(deltaEng, table, 2, DAY3_TS, false);

                final StringSink refSink = new StringSink();
                final StringSink actSink = new StringSink();

                // 1. Verify full matrix of SQL queries against reference table under QueryEngine.BATCH!
                final String[] queries = {
                        // Full scan + positive offset LIMIT + negative tail LIMIT (OSS-3!)
                        "SELECT ts, k, f, d, sym, vc, added FROM %s ORDER BY ts, k",
                        "SELECT ts, k, f, d, vc FROM %s LIMIT 10, 20",
                        "SELECT ts, k, f, d, vc FROM %s LIMIT -20, -10",
                        "SELECT ts, k, f, d, vc FROM %s WHERE f > 0 LIMIT 10, 20",
                        "SELECT ts, k, f, d, vc FROM %s WHERE f > 0 LIMIT -20, -10",
                        // Backward scan & backward + LIMIT (positive & negative)
                        "SELECT ts, k, f, d, vc FROM %s ORDER BY ts DESC",
                        "SELECT ts, k, f, d, vc FROM %s ORDER BY ts DESC LIMIT 12",
                        "SELECT ts, k, f, d, vc FROM %s ORDER BY ts DESC LIMIT 10, 20",
                        "SELECT ts, k, f, d, vc FROM %s ORDER BY ts DESC LIMIT -20, -10",
                        // 0-survivor selective filter
                        "SELECT k, d, vc, added FROM %s WHERE f = 999",
                        // Selective filter (~10%): Phase-1/Phase-2 late materialization
                        "SELECT k, d, sym, vc, added, ts FROM %s WHERE f = 1 ORDER BY ts, k",
                        // High selectivity (~90%): adaptive coalescing across windows
                        "SELECT k, d, vc, added, ts FROM %s WHERE f > 0 ORDER BY ts, k",
                        // Post-TopK / Sort O(K) locator fetch (both Base + Run locators!)
                        "SELECT k, d, sym, vc, added, ts FROM %s WHERE f = 1 ORDER BY d DESC LIMIT 15",
                        "SELECT k, d, sym, vc, added, ts FROM %s ORDER BY k DESC LIMIT 20",
                        // Timestamp interval slicing
                        "SELECT ts, k, f, vc FROM %s WHERE ts BETWEEN '2024-01-01T00:05:00' AND '2024-01-02T00:05:00' ORDER BY ts, k",
                        // Aggregations: GROUP BY, SAMPLE BY, LATEST ON
                        "SELECT sym, count(), sum(k), min(d), max(d) FROM %s GROUP BY sym ORDER BY sym",
                        "SELECT ts, count(), sum(k) FROM %s SAMPLE BY 1h ORDER BY ts",
                        "SELECT sym, k, vc, ts FROM %s LATEST ON ts PARTITION BY sym ORDER BY sym"
                };

                harness.resetMetrics();
                final QueryEngine previousEngine = ctx.getQueryEngine();
                ctx.setQueryEngine(QueryEngine.BATCH);
                try {
                    for (String q : queries) {
                        refSink.clear();
                        actSink.clear();
                        TestUtils.printSql(compiler, ctx, q.replace("%s", refTable), refSink);
                        TestUtils.printSql(compiler, ctx, q.replace("%s", table), actSink);
                        TestUtils.assertEquals("parquet=" + isParquet + " mode=" + mode + " query=" + q, refSink, actSink);
                        if (q.contains("GROUP BY sym")) {
                            TestUtils.assertEquals(
                                    """
                                            sym\tcount\tsum\tmin\tmax
                                            S0\t60\t333982\t6.0\t12044.0
                                            S1\t61\t333995\t1.5\t12055.0
                                            S2\t60\t294050\t3.0\t12022.0
                                            S3\t59\t293959\t4.5\t12033.0
                                            """,
                                    actSink
                            );
                        }
                    }
                } finally {
                    ctx.setQueryEngine(previousEngine);
                }

                // Verify our Phase B-2 async explicit-IO plumbing genuinely executed across all 3 modes!
                Assert.assertTrue("explicit batch scan must install async extents", harness.getInstallExtentsCalls() > 0);
                Assert.assertTrue("explicit batch scan must plan window extents", harness.getWindowPlansCount() > 0);
                if (isParquet) {
                    Assert.assertTrue("cross-window dedup must invoke requiredBaseWindow", harness.getRequiredBaseWindowCalls() > 0);
                }
                Assert.assertTrue("TopK/Sort must invoke IoDeltaRowFetch (fetchRunRowsWithExtents)", harness.getFetchRunRowsCalls() > 0);
                Assert.assertTrue("TopK/Sort must fetch Run refs", harness.getFetchRunRowsTotalRefs() > 0);

                // In mmap mode, also verify mapped PartitionFrameWindowContext SQL parity across the same queries
                // (excluding BETWEEN which requires Enterprise's ColdTimestampFinder in mapped mode; explicit IO verifies BETWEEN above).
                if (!isExplicitMode) {
                    harness.setPreinstalledExtentsRequired(false);
                    try {
                        withQueryEngine(QueryEngine.LEGACY, ctx, () -> {
                            for (String q : queries) {
                                if (q.contains("BETWEEN")) {
                                    continue;
                                }
                                refSink.clear();
                                actSink.clear();
                                TestUtils.printSql(compiler, ctx, q.replace("%s", refTable), refSink);
                                TestUtils.printSql(compiler, ctx, q.replace("%s", table), actSink);
                                TestUtils.assertEquals("mapped LEGACY parquet=" + isParquet + " query=" + q, refSink, actSink);
                            }
                        });
                    } finally {
                        harness.setPreinstalledExtentsRequired(true);
                    }
                }

                // 2. Specifically assert 0-survivor filter plans ZERO Phase-2 Run extents!
                harness.resetMetrics();
                withQueryEngine(QueryEngine.BATCH, ctx, () -> {
                    actSink.clear();
                    TestUtils.printSql(compiler, ctx, "SELECT k, d, vc, added FROM " + table + " WHERE f = 999", actSink);
                    Assert.assertEquals("k\td\tvc\tadded\n", actSink.toString());
                    Assert.assertEquals("0 survivors must plan ZERO Phase-2 remaining Run extents",
                            0L, harness.getRemainingExtentsPlanned());
                });

                // 3. Verify toTop() cursor re-execution and concurrent cursors!
                withQueryEngine(QueryEngine.BATCH, ctx, () -> {
                    try (RecordCursorFactory factory = compiler.compile("SELECT k, d, vc, ts FROM " + table + " WHERE f = 1 ORDER BY d DESC LIMIT 10", ctx).getRecordCursorFactory();
                         BatchMetrics metrics = BatchMetrics.open();
                         RecordCursor c1 = factory.getCursor(ctx);
                         RecordCursor c2 = factory.getCursor(ctx)) {
                        final StringSink s1 = new StringSink();
                        final StringSink s2 = new StringSink();
                        final StringSink s1Rewind = new StringSink();
                        CursorPrinter.println(c1, factory.getMetadata(), s1, true, false);
                        CursorPrinter.println(c2, factory.getMetadata(), s2, true, false);
                        c1.toTop();
                        CursorPrinter.println(c1, factory.getMetadata(), s1Rewind, true, false);
                        TestUtils.assertEquals(s1, s2);
                        TestUtils.assertEquals(s1, s1Rewind);
                        Assert.assertTrue("explicit batch scan must record decode windows", metrics.get(Metric.DECODE_WINDOWS) > 0);
                    }
                });

                // 4. Verify Delta explicit-IO interacts cleanly with dynamic runtime filters:
                //    selective joins, LIMIT, Level-1 partition pruning (1/3 & 3/3), RIGHT JOIN NULL-ts RANGE_EMPTY,
                //    cached-factory toTop() + active->bypassed RF reuse, and 3-way Delta x LAYOUT_DICT (GROUP BY vc) x RF.
                final String suffix = (isParquet ? "pq_" : "nat_") + mode;
                final String dimTable = "rf_dim_" + suffix;
                final String tsDim = "rf_ts_" + suffix;
                final String tsOutOfRangeDim = "rf_ts_oor_" + suffix;
                final String nullTsDim = "rf_ts_null_" + suffix;
                final String vcDim = "rf_vc_" + suffix;
                final String reuseDim = "rf_reuse_" + suffix;

                deltaEng.execute("CREATE TABLE " + dimTable + " (id LONG, tag VARCHAR)", ctx);
                deltaEng.execute(
                        "INSERT INTO " + dimTable + " VALUES " +
                                "(5, 'base-d1'), (1005, 'base-d2'), (20001, 'run-d1-w0'), (20102, 'run-d1-w1')",
                        ctx
                );
                deltaEng.execute("CREATE TABLE " + tsDim + " (dts TIMESTAMP)", ctx);
                deltaEng.execute(
                        "INSERT INTO " + tsDim + " VALUES " +
                                "('2024-01-01T00:00:10.000000Z'), ('2024-01-01T00:00:02.500000Z'), ('2024-01-02T00:00:10.000000Z')",
                        ctx
                );
                deltaEng.execute("CREATE TABLE " + tsOutOfRangeDim + " (dts TIMESTAMP, tag VARCHAR)", ctx);
                deltaEng.execute("INSERT INTO " + tsOutOfRangeDim + " VALUES ('2025-01-01T00:00:00.000000Z', 'oor-right')", ctx);
                deltaEng.execute("CREATE TABLE " + nullTsDim + " (dts TIMESTAMP, tag VARCHAR)", ctx);
                deltaEng.execute("INSERT INTO " + nullTsDim + " VALUES (NULL, 'null-right')", ctx);
                deltaEng.execute("CREATE TABLE " + vcDim + " (vc VARCHAR, tag VARCHAR)", ctx);
                deltaEng.execute(
                        "INSERT INTO " + vcDim + " VALUES " +
                                "('" + padPayload("base-varchar-payload-1") + "', 'vc-base'), " +
                                "('" + padPayload("run-d1-w0-row-payload-1") + "', 'vc-run')",
                        ctx
                );

                final String tsJoinSql = "SELECT /*+ leading(t d) runtime_filter */ t.ts, t.k, t.vc " +
                        "FROM %s t JOIN " + tsDim + " d ON t.ts = d.dts ORDER BY t.ts, t.k";
                final String dictGroupRfSql = "SELECT /*+ leading(g d) runtime_filter */ g.vc, g.cnt, d.tag " +
                        "FROM (SELECT vc, count() cnt FROM %s GROUP BY vc) g " +
                        "JOIN " + vcDim + " d ON g.vc = d.vc ORDER BY g.vc";
                final String[] rfQueries = {
                        "SELECT /*+ leading(t d) runtime_filter */ t.ts, t.k, t.vc, t.added, d.tag " +
                                "FROM %s t JOIN " + dimTable + " d ON t.k = d.id ORDER BY t.ts, t.k",
                        "SELECT /*+ leading(t d) runtime_filter */ t.ts, t.k, t.vc, d.tag " +
                                "FROM %s t JOIN " + dimTable + " d ON t.k = d.id ORDER BY t.ts, t.k LIMIT 2",
                        tsJoinSql,
                        dictGroupRfSql
                };
                for (int rfIdx = 0; rfIdx < rfQueries.length; rfIdx++) {
                    final String rfSql = rfQueries[rfIdx];
                    refSink.clear();
                    actSink.clear();
                    final QueryEngine previousEngine4 = ctx.getQueryEngine();
                    ctx.setQueryEngine(QueryEngine.BATCH);
                    try {
                        TestUtils.printSql(compiler, ctx, rfSql.replace("/*+ leading(t d) runtime_filter */ ", "")
                                .replace("/*+ leading(g d) runtime_filter */ ", "").replace("%s", refTable), refSink);
                        harness.resetMetrics();
                        TestUtils.printSql(compiler, ctx, rfSql.replace("%s", table), actSink);
                    } finally {
                        ctx.setQueryEngine(previousEngine4);
                    }
                    TestUtils.assertEquals("delta+rf parquet=" + isParquet + " mode=" + mode + " query=" + rfSql, refSink, actSink);
                    if (rfIdx == 0) {
                        Assert.assertEquals(5L, actSink.toString().lines().count());
                    }
                    Assert.assertTrue("non-empty delta+rf must install explicit extents for query=" + rfSql,
                            harness.getInstallExtentsCalls() > 0);
                }

                // Verify EXPLAIN wires dynamic filter on k, ts, and GROUP BY vc (3-way Delta x dict x RF) AND
                // tsDim genuinely prunes Partition 2 (pruned partitions 1/3).
                final QueryEngine previousEngine5 = ctx.getQueryEngine();
                ctx.setQueryEngine(QueryEngine.BATCH);
                try {
                    actSink.clear();
                    TestUtils.printSql(compiler, ctx, "EXPLAIN " + tsJoinSql.replace("%s", table), actSink);
                    Assert.assertTrue("tsDim Delta scan must receive dynamic filter:\n" + actSink,
                            actSink.toString().contains("dynamic filter"));

                    actSink.clear();
                    TestUtils.printSql(compiler, ctx, "EXPLAIN ANALYZE " + tsJoinSql.replace("%s", table), actSink);
                    Assert.assertTrue("tsDim must prune Partition 2 (1/3):\n" + actSink,
                            actSink.toString().contains("pruned partitions 1/3"));

                    actSink.clear();
                    TestUtils.printSql(compiler, ctx, "EXPLAIN " + dictGroupRfSql.replace("%s", table), actSink);
                    Assert.assertTrue("Delta GROUP BY vc scan must receive dynamic filter:\n" + actSink,
                            actSink.toString().contains("dynamic filter"));

                    // Out-of-range 1-row tsDim: JoinBuild succeeds (1 row, NOT early-empty), and IoTableScan.applyRuntimeFilters()
                    // genuinely prunes all 3/3 Delta partitions with ZERO extent installs!
                    final String oorSql = "SELECT /*+ leading(t d) runtime_filter */ t.k, t.vc " +
                            "FROM " + table + " t JOIN " + tsOutOfRangeDim + " d ON t.ts = d.dts";
                    harness.resetMetrics();
                    actSink.clear();
                    TestUtils.printSql(compiler, ctx, oorSql, actSink);
                    Assert.assertEquals("k\tvc\n", actSink.toString());
                    Assert.assertEquals("out-of-range tsDim must prune all Delta partitions before extent installs",
                            0L, harness.getInstallExtentsCalls());
                    actSink.clear();
                    TestUtils.printSql(compiler, ctx, "EXPLAIN ANALYZE " + oorSql, actSink);
                    Assert.assertTrue("out-of-range tsDim must report pruned partitions 3/3:\n" + actSink,
                            actSink.toString().contains("pruned partitions 3/3"));

                    // Out-of-range 1-row tsDim RIGHT JOIN: outer >= 0 & 1 build row so JoinBuild passes, and
                    // IoTableScan.applyRuntimeFilters() prunes all 3/3 Delta partitions (0 extent installs) while
                    // emitting the 1 unmatched right row!
                    final String oorRightSql = "SELECT /*+ leading(t d) runtime_filter */ t.k, t.vc, d.tag " +
                            "FROM %s t RIGHT JOIN " + tsOutOfRangeDim + " d ON t.ts = d.dts";
                    refSink.clear();
                    TestUtils.printSql(compiler, ctx,
                            oorRightSql.replace("/*+ leading(t d) runtime_filter */ ", "").replace("%s", refTable), refSink);
                    harness.resetMetrics();
                    actSink.clear();
                    TestUtils.printSql(compiler, ctx, oorRightSql.replace("%s", table), actSink);
                    TestUtils.assertEquals("out-of-range RIGHT JOIN delta+rf parity", refSink, actSink);
                    TestUtils.assertEquals("k\tvc\ttag\nnull\t\toor-right\n", actSink);
                    Assert.assertEquals("out-of-range RIGHT JOIN must skip all Delta extent installs",
                            0L, harness.getInstallExtentsCalls());
                    actSink.clear();
                    TestUtils.printSql(compiler, ctx, "EXPLAIN ANALYZE " + oorRightSql.replace("%s", table), actSink);
                    Assert.assertTrue("out-of-range RIGHT JOIN must prune all 3/3 partitions:\n" + actSink,
                            actSink.toString().contains("pruned partitions 3/3"));

                    // 1-row (NULL) RIGHT JOIN on t.ts = d.dts: QuestDB matches NULL=NULL so Level-1 does not prune;
                    // verify exact baseline parity without crashes.
                    final String nullRightSql = "SELECT /*+ leading(t d) runtime_filter */ t.k, t.vc, d.tag " +
                            "FROM %s t RIGHT JOIN " + nullTsDim + " d ON t.ts = d.dts";
                    refSink.clear();
                    TestUtils.printSql(compiler, ctx,
                            nullRightSql.replace("/*+ leading(t d) runtime_filter */ ", "").replace("%s", refTable), refSink);
                    actSink.clear();
                    TestUtils.printSql(compiler, ctx, nullRightSql.replace("%s", table), actSink);
                    TestUtils.assertEquals("NULL RIGHT JOIN delta+rf parity", refSink, actSink);
                    TestUtils.assertEquals("k\tvc\ttag\nnull\t\tnull-right\n", actSink);
                } finally {
                    ctx.setQueryEngine(previousEngine5);
                }

                // Cached-factory cursor reuse / toTop() + active -> bypassed RF reuse on Delta explicit-IO!
                // Place reuseDim on master (4 rows <= JoinSides.FEW_ROWS) and Delta table on slave (-1 reportedSize):
                // Run #1 builds reuseDim -> active RF on Delta; after inserting 66,000 non-matching rows, Run #2 flips
                // build side -> bypassed: smaller side on the SAME compiled factory!
                deltaEng.execute("CREATE TABLE " + reuseDim + " (id LONG, tag VARCHAR)", ctx);
                deltaEng.execute(
                        "INSERT INTO " + reuseDim + " VALUES " +
                                "(5, 'r-base-d1'), (1005, 'r-base-d2'), (20001, 'r-run-w0'), (20102, 'r-run-w1')",
                        ctx
                );
                final String reuseSql = "SELECT /*+ runtime_filter */ t.ts, t.k, t.vc, d.tag " +
                        "FROM " + reuseDim + " d JOIN %s t ON d.id = t.k ORDER BY t.ts, t.k";
                refSink.clear();
                final QueryEngine previousEngine6 = ctx.getQueryEngine();
                ctx.setQueryEngine(QueryEngine.BATCH);
                try {
                    TestUtils.printSql(compiler, ctx, reuseSql.replace("/*+ runtime_filter */ ", "").replace("%s", refTable), refSink);
                    Assert.assertEquals(5L, refSink.toString().lines().count());

                    try (RecordCursorFactory reuseFactory = compiler.compile(reuseSql.replace("%s", table), ctx).getRecordCursorFactory()) {
                        // Run #1: active RF + toTop() reuse.
                        harness.resetMetrics();
                        try (RecordCursor c1 = reuseFactory.getCursor(ctx)) {
                            actSink.clear();
                            CursorPrinter.println(c1, reuseFactory.getMetadata(), actSink, true, false);
                            TestUtils.assertEquals("delta+rf reuse run #1", refSink, actSink);
                            c1.toTop();
                            actSink.clear();
                            CursorPrinter.println(c1, reuseFactory.getMetadata(), actSink, true, false);
                            TestUtils.assertEquals("delta+rf reuse run #1 toTop", refSink, actSink);
                        }
                        Assert.assertTrue("delta+rf reuse run #1 must install extents", harness.getInstallExtentsCalls() > 0);
                        actSink.clear();
                        TestUtils.printSql(compiler, ctx, "EXPLAIN ANALYZE " + reuseSql.replace("%s", table), actSink);
                        Assert.assertTrue("delta+rf reuse run #1 must have active dynamic filter on Delta:\n" + actSink,
                                actSink.toString().contains("rf#1b: kept "));

                        // Grow reuseDim past JoinSides.FEW_ROWS (65,536) with non-matching keys so output stays identical.
                        ctx.setQueryEngine(previousEngine6);
                        deltaEng.execute(
                                "INSERT INTO " + reuseDim + " SELECT 900_000L + x, 'pad' FROM long_sequence(66_000)",
                                ctx
                        );
                        ctx.setQueryEngine(QueryEngine.BATCH);

                        // Run #2 on the SAME factory: RF on Delta transitions active -> bypassed: smaller side cleanly!
                        harness.resetMetrics();
                        try (RecordCursor c2 = reuseFactory.getCursor(ctx)) {
                            actSink.clear();
                            CursorPrinter.println(c2, reuseFactory.getMetadata(), actSink, true, false);
                            TestUtils.assertEquals("delta+rf reuse run #2 (bypassed)", refSink, actSink);
                        }
                        Assert.assertTrue("delta+rf reuse run #2 must still install extents", harness.getInstallExtentsCalls() > 0);
                        actSink.clear();
                        TestUtils.printSql(compiler, ctx, "EXPLAIN ANALYZE " + reuseSql.replace("%s", table), actSink);
                        Assert.assertTrue("delta+rf reuse run #2 must bypass RF on Delta:\n" + actSink,
                                actSink.toString().contains("rf#1b: bypassed: smaller side"));
                    }
                } finally {
                    ctx.setQueryEngine(previousEngine6);
                }
            }, wrappedCfg, LOG);
        } finally {
            engine.reloadTableNames();
        }
        harness.assertNoLeaks();
    }

    private void runDropPartitionAndCancellationTest(boolean isDirect) throws Exception {
        setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_MODE, isDirect ? "direct_io" : "io");
        setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_WORKER_COUNT, 2);
        setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_COMPRESSION_CODEC, "uncompressed");

        final String table = "delta_life_" + (isDirect ? "dio" : "io");
        final TestDeltaHarness harness = new TestDeltaHarness()
                .setExplicitIo(true)
                .setDirectIo(isDirect)
                .setPreinstalledExtentsRequired(true);
        final CairoConfiguration wrappedCfg = wrapWithHarness(harness, table);
        final TestWorkerPool pool = new TestWorkerPool("delta-life", 2, Metrics.DISABLED, WorkerPoolMode.FIBER_HOST);
        engine.closeNameRegistry();
        try {
            TestUtils.execute(pool, (deltaEng, compiler, ctx) -> {
                deltaEng.getBatchTestHooks().setSmallDataShared(true);
                deltaEng.execute("CREATE TABLE " + table + " (k LONG, vc VARCHAR, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY", ctx);
                deltaEng.execute("INSERT INTO " + table + " SELECT x, 'v-' || x, timestamp_sequence('2024-01-01T00:00:00', 10_000_000) FROM long_sequence(100)", ctx);
                deltaEng.execute("INSERT INTO " + table + " SELECT 1_000 + x, 'v2-' || x, timestamp_sequence('2024-01-02T00:00:00', 10_000_000) FROM long_sequence(100)", ctx);
                deltaEng.execute("INSERT INTO " + table + " SELECT 2_000 + x, 'v3-' || x, timestamp_sequence('2024-01-03T00:00:00', 10_000_000) FROM long_sequence(50)", ctx);

                final TableToken token = deltaEng.verifyTableName(table);
                final long d1Txn;
                final long d3Txn;
                final long colVer;
                final int kId;
                final int vcId;
                final int tsId;
                try (TableReader r = deltaEng.getReader(token)) {
                    Assert.assertEquals(100, r.openPartition(0));
                    Assert.assertEquals(100, r.openPartition(1));
                    Assert.assertEquals(50, r.openPartition(2));
                    d1Txn = r.getTxFile().getPartitionNameTxn(0);
                    d3Txn = r.getTxFile().getPartitionNameTxn(2);
                    colVer = r.getColumnVersionReader().getVersion();
                    kId = r.getMetadata().getOriginalWriterIndex(0);
                    vcId = r.getMetadata().getOriginalWriterIndex(1);
                    tsId = r.getMetadata().getOriginalWriterIndex(2);
                }

                final Path runPath = Path.of(wrappedCfg.getDbRoot(), token.getDirName(), "life_run_0.bin");
                final long[] rk = {9001L, 9002L, 9003L, 9004L};
                final String[] rvc = {"run-0", "run-1", "run-2", "run-3"};
                final long[] rts = {DAY1_TS + 500_000L, DAY1_TS + 15_000_000L, DAY1_TS + 25_000_000L, DAY1_TS + 35_000_000L};
                final TestDeltaHarness.RunFileSpec runSpec = TestDeltaHarness.writeRunFile(
                        runPath, 0, 4,
                        new int[]{kId, vcId, tsId},
                        new int[]{ColumnType.LONG, ColumnType.VARCHAR, ColumnType.TIMESTAMP},
                        new byte[][]{
                                TestDeltaHarness.packLongColumn(rk),
                                TestDeltaHarness.packVarcharColumn(rvc),
                                TestDeltaHarness.packLongColumn(rts)
                        }
                );
                final ObjList<TestDeltaHarness.RunFileSpec> d1Runs = new ObjList<>();
                d1Runs.add(runSpec);
                final ObjList<TestDeltaHarness.WindowSpec> d1Windows = new ObjList<>();
                d1Windows.add(new TestDeltaHarness.WindowSpec(0, 100L, false, false, d1Runs));
                final ObjList<TestDeltaHarness.WindowSpec> d3Windows = new ObjList<>();
                d3Windows.add(new TestDeltaHarness.WindowSpec(0, 50L, false, false, new ObjList<>()));

                // Partition 0 and 2 are Delta partitions; partition 1 is non-Delta so DROP PARTITION runs without
                // requiring an Enterprise PartitionDeltaWriter while testing txn/IoPartition pinning across open cursor!
                harness.registerPartition(new TestDeltaHarness.PartitionSpec(
                        DAY1_TS, PartitionBy.DAY, ColumnType.TIMESTAMP, tsId,
                        PartitionFrameSource.NATIVE, d1Txn, colVer, 0, 100L, 32,
                        new int[0], new int[0], d1Windows
                ));
                harness.registerPartition(new TestDeltaHarness.PartitionSpec(
                        DAY3_TS, PartitionBy.DAY, ColumnType.TIMESTAMP, tsId,
                        PartitionFrameSource.NATIVE, d3Txn, colVer, 0, 50L, 32,
                        new int[0], new int[0], d3Windows
                ));
                markDeltaPartition(deltaEng, table, 0, DAY1_TS, false);
                markDeltaPartition(deltaEng, table, 2, DAY3_TS, false);

                // 1. DROP PARTITION while an explicit-IO Delta cursor is actively open & pinned!
                final QueryEngine previousEngine = ctx.getQueryEngine();
                ctx.setQueryEngine(QueryEngine.BATCH);
                try (RecordCursorFactory factory = compiler.compile("SELECT k, vc, ts FROM " + table, ctx).getRecordCursorFactory();
                     RecordCursor cursor = factory.getCursor(ctx)) {
                    Assert.assertTrue(cursor.hasNext());
                    int seen = 1;
                    // Drop partition 1 while cursor is open -- pinned IoPartition / TableReader txn must keep serving cleanly!
                    ctx.setQueryEngine(previousEngine);
                    deltaEng.execute("ALTER TABLE " + table + " DROP PARTITION LIST '2024-01-02'", ctx);
                    ctx.setQueryEngine(QueryEngine.BATCH);
                    while (cursor.hasNext()) {
                        cursor.getRecord().getLong(0);
                        seen++;
                    }
                    Assert.assertEquals("pinned cursor must drain all 254 rows safely", 254, seen);
                } finally {
                    ctx.setQueryEngine(previousEngine);
                }

                // 2. Mid-stream cancellation via AtomicBooleanCircuitBreaker must unwind cleanly with zero leaks!
                final SqlExecutionCircuitBreaker prevCb = ctx.getCircuitBreaker();
                final AtomicBooleanCircuitBreaker cb = new AtomicBooleanCircuitBreaker(deltaEng);
                ((SqlExecutionContextImpl) ctx).with(cb);
                final QueryEngine previousEngine2 = ctx.getQueryEngine();
                ctx.setQueryEngine(QueryEngine.BATCH);
                try (RecordCursorFactory factory = compiler.compile("SELECT k, vc, ts FROM " + table, ctx).getRecordCursorFactory()) {
                    Assert.assertTrue(factory.getBaseFactory() instanceof BatchRecordCursorFactory);
                    try (RecordCursor cursor = factory.getCursor(ctx)) {
                        Assert.assertTrue(cursor.hasNext());
                        cb.cancel();
                        final CairoException err = Assert.assertThrows(CairoException.class, () -> {
                            while (cursor.hasNext()) {
                                cursor.getRecord().getLong(0);
                            }
                        });
                        Assert.assertTrue("expected query interruption error", err.isInterruption());
                    } finally {
                        cb.reset();
                    }
                } finally {
                    ((SqlExecutionContextImpl) ctx).with(prevCb);
                    ctx.setQueryEngine(previousEngine2);
                }

                // 3. Remaining partitions (DAY1 + DAY3 = 104 + 50 = 154) still query cleanly after DROP PARTITION + cancellation!
                final QueryEngine previousEngine3 = ctx.getQueryEngine();
                ctx.setQueryEngine(QueryEngine.BATCH);
                try (RecordCursorFactory factory = compiler.compile("SELECT count() FROM " + table, ctx).getRecordCursorFactory();
                     RecordCursor cursor = factory.getCursor(ctx)) {
                    Assert.assertTrue(cursor.hasNext());
                    Assert.assertEquals(154L, cursor.getRecord().getLong(0));
                } finally {
                    ctx.setQueryEngine(previousEngine3);
                }
            }, wrappedCfg, LOG);
        } finally {
            engine.reloadTableNames();
        }
        harness.assertNoLeaks();
    }

    private void runMultiWindowAndBaseOnlyTest(boolean isParquet, boolean isDirect) throws Exception {
        setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_ROW_GROUP_SIZE, 50);
        setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_MODE, isDirect ? "direct_io" : "io");
        setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_WORKER_COUNT, 2);
        setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_COMPRESSION_CODEC, "uncompressed");

        final String table = "delta_mw_" + (isParquet ? "pq_" : "nat_") + (isDirect ? "dio" : "io");
        final String refTable = "ref_mw_" + (isParquet ? "pq_" : "nat_") + (isDirect ? "dio" : "io");
        final TestDeltaHarness harness = new TestDeltaHarness()
                .setExplicitIo(true)
                .setDirectIo(isDirect)
                .setPreinstalledExtentsRequired(true);
        final CairoConfiguration wrappedCfg = wrapWithHarness(harness, table);
        final TestWorkerPool pool = new TestWorkerPool("delta-mw", 2, Metrics.DISABLED, WorkerPoolMode.FIBER_HOST);
        engine.closeNameRegistry();
        try {
            TestUtils.execute(pool, (deltaEng, compiler, ctx) -> {
                deltaEng.getBatchTestHooks().setSmallDataShared(true);
                final String ddl = "CREATE TABLE %s (k LONG, f INT, d DOUBLE, sym SYMBOL, vc VARCHAR, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY";
                deltaEng.execute(ddl.replace("%s", table), ctx);
                deltaEng.execute(ddl.replace("%s", refTable), ctx);

                // First 120 rows before adding `added` -> creates partial colTop = 120 strictly inside window 2 [100..150)!
                final String first120 = """
                        INSERT INTO %s
                        SELECT x, (x % 10)::INT, x * 1.5, ('S' || (x % 4))::SYMBOL,
                               rpad('mw-base-' || x, 96, '.'),
                               timestamp_sequence('2024-01-01T00:00:00', 10_000_000)
                        FROM long_sequence(120)
                        """;
                deltaEng.execute(first120.replace("%s", table), ctx);
                deltaEng.execute(first120.replace("%s", refTable), ctx);

                deltaEng.execute("ALTER TABLE " + table + " ADD COLUMN added LONG", ctx);
                deltaEng.execute("ALTER TABLE " + refTable + " ADD COLUMN added LONG", ctx);

                final String last30 = """
                        INSERT INTO %s
                        SELECT 120 + x, ((120 + x) % 10)::INT, (120 + x) * 1.5, ('S' || ((120 + x) % 4))::SYMBOL,
                               rpad('mw-base-' || (120 + x), 96, '.'),
                               timestamp_sequence('2024-01-01T00:20:00', 10_000_000),
                               (120 + x) * 10
                        FROM long_sequence(30)
                        """;
                deltaEng.execute(last30.replace("%s", table), ctx);
                deltaEng.execute(last30.replace("%s", refTable), ctx);

                if (isParquet) {
                    deltaEng.execute("INSERT INTO " + table + " VALUES (999, 0, 0.0, 'S0', 'hot', '2024-01-02T00:00:00', 0)", ctx);
                    deltaEng.execute("INSERT INTO " + refTable + " VALUES (999, 0, 0.0, 'S0', 'hot', '2024-01-02T00:00:00', 0)", ctx);
                    deltaEng.execute("ALTER TABLE " + table + " CONVERT PARTITION TO PARQUET LIST '2024-01-01'", ctx);
                }

                final TableToken token = deltaEng.verifyTableName(table);
                final long d1Txn;
                final long colVer;
                final int kId, fId, dId, symId, vcId, tsId, addedId;
                final int[] symKeys = new int[4];
                try (TableReader r = deltaEng.getReader(token)) {
                    Assert.assertEquals(150, r.openPartition(0));
                    d1Txn = r.getTxFile().getPartitionNameTxn(0);
                    colVer = r.getColumnVersionReader().getVersion();
                    kId = r.getMetadata().getOriginalWriterIndex(0);
                    fId = r.getMetadata().getOriginalWriterIndex(1);
                    dId = r.getMetadata().getOriginalWriterIndex(2);
                    symId = r.getMetadata().getOriginalWriterIndex(3);
                    vcId = r.getMetadata().getOriginalWriterIndex(4);
                    tsId = r.getMetadata().getOriginalWriterIndex(5);
                    addedId = r.getMetadata().getOriginalWriterIndex(6);
                    for (int s = 0; s < 4; s++) {
                        symKeys[s] = r.getSymbolMapReader(3).keyOf("S" + s);
                    }
                }
                final int[] allColIds = {kId, fId, dId, symId, vcId, tsId, addedId};
                final int[] allColTypes = {
                        ColumnType.LONG, ColumnType.INT, ColumnType.DOUBLE,
                        ColumnType.SYMBOL, ColumnType.VARCHAR, ColumnType.TIMESTAMP, ColumnType.LONG
                };

                // Window 0 [0..50): Delta-modified (Run slot 0)
                // Window 1 [50..100): BASE-ONLY (WINDOW_HAS_DELTA == 0, 0 runs!) -- prepareWindow throws if called!
                // Window 2 [100..150): Delta-modified (Run slot 2, requiresPreviousWindow=true, partial colTop=120 inside!)
                // Window 3 [150..150): Empty base-only window (baseRows == 0, 0 runs) for Native only!
                final ObjList<TestDeltaHarness.WindowSpec> windows = new ObjList<>();
                final StringBuilder refSql = new StringBuilder();
                for (int w = 0; w < 3; w++) {
                    if (w == 1) {
                        // Base-only window (no runs -> WINDOW_HAS_DELTA == 0)!
                        windows.add(new TestDeltaHarness.WindowSpec(50L, 50L, false, false, new ObjList<>()));
                        continue;
                    }
                    final int runRows = 8;
                    final long[] rk = new long[runRows];
                    final int[] rf = new int[runRows];
                    final double[] rd = new double[runRows];
                    final int[] rsym = new int[runRows];
                    final String[] rvc = new String[runRows];
                    final long[] rts = new long[runRows];
                    final long[] radded = new long[runRows];
                    for (int i = 0; i < runRows; i++) {
                        rk[i] = 50_000L + w * 100L + i;
                        rf[i] = i % 5;
                        rd[i] = 8_000.0 + w * 100.0 + i * 2.5;
                        rsym[i] = symKeys[i % 4];
                        rvc[i] = padPayload("mw-run-w" + w + "-r" + i);
                        rts[i] = DAY1_TS + ((long) w * 50L + i * 5L) * 10_000_000L + 3_000_000L;
                        radded[i] = 6_000L + w * 100L + i;
                        appendRefInsert(refSql, refTable, rk[i], rf[i], rd[i], "S" + (i % 4), rvc[i], rts[i], radded[i]);
                    }
                    final Path runPath = Path.of(wrappedCfg.getDbRoot(), token.getDirName(), "mw_run_" + w + ".bin");
                    final TestDeltaHarness.RunFileSpec runSpec = TestDeltaHarness.writeRunFile(
                            runPath, w, runRows, allColIds, allColTypes,
                            new byte[][]{
                                    TestDeltaHarness.packLongColumn(rk),
                                    TestDeltaHarness.packIntColumn(rf),
                                    TestDeltaHarness.packDoubleColumn(rd),
                                    TestDeltaHarness.packIntColumn(rsym),
                                    TestDeltaHarness.packVarcharColumn(rvc),
                                    TestDeltaHarness.packLongColumn(rts),
                                    TestDeltaHarness.packLongColumn(radded)
                            }
                    );
                    final ObjList<TestDeltaHarness.RunFileSpec> rl = new ObjList<>();
                    rl.add(runSpec);
                    windows.add(new TestDeltaHarness.WindowSpec(w * 50L, 50L, w == 2, w == 2, rl));
                }
                if (!isParquet) {
                    windows.add(new TestDeltaHarness.WindowSpec(150L, 0L, false, false, new ObjList<>()));
                }
                for (String stmt : refSql.toString().split(";\n")) {
                    if (!stmt.isBlank()) {
                        deltaEng.execute(stmt, ctx);
                    }
                }
                harness.registerPartition(new TestDeltaHarness.PartitionSpec(
                        DAY1_TS, PartitionBy.DAY, ColumnType.TIMESTAMP, tsId,
                        isParquet ? PartitionFrameSource.PARQUET : PartitionFrameSource.NATIVE,
                        d1Txn, colVer, 0, 150L, 64,
                        new int[]{kId}, new int[]{ColumnType.LONG}, windows
                ));
                markDeltaPartition(deltaEng, table, 0, DAY1_TS, false);

                final String[] queries = {
                        "SELECT ts, k, f, d, sym, vc, added FROM %s ORDER BY ts, k",
                        "SELECT ts, k, f, d, vc, added FROM %s WHERE f = 1 ORDER BY ts, k",
                        "SELECT ts, k, f, d, vc, added FROM %s WHERE f > 0 ORDER BY ts, k",
                        "SELECT ts, k, f, d, vc, added FROM %s ORDER BY d DESC LIMIT 15",
                        "SELECT ts, k, f, d, vc, added FROM %s ORDER BY ts DESC",
                        "SELECT ts, k, f, vc, added FROM %s LIMIT 10, 20",
                        "SELECT ts, k, f, vc, added FROM %s LIMIT -20, -10",
                        "SELECT ts, k, f, vc, added FROM %s WHERE ts BETWEEN '2024-01-01T00:06:00' AND '2024-01-01T00:22:00' ORDER BY ts, k"
                };
                final StringSink refSink = new StringSink();
                final StringSink actSink = new StringSink();
                harness.resetMetrics();
                final QueryEngine previousEngine = ctx.getQueryEngine();
                ctx.setQueryEngine(QueryEngine.BATCH);
                try {
                    for (int qi = 0; qi < queries.length; qi++) {
                        final String q = queries[qi];
                        refSink.clear();
                        actSink.clear();
                        TestUtils.printSql(compiler, ctx, q.replace("%s", refTable), refSink);
                        TestUtils.printSql(compiler, ctx, q.replace("%s", table), actSink);
                        TestUtils.assertEquals("mw pq=" + isParquet + " direct=" + isDirect + " q=" + q, refSink, actSink);
                        if (qi == 0) {
                            // 150 base + 16 run + (1 hot row when isParquet) + header
                            Assert.assertEquals(isParquet ? 168L : 167L, actSink.toString().lines().count());
                        }
                    }
                } finally {
                    ctx.setQueryEngine(previousEngine);
                }
                Assert.assertTrue("window 2 cross-window dedup must invoke requiredBaseWindow", harness.getRequiredBaseWindowCalls() > 0);
            }, wrappedCfg, LOG);
        } finally {
            engine.reloadTableNames();
        }
        harness.assertNoLeaks();
    }

    private void runSchemaEvolutionAndHistoricalDedupTest(boolean isDirect) throws Exception {
        setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_MODE, isDirect ? "direct_io" : "io");
        setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_WORKER_COUNT, 2);

        final String table = "delta_evol_" + (isDirect ? "dio" : "io");
        final TestDeltaHarness harness = new TestDeltaHarness()
                .setExplicitIo(true)
                .setDirectIo(isDirect)
                .setPreinstalledExtentsRequired(true);
        final CairoConfiguration wrappedCfg = wrapWithHarness(harness, table);
        final TestWorkerPool pool = new TestWorkerPool("delta-evol", 2, Metrics.DISABLED, WorkerPoolMode.FIBER_HOST);
        engine.closeNameRegistry();
        try {
            TestUtils.execute(pool, (deltaEng, compiler, ctx) -> {
                deltaEng.getBatchTestHooks().setSmallDataShared(true);
                deltaEng.execute("""
                        CREATE TABLE %s (
                            k LONG,
                            v INT,
                            drop_me INT,
                            vc VARCHAR,
                            ts TIMESTAMP
                        ) TIMESTAMP(ts) PARTITION BY DAY WAL DEDUP UPSERT KEYS(ts, k)
                        """.replace("%s", table), ctx);
                // Write 70 rows -> ADD COLUMN late_col -> write 80 more rows (partial colTop=70 strictly inside window 1 [50..100)!).
                deltaEng.execute("""
                        INSERT INTO %s
                        SELECT x, x::INT, (x * 2)::INT, rpad('evol-base-' || x, 80, '.'),
                               timestamp_sequence('2024-01-01T00:00:00', 10_000_000)
                        FROM long_sequence(70)
                        """.replace("%s", table), ctx);
                drainWalQueue(deltaEng);
                deltaEng.execute("ALTER TABLE " + table + " ADD COLUMN late_col LONG", ctx);
                drainWalQueue(deltaEng);
                deltaEng.execute("""
                        INSERT INTO %s
                        SELECT 70 + x, (70 + x)::INT, ((70 + x) * 2)::INT, rpad('evol-base-' || (70 + x), 80, '.'),
                               timestamp_sequence('2024-01-01T00:11:40', 10_000_000),
                               (70 + x) * 100
                        FROM long_sequence(80)
                        """.replace("%s", table), ctx);
                drainWalQueue(deltaEng);

                // ALTER COLUMN TYPE before marking Delta-active (QuestDB forbids ALTER COLUMN TYPE once a partition is delta-active).
                deltaEng.execute("ALTER TABLE " + table + " ALTER COLUMN v TYPE LONG", ctx);
                drainWalQueue(deltaEng);

                final TableToken token = deltaEng.verifyTableName(table);
                final long baseNameTxn;
                final int kId;
                final int vOrigId;
                final int vcId;
                final int tsId;
                final int lateColId;
                try (TableReader r = deltaEng.getReader(token)) {
                    Assert.assertEquals(150, r.openPartition(0));
                    baseNameTxn = r.getTxFile().getPartitionNameTxn(0);
                    kId = r.getMetadata().getOriginalWriterIndex(r.getMetadata().getColumnIndex("k"));
                    vOrigId = r.getMetadata().getOriginalWriterIndex(r.getMetadata().getColumnIndex("v"));
                    vcId = r.getMetadata().getOriginalWriterIndex(r.getMetadata().getColumnIndex("vc"));
                    tsId = r.getMetadata().getOriginalWriterIndex(r.getMetadata().getColumnIndex("ts"));
                    lateColId = r.getMetadata().getOriginalWriterIndex(r.getMetadata().getColumnIndex("late_col"));
                }

                // Mark partition 0 Delta-active BEFORE running post-Delta DDL (DEDUP DISABLE + DROP COLUMN).
                markDeltaPartition(deltaEng, table, 0, DAY1_TS, false);
                deltaEng.execute("ALTER TABLE " + table + " DEDUP DISABLE", ctx);
                deltaEng.execute("ALTER TABLE " + table + " DROP COLUMN drop_me", ctx);
                drainWalQueue(deltaEng);

                final long colVer;
                final int vNewColId;
                try (TableReader r = deltaEng.getReader(token)) {
                    Assert.assertFalse("table metadata must no longer mark k as active dedup key",
                            r.getMetadata().isDedupKey(r.getMetadata().getColumnIndex("k")));
                    colVer = r.getColumnVersionReader().getVersion();
                    vNewColId = r.getMetadata().getOriginalWriterIndex(r.getMetadata().getColumnIndex("v"));
                    Assert.assertEquals(vOrigId, vNewColId);
                }

                // Build a Run file containing new LONG type for `v`, plus `late_col`!
                final int runRows = 4;
                final long[] rk = {9001L, 9002L, 9003L, 9004L};
                final long[] rv = {10_000_000_001L, 10_000_000_002L, 10_000_000_003L, 10_000_000_004L};
                final String[] rvc = {padPayload("evol-run-0"), padPayload("evol-run-1"), padPayload("evol-run-2"), padPayload("evol-run-3")};
                final long[] rts = {
                        DAY1_TS + 550_000_000L,
                        DAY1_TS + 650_000_000L,
                        DAY1_TS + 750_000_000L,
                        DAY1_TS + 850_000_000L
                };
                final long[] rlate = {77_001L, 77_002L, 77_003L, 77_004L};
                final Path runPath = Path.of(wrappedCfg.getDbRoot(), token.getDirName(), "evol_run.bin");
                final TestDeltaHarness.RunFileSpec runSpec = TestDeltaHarness.writeRunFile(
                        runPath, 0, runRows,
                        new int[]{kId, vNewColId, vcId, tsId, lateColId},
                        new int[]{ColumnType.LONG, ColumnType.LONG, ColumnType.VARCHAR, ColumnType.TIMESTAMP, ColumnType.LONG},
                        new byte[][]{
                                TestDeltaHarness.packLongColumn(rk),
                                TestDeltaHarness.packLongColumn(rv),
                                TestDeltaHarness.packVarcharColumn(rvc),
                                TestDeltaHarness.packLongColumn(rts),
                                TestDeltaHarness.packLongColumn(rlate)
                        }
                );
                final ObjList<TestDeltaHarness.RunFileSpec> rl = new ObjList<>();
                rl.add(runSpec);

                // 3 windows [0..50), [50..100) (contains colTop=70 + inexact historical dedup key kId!), [100..150).
                final ObjList<TestDeltaHarness.WindowSpec> windows = new ObjList<>();
                windows.add(new TestDeltaHarness.WindowSpec(0L, 50L, false, false, new ObjList<>()));
                windows.add(new TestDeltaHarness.WindowSpec(50L, 50L, true, false, rl));
                windows.add(new TestDeltaHarness.WindowSpec(100L, 50L, false, false, new ObjList<>()));
                harness.registerPartition(new TestDeltaHarness.PartitionSpec(
                        DAY1_TS, PartitionBy.DAY, ColumnType.TIMESTAMP, tsId,
                        PartitionFrameSource.NATIVE, baseNameTxn, colVer, 0, 150L, 64,
                        new int[]{kId}, new int[]{ColumnType.LONG}, windows
                ));

                // Query omitting `k` from SELECT so historical dedup key kId MUST be opened by IoTableReader via PartitionFrameState!
                final QueryEngine previousEngine = ctx.getQueryEngine();
                ctx.setQueryEngine(QueryEngine.BATCH);
                try {
                    final StringSink sink = new StringSink();
                    TestUtils.printSql(compiler, ctx, "SELECT count(), count(late_col), min(v), max(v) FROM " + table, sink);
                    // 150 base + 4 run = 154 rows; late_col non-null on 80 base rows (70..149) + 4 run rows = 84!
                    // v (ALTER COLUMN TYPE INT -> LONG): base rows hold 1..150 as LONG, Run rows hold 10_000_000_001..10_000_000_004!
                    TestUtils.assertEquals("count\tcount1\tmin\tmax\n154\t84\t1\t10000000004\n", sink);

                    sink.clear();
                    TestUtils.printSql(compiler, ctx, "SELECT v, late_col, vc FROM " + table + " WHERE late_col >= 77001 ORDER BY v", sink);
                    Assert.assertTrue(sink.toString().contains("10000000001\t77001\tevol-run-0"));
                    Assert.assertTrue(sink.toString().contains("10000000004\t77004\tevol-run-3"));
                } finally {
                    ctx.setQueryEngine(previousEngine);
                }
            }, wrappedCfg, LOG);
        } finally {
            engine.reloadTableNames();
        }
        harness.assertNoLeaks();
    }

    private void runDeltaActiveZeroDeltaAndBaseRowsZeroTest(boolean isDirect) throws Exception {
        setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_MODE, isDirect ? "direct_io" : "io");
        setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_WORKER_COUNT, 2);

        final String tableA = "delta_act_zero_" + (isDirect ? "dio" : "io");
        final String tableB = "delta_base0_fetch_" + (isDirect ? "dio" : "io");
        final TestDeltaHarness harness = new TestDeltaHarness()
                .setExplicitIo(true)
                .setDirectIo(isDirect)
                .setPreinstalledExtentsRequired(true);
        final CairoConfiguration wrappedCfg = new CairoConfigurationWrapper(configuration) {
            @Override
            public PartitionFrameDecoder newPartitionFrameDecoder() {
                return harness.newDecoder(this);
            }

            @Override
            public PartitionFrameStateFactory newPartitionFrameStateFactory(TableToken tableToken) {
                if (tableA.equals(tableToken.getTableName()) || tableB.equals(tableToken.getTableName())) {
                    return harness.newStateFactory(this, tableToken);
                }
                return null;
            }
        };
        final TestWorkerPool pool = new TestWorkerPool("delta-zero", 2, Metrics.DISABLED, WorkerPoolMode.FIBER_HOST);
        engine.closeNameRegistry();
        try {
            TestUtils.execute(pool, (deltaEng, compiler, ctx) -> {
                deltaEng.getBatchTestHooks().setSmallDataShared(true);

                // Part A: hasDeltaState() == true, hasAnyDelta() == false (only PARTITION_DELTA_WRITE_BIT set, no catalog!).
                deltaEng.execute("CREATE TABLE " + tableA + " (k LONG, vc VARCHAR, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY", ctx);
                deltaEng.execute("""
                        INSERT INTO %s
                        SELECT x, rpad('active-only-' || x, 96, '.'), timestamp_sequence('2024-01-01T00:00:00', 10_000_000)
                        FROM long_sequence(40)
                        """.replace("%s", tableA), ctx);
                deltaEng.releaseAllReaders();
                deltaEng.releaseAllWriters();
                try (TableWriter writer = TestUtils.newOffPoolWriter(deltaEng.getConfiguration(), deltaEng.verifyTableName(tableA), deltaEng)) {
                    writer.getTxWriter().setPartitionDeltaActiveByTimestamp(DAY1_TS);
                    writer.bumpPartitionTableVersion();
                }
                try (TableReader r = deltaEng.getReader(deltaEng.verifyTableName(tableA))) {
                    Assert.assertTrue(r.getTxFile().hasDeltaState());
                    Assert.assertFalse(r.getTxFile().hasAnyDelta());
                }
                final QueryEngine previousEngine = ctx.getQueryEngine();
                ctx.setQueryEngine(QueryEngine.BATCH);
                try {
                    final StringSink s = new StringSink();
                    TestUtils.printSql(compiler, ctx, "SELECT k, vc FROM " + tableA + " ORDER BY k DESC LIMIT 5", s);
                    Assert.assertTrue(s.toString().contains("40\tactive-only-40"));
                    Assert.assertTrue(s.toString().contains("36\tactive-only-36"));
                } finally {
                    ctx.setQueryEngine(previousEngine);
                }

                // Part B: baseRows == 0 (Delta-only partition) with IoDeltaRowFetch (ORDER BY k DESC LIMIT 5)!
                deltaEng.execute("CREATE TABLE " + tableB + " (k LONG, vc VARCHAR, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY", ctx);
                deltaEng.execute("INSERT INTO " + tableB + " VALUES (1, rpad('placeholder-', 128, '.'), '2024-01-01T00:00:00')", ctx);
                final TableToken tokB = deltaEng.verifyTableName(tableB);
                final long txnB;
                final long colVerB;
                final int kId, vcId, tsId;
                try (TableReader r = deltaEng.getReader(tokB)) {
                    r.openPartition(0);
                    txnB = r.getTxFile().getPartitionNameTxn(0);
                    colVerB = r.getColumnVersionReader().getVersion();
                    kId = r.getMetadata().getOriginalWriterIndex(0);
                    vcId = r.getMetadata().getOriginalWriterIndex(1);
                    tsId = r.getMetadata().getOriginalWriterIndex(2);
                }
                final int runRows = 12;
                final long[] rk = new long[runRows];
                final String[] rvc = new String[runRows];
                final long[] rts = new long[runRows];
                for (int i = 0; i < runRows; i++) {
                    rk[i] = 100L + i;
                    rvc[i] = padPayload("base0-run-row-" + i);
                    rts[i] = DAY1_TS + (long) i * 10_000_000L;
                }
                final Path runPath = Path.of(wrappedCfg.getDbRoot(), tokB.getDirName(), "base0_run.bin");
                final TestDeltaHarness.RunFileSpec runSpec = TestDeltaHarness.writeRunFile(
                        runPath, 0, runRows,
                        new int[]{kId, vcId, tsId},
                        new int[]{ColumnType.LONG, ColumnType.VARCHAR, ColumnType.TIMESTAMP},
                        new byte[][]{
                                TestDeltaHarness.packLongColumn(rk),
                                TestDeltaHarness.packVarcharColumn(rvc),
                                TestDeltaHarness.packLongColumn(rts)
                        }
                );
                final ObjList<TestDeltaHarness.RunFileSpec> rl = new ObjList<>();
                rl.add(runSpec);
                final ObjList<TestDeltaHarness.WindowSpec> ws = new ObjList<>();
                ws.add(new TestDeltaHarness.WindowSpec(0L, 0L, false, false, rl));
                harness.registerPartition(new TestDeltaHarness.PartitionSpec(
                        DAY1_TS, PartitionBy.DAY, ColumnType.TIMESTAMP, tsId,
                        PartitionFrameSource.NATIVE, txnB, colVerB, 0, 0L, 64,
                        new int[0], new int[0], ws
                ));
                markDeltaPartition(deltaEng, tableB, 0, DAY1_TS, false);

                harness.resetMetrics();
                final QueryEngine previousEngine2 = ctx.getQueryEngine();
                ctx.setQueryEngine(QueryEngine.BATCH);
                try {
                    final StringSink s = new StringSink();
                    TestUtils.printSql(compiler, ctx, "SELECT k, vc FROM " + tableB + " ORDER BY k DESC LIMIT 5", s);
                    Assert.assertTrue(s.toString().contains("111\tbase0-run-row-11"));
                    Assert.assertTrue(s.toString().contains("107\tbase0-run-row-7"));
                    Assert.assertTrue("baseRows==0 TopK must invoke IoDeltaRowFetch", harness.getFetchRunRowsCalls() > 0);
                } finally {
                    ctx.setQueryEngine(previousEngine2);
                }
            }, wrappedCfg, LOG);
        } finally {
            engine.reloadTableNames();
        }
        harness.assertNoLeaks();
    }

    private void runMultiWorkerContentionAndReleaseObserverTest() throws Exception {
        setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_ROW_GROUP_SIZE, 25);
        setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_MODE, "io");
        setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_WORKER_COUNT, 4);
        setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_COMPRESSION_CODEC, "uncompressed");

        final String table = "delta_stress";
        final TestDeltaHarness harness = new TestDeltaHarness()
                .setExplicitIo(true)
                .setDirectIo(false)
                .setPreinstalledExtentsRequired(true);
        final CairoConfiguration wrappedCfg = wrapWithHarness(harness, table);
        final TestWorkerPool pool = new TestWorkerPool("delta-stress", 4, Metrics.DISABLED, WorkerPoolMode.FIBER_HOST);
        engine.closeNameRegistry();
        try {
            TestUtils.execute(pool, (deltaEng, compiler, ctx) -> {
                deltaEng.getBatchTestHooks().setSmallDataShared(true);
                deltaEng.execute("CREATE TABLE " + table + " (k LONG, f INT, d DOUBLE, vc VARCHAR, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY", ctx);
                for (int p = 0; p < 6; p++) {
                    final long dayTs = DAY1_TS + (long) p * 86_400_000_000L;
                    deltaEng.execute("INSERT INTO " + table +
                            " SELECT " + (p * 1000) + " + x, (x % 10)::INT, (" + (p * 1000) + " + x) * 1.25, " +
                            "rpad('stress-p" + p + "-' || x, 96, '.'), " +
                            "timestamp_sequence(" + dayTs + ", 10_000_000) FROM long_sequence(50)", ctx);
                }
                // Mix native and Parquet Delta partitions!
                deltaEng.execute("ALTER TABLE " + table + " CONVERT PARTITION TO PARQUET LIST '2024-01-01','2024-01-03','2024-01-05'", ctx);
                final TableToken token = deltaEng.verifyTableName(table);
                final long colVer;
                final int kId, fId, dId, vcId, tsId;
                final long[] txns = new long[6];
                try (TableReader r = deltaEng.getReader(token)) {
                    colVer = r.getColumnVersionReader().getVersion();
                    kId = r.getMetadata().getOriginalWriterIndex(0);
                    fId = r.getMetadata().getOriginalWriterIndex(1);
                    dId = r.getMetadata().getOriginalWriterIndex(2);
                    vcId = r.getMetadata().getOriginalWriterIndex(3);
                    tsId = r.getMetadata().getOriginalWriterIndex(4);
                    for (int p = 0; p < 6; p++) {
                        r.openPartition(p);
                        txns[p] = r.getTxFile().getPartitionNameTxn(p);
                    }
                }
                for (int p = 0; p < 6; p++) {
                    final long dayTs = DAY1_TS + (long) p * 86_400_000_000L;
                    final boolean isPq = (p % 2 == 0);
                    final int runRows = 8;
                    final long[] rk = new long[runRows];
                    final int[] rf = new int[runRows];
                    final double[] rd = new double[runRows];
                    final String[] rvc = new String[runRows];
                    final long[] rts = new long[runRows];
                    for (int i = 0; i < runRows; i++) {
                        rk[i] = 100_000L + p * 100L + i;
                        rf[i] = i % 5;
                        rd[i] = 50_000.0 + p * 100.0 + i;
                        rvc[i] = padPayload("stress-run-p" + p + "-" + i);
                        rts[i] = dayTs + (long) i * 20_000_000L + 5_000_000L;
                    }
                    final Path runPath = Path.of(wrappedCfg.getDbRoot(), token.getDirName(), "stress_run_" + p + ".bin");
                    final TestDeltaHarness.RunFileSpec runSpec = TestDeltaHarness.writeRunFile(
                            runPath, p, runRows,
                            new int[]{kId, fId, dId, vcId, tsId},
                            new int[]{ColumnType.LONG, ColumnType.INT, ColumnType.DOUBLE, ColumnType.VARCHAR, ColumnType.TIMESTAMP},
                            new byte[][]{
                                    TestDeltaHarness.packLongColumn(rk),
                                    TestDeltaHarness.packIntColumn(rf),
                                    TestDeltaHarness.packDoubleColumn(rd),
                                    TestDeltaHarness.packVarcharColumn(rvc),
                                    TestDeltaHarness.packLongColumn(rts)
                            }
                    );
                    final ObjList<TestDeltaHarness.RunFileSpec> rl = new ObjList<>();
                    rl.add(runSpec);
                    final ObjList<TestDeltaHarness.WindowSpec> ws = new ObjList<>();
                    if (isPq) {
                        ws.add(new TestDeltaHarness.WindowSpec(0L, 25L, false, false, rl));
                        ws.add(new TestDeltaHarness.WindowSpec(25L, 25L, false, false, new ObjList<>()));
                    } else {
                        ws.add(new TestDeltaHarness.WindowSpec(0L, 50L, false, false, rl));
                    }
                    harness.registerPartition(new TestDeltaHarness.PartitionSpec(
                            dayTs, PartitionBy.DAY, ColumnType.TIMESTAMP, tsId,
                            isPq ? PartitionFrameSource.PARQUET : PartitionFrameSource.NATIVE,
                            txns[p], colVer, 0, 50L, 32,
                            new int[0], new int[0], ws
                    ));
                    markDeltaPartition(deltaEng, table, p, dayTs, false);
                }

                final AtomicInteger handedOff = new AtomicInteger();
                final AtomicInteger settled = new AtomicInteger();
                final AtomicReference<CountDownLatch> settleLatch = new AtomicReference<>();
                deltaEng.getFileReadPool().setTaskReleaseObserver(new FileTask.ReleaseObserver() {
                    @Override
                    public void onHandOff(FileTask task) {
                        handedOff.incrementAndGet();
                    }

                    @Override
                    public void onSettled(FileTask task) {
                        if (settled.incrementAndGet() >= handedOff.get()) {
                            final CountDownLatch l = settleLatch.get();
                            if (l != null) {
                                l.countDown();
                            }
                        }
                    }
                });
                try {
                    // 1. Multi-thread high-contention scan + IoRowFetch TopK stress test (4 concurrent readers).
                    final int threadCount = 4;
                    final CyclicBarrier barrier = new CyclicBarrier(threadCount);
                    final AtomicReference<Throwable> threadError = new AtomicReference<>();
                    final Thread[] threads = new Thread[threadCount];
                    for (int t = 0; t < threadCount; t++) {
                        final int tid = t;
                        threads[t] = new Thread(() -> {
                            try (SqlCompiler tc = deltaEng.getSqlCompiler();
                                 SqlExecutionContextImpl tctx = new SqlExecutionContextImpl(deltaEng, 4)) {
                                tctx.with(ctx.getSecurityContext(), null, null);
                                tctx.setQueryEngine(QueryEngine.BATCH);
                                barrier.await(10, TimeUnit.SECONDS);
                                final StringSink out = new StringSink();
                                for (int iter = 0; iter < 6; iter++) {
                                    out.clear();
                                    final String q = ((tid + iter) % 2 == 0)
                                            ? "SELECT k, d, vc FROM " + table + " WHERE f = 1 ORDER BY d DESC LIMIT 20"
                                            : "SELECT count(), sum(k) FROM " + table;
                                    TestUtils.printSql(tc, tctx, q, out);
                                    if ((tid + iter) % 2 == 1) {
                                        Assert.assertTrue(out.toString().contains("348\t"));
                                    } else {
                                        Assert.assertTrue(out.toString().contains("stress-run-p5-"));
                                    }
                                }
                            } catch (Throwable th) {
                                threadError.compareAndSet(null, th);
                            }
                        }, "delta-stress-" + t);
                        threads[t].start();
                    }
                    for (Thread t : threads) {
                        t.join(30_000);
                        Assert.assertFalse("stress thread timed out", t.isAlive());
                    }
                    if (threadError.get() != null) {
                        throw new AssertionError("concurrent Delta stress failure", threadError.get());
                    }

                    // 2. Repeated early-close / cancellation driving FileTask hand-offs & verifying deterministic settlement!
                    final QueryEngine previousEngine = ctx.getQueryEngine();
                    ctx.setQueryEngine(QueryEngine.BATCH);
                    try (RecordCursorFactory factory = compiler.compile("SELECT k, d, vc FROM " + table + " WHERE f > 0", ctx).getRecordCursorFactory()) {
                        for (int iter = 0; iter < 25; iter++) {
                            try (RecordCursor cursor = factory.getCursor(ctx)) {
                                if (cursor.hasNext()) {
                                    cursor.getRecord().getLong(0);
                                }
                            }
                        }
                    } finally {
                        ctx.setQueryEngine(previousEngine);
                    }

                    // Wait deterministically for any handed-off FileTasks to settle via ReleaseObserver latch.
                    final CountDownLatch done = new CountDownLatch(1);
                    settleLatch.set(done);
                    if (settled.get() < handedOff.get()) {
                        Assert.assertTrue("handed-off FileTasks failed to settle [handedOff=" + handedOff.get()
                                + ", settled=" + settled.get() + "]", done.await(10, TimeUnit.SECONDS));
                    }
                    Assert.assertEquals("all handed-off FileTasks must settle", handedOff.get(), settled.get());
                } finally {
                    deltaEng.getFileReadPool().setTaskReleaseObserver(null);
                }
            }, wrappedCfg, LOG);
        } finally {
            engine.reloadTableNames();
        }
        harness.assertNoLeaks();
    }

    private void runMemoryTrackerOomMidPhasesTest(boolean isParquet) throws Exception {
        setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_ROW_GROUP_SIZE, 50);
        setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_MODE, "io");
        setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_WORKER_COUNT, 2);
        setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_COMPRESSION_CODEC, "uncompressed");

        final String table = "delta_oom_" + (isParquet ? "pq" : "nat");
        final TestDeltaHarness harness = new TestDeltaHarness()
                .setExplicitIo(true)
                .setDirectIo(false)
                .setPreinstalledExtentsRequired(true);
        final CairoConfiguration wrappedCfg = wrapWithHarness(harness, table);
        final TestWorkerPool pool = new TestWorkerPool("delta-oom", 2, Metrics.DISABLED, WorkerPoolMode.FIBER_HOST);
        engine.closeNameRegistry();
        try {
            TestUtils.execute(pool, (deltaEng, compiler, ctx) -> {
                deltaEng.getBatchTestHooks().setSmallDataShared(true);
                deltaEng.execute("CREATE TABLE " + table + " (k LONG, f INT, d DOUBLE, vc VARCHAR, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY", ctx);
                deltaEng.execute("""
                        INSERT INTO %s
                        SELECT x, (x % 10)::INT, x * 1.5, rpad('oom-base-payload-' || x, 128, '.'),
                               timestamp_sequence('2024-01-01T00:00:00', 10_000_000)
                        FROM long_sequence(100)
                        """.replace("%s", table), ctx);
                if (isParquet) {
                    deltaEng.execute("INSERT INTO " + table + " VALUES (0, 0, 0.0, 'hot', '2024-01-02T00:00:00')", ctx);
                    deltaEng.execute("ALTER TABLE " + table + " CONVERT PARTITION TO PARQUET LIST '2024-01-01'", ctx);
                }
                final TableToken token = deltaEng.verifyTableName(table);
                final long txn;
                final long colVer;
                final int kId, fId, dId, vcId, tsId;
                try (TableReader r = deltaEng.getReader(token)) {
                    r.openPartition(0);
                    txn = r.getTxFile().getPartitionNameTxn(0);
                    colVer = r.getColumnVersionReader().getVersion();
                    kId = r.getMetadata().getOriginalWriterIndex(0);
                    fId = r.getMetadata().getOriginalWriterIndex(1);
                    dId = r.getMetadata().getOriginalWriterIndex(2);
                    vcId = r.getMetadata().getOriginalWriterIndex(3);
                    tsId = r.getMetadata().getOriginalWriterIndex(4);
                }
                final int runRows = 20;
                final long[] rk = new long[runRows];
                final int[] rf = new int[runRows];
                final double[] rd = new double[runRows];
                final String[] rvc = new String[runRows];
                final long[] rts = new long[runRows];
                for (int i = 0; i < runRows; i++) {
                    rk[i] = 20_000L + i;
                    rf[i] = i % 5;
                    rd[i] = 9_000.0 + i * 2.0;
                    rvc[i] = padPayload("oom-run-payload-" + i);
                    rts[i] = DAY1_TS + (long) i * 15_000_000L + 3_000_000L;
                }
                final Path runPath = Path.of(wrappedCfg.getDbRoot(), token.getDirName(), "oom_run.bin");
                final TestDeltaHarness.RunFileSpec runSpec = TestDeltaHarness.writeRunFile(
                        runPath, 0, runRows,
                        new int[]{kId, fId, dId, vcId, tsId},
                        new int[]{ColumnType.LONG, ColumnType.INT, ColumnType.DOUBLE, ColumnType.VARCHAR, ColumnType.TIMESTAMP},
                        new byte[][]{
                                TestDeltaHarness.packLongColumn(rk),
                                TestDeltaHarness.packIntColumn(rf),
                                TestDeltaHarness.packDoubleColumn(rd),
                                TestDeltaHarness.packVarcharColumn(rvc),
                                TestDeltaHarness.packLongColumn(rts)
                        }
                );
                final ObjList<TestDeltaHarness.RunFileSpec> rl = new ObjList<>();
                rl.add(runSpec);
                final ObjList<TestDeltaHarness.WindowSpec> ws = new ObjList<>();
                if (isParquet) {
                    ws.add(new TestDeltaHarness.WindowSpec(0L, 50L, false, false, rl));
                    ws.add(new TestDeltaHarness.WindowSpec(50L, 50L, false, false, new ObjList<>()));
                } else {
                    ws.add(new TestDeltaHarness.WindowSpec(0L, 100L, false, false, rl));
                }
                harness.registerPartition(new TestDeltaHarness.PartitionSpec(
                        DAY1_TS, PartitionBy.DAY, ColumnType.TIMESTAMP, tsId,
                        isParquet ? PartitionFrameSource.PARQUET : PartitionFrameSource.NATIVE,
                        txn, colVer, 0, 100L, 64,
                        new int[0], new int[0], ws
                ));
                markDeltaPartition(deltaEng, table, 0, DAY1_TS, false);

                final String[] oomQueries = {
                        // Phase 1 scan
                        "SELECT k, f, ts FROM " + table,
                        // Phase 2 selective late materialization
                        "SELECT k, d, vc, ts FROM " + table + " WHERE f = 1",
                        // Post-TopK IoDeltaRowFetch
                        "SELECT k, d, vc, ts FROM " + table + " WHERE f = 1 ORDER BY d DESC LIMIT 12"
                };

                final QueryEngine previousEngine = ctx.getQueryEngine();
                ctx.setQueryEngine(QueryEngine.BATCH);
                try {
                    for (String q : oomQueries) {
                        int oomHits = 0;
                        // QueryRegistry acquires a per-query MemoryTracker bounded by CAIRO_QUERY_MEMORY_LIMIT_BYTES
                        // and asserts zero leaked bytes when recycling the tracker on query teardown!
                        for (long limit : new long[]{256L, 2_048L, 8_192L, 32_768L}) {
                            setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, limit);
                            try {
                                final StringSink out = new StringSink();
                                TestUtils.printSql(compiler, ctx, q, out);
                            } catch (CairoException expected) {
                                Assert.assertTrue("expected out-of-memory CairoException: " + expected.getMessage(),
                                        expected.isOutOfMemory());
                                oomHits++;
                            } finally {
                                setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 0);
                            }
                        }
                        Assert.assertTrue("tight memory limits must trigger OOM on query: " + q
                                + " [windowPlans=" + harness.getWindowPlansCount()
                                + ", installExtents=" + harness.getInstallExtentsCalls() + "]", oomHits > 0);

                        // Recovery with ample memory limit succeeds cleanly with 0 tracker leak on PerQueryMemoryTracker!
                        setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 32L * 1024L * 1024L);
                        try {
                            final StringSink out = new StringSink();
                            TestUtils.printSql(compiler, ctx, q, out);
                            Assert.assertTrue(out.length() > 20);
                        } finally {
                            setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 0);
                        }
                    }
                } finally {
                    setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 0);
                    ctx.setQueryEngine(previousEngine);
                }
            }, wrappedCfg, LOG);
        } finally {
            engine.reloadTableNames();
        }
        harness.assertNoLeaks();
    }

    private void runCorruptRunFaultInjectionAndUnalignedEofTest(boolean isDirect) throws Exception {
        setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_MODE, isDirect ? "direct_io" : "io");
        setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_WORKER_COUNT, 2);

        final String table = "delta_fault_" + (isDirect ? "dio" : "io");
        final AtomicBoolean failRunOpen = new AtomicBoolean(false);
        final AtomicBoolean failRunRead = new AtomicBoolean(false);
        final AtomicReference<String> faultSuffix = new AtomicReference<>(".bin");
        final FilesFacade faultFf = new TestFilesFacadeImpl() {
            @Override
            public long openRO(LPSZ name) {
                if (failRunOpen.get() && io.questdb.std.str.Utf8s.endsWithAscii(name, faultSuffix.get())) {
                    return -1;
                }
                return super.openRO(name);
            }

            @Override
            public long openRODirect(LPSZ name) {
                if (failRunOpen.get() && io.questdb.std.str.Utf8s.endsWithAscii(name, faultSuffix.get())) {
                    return -1;
                }
                return super.openRODirect(name);
            }

            @Override
            public long openRONoCache(LPSZ name) {
                if (failRunOpen.get() && io.questdb.std.str.Utf8s.endsWithAscii(name, faultSuffix.get())) {
                    return -1;
                }
                return super.openRONoCache(name);
            }

            @Override
            public long read(long fd, long buf, long len, long offset) {
                if (failRunRead.get()) {
                    return -1;
                }
                return super.read(fd, buf, len, offset);
            }
        };

        final TestDeltaHarness harness = new TestDeltaHarness()
                .setExplicitIo(true)
                .setDirectIo(isDirect)
                .setPreinstalledExtentsRequired(true);
        final CairoConfiguration wrappedCfg = new CairoConfigurationWrapper(configuration) {
            @Override
            public @NotNull FilesFacade getFilesFacade() {
                return faultFf;
            }

            @Override
            public PartitionFrameDecoder newPartitionFrameDecoder() {
                return harness.newDecoder(this);
            }

            @Override
            public PartitionFrameStateFactory newPartitionFrameStateFactory(TableToken tableToken) {
                if (table.equals(tableToken.getTableName())) {
                    return harness.newStateFactory(this, tableToken);
                }
                return null;
            }
        };
        final TestWorkerPool pool = new TestWorkerPool("delta-fault", 2, Metrics.DISABLED, WorkerPoolMode.FIBER_HOST);
        engine.closeNameRegistry();
        try {
            TestUtils.execute(pool, (deltaEng, compiler, ctx) -> {
                deltaEng.getBatchTestHooks().setSmallDataShared(true);
                deltaEng.execute("CREATE TABLE " + table + " (k LONG, f INT, vc VARCHAR, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY", ctx);
                deltaEng.execute("""
                        INSERT INTO %s
                        SELECT x, (x % 5)::INT, 'base-' || x, timestamp_sequence('2024-01-01T00:00:00', 10_000_000)
                        FROM long_sequence(30)
                        """.replace("%s", table), ctx);
                final TableToken token = deltaEng.verifyTableName(table);
                final long txn;
                final long colVer;
                final int kId, fId, vcId, tsId;
                try (TableReader r = deltaEng.getReader(token)) {
                    r.openPartition(0);
                    txn = r.getTxFile().getPartitionNameTxn(0);
                    colVer = r.getColumnVersionReader().getVersion();
                    kId = r.getMetadata().getOriginalWriterIndex(0);
                    fId = r.getMetadata().getOriginalWriterIndex(1);
                    vcId = r.getMetadata().getOriginalWriterIndex(2);
                    tsId = r.getMetadata().getOriginalWriterIndex(3);
                }
                final int runRows = 4;
                final long[] rk = {501L, 502L, 503L, 504L};
                final int[] rf = {1, 2, 1, 3};
                final String[] rvc = {"unaligned-eof-0", "unaligned-eof-1", "unaligned-eof-2", "unaligned-eof-3"};
                final long[] rts = {DAY1_TS + 5_000_000L, DAY1_TS + 15_000_000L, DAY1_TS + 25_000_000L, DAY1_TS + 35_000_000L};
                final Path runPath = Path.of(wrappedCfg.getDbRoot(), token.getDirName(), "fault_run.bin");
                final TestDeltaHarness.RunFileSpec runSpec = TestDeltaHarness.writeRunFile(
                        runPath, 0, runRows,
                        new int[]{kId, fId, vcId, tsId},
                        new int[]{ColumnType.LONG, ColumnType.INT, ColumnType.VARCHAR, ColumnType.TIMESTAMP},
                        new byte[][]{
                                TestDeltaHarness.packLongColumn(rk),
                                TestDeltaHarness.packIntColumn(rf),
                                TestDeltaHarness.packVarcharColumn(rvc),
                                TestDeltaHarness.packLongColumn(rts)
                        }
                );
                // Append 137 trailing bytes so Run file has unaligned EOF (fileLen % 4096 != 0) under direct_io!
                final byte[] savedFull = Files.readAllBytes(runPath);
                final byte[] unalignedBytes = new byte[savedFull.length + 137];
                System.arraycopy(savedFull, 0, unalignedBytes, 0, savedFull.length);
                Files.write(runPath, unalignedBytes, StandardOpenOption.CREATE, StandardOpenOption.TRUNCATE_EXISTING, StandardOpenOption.WRITE);
                Assert.assertNotEquals(0L, Files.size(runPath) % 4096L);

                final ObjList<TestDeltaHarness.RunFileSpec> rl = new ObjList<>();
                rl.add(runSpec);
                final ObjList<TestDeltaHarness.WindowSpec> ws = new ObjList<>();
                ws.add(new TestDeltaHarness.WindowSpec(0L, 30L, false, false, rl));
                harness.registerPartition(new TestDeltaHarness.PartitionSpec(
                        DAY1_TS, PartitionBy.DAY, ColumnType.TIMESTAMP, tsId,
                        PartitionFrameSource.NATIVE, txn, colVer, 0, 30L, 64,
                        new int[0], new int[0], ws
                ));
                markDeltaPartition(deltaEng, table, 0, DAY1_TS, false);

                final QueryEngine previousEngine = ctx.getQueryEngine();
                ctx.setQueryEngine(QueryEngine.BATCH);
                try {
                    // 1. Unaligned EOF Run file succeeds cleanly under io & direct_io.
                    final StringSink okSink = new StringSink();
                    TestUtils.printSql(compiler, ctx, "SELECT k, vc FROM " + table + " WHERE f = 1 ORDER BY k", okSink);
                    Assert.assertTrue(okSink.toString().contains("501\tunaligned-eof-0"));
                    Assert.assertTrue(okSink.toString().contains("503\tunaligned-eof-2"));

                    // 2. !decoder.supportsLazyRemainingBase() fallback dispatches to materializeRemaining cleanly!
                    harness.setLazyRemainingBaseEnabled(false);
                    try {
                        final StringSink fallbackSink = new StringSink();
                        TestUtils.printSql(compiler, ctx, "SELECT k, vc FROM " + table + " WHERE f = 1 ORDER BY k", fallbackSink);
                        TestUtils.assertEquals(okSink, fallbackSink);
                    } finally {
                        harness.setLazyRemainingBaseEnabled(true);
                    }

                    // 3. Corrupt/truncated Run file (fileLen < offset + readLen) must throw CairoException (never silently clamp!).
                    Files.write(runPath, new byte[16], StandardOpenOption.CREATE, StandardOpenOption.TRUNCATE_EXISTING, StandardOpenOption.WRITE);
                    final CairoException truncErr = Assert.assertThrows(CairoException.class,
                            () -> TestUtils.printSql(compiler, ctx, "SELECT k, vc FROM " + table, new StringSink()));
                    TestUtils.assertContains(truncErr.getFlyweightMessage(), "delta extent out of file bounds");
                    Files.write(runPath, unalignedBytes, StandardOpenOption.CREATE, StandardOpenOption.TRUNCATE_EXISTING, StandardOpenOption.WRITE);

                    // 4. TestFilesFacadeImpl open fault -> clean CairoException + recovery!
                    failRunOpen.set(true);
                    try {
                        Assert.assertThrows(CairoException.class,
                                () -> TestUtils.printSql(compiler, ctx, "SELECT k, vc FROM " + table, new StringSink()));
                    } finally {
                        failRunOpen.set(false);
                    }

                    // 5. TestFilesFacadeImpl read fault -> clean CairoException + recovery!
                    failRunRead.set(true);
                    try {
                        Assert.assertThrows(CairoException.class,
                                () -> TestUtils.printSql(compiler, ctx, "SELECT k, vc FROM " + table, new StringSink()));
                    } finally {
                        failRunRead.set(false);
                    }

                    // 6. Table recovers completely after all injected faults!
                    final StringSink afterFault = new StringSink();
                    TestUtils.printSql(compiler, ctx, "SELECT k, vc FROM " + table + " WHERE f = 1 ORDER BY k", afterFault);
                    TestUtils.assertEquals(okSink, afterFault);
                } finally {
                    ctx.setQueryEngine(previousEngine);
                }
            }, wrappedCfg, LOG);
        } finally {
            engine.reloadTableNames();
        }
        harness.assertNoLeaks();
    }

    private void runCursorReuseAndBindVariablesTest(boolean isParquet) throws Exception {
        setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_ROW_GROUP_SIZE, 40);
        setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_MODE, "io");
        setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_WORKER_COUNT, 2);
        setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_COMPRESSION_CODEC, "uncompressed");

        final String table = "delta_bind_" + (isParquet ? "pq" : "nat");
        final TestDeltaHarness harness = new TestDeltaHarness()
                .setExplicitIo(true)
                .setDirectIo(false)
                .setPreinstalledExtentsRequired(true);
        final CairoConfiguration wrappedCfg = wrapWithHarness(harness, table);
        final TestWorkerPool pool = new TestWorkerPool("delta-bind", 2, Metrics.DISABLED, WorkerPoolMode.FIBER_HOST);
        engine.closeNameRegistry();
        try {
            TestUtils.execute(pool, (deltaEng, compiler, ctx) -> {
                deltaEng.getBatchTestHooks().setSmallDataShared(true);
                deltaEng.execute("CREATE TABLE " + table + " (k LONG, f INT, d DOUBLE, vc VARCHAR, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY", ctx);
                deltaEng.execute("""
                        INSERT INTO %s
                        SELECT x, (x % 5)::INT, x * 2.0, rpad('bind-base-' || x, 96, '.'),
                               timestamp_sequence('2024-01-01T00:00:00', 10_000_000)
                        FROM long_sequence(80)
                        """.replace("%s", table), ctx);
                if (isParquet) {
                    deltaEng.execute("INSERT INTO " + table + " VALUES (0, 0, 0.0, 'hot', '2024-01-02T00:00:00')", ctx);
                    deltaEng.execute("ALTER TABLE " + table + " CONVERT PARTITION TO PARQUET LIST '2024-01-01'", ctx);
                }
                final TableToken token = deltaEng.verifyTableName(table);
                final long txn;
                final long colVer;
                final int kId, fId, dId, vcId, tsId;
                try (TableReader r = deltaEng.getReader(token)) {
                    r.openPartition(0);
                    txn = r.getTxFile().getPartitionNameTxn(0);
                    colVer = r.getColumnVersionReader().getVersion();
                    kId = r.getMetadata().getOriginalWriterIndex(0);
                    fId = r.getMetadata().getOriginalWriterIndex(1);
                    dId = r.getMetadata().getOriginalWriterIndex(2);
                    vcId = r.getMetadata().getOriginalWriterIndex(3);
                    tsId = r.getMetadata().getOriginalWriterIndex(4);
                }
                final int runRows = 10;
                final long[] rk = new long[runRows];
                final int[] rf = new int[runRows];
                final double[] rd = new double[runRows];
                final String[] rvc = new String[runRows];
                final long[] rts = new long[runRows];
                for (int i = 0; i < runRows; i++) {
                    rk[i] = 30_000L + i;
                    rf[i] = i % 5;
                    rd[i] = 5_000.0 + i;
                    rvc[i] = padPayload("bind-run-" + i);
                    rts[i] = DAY1_TS + (long) i * 20_000_000L + 5_000_000L;
                }
                final Path runPath = Path.of(wrappedCfg.getDbRoot(), token.getDirName(), "bind_run.bin");
                final TestDeltaHarness.RunFileSpec runSpec = TestDeltaHarness.writeRunFile(
                        runPath, 0, runRows,
                        new int[]{kId, fId, dId, vcId, tsId},
                        new int[]{ColumnType.LONG, ColumnType.INT, ColumnType.DOUBLE, ColumnType.VARCHAR, ColumnType.TIMESTAMP},
                        new byte[][]{
                                TestDeltaHarness.packLongColumn(rk),
                                TestDeltaHarness.packIntColumn(rf),
                                TestDeltaHarness.packDoubleColumn(rd),
                                TestDeltaHarness.packVarcharColumn(rvc),
                                TestDeltaHarness.packLongColumn(rts)
                        }
                );
                final ObjList<TestDeltaHarness.RunFileSpec> rl = new ObjList<>();
                rl.add(runSpec);
                final ObjList<TestDeltaHarness.WindowSpec> ws = new ObjList<>();
                if (isParquet) {
                    ws.add(new TestDeltaHarness.WindowSpec(0L, 40L, false, false, rl));
                    ws.add(new TestDeltaHarness.WindowSpec(40L, 40L, false, false, new ObjList<>()));
                } else {
                    ws.add(new TestDeltaHarness.WindowSpec(0L, 80L, false, false, rl));
                }
                harness.registerPartition(new TestDeltaHarness.PartitionSpec(
                        DAY1_TS, PartitionBy.DAY, ColumnType.TIMESTAMP, tsId,
                        isParquet ? PartitionFrameSource.PARQUET : PartitionFrameSource.NATIVE,
                        txn, colVer, 0, 80L, 64,
                        new int[0], new int[0], ws
                ));
                markDeltaPartition(deltaEng, table, 0, DAY1_TS, false);

                final BindVariableService prevBvs = ctx.getBindVariableService();
                final BindVariableService bvs = new BindVariableServiceImpl(deltaEng.getConfiguration());
                ((SqlExecutionContextImpl) ctx).with(ctx.getSecurityContext(), bvs, null);
                final QueryEngine previousEngine = ctx.getQueryEngine();
                ctx.setQueryEngine(QueryEngine.BATCH);
                try {
                    bvs.setInt(0, 1);
                    try (RecordCursorFactory factory = compiler.compile(
                            "SELECT k, d, vc, ts FROM " + table + " WHERE f = $1 ORDER BY d DESC LIMIT 8", ctx
                    ).getRecordCursorFactory()) {
                        final StringSink run1 = new StringSink();
                        final StringSink run1Again = new StringSink();
                        final StringSink runZero = new StringSink();
                        final StringSink run2 = new StringSink();
                        final int[] bindValues = {1, 999, 2, 1};
                        final StringSink[] targets = {run1, runZero, run2, run1Again};
                        setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 32L * 1024L * 1024L);
                        try {
                            for (int i = 0; i < bindValues.length; i++) {
                                bvs.setInt(0, bindValues[i]);
                                try (RecordCursor cursor = factory.getCursor(ctx)) {
                                    CursorPrinter.println(cursor, factory.getMetadata(), targets[i], true, false);
                                    if (i == 0) {
                                        final StringSink rewound = new StringSink();
                                        cursor.toTop();
                                        CursorPrinter.println(cursor, factory.getMetadata(), rewound, true, false);
                                        TestUtils.assertEquals(targets[i], rewound);
                                    }
                                }
                            }
                        } finally {
                            setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 0);
                        }
                        TestUtils.assertEquals("repeated execution with same bind var must match", run1, run1Again);
                        Assert.assertEquals("k\td\tvc\tts\n", runZero.toString());
                        Assert.assertTrue(run1.toString().contains("bind-run-1"));
                        Assert.assertTrue(run2.toString().contains("bind-run-2"));
                    }
                } finally {
                    ((SqlExecutionContextImpl) ctx).with(ctx.getSecurityContext(), prevBvs, null);
                    ctx.setQueryEngine(previousEngine);
                }
            }, wrappedCfg, LOG);
        } finally {
            engine.reloadTableNames();
        }
        harness.assertNoLeaks();
    }

    @Test
    public void testIoPartitionReleaseReacquireRaceSafetyAcrossCancellationAndRewind() throws Exception {
        // Exercises the window between open.settle() (isPending=false) and Open.complete()
        // acquiring synchronized(IoPartition.this): release() must gate hand-off on openQueue != null
        // and acquire() must reject reuse while isHandedOff || openQueue != null, preventing snapshot
        // UAF or double-close across rapid release/reacquire and query cancellation/rewind.
        assertMemoryLeak(() -> {
            final String table = "t_delta_iopart_race";
            final TestDeltaHarness harness = new TestDeltaHarness();
            harness.setDirectIo(false);
            final CairoConfiguration wrappedCfg = wrapWithHarness(harness, table);
            engine.closeNameRegistry();
            try {
                TestUtils.execute(null, (deltaEng, compiler, ctx) -> {
                    deltaEng.execute("CREATE TABLE " + table + " (k LONG, f INT, v VARCHAR, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL", ctx);
                    deltaEng.execute("""
                            INSERT INTO %s
                            SELECT x, (x %% 4)::INT, 'base-' || x, timestamp_sequence('2024-01-01T00:00:00', 1_000_000)
                            FROM long_sequence(64)
                            """.formatted(table), ctx);
                    try (FileReadPool pool = new FileReadPool(wrappedCfg.getFilesFacade(), 2)) {
                        final TableToken token = deltaEng.verifyTableName(table);
                        final long txn;
                        final long colVer;
                        final int kId, fId, vId, tsId;
                        final long metaVer;
                        final FullPartitionFrameCursorFactory frames;
                        try (TableReader r = deltaEng.getReader(token)) {
                            Assert.assertEquals(64, r.openPartition(0));
                            txn = r.getTxFile().getPartitionNameTxn(0);
                            colVer = r.getColumnVersionReader().getVersion();
                            kId = r.getMetadata().getOriginalWriterIndex(0);
                            fId = r.getMetadata().getOriginalWriterIndex(1);
                            vId = r.getMetadata().getOriginalWriterIndex(2);
                            tsId = r.getMetadata().getOriginalWriterIndex(3);
                            metaVer = r.getMetadataVersion();
                            frames = new FullPartitionFrameCursorFactory(
                                    token, metaVer, TestUtils.tableDescriptor(r.getMetadata()),
                                    PartitionFrameCursorFactory.ORDER_ASC, null, false
                            );
                        }
                        final Path runPath = Path.of(wrappedCfg.getDbRoot(), token.getDirName(), "race_run.bin");
                        final TestDeltaHarness.RunFileSpec runSpec = TestDeltaHarness.writeRunFile(
                                runPath, 0, 2,
                                new int[]{kId, fId, vId, tsId},
                                new int[]{ColumnType.LONG, ColumnType.INT, ColumnType.VARCHAR, ColumnType.TIMESTAMP},
                                new byte[][]{
                                        TestDeltaHarness.packLongColumn(new long[]{1000L, 1001L}),
                                        TestDeltaHarness.packIntColumn(new int[]{1, 2}),
                                        TestDeltaHarness.packVarcharColumn(new String[]{"r0", "r1"}),
                                        TestDeltaHarness.packLongColumn(new long[]{DAY1_TS + 100L, DAY1_TS + 200L})
                                }
                        );
                        final ObjList<TestDeltaHarness.RunFileSpec> rl = new ObjList<>();
                        rl.add(runSpec);
                        final ObjList<TestDeltaHarness.WindowSpec> ws = new ObjList<>();
                        ws.add(new TestDeltaHarness.WindowSpec(0L, 64L, false, false, rl));
                        harness.registerPartition(new TestDeltaHarness.PartitionSpec(
                                DAY1_TS, PartitionBy.DAY, ColumnType.TIMESTAMP, tsId,
                                PartitionFrameSource.NATIVE, txn, colVer, 0, 64L, 64,
                                new int[0], new int[0], ws
                        ));
                        markDeltaPartition(deltaEng, table, 0, DAY1_TS, false);

                        final AtomicBoolean isBlockingFirstOpen = new AtomicBoolean(true);
                        final CountDownLatch openEntered = new CountDownLatch(1);
                        final CountDownLatch allowOpenFinish = new CountDownLatch(1);
                        final FilesFacade gatedFf = new TestFilesFacadeImpl() {
                            @Override
                            public long openRONoCache(LPSZ name) {
                                if (isBlockingFirstOpen.compareAndSet(true, false)) {
                                    openEntered.countDown();
                                    try {
                                        allowOpenFinish.await(10, TimeUnit.SECONDS);
                                    } catch (InterruptedException e) {
                                        Thread.currentThread().interrupt();
                                    }
                                }
                                return super.openRONoCache(name);
                            }
                        };
                        final CairoConfiguration gatedCfg = new CairoConfigurationWrapper(wrappedCfg) {
                            @Override
                            public FilesFacade getFilesFacade() {
                                return gatedFf;
                            }
                        };
                        final AtomicInteger handOffs = new AtomicInteger();
                        final AtomicInteger settled = new AtomicInteger();
                        pool.setTaskReleaseObserver(new FileTask.ReleaseObserver() {
                            @Override
                            public void onHandOff(FileTask task) {
                                handOffs.incrementAndGet();
                            }

                            @Override
                            public void onSettled(FileTask task) {
                                settled.incrementAndGet();
                            }
                        });
                        final IntList cols = new IntList();
                        cols.add(0);
                        cols.add(1);
                        cols.add(2);
                        cols.add(3);
                        try (FullPartitionFrameCursorFactory managedFrames = frames;
                             AbstractPartitionFrameCursorFactory.Snapshot snapshot = new AbstractPartitionFrameCursorFactory.Snapshot();
                             FileReadQueue queue = pool.acquireQueue();
                             IoTableReader io = new IoTableReader(gatedCfg)) {
                            managedFrames.setSnapshotColumns(cols, true);
                            managedFrames.setSnapshot(snapshot);
                            final TableReader reader = managedFrames.openReader(ctx, cols);
                            try {
                                io.of(reader, cols, false, false, queue);

                                // Part A: deterministic hand-off while Open is blocked in openRONoCache.
                                final IoPartition blocked = io.acquirePartition(0);
                                Assert.assertTrue("open task must enter openRONoCache", openEntered.await(10, TimeUnit.SECONDS));
                                blocked.release();
                                Assert.assertEquals("releasing running open must hand off deterministically", 1, handOffs.get());
                                Assert.assertEquals("handed-off open must not have settled yet", 0, settled.get());
                                final IoPartition fresh = io.acquirePartition(0);
                                Assert.assertNotSame("acquire must allocate a fresh IoPartition while prior open is handed off", blocked, fresh);
                                allowOpenFinish.countDown();
                                while (fresh.getPendingOpen() != null) {
                                    Thread.onSpinWait();
                                }
                                fresh.checkFiles();
                                Assert.assertTrue("fresh partition must carry Delta state", fresh.isDelta());
                                Assert.assertFalse("fresh partition must clear isPendingDelta", fresh.isPendingDelta());
                                fresh.release();
                                Assert.assertTrue("pool must drain deterministic hand-off", pool.awaitIdle(10_000));
                                Assert.assertEquals("deterministic hand-off must settle", 1, settled.get());

                                // Part B: tight 400-iteration race loop targeting open.settle() -> Open.complete().
                                for (int iter = 0; iter < 400; iter++) {
                                    final IoPartition p1 = io.acquirePartition(0);
                                    if ((iter & 1) == 0) {
                                        // Spin until open.settle() clears isPending -- racing right before Open.complete().
                                        while (p1.getPendingOpen() != null) {
                                            Thread.onSpinWait();
                                        }
                                    }
                                    final int handOffsBefore = handOffs.get();
                                    final int settledBefore = settled.get();
                                    p1.release();
                                    final boolean isHandedOffNow = handOffs.get() > handOffsBefore;
                                    final IoPartition p2 = io.acquirePartition(0);
                                    if (isHandedOffNow && settled.get() == settledBefore) {
                                        Assert.assertNotSame(
                                                "handed-off IoPartition must never be reused before Open.complete() settles",
                                                p1, p2
                                        );
                                    }
                                    while (p2.getPendingOpen() != null) {
                                        Thread.onSpinWait();
                                    }
                                    p2.checkFiles();
                                    Assert.assertTrue("bound partition must carry Delta state", p2.isDelta());
                                    Assert.assertFalse("bound partition must clear isPendingDelta", p2.isPendingDelta());
                                    p2.release();
                                }
                                Assert.assertTrue("pool must drain all handed-off opens", pool.awaitIdle(10_000));
                                Assert.assertEquals("every handed-off open must settle cleanly", handOffs.get(), settled.get());
                                io.clear();
                            } finally {
                                allowOpenFinish.countDown();
                                reader.releaseFrameCursor();
                            }
                        } finally {
                            pool.setTaskReleaseObserver(null);
                        }
                    }
                }, wrappedCfg, LOG);
            } finally {
                engine.reloadTableNames();
            }
            harness.assertNoLeaks();
        });
    }

    @Test
    public void testSparseNativeVarcharNullsInlinedAndBaseOnlyZeroCopy() throws Exception {
        // M6-C2 & M6-H3 & M6-H4:
        // Selective filter (<15% survivors) on a Delta native table with NULL, empty, inlined, and
        // external VARCHAR values + all fixed widths across BOTH a base-only window (zero-copy
        // view.mapIndexed) AND a merged Delta window (compactSelectedColumn zero-payload-copy aux
        // gather with rebased NULL/inlined offsets, validated by TestDeltaHarness.validateVarcharAuxBounds).
        assertMemoryLeak(() -> {
            setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_MODE, "io");
            setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_WORKER_COUNT, 2);

            final String table = "delta_m6_sparse_nat";
            final String refTable = "ref_m6_sparse_nat";
            final TestDeltaHarness harness = new TestDeltaHarness()
                    .setExplicitIo(true)
                    .setDirectIo(false)
                    .setPreinstalledExtentsRequired(true)
                    .setCoalescePermilleOverride(0);
            final CairoConfiguration wrappedCfg = wrapWithHarness(harness, table);
            final TestWorkerPool pool = new TestWorkerPool("delta-m6-sparse", 2, Metrics.DISABLED, WorkerPoolMode.FIBER_HOST);
            engine.closeNameRegistry();
            try {
                TestUtils.execute(pool, (deltaEng, compiler, ctx) -> {
                    deltaEng.getBatchTestHooks().setSmallDataShared(true);
                    final String ddl = """
                            CREATE TABLE %s (
                                k LONG,
                                f INT,
                                b BYTE,
                                sh SHORT,
                                fl FLOAT,
                                d DOUBLE,
                                u UUID,
                                l256 LONG256,
                                vc VARCHAR,
                                ts TIMESTAMP
                            ) TIMESTAMP(ts) PARTITION BY DAY""";
                    deltaEng.execute(ddl.replace("%s", table), ctx);
                    deltaEng.execute(ddl.replace("%s", refTable), ctx);

                    // 200 rows: window 0 [0..100) merged Delta, window 1 [100..200) base-only!
                    // Mix NULL, empty '', short inlined ('in-X'), and long external (>96B) VARCHAR rows,
                    // specifically making selective rows (f = 1) hit NULL, inlined, and external rows!
                    final String insertBase = """
                            INSERT INTO %s
                            SELECT
                                x,
                                (x % 10)::INT,
                                (x % 120)::BYTE,
                                (x % 10000)::SHORT,
                                (x * 0.25)::FLOAT,
                                x * 1.5,
                                '11111111-1111-1111-1111-' || lpad(x::STRING, 12, '0'),
                                cast(x as LONG256),
                                CASE
                                    WHEN x % 30 = 1 THEN NULL
                                    WHEN x % 30 = 11 THEN ''
                                    WHEN x % 30 = 21 THEN 'in-' || (x % 9)
                                    ELSE rpad('external-payload-row-' || x || '-', 96, 'z')
                                END,
                                timestamp_sequence('2024-01-01T00:00:00', 10_000_000)
                            FROM long_sequence(200)""";
                    deltaEng.execute(insertBase.replace("%s", table), ctx);
                    deltaEng.execute(insertBase.replace("%s", refTable), ctx);

                    final TableToken token = deltaEng.verifyTableName(table);
                    final long txn;
                    final long colVer;
                    final int[] colIds = new int[10];
                    try (TableReader r = deltaEng.getReader(token)) {
                        Assert.assertEquals(200, r.openPartition(0));
                        txn = r.getTxFile().getPartitionNameTxn(0);
                        colVer = r.getColumnVersionReader().getVersion();
                        for (int c = 0; c < 10; c++) {
                            colIds[c] = r.getMetadata().getOriginalWriterIndex(c);
                        }
                    }

                    // One Delta Run in window 0 with 4 rows (k, f, d, vc, ts)
                    final long[] rk = {5001L, 5002L, 5003L, 5004L};
                    final int[] rf = {1, 2, 1, 3};
                    final double[] rd = {101.5, 102.5, 103.5, 104.5};
                    final String[] rvc = {null, "short", padPayload("run-ext-row-2"), ""};
                    final long[] rts = {
                            DAY1_TS + 5_000_000L,
                            DAY1_TS + 15_000_000L,
                            DAY1_TS + 25_000_000L,
                            DAY1_TS + 35_000_000L
                    };
                    final Path runPath = Path.of(wrappedCfg.getDbRoot(), token.getDirName(), "m6_sparse_run_0.bin");
                    final TestDeltaHarness.RunFileSpec runSpec = TestDeltaHarness.writeRunFile(
                            runPath, 0, 4,
                            new int[]{colIds[0], colIds[1], colIds[5], colIds[8], colIds[9]},
                            new int[]{ColumnType.LONG, ColumnType.INT, ColumnType.DOUBLE, ColumnType.VARCHAR, ColumnType.TIMESTAMP},
                            new byte[][]{
                                    TestDeltaHarness.packLongColumn(rk),
                                    TestDeltaHarness.packIntColumn(rf),
                                    TestDeltaHarness.packDoubleColumn(rd),
                                    TestDeltaHarness.packVarcharColumn(rvc),
                                    TestDeltaHarness.packLongColumn(rts)
                            }
                    );
                    for (int i = 0; i < 4; i++) {
                        final String vcLit = rvc[i] == null ? "NULL" : "'" + rvc[i] + "'";
                        deltaEng.execute(
                                "INSERT INTO " + refTable + " VALUES ("
                                        + rk[i] + ", " + rf[i] + ", 0::BYTE, 0::SHORT, NaN::FLOAT, " + rd[i]
                                        + ", NULL, NULL, " + vcLit + ", " + rts[i] + "::TIMESTAMP)",
                                ctx
                        );
                    }

                    final ObjList<TestDeltaHarness.RunFileSpec> w0Runs = new ObjList<>();
                    w0Runs.add(runSpec);
                    final ObjList<TestDeltaHarness.WindowSpec> windows = new ObjList<>();
                    windows.add(new TestDeltaHarness.WindowSpec(0L, 100L, false, false, w0Runs));
                    windows.add(new TestDeltaHarness.WindowSpec(100L, 100L, false, false, new ObjList<>())); // base-only!
                    harness.registerPartition(new TestDeltaHarness.PartitionSpec(
                            DAY1_TS, PartitionBy.DAY, ColumnType.TIMESTAMP, colIds[9],
                            PartitionFrameSource.NATIVE, txn, colVer, 0, 200L, 64,
                            new int[0], new int[0], windows
                    ));
                    markDeltaPartition(deltaEng, table, 0, DAY1_TS, false);

                    final String[] queries = {
                            "SELECT ts, k, f, b, sh, fl, d, u, l256, vc FROM %s WHERE f = 1 ORDER BY ts, k",
                            "SELECT ts, k, f, b, sh, fl, d, u, l256, vc FROM %s WHERE f = 1 ORDER BY ts DESC, k DESC",
                            "SELECT vc, count(), sum(k) FROM %s WHERE f = 1 GROUP BY vc ORDER BY vc",
                            "SELECT ts, k, vc FROM %s WHERE f = 1 ORDER BY vc, k LIMIT 15"
                    };
                    final StringSink refSink = new StringSink();
                    final StringSink actSink = new StringSink();
                    final QueryEngine previousEngine = ctx.getQueryEngine();
                    ctx.setQueryEngine(QueryEngine.BATCH);
                    try {
                        for (int qi = 0; qi < queries.length; qi++) {
                            final String q = queries[qi];
                            refSink.clear();
                            actSink.clear();
                            TestUtils.printSql(compiler, ctx, q.replace("%s", refTable), refSink);
                            TestUtils.printSql(compiler, ctx, q.replace("%s", table), actSink);
                            TestUtils.assertEquals("sparse m6 q=" + q, refSink, actSink);
                            if (qi == 0) {
                                // 20 base rows (x=1,11..191) + 2 run rows (5001, 5003) + header = 23 lines.
                                Assert.assertEquals(23L, actSink.toString().lines().count());
                            }
                        }
                    } finally {
                        ctx.setQueryEngine(previousEngine);
                    }
                    Assert.assertTrue("Phase 2 materializeRemainingWithBase must run on selective filter",
                            harness.getMaterializeRemainingWithBaseCalls() > 0);
                }, wrappedCfg, LOG);
            } finally {
                engine.reloadTableNames();
            }
            harness.assertNoLeaks();
        });
    }

    @Test
    public void testDeltaExtentReadsRejectsOutOfBoundsPathAndCleansUpOpenFailure() throws Exception {
        // M6-H5 & M6-M7:
        // 1) Out-of-bounds / negative pathOff / pathLen in extent plan descriptors throws
        //    CairoException cleanly (never reads out-of-bounds native memory), zero leaks.
        // 2) Open failure on the 2nd Run file closes the 1st opened FD cleanly and leaves
        //    zero open FDs or memory leaks.
        assertMemoryLeak(() -> {
            setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_MODE, "io");
            setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_WORKER_COUNT, 1);

            final String table = "delta_m6_ext_err";
            final TestDeltaHarness harness = new TestDeltaHarness()
                    .setExplicitIo(true)
                    .setDirectIo(false)
                    .setPreinstalledExtentsRequired(true);

            final AtomicInteger openCount = new AtomicInteger();
            final java.util.Set<Long> openRunFds = java.util.concurrent.ConcurrentHashMap.newKeySet();
            final AtomicBoolean failSecondOpen = new AtomicBoolean(false);
            final FilesFacade trackingFf = new TestFilesFacadeImpl() {
                @Override
                public boolean close(long fd) {
                    openRunFds.remove(fd);
                    return super.close(fd);
                }

                @Override
                public long openRO(LPSZ name) {
                    if (failSecondOpen.get() && io.questdb.std.str.Utf8s.endsWithAscii(name, "_run_1.bin")) {
                        return -1;
                    }
                    final long fd = super.openRO(name);
                    if (fd >= 0 && io.questdb.std.str.Utf8s.endsWithAscii(name, ".bin")) {
                        openCount.incrementAndGet();
                        openRunFds.add(fd);
                    }
                    return fd;
                }

                @Override
                public long openRODirect(LPSZ name) {
                    if (failSecondOpen.get() && io.questdb.std.str.Utf8s.endsWithAscii(name, "_run_1.bin")) {
                        return -1;
                    }
                    final long fd = super.openRODirect(name);
                    if (fd >= 0 && io.questdb.std.str.Utf8s.endsWithAscii(name, ".bin")) {
                        openCount.incrementAndGet();
                        openRunFds.add(fd);
                    }
                    return fd;
                }

                @Override
                public long openRONoCache(LPSZ name) {
                    if (failSecondOpen.get() && io.questdb.std.str.Utf8s.endsWithAscii(name, "_run_1.bin")) {
                        return -1;
                    }
                    final long fd = super.openRONoCache(name);
                    if (fd >= 0 && io.questdb.std.str.Utf8s.endsWithAscii(name, ".bin")) {
                        openCount.incrementAndGet();
                        openRunFds.add(fd);
                    }
                    return fd;
                }
            };
            final CairoConfiguration wrappedCfg = new CairoConfigurationWrapper(configuration) {
                @Override
                public FilesFacade getFilesFacade() {
                    return trackingFf;
                }

                @Override
                public PartitionFrameDecoder newPartitionFrameDecoder() {
                    return harness.newDecoder(this);
                }

                @Override
                public PartitionFrameStateFactory newPartitionFrameStateFactory(TableToken tableToken) {
                    if (table.equals(tableToken.getTableName())) {
                        return harness.newStateFactory(this, tableToken);
                    }
                    return null;
                }
            };

            final TestWorkerPool pool = new TestWorkerPool("delta-m6-err", 1, Metrics.DISABLED, WorkerPoolMode.FIBER_HOST);
            engine.closeNameRegistry();
            try {
                TestUtils.execute(pool, (deltaEng, compiler, ctx) -> {
                    deltaEng.getBatchTestHooks().setSmallDataShared(true);
                    deltaEng.execute("CREATE TABLE " + table + " (k LONG, vc VARCHAR, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY", ctx);
                    deltaEng.execute("INSERT INTO " + table + " SELECT x, 'v-' || x, timestamp_sequence('2024-01-01T00:00:00', 10_000_000) FROM long_sequence(50)", ctx);

                    final TableToken token = deltaEng.verifyTableName(table);
                    final long txn;
                    final long colVer;
                    final int kId, vcId, tsId;
                    try (TableReader r = deltaEng.getReader(token)) {
                        Assert.assertEquals(50, r.openPartition(0));
                        txn = r.getTxFile().getPartitionNameTxn(0);
                        colVer = r.getColumnVersionReader().getVersion();
                        kId = r.getMetadata().getOriginalWriterIndex(0);
                        vcId = r.getMetadata().getOriginalWriterIndex(1);
                        tsId = r.getMetadata().getOriginalWriterIndex(2);
                    }

                    final Path r0Path = Path.of(wrappedCfg.getDbRoot(), token.getDirName(), "err_run_0.bin");
                    final Path r1Path = Path.of(wrappedCfg.getDbRoot(), token.getDirName(), "err_run_1.bin");
                    final TestDeltaHarness.RunFileSpec r0 = TestDeltaHarness.writeRunFile(
                            r0Path, 0, 2,
                            new int[]{kId, vcId, tsId},
                            new int[]{ColumnType.LONG, ColumnType.VARCHAR, ColumnType.TIMESTAMP},
                            new byte[][]{
                                    TestDeltaHarness.packLongColumn(new long[]{1001L, 1002L}),
                                    TestDeltaHarness.packVarcharColumn(new String[]{"a", "b"}),
                                    TestDeltaHarness.packLongColumn(new long[]{DAY1_TS + 1_000L, DAY1_TS + 2_000L})
                            }
                    );
                    final TestDeltaHarness.RunFileSpec r1 = TestDeltaHarness.writeRunFile(
                            r1Path, 1, 2,
                            new int[]{kId, vcId, tsId},
                            new int[]{ColumnType.LONG, ColumnType.VARCHAR, ColumnType.TIMESTAMP},
                            new byte[][]{
                                    TestDeltaHarness.packLongColumn(new long[]{2001L, 2002L}),
                                    TestDeltaHarness.packVarcharColumn(new String[]{"c", "d"}),
                                    TestDeltaHarness.packLongColumn(new long[]{DAY1_TS + 3_000L, DAY1_TS + 4_000L})
                            }
                    );
                    final ObjList<TestDeltaHarness.RunFileSpec> runs = new ObjList<>();
                    runs.add(r0);
                    runs.add(r1);
                    final ObjList<TestDeltaHarness.WindowSpec> windows = new ObjList<>();
                    windows.add(new TestDeltaHarness.WindowSpec(0L, 50L, false, false, runs));
                    harness.registerPartition(new TestDeltaHarness.PartitionSpec(
                            DAY1_TS, PartitionBy.DAY, ColumnType.TIMESTAMP, tsId,
                            PartitionFrameSource.NATIVE, txn, colVer, 0, 50L, 32,
                            new int[0], new int[0], windows
                    ));
                    markDeltaPartition(deltaEng, table, 0, DAY1_TS, false);

                    // 1. Out-of-bounds pathOff / pathLen (overflow, negative offset, negative len).
                    final long[] badPathSpecs = {
                            (1_000_000L & 0xFFFF_FFFFL) | (16L << 32), // pathOff > pathsSize
                            ((-1L) & 0xFFFF_FFFFL) | (16L << 32),      // negative pathOff
                            (0L) | (((-4L) & 0xFFFF_FFFFL) << 32),     // negative pathLen
                            (Integer.MAX_VALUE & 0xFFFF_FFFFL) | ((100L) << 32) // sum > Integer.MAX_VALUE
                    };
                    final QueryEngine previousEngine = ctx.getQueryEngine();
                    for (long badSpec : badPathSpecs) {
                        harness.setCorruptExtentPathOffLen(badSpec);
                        ctx.setQueryEngine(QueryEngine.BATCH);
                        try {
                            final CairoException err = Assert.assertThrows(CairoException.class, () -> {
                                try (RecordCursorFactory f = compiler.compile("SELECT k, vc, ts FROM " + table, ctx).getRecordCursorFactory();
                                     RecordCursor c = f.getCursor(ctx)) {
                                    while (c.hasNext()) {
                                        c.getRecord().getLong(0);
                                    }
                                }
                            });
                            Assert.assertTrue("expected out-of-bounds path error, got: " + err.getMessage(),
                                    err.getMessage().contains("out of bounds"));
                        } finally {
                            ctx.setQueryEngine(previousEngine);
                            harness.setCorruptExtentPathOffLen(Long.MIN_VALUE);
                        }
                    }

                    // 2. Open failure on 2nd Run file closes 1st FD cleanly and query recovers afterwards.
                    failSecondOpen.set(true);
                    ctx.setQueryEngine(QueryEngine.BATCH);
                    try {
                        Assert.assertThrows(CairoException.class, () -> {
                            try (RecordCursorFactory f = compiler.compile("SELECT k, vc, ts FROM " + table, ctx).getRecordCursorFactory();
                                 RecordCursor c = f.getCursor(ctx)) {
                                while (c.hasNext()) {
                                    c.getRecord().getLong(0);
                                }
                            }
                        });
                    } finally {
                        failSecondOpen.set(false);
                        ctx.setQueryEngine(previousEngine);
                    }
                    // Subsequent normal query succeeds and leaves zero leaked Run FDs.
                    ctx.setQueryEngine(QueryEngine.BATCH);
                    try (RecordCursorFactory f = compiler.compile("SELECT count() FROM " + table, ctx).getRecordCursorFactory();
                         RecordCursor c = f.getCursor(ctx)) {
                        Assert.assertTrue(c.hasNext());
                        Assert.assertEquals(54L, c.getRecord().getLong(0));
                    } finally {
                        ctx.setQueryEngine(previousEngine);
                    }
                    Assert.assertTrue("openRO must have run", openCount.get() > 0);
                    Assert.assertTrue("zero leaked Run FDs across error and recovery: " + openRunFds, openRunFds.isEmpty());
                }, wrappedCfg, LOG);
            } finally {
                engine.reloadTableNames();
            }
            harness.assertNoLeaks();
        });
    }

    @Test
    public void testDeltaMemoryLimitAndBaseOnlyParquetPruningAndDictExec() throws Exception {
        // M6-H6, M6-H7, M6-M6:
        // 1) Tight CAIRO_QUERY_MEMORY_LIMIT_BYTES on a 2-worker Delta explicit-IO query with
        //    multiple subframes & ORDER BY (proving WindowPin single-counting + backpressure wiring).
        // 2) Multi-RG Parquet Delta partition with base-only windows + Delta window exercising
        //    Parquet row-group pruning and dictionary execution with exact baseline parity.
        assertMemoryLeak(() -> {
            setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_ROW_GROUP_SIZE, 50);
            setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_COMPRESSION_CODEC, "uncompressed");
            setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_MODE, "io");
            setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_WORKER_COUNT, 2);

            final String table = "delta_m6_pq_prune";
            final String refTable = "ref_m6_pq_prune";
            final TestDeltaHarness harness = new TestDeltaHarness()
                    .setExplicitIo(true)
                    .setDirectIo(false)
                    .setPreinstalledExtentsRequired(true);
            final CairoConfiguration wrappedCfg = wrapWithHarness(harness, table);
            final TestWorkerPool pool = new TestWorkerPool("delta-m6-pq", 2, Metrics.DISABLED, WorkerPoolMode.FIBER_HOST);
            engine.closeNameRegistry();
            try {
                TestUtils.execute(pool, (deltaEng, compiler, ctx) -> {
                    deltaEng.getBatchTestHooks().setSmallDataShared(true);
                    final String ddl = """
                            CREATE TABLE %s (
                                k LONG,
                                tag VARCHAR PARQUET(RLE_DICTIONARY, UNCOMPRESSED),
                                v DOUBLE,
                                ts TIMESTAMP
                            ) TIMESTAMP(ts) PARTITION BY DAY""";
                    deltaEng.execute(ddl.replace("%s", table), ctx);
                    deltaEng.execute(ddl.replace("%s", refTable), ctx);

                    // 4 row groups of 50 rows each = 200 rows; k strictly increasing across RGs [1..50], [51..100], [101..150], [151..200].
                    final String ins = """
                            INSERT INTO %s
                            SELECT
                                x,
                                'cat-' || (x % 6),
                                x * 2.5,
                                timestamp_sequence('2024-01-01T00:00:00', 10_000_000)
                            FROM long_sequence(200)""";
                    deltaEng.execute(ins.replace("%s", table), ctx);
                    deltaEng.execute(ins.replace("%s", refTable), ctx);
                    deltaEng.execute("INSERT INTO " + table + " VALUES (9999, 'hot', 0.0, '2024-01-02T00:00:00')", ctx);
                    deltaEng.execute("INSERT INTO " + refTable + " VALUES (9999, 'hot', 0.0, '2024-01-02T00:00:00')", ctx);
                    deltaEng.execute("ALTER TABLE " + table + " CONVERT PARTITION TO PARQUET LIST '2024-01-01'", ctx);

                    final TableToken token = deltaEng.verifyTableName(table);
                    final long txn;
                    final long colVer;
                    final int kId, tagId, vId, tsId;
                    try (TableReader r = deltaEng.getReader(token)) {
                        Assert.assertEquals(200, r.openPartition(0));
                        txn = r.getTxFile().getPartitionNameTxn(0);
                        colVer = r.getColumnVersionReader().getVersion();
                        kId = r.getMetadata().getOriginalWriterIndex(0);
                        tagId = r.getMetadata().getOriginalWriterIndex(1);
                        vId = r.getMetadata().getOriginalWriterIndex(2);
                        tsId = r.getMetadata().getOriginalWriterIndex(3);
                    }

                    // Window 0 [0..50): base-only RG 0
                    // Window 1 [50..100): base-only RG 1
                    // Window 2 [100..150): Delta-modified RG 2
                    // Window 3 [150..200): base-only RG 3
                    final Path runPath = Path.of(wrappedCfg.getDbRoot(), token.getDirName(), "m6_pq_run_2.bin");
                    final long[] rk = {12501L, 12502L};
                    final String[] rtag = {"cat-2", "cat-5"};
                    final double[] rv = {77.5, 88.5};
                    final long[] rts = {DAY1_TS + 110L * 10_000_000L + 1_000L, DAY1_TS + 120L * 10_000_000L + 1_000L};
                    final TestDeltaHarness.RunFileSpec run2 = TestDeltaHarness.writeRunFile(
                            runPath, 2, 2,
                            new int[]{kId, tagId, vId, tsId},
                            new int[]{ColumnType.LONG, ColumnType.VARCHAR, ColumnType.DOUBLE, ColumnType.TIMESTAMP},
                            new byte[][]{
                                    TestDeltaHarness.packLongColumn(rk),
                                    TestDeltaHarness.packVarcharColumn(rtag),
                                    TestDeltaHarness.packDoubleColumn(rv),
                                    TestDeltaHarness.packLongColumn(rts)
                            }
                    );
                    for (int i = 0; i < 2; i++) {
                        deltaEng.execute(
                                "INSERT INTO " + refTable + " VALUES (" + rk[i] + ", '" + rtag[i] + "', " + rv[i] + ", " + rts[i] + "::TIMESTAMP)",
                                ctx
                        );
                    }
                    final ObjList<TestDeltaHarness.RunFileSpec> w2Runs = new ObjList<>();
                    w2Runs.add(run2);
                    final ObjList<TestDeltaHarness.WindowSpec> windows = new ObjList<>();
                    windows.add(new TestDeltaHarness.WindowSpec(0L, 50L, false, false, new ObjList<>()));
                    windows.add(new TestDeltaHarness.WindowSpec(50L, 50L, false, false, new ObjList<>()));
                    windows.add(new TestDeltaHarness.WindowSpec(100L, 50L, false, false, w2Runs));
                    windows.add(new TestDeltaHarness.WindowSpec(150L, 50L, false, false, new ObjList<>()));
                    harness.registerPartition(new TestDeltaHarness.PartitionSpec(
                            DAY1_TS, PartitionBy.DAY, ColumnType.TIMESTAMP, tsId,
                            PartitionFrameSource.PARQUET, txn, colVer, 0, 200L, 16,
                            new int[0], new int[0], windows
                    ));
                    markDeltaPartition(deltaEng, table, 0, DAY1_TS, false);

                    // Run under tight query memory limit (2 MiB) to exercise multi-driver backpressure & WindowPin single-counting.
                    setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 2L * 1024L * 1024L);
                    final String[] queries = {
                            "SELECT ts, k, tag, v FROM %s WHERE k BETWEEN 160 AND 190 ORDER BY ts, k",
                            "SELECT tag, count(), sum(k) FROM %s WHERE tag = 'cat-2' GROUP BY tag ORDER BY tag",
                            "SELECT tag, count(), sum(v) FROM %s GROUP BY tag ORDER BY tag",
                            "SELECT ts, k, tag, v FROM %s ORDER BY v DESC LIMIT 25"
                    };
                    final StringSink refSink = new StringSink();
                    final StringSink actSink = new StringSink();
                    final QueryEngine previousEngine = ctx.getQueryEngine();
                    ctx.setQueryEngine(QueryEngine.BATCH);
                    try {
                        for (int qi = 0; qi < queries.length; qi++) {
                            final String q = queries[qi];
                            refSink.clear();
                            actSink.clear();
                            TestUtils.printSql(compiler, ctx, q.replace("%s", refTable), refSink);
                            TestUtils.printSql(compiler, ctx, q.replace("%s", table), actSink);
                            TestUtils.assertEquals("pq prune/dict q=" + q, refSink, actSink);
                            if (qi == 1) {
                                // 34 base rows (x=2,8..200, sum=3434) + 1 run row (12501) -> count=35, sum=15935.
                                TestUtils.assertEquals("tag\tcount\tsum\ncat-2\t35\t15935\n", actSink);
                            }
                        }
                    } finally {
                        ctx.setQueryEngine(previousEngine);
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
    public void testCompactSelectedColumnRebasesNonZeroHeadAlignmentOffsetDirectIo() throws Exception {
        runCompactSelectedColumnRebaseTest(true);
    }

    @Test
    public void testCompactSelectedColumnRebasesNonZeroHeadAlignmentOffsetBufferedIo() throws Exception {
        runCompactSelectedColumnRebaseTest(false);
    }

    @Test
    public void testDeltaLimitWindowBytesEmergencyShrinkAndRecovery() throws Exception {
        assertMemoryLeak(() -> {
            final io.questdb.cairo.GenericRecordMetadata metadata = new io.questdb.cairo.GenericRecordMetadata();
            metadata.add(new io.questdb.cairo.TableColumnMetadata("k", ColumnType.LONG));
            metadata.add(new io.questdb.cairo.TableColumnMetadata("ts", ColumnType.TIMESTAMP));
            try (io.questdb.griffin.batch.scan.IoDeltaMorselSource source =
                         io.questdb.griffin.batch.scan.IoDeltaMorselSource.createForTest(configuration, metadata, 64)) {
                source.setBatchRows(64);
                source.setWindowByteLimit(262_144L);

                Assert.assertEquals(262_144L, source.windowByteLimit(null));
                Assert.assertEquals(8_192L, source.capNativeBaseSliceRows(10_000L, 32L));

                // M6-R2-H1: Emergency shrink limitWindowBytes(0) must shrink to 2L so native
                // base-only slices cap down to batchRows (64) instead of being ignored.
                source.limitWindowBytes(0L);
                Assert.assertEquals(2L, source.windowByteLimit(null));
                Assert.assertEquals(64L, source.capNativeBaseSliceRows(10_000L, 32L));

                // Subsequent larger limit must recover instead of ratcheting down permanently.
                source.limitWindowBytes(65_536L);
                Assert.assertEquals(65_536L, source.windowByteLimit(null));
                Assert.assertEquals(2_048L, source.capNativeBaseSliceRows(10_000L, 32L));

                // Recovery must remain capped at baseWindowByteLimit.
                source.limitWindowBytes(1_048_576L);
                Assert.assertEquals(262_144L, source.windowByteLimit(null));
                Assert.assertEquals(8_192L, source.capNativeBaseSliceRows(10_000L, 32L));

                // setWindowByteLimit updates baseWindowByteLimit too.
                source.setWindowByteLimit(524_288L);
                Assert.assertEquals(524_288L, source.windowByteLimit(null));
                source.limitWindowBytes(0L);
                Assert.assertEquals(2L, source.windowByteLimit(null));
                source.limitWindowBytes(2_097_152L);
                Assert.assertEquals(524_288L, source.windowByteLimit(null));
            }
        });
    }

    private void runCompactSelectedColumnRebaseTest(boolean isDirect) throws Exception {
        assertMemoryLeak(() -> {
            setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_MODE, isDirect ? "direct_io" : "io");
            setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_WORKER_COUNT, 2);

            final String table = "delta_m6_r2_c1_" + (isDirect ? "dio" : "io");
            final String refTable = "delta_m6_r2_c1_ref_" + (isDirect ? "dio" : "io");
            final TestDeltaHarness harness = new TestDeltaHarness()
                    .setExplicitIo(true)
                    .setDirectIo(isDirect)
                    .setPreinstalledExtentsRequired(true);
            final CairoConfiguration wrappedCfg = wrapWithHarness(harness, table);
            final TestWorkerPool pool = new TestWorkerPool("delta-m6-r2-c1", 2, Metrics.DISABLED, WorkerPoolMode.FIBER_HOST);
            engine.closeNameRegistry();
            try {
                TestUtils.execute(pool, (deltaEng, compiler, ctx) -> {
                    deltaEng.getBatchTestHooks().setSmallDataShared(true);
                    final String ddl = """
                            CREATE TABLE %s (
                                k LONG,
                                v INT,
                                vc VARCHAR,
                                arr DOUBLE[],
                                ts TIMESTAMP
                            ) TIMESTAMP(ts) PARTITION BY DAY
                            """;
                    deltaEng.execute(ddl.replace("%s", table), ctx);
                    deltaEng.execute(ddl.replace("%s", refTable), ctx);

                    // Write 200 rows where every row has an external VARCHAR of odd length (97 bytes ->
                    // non-8-aligned AND non-4096-aligned offsets!) and a non-empty DOUBLE[] array (40 bytes
                    // per row -> non-4096-aligned offsets!). Selecting sparse rows starting at row 17 forces
                    // SelectedRows.shiftAux() to leave a non-zero head alignment offset on survivor 0!
                    final String insert = """
                            INSERT INTO %s
                            SELECT
                                x,
                                x::INT,
                                rpad('ext-vc-row-' || x || '-', 97, 'z'),
                                ARRAY[x::DOUBLE, (x * 10)::DOUBLE, (x + 0.5)::DOUBLE],
                                timestamp_sequence('2024-01-01T00:00:00', 10_000_000)
                            FROM long_sequence(200)
                            """;
                    deltaEng.execute(insert.replace("%s", table), ctx);
                    deltaEng.execute(insert.replace("%s", refTable), ctx);

                    final TableToken token = deltaEng.verifyTableName(table);
                    final long baseNameTxn;
                    final long colVer;
                    final int kId, vId, vcId, tsId;
                    try (TableReader r = deltaEng.getReader(token)) {
                        Assert.assertEquals(200, r.openPartition(0));
                        baseNameTxn = r.getTxFile().getPartitionNameTxn(0);
                        colVer = r.getColumnVersionReader().getVersion();
                        kId = r.getMetadata().getOriginalWriterIndex(0);
                        vId = r.getMetadata().getOriginalWriterIndex(1);
                        vcId = r.getMetadata().getOriginalWriterIndex(2);
                        tsId = r.getMetadata().getOriginalWriterIndex(4);
                    }

                    // Attach 1 Delta Run row so window 0 [0..200) requires materialization and uses
                    // sparse Phase-2 NativeBaseGroup.compactSelectedColumn for {k, vc, arr}.
                    final Path runPath = Path.of(wrappedCfg.getDbRoot(), token.getDirName(), "r2_c1_run.bin");
                    final long[] rk = {9001L};
                    final int[] rv = {17};
                    final String[] rvc = {padPayload("r2-c1-run-0")};
                    final long[] rts = {DAY1_TS + 17L * 10_000_000L + 500L};
                    final TestDeltaHarness.RunFileSpec run = TestDeltaHarness.writeRunFile(
                            runPath, 0, 1,
                            new int[]{kId, vId, vcId, tsId},
                            new int[]{ColumnType.LONG, ColumnType.INT, ColumnType.VARCHAR, ColumnType.TIMESTAMP},
                            new byte[][]{
                                    TestDeltaHarness.packLongColumn(rk),
                                    TestDeltaHarness.packIntColumn(rv),
                                    TestDeltaHarness.packVarcharColumn(rvc),
                                    TestDeltaHarness.packLongColumn(rts)
                            }
                    );
                    deltaEng.execute(
                            "INSERT INTO " + refTable + " VALUES (9001, 17, '" + rvc[0] + "', NULL, " + rts[0] + "::TIMESTAMP)",
                            ctx
                    );
                    final ObjList<TestDeltaHarness.RunFileSpec> rl = new ObjList<>();
                    rl.add(run);
                    final ObjList<TestDeltaHarness.WindowSpec> windows = new ObjList<>();
                    windows.add(new TestDeltaHarness.WindowSpec(0L, 200L, false, false, rl));
                    harness.registerPartition(new TestDeltaHarness.PartitionSpec(
                            DAY1_TS, PartitionBy.DAY, ColumnType.TIMESTAMP, tsId,
                            PartitionFrameSource.NATIVE, baseNameTxn, colVer, 0, 200L, 64,
                            new int[0], new int[0], windows
                    ));
                    markDeltaPartition(deltaEng, table, 0, DAY1_TS, false);

                    // Sparse filter starting at row 17 (4 base survivors out of 200 = 2% -> compactSelectedColumn).
                    // Also test a second filter starting at row 55 to exercise a different unaligned offset!
                    final String[] queries = {
                            "SELECT k, vc, arr FROM %s WHERE v IN (17, 43, 89, 137) ORDER BY k",
                            "SELECT k, vc, arr FROM %s WHERE v IN (55, 111, 188) ORDER BY k"
                    };
                    final StringSink refSink = new StringSink();
                    final StringSink actSink = new StringSink();
                    final QueryEngine previousEngine = ctx.getQueryEngine();
                    ctx.setQueryEngine(QueryEngine.BATCH);
                    try {
                        for (int qi = 0; qi < queries.length; qi++) {
                            final String q = queries[qi];
                            refSink.clear();
                            actSink.clear();
                            TestUtils.printSql(compiler, ctx, q.replace("%s", refTable), refSink);
                            TestUtils.printSql(compiler, ctx, q.replace("%s", table), actSink);
                            TestUtils.assertEquals("M6-R2-C1 direct=" + isDirect + " q=" + q, refSink, actSink);
                            Assert.assertEquals(qi == 0 ? 6L : 4L, actSink.toString().lines().count());
                        }
                    } finally {
                        ctx.setQueryEngine(previousEngine);
                    }
                }, wrappedCfg, LOG);
            } finally {
                engine.reloadTableNames();
            }
            harness.assertNoLeaks();
        });
    }

    private static String padPayload(String prefix) {
        final StringBuilder sb = new StringBuilder(96);
        sb.append(prefix);
        while (sb.length() < 96) {
            sb.append('.');
        }
        return sb.toString();
    }

    private static void appendRefInsert(
            StringBuilder sql,
            String table,
            long k,
            int f,
            double d,
            String sym,
            String vc,
            long ts,
            long added
    ) {
        sql.append("INSERT INTO ").append(table).append(" VALUES (")
                .append(k).append(", ")
                .append(f).append(", ")
                .append(d).append(", '")
                .append(sym).append("', ");
        if (vc == null) {
            sql.append("NULL");
        } else {
            sql.append('\'').append(vc).append('\'');
        }
        sql.append(", ").append(ts).append("::TIMESTAMP, ").append(added).append(");\n");
    }

    private CairoConfiguration wrapWithHarness(TestDeltaHarness harness, String targetTable) {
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

    private record PolicyObserver(List<String> built) implements BatchTestHooks.CompileObserver {
        @Override
        public void onGenerate() {
        }

        @Override
        public void onScanBuild(ReadPathPolicy.Path path, ReadPathPolicy.Reason reason) {
            built.add(path.name() + ' ' + reason.name());
        }
    }
}
