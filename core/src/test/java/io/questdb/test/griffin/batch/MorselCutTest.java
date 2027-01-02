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
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.TableReader;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.griffin.QueryEngine;
import io.questdb.griffin.SqlCompiler;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.batch.PlanAnalysis;
import io.questdb.griffin.batch.SegmentInput;
import io.questdb.mp.WorkerPoolMode;
import io.questdb.mp.continuation.FiberRuntime;
import io.questdb.mp.continuation.FiberTask;
import io.questdb.mp.continuation.LaunchResult;
import io.questdb.test.AbstractCairoTest;
import io.questdb.test.mp.TestWorkerPool;
import io.questdb.test.tools.TestUtils;
import org.junit.After;
import org.junit.Assert;
import org.junit.Test;

import java.util.Arrays;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.atomic.AtomicLong;

/**
 * How the drivers of a segment share the rows of a scan: large tables cut into fixed 122_880-row morsels (DuckDB's row
 * group size), while smaller tables statically cut finer so every driver gets ~4 morsels down to 16_384 rows per morsel.
 * Cuts for rounded aggregates do not depend on the driver count, so a DOUBLE sum has the same last digits however many
 * drivers run.
 */
public class MorselCutTest extends AbstractCairoTest {
    // the workers and the thread of the query
    private static final int DRIVERS = 5;
    private static final int FRAME_ROWS = 1_000_000;
    private static final int MORSEL_ROWS = 122_880;
    private static final int WORKERS = DRIVERS - 1;

    @After
    @Override
    public void tearDown() throws Exception {
        testMicrosClock = defaultMicrosecondClock;
        super.tearDown();
    }

    @Test
    public void testClaimCutsAnOpenFrameUnderTheLock() throws Exception {
        setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_MODE, "mmap");
        final int frames = 3;
        final CountDownLatch held = new CountDownLatch(WORKERS);
        final CountDownLatch release = new CountDownLatch(1);
        assertOnWorkers((compiler, context) -> {
            context.getCairoEngine().execute("CREATE TABLE t AS (SELECT x FROM long_sequence(" + frames * FRAME_ROWS + "))", context);
            // the query's thread runs both drivers, as each worker has a task that waits: nobody waits for a claim
            context.getCairoEngine().getBatchTestHooks().setPlannedDrivers(2);
            final FiberRuntime runtime = context.getCairoEngine().getMessageBus().getQueryParallelFiberDispatcher().getRuntime();
            for (int i = 0; i < WORKERS; i++) {
                Assert.assertEquals(LaunchResult.LAUNCHED, runtime.launch(new FiberTask() {
                    @Override
                    protected boolean runStep() {
                        held.countDown();
                        TestUtils.await(release);
                        return true;
                    }
                }));
            }
            TestUtils.await(held);
            try {
                final PlanAnalysis evidence = PlanAnalysis.forMetrics();
                Assert.assertEquals(1_999_999, run("SELECT count(*) FROM t WHERE x > 1_000_001", evidence, compiler, context), 0);
                Assert.assertEquals(countMorsels(framesOf(frames * FRAME_ROWS)), evidence.getMetric(PlanAnalysis.Metric.MORSELS));
                // a driver holds the claim outside the lock to open a frame, to take the addresses of one that the other
                // opened, and to find that none is left
                final long heldClaims = evidence.getMetric(PlanAnalysis.Metric.HELD_CLAIMS);
                Assert.assertTrue("held claims " + heldClaims, heldClaims > frames && heldClaims <= 2 * frames + 1);
            } finally {
                release.countDown();
            }
        });
    }

    /**
     * No more drivers run than find a morsel, however much each row costs; tiny tables stay on one driver, medium tables
     * cut finer for balanced drivers, and large tables cap at 122_880 rows per morsel.
     */
    @Test
    public void testDriversFollowTheRows() throws Exception {
        setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_MODE, "mmap");
        // a driver that is fast enough reads the few rows alone, before the others join it
        final AtomicLong micros = new AtomicLong();
        testMicrosClock = () -> micros.addAndGet(1_000);
        assertOnWorkers((compiler, context) -> {
            context.getCairoEngine().getBatchTestHooks().setPlannedDrivers(DRIVERS);
            for (int rows : new int[]{10_000, SegmentInput.MIN_MORSEL_ROWS, 20_000, MORSEL_ROWS, FRAME_ROWS, 3 * FRAME_ROWS}) {
                context.getCairoEngine().execute("CREATE TABLE t AS (SELECT x, x::VARCHAR s FROM long_sequence(" + rows + "))", context);
                final int morselSize = SegmentInput.morselRows(rows, MORSEL_ROWS, DRIVERS, false);
                final long morsels = countMorselsOf(morselSize, framesOf(rows));
                for (String sql : new String[]{"SELECT sum(x) FROM t WHERE x > 0", "SELECT sum(x) FROM t WHERE s ~ '^[0-9]'"}) {
                    final PlanAnalysis evidence = PlanAnalysis.forMetrics();
                    Assert.assertEquals(sql, rows * (rows + 1L) / 2, run(sql, evidence, compiler, context), 0);
                    Assert.assertEquals(sql + ", rows " + rows, morsels, evidence.getMetric(PlanAnalysis.Metric.MORSELS));
                    Assert.assertEquals(sql + ", rows " + rows, Math.min(DRIVERS, morsels), evidence.getMetric(PlanAnalysis.Metric.ACTIVE_DRIVERS));
                }
                context.getCairoEngine().execute("DROP TABLE t", context);
            }
        });
    }

    /**
     * Small and medium tables cut finer than 122_880 rows so every driver stays balanced, while rounded aggregates keep a
     * driver-independent cut with bit-identical DOUBLE results across both {@code mmap} and {@code io} read modes.
     */
    @Test
    public void testSmallTableCutsFinerAndKeepsFixedSumDeterministic() throws Exception {
        final int rows = 1_500_000;
        long expectedFixedBits = 0;
        long expectedFixedMorsels = 0;
        for (String mode : new String[]{"mmap", "io"}) {
            setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_MODE, mode);
            final long[] modeResult = new long[2];
            assertOnWorkers((compiler, context) -> {
                context.getCairoEngine().execute("CREATE TABLE t AS (SELECT x / 7.0 d FROM long_sequence(" + rows + "))", context);
                final int fixedMorsel = SegmentInput.morselRows(rows, MORSEL_ROWS, 1, true);
                Assert.assertTrue("fixedMorsel=" + fixedMorsel, fixedMorsel >= SegmentInput.MIN_MORSEL_ROWS && fixedMorsel < MORSEL_ROWS);
                final long fixedMorsels = countMorselsOf(fixedMorsel, framesOf(rows));
                final double sum = assertCuts("SELECT sum(d) FROM t", fixedMorsels, 1, compiler, context);
                final double exact = sumOfSevenths(rows);
                Assert.assertEquals(exact, sum, exact * 1e-12);
                modeResult[0] = Double.doubleToRawLongBits(sum);
                modeResult[1] = fixedMorsels;

                // Verify the requested read mode actually ran (io performs explicit reads, mmap does not)
                context.getCairoEngine().getBatchTestHooks().setPlannedDrivers(DRIVERS);
                final PlanAnalysis fixedEvidence = PlanAnalysis.forMetrics();
                final double modeSum = run("SELECT sum(d) FROM t", fixedEvidence, compiler, context);
                Assert.assertEquals(modeResult[0], Double.doubleToRawLongBits(modeSum));
                Assert.assertEquals(fixedMorsels, fixedEvidence.getMetric(PlanAnalysis.Metric.MORSELS));
                Assert.assertEquals(mode, mode.equals("io"), fixedEvidence.getMetric(PlanAnalysis.Metric.NEEDED_READ_BYTES) > 0);

                if (mode.equals("mmap")) {
                    final int parallelMorsel = SegmentInput.morselRows(rows, MORSEL_ROWS, DRIVERS, false);
                    Assert.assertTrue("parallelMorsel=" + parallelMorsel, parallelMorsel >= SegmentInput.MIN_MORSEL_ROWS && parallelMorsel < MORSEL_ROWS);
                    final long expectedMorsels = countMorselsOf(parallelMorsel, framesOf(rows));
                    assertMorsels("SELECT count(*) FROM t WHERE d > 1", String.valueOf(rows - 7), expectedMorsels, expectedMorsels, compiler, context);
                } else {
                    // Explicit IO splits non-fixed-morsel partitions across drivers and keeps MORSEL_ROWS
                    final long expectedMorsels = DRIVERS * countMorselsOf(MORSEL_ROWS, rows / DRIVERS);
                    assertMorsels("SELECT count(*) FROM t WHERE d > 1", String.valueOf(rows - 7), expectedMorsels, expectedMorsels, compiler, context);
                }
                context.getCairoEngine().execute("DROP TABLE t", context);
            });
            if (expectedFixedMorsels > 0) {
                Assert.assertEquals("mmap vs io morsels", expectedFixedMorsels, modeResult[1]);
                Assert.assertEquals("mmap vs io sum bits", expectedFixedBits, modeResult[0]);
            } else {
                expectedFixedBits = modeResult[0];
                expectedFixedMorsels = modeResult[1];
            }
        }
    }

    /**
     * A selective filter before ORDER BY shrinks the sorted row count well below the input scan bound;
     * {@code SortedInput} re-sizes its morsels in {@code prepare()} so downstream drivers split the sorted rows in parallel.
     */
    @Test
    public void testFilteredSortSplitsSortedInputMorselsAfterPrepare() throws Exception {
        final int totalRows = 2_000_000;
        final int step = 25;
        final int sortedRows = totalRows / step; // 80_000 rows
        assertOnWorkers((compiler, context) -> {
            context.getCairoEngine().execute("CREATE TABLE t AS (SELECT x, (" + totalRows + " - x) k FROM long_sequence(" + totalRows + "))", context);
            context.getCairoEngine().getBatchTestHooks().setPlannedDrivers(DRIVERS);

            // Inner scan cuts 2_000_000 rows (2 frames) for DRIVERS; outer SortedInput cuts 80_000 sorted rows
            // into finer morsels (16_384 rows -> 5 morsels instead of 1 morsel of 100_352 rows).
            final int scanMorsel = SegmentInput.morselRows(totalRows, MORSEL_ROWS, DRIVERS, false);
            final long scanMorsels = countMorselsOf(scanMorsel, framesOf(totalRows));
            final int sortedMorsel = SegmentInput.morselRows(sortedRows, MORSEL_ROWS, DRIVERS, false);
            Assert.assertTrue("sortedMorsel=" + sortedMorsel + " < scanMorsel=" + scanMorsel, sortedMorsel < scanMorsel);
            final long sortedMorsels = countMorselsOf(sortedMorsel, sortedRows);
            Assert.assertTrue("sortedMorsels=" + sortedMorsels, sortedMorsels >= DRIVERS);

            // Combine sum(x) (needs all 80_000 rows) with first(x) (preserves ORDER BY k, prevents Top-K)
            // so the outer parallel segment reads all 80_000 rows from SortedInput across drivers.
            final String sql = "SELECT sum(x), first(x) FROM (SELECT x, k FROM t WHERE x % " + step + " = 0 ORDER BY k)";
            final long expectedSum = (long) step * sortedRows * (sortedRows + 1L) / 2L;
            final PlanAnalysis evidence = PlanAnalysis.forMetrics();
            Assert.assertEquals(expectedSum, run(sql, evidence, compiler, context), 0);
            Assert.assertEquals(scanMorsels + sortedMorsels, evidence.getMetric(PlanAnalysis.Metric.MORSELS));
            Assert.assertEquals(DRIVERS, evidence.getMetric(PlanAnalysis.Metric.ACTIVE_DRIVERS));
        });
    }

    /**
     * A mixed UNION ALL combining a finely cut branch with a coarse-morsel branch keeps full driver parallelism
     * instead of throttling active drivers by the coarse branch's morsel row limit.
     */
    @Test
    public void testMixedUnionAllBranchesKeepFullParallelism() throws Exception {
        assertOnWorkers((compiler, context) -> {
            context.getCairoEngine().getBatchTestHooks().setPlannedDrivers(DRIVERS);
            final String sql = "SELECT sum(x) FROM ("
                    + "SELECT x FROM long_sequence(80_000)"
                    + " UNION ALL "
                    + "SELECT x FROM (SELECT x, count(*) OVER (ORDER BY x) c FROM long_sequence(10_000))"
                    + ")";
            final PlanAnalysis evidence = PlanAnalysis.forMetrics();
            final long expected = 80_000L * 80_001L / 2 + 10_000L * 10_001L / 2;
            Assert.assertEquals(expected, run(sql, evidence, compiler, context), 0);
            Assert.assertEquals(DRIVERS, evidence.getMetric(PlanAnalysis.Metric.ACTIVE_DRIVERS));
        });
    }

    @Test
    public void testDriversShareOneCut() throws Exception {
        setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_MODE, "mmap");
        final int rows = 12 * FRAME_ROWS;
        assertOnWorkers((compiler, context) -> {
            context.getCairoEngine().execute("CREATE TABLE t AS (SELECT x / 7.0 d, x % 5 k, (x * 10_000)::TIMESTAMP ts FROM long_sequence(" + rows + ")) TIMESTAMP(ts)", context);
            assertCuts("SELECT count(*) FROM t WHERE d > 1", countMorsels(framesOf(rows)), 1, compiler, context);
            // the sum rounds by morsel, so its last digits show where the scan was cut
            final double sum = assertCuts("SELECT sum(d) FROM t", countMorsels(framesOf(rows)), 1, compiler, context);
            final double exact = sumOfSevenths(rows);
            Assert.assertEquals(exact, sum, exact * 1e-12);
            // the last bucket goes out in a morsel of its own. A plan for one driver finds the buckets in a step above the scan
            assertCuts("SELECT max(d) m, ts FROM t SAMPLE BY 1h", countMorsels(framesOf(rows)) + 1, 2, compiler, context);
        });
    }

    @Test
    public void testEachBranchOfAUnionIsCutOnItsOwn() throws Exception {
        final int rows = 12 * FRAME_ROWS;
        assertOnWorkers((compiler, context) -> {
            context.getCairoEngine().execute("CREATE TABLE t AS (SELECT x / 7.0 d FROM long_sequence(" + rows + "))", context);
            final String union = "(SELECT d FROM t UNION ALL SELECT d FROM t)";
            // a plan for one driver reads the UNION in a step of its own, below the aggregate
            assertCuts("SELECT count(*) FROM " + union + " WHERE d > 1", 2 * countMorsels(framesOf(rows)), 2, compiler, context);
            final double sum = assertCuts("SELECT sum(d) FROM " + union, 2 * countMorsels(framesOf(rows)), 2, compiler, context);
            final double exact = 2 * sumOfSevenths(rows);
            Assert.assertEquals(exact, sum, exact * 1e-12);
        });
    }

    @Test
    public void testLimitEndsTheScan() throws Exception {
        assertOnWorkers((compiler, context) -> {
            context.getCairoEngine().execute("CREATE TABLE t AS (SELECT x FROM long_sequence(" + 12 * FRAME_ROWS + "))", context);
            final PlanAnalysis evidence = PlanAnalysis.forMetrics();
            Assert.assertEquals(1, run("SELECT x FROM t WHERE x > 0 LIMIT 10", evidence, compiler, context), 0);
            // the drivers read no further ahead of the consumer than their window, which holds 4 morsels for each
            final long actualMorsels = evidence.getMetric(PlanAnalysis.Metric.MORSELS);
            Assert.assertTrue("morsels " + actualMorsels, actualMorsels <= 4 * DRIVERS);
        });
    }

    @Test
    public void testLimitDoesNotChangeTheCut() throws Exception {
        final int rows = 12 * FRAME_ROWS;
        final long morsels = countMorsels(framesOf(rows));
        assertOnWorkers((compiler, context) -> {
            context.getCairoEngine().execute("CREATE TABLE t AS (SELECT x, x::TIMESTAMP ts FROM long_sequence(" + rows + ")) TIMESTAMP(ts)", context);
            context.getCairoEngine().getBatchTestHooks().setPlannedDrivers(DRIVERS);
            // LIMIT above BatchRuntime.isSmall (2_048) preserves the full morsel cut; the row is in the last morsel.
            assertMorsels("SELECT x FROM t WHERE x > 11_999_998 LIMIT 2_049", "11999999", morsels - 1, morsels, compiler, context);
            assertMorsels("SELECT x FROM t WHERE x > 11_999_998 ORDER BY ts LIMIT 2_049", "11999999", morsels - 1, morsels, compiler, context);
            // Ordered small LIMIT (<= 2_048, OrderedGather) starts with small morsels and ramps back up when rows are scarce.
            assertMorsels("SELECT x FROM t WHERE x > 11_999_998 LIMIT 1", "11999999", morsels, morsels + 128, compiler, context);
            assertMorsels("SELECT x FROM t WHERE x > 11_999_998 ORDER BY ts LIMIT 1", "11999999", morsels, morsels + 128, compiler, context);
            // When smallDataShared forces all drivers on at once (no small-LIMIT ramp), morselRowLimit stays at full size.
            context.getCairoEngine().getBatchTestHooks().setSmallDataShared(true);
            try {
                assertMorsels("SELECT x FROM t WHERE x > 11_999_998 LIMIT 1", "11999999", morsels - 1, morsels, compiler, context);
            } finally {
                context.getCairoEngine().getBatchTestHooks().setSmallDataShared(false);
            }
        });
    }

    @Test
    public void testLimitedRowsAreCutOnTheirOwn() throws Exception {
        setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_MODE, "mmap");
        assertOnWorkers((compiler, context) -> {
            context.getCairoEngine().execute("CREATE TABLE t AS (SELECT x FROM long_sequence(" + 12 * FRAME_ROWS + "))", context);
            context.getCairoEngine().getBatchTestHooks().setPlannedDrivers(DRIVERS);
            final long expected = countMorselsOf(SegmentInput.morselRows(FRAME_ROWS, MORSEL_ROWS, DRIVERS, false), FRAME_ROWS);
            // the scan serves the first rows of 12 frames, and cuts them as those of a table of as many
            assertMorsels("SELECT sum(x) FROM (SELECT x FROM t LIMIT 1_000_000)", "500000500000", expected, expected, compiler, context);
            // the frames begin with the range
            assertMorsels("SELECT sum(x) FROM (SELECT x FROM t LIMIT 500_000, 1_500_000)", "1000000500000", expected, expected, compiler, context);
        });
    }

    @Test
    public void testReadModesShareOneCut() throws Exception {
        final int rows = 9 * FRAME_ROWS;
        final String[] queries = {
                "SELECT sum(d) FROM t",
                // the rows go through a filter, which one mode may push down to the scan
                "SELECT sum(d) FROM t WHERE k <> 3",
                // no scan knows the rows of an interval before it searches them
                "SELECT sum(d) FROM t WHERE ts >= '1970-01-01T05' AND ts < '1970-01-02T18'",
                "SELECT avg(d) FROM (SELECT d FROM t UNION ALL SELECT d FROM t)",
        };
        for (boolean isParquet : new boolean[]{false, true}) {
            final long[] morsels = new long[queries.length];
            final long[] sums = new long[queries.length];
            for (String mode : new String[]{"mmap", "io"}) {
                setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_MODE, mode);
                assertOnWorkers((compiler, context) -> {
                    // 3 days of 3_000_000 rows
                    context.getCairoEngine().execute("CREATE TABLE t AS (SELECT x / 7.0 d, x % 5 k, ((x - 1) * 28_800)::TIMESTAMP ts FROM long_sequence(" + rows + ")) TIMESTAMP(ts) PARTITION BY DAY", context);
                    if (isParquet) {
                        context.getCairoEngine().execute("ALTER TABLE t CONVERT PARTITION TO PARQUET WHERE ts >= 0", context);
                    }
                    for (int i = 0; i < queries.length; i++) {
                        final PlanAnalysis evidence = PlanAnalysis.forMetrics();
                        final long sum = Double.doubleToRawLongBits(run(queries[i], evidence, compiler, context));
                        if (!isParquet) {
                            Assert.assertEquals(queries[i], mode.equals("io"), evidence.getMetric(PlanAnalysis.Metric.NEEDED_READ_BYTES) > 0);
                        }
                        final long m = evidence.getMetric(PlanAnalysis.Metric.MORSELS);
                        if (morsels[i] > 0) {
                            Assert.assertEquals(queries[i] + " parquet=" + isParquet, morsels[i], m);
                            Assert.assertEquals(queries[i] + " parquet=" + isParquet, sums[i], sum);
                        }
                        morsels[i] = m;
                        sums[i] = sum;
                    }
                    if (!isParquet) {
                        Assert.assertEquals(countMorsels(framesOf(rows)), morsels[0]);
                        Assert.assertEquals(countMorsels(framesOf(rows)), morsels[1]);
                    }
                    context.getCairoEngine().execute("DROP TABLE t", context);
                });
            }
        }
    }

    /**
     * The drivers share the rows of a frame, so a partition is one frame, however many drivers there are.
     */
    @Test
    public void testPartitionsAreNotCutByTheDrivers() throws Exception {
        setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_MODE, "mmap");
        assertOnWorkers((compiler, context) -> {
            // 4 days of 300_000 rows: at 61_440 rows/morsel an unsplit partition has 5 morsels (20 total), whereas
            // frames cut for 5 drivers (100_000 rows each) would have 2 morsels per frame (24 total)
            context.getCairoEngine().execute("CREATE TABLE t AS (SELECT x::VARCHAR s, ((x - 1) * 288_000)::TIMESTAMP ts FROM long_sequence(1_200_000)) TIMESTAMP(ts) PARTITION BY DAY", context);
            context.getCairoEngine().getBatchTestHooks().setPlannedDrivers(DRIVERS);
            final long expected = 4 * countMorselsOf(SegmentInput.morselRows(1_200_000, MORSEL_ROWS, DRIVERS, false), 300_000);
            assertMorsels("SELECT count(*) FROM t WHERE s ~ '7$'", "120000", expected, expected, compiler, context);
        });
    }

    @Test
    public void testParquetAndPrunedRowGroups() throws Exception {
        // Parquet partitions cut into multiple row groups: both read modes produce identical floating-point bits across
        // driver counts, and row-group min/max pruning skips pruned row groups so fewer morsels run
        setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_ROW_GROUP_SIZE, 50_000);
        final int rows = 600_001;
        final String[] queries = {
                "SELECT sum(d) FROM t",
                "SELECT sum(d) FROM t WHERE x > 400_000",
                "SELECT sum(d) FROM t WHERE ts >= '1970-01-02' AND x > 300_000",
        };
        // the row groups that the statistics leave, and the partition of the last row
        final long[] expected = {12 + 1, 4 + 1, 2 + 4 + 1};
        final long[] modeMorsels = new long[queries.length];
        final long[] modeSums = new long[queries.length];
        for (String mode : new String[]{"mmap", "io"}) {
            setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_MODE, mode);
            assertOnWorkers((compiler, context) -> {
                // 3 daily partitions of 200_000 rows, 4 Parquet row groups each, and the row of the last partition, which
                // stays native
                context.getCairoEngine().execute("CREATE TABLE t AS (SELECT x, x / 7.0 d, ((x - 1) * 432_000)::TIMESTAMP ts FROM long_sequence(" + rows + ")) TIMESTAMP(ts) PARTITION BY DAY", context);
                context.getCairoEngine().execute("ALTER TABLE t CONVERT PARTITION TO PARQUET WHERE ts >= 0", context);
                for (int i = 0; i < queries.length; i++) {
                    final String sql = queries[i];
                    long expectedBits = 0;
                    long expectedMorsels = 0;
                    for (int drivers = 1; drivers <= DRIVERS; drivers++) {
                        context.getCairoEngine().getBatchTestHooks().setPlannedDrivers(drivers);
                        final PlanAnalysis evidence = PlanAnalysis.forMetrics();
                        final double value = run(sql, evidence, compiler, context);
                        final long bits = Double.doubleToRawLongBits(value);
                        final long m = evidence.getMetric(PlanAnalysis.Metric.MORSELS);
                        if (drivers == 1) {
                            expectedBits = bits;
                            expectedMorsels = m;
                        } else {
                            Assert.assertEquals(mode + " " + sql + " drivers=" + drivers, expectedBits, bits);
                            Assert.assertEquals(mode + " " + sql + " drivers=" + drivers, expectedMorsels, m);
                        }
                    }
                    if (modeMorsels[i] > 0) {
                        Assert.assertEquals(sql, modeMorsels[i], expectedMorsels);
                        Assert.assertEquals(sql, modeSums[i], expectedBits);
                    } else {
                        modeMorsels[i] = expectedMorsels;
                        modeSums[i] = expectedBits;
                    }
                }
                Assert.assertArrayEquals(expected, modeMorsels);
                final double exactFull = sumOfSevenths(rows);
                Assert.assertEquals(exactFull, Double.longBitsToDouble(modeSums[0]), exactFull * 1e-12);
                final double exactTail = sumOfSevenths(rows) - sumOfSevenths(400_000);
                Assert.assertEquals(exactTail, Double.longBitsToDouble(modeSums[1]), exactTail * 1e-12);
                context.getCairoEngine().execute("DROP TABLE t", context);
            });
        }
    }

    @Test
    public void testCanClaimAtOnceRespectsOpenNativeColumnsAndDynamicRuntimeFilterReuse() throws Exception {
        setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_MODE, "mmap");
        setProperty(PropertyKey.CAIRO_INACTIVE_READER_MAX_OPEN_PARTITIONS, 100);
        assertOnWorkers((compiler, context) -> {
            // 4 daily partitions of 100_000 rows each (< MORSEL_ROWS so each partition is one frame).
            context.getCairoEngine().execute("""
                    CREATE TABLE t AS (
                        SELECT x::INT k, x v,
                            timestamp_sequence(0, 864_000L) ts
                        FROM long_sequence(400_000)
                    ) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL""", context);
            context.getCairoEngine().execute("""
                    CREATE TABLE u AS (
                        SELECT (x * 100)::INT k, timestamp_sequence(86_400_000_000L, 1_000_000L) ts
                        FROM long_sequence(100)
                    ) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL""", context);
            context.getCairoEngine().getBatchTestHooks().setPlannedDrivers(DRIVERS);

            // 1. Cached plan over native partitions: cold run holds claims to open partitions,
            //    warm run finds all partitions & active columns already open and claims under lock.
            final String sumSql = "SELECT sum(v) FROM t";
            final long expectedSum = 400_000L * 400_001L / 2;
            try (RecordCursorFactory factory = compiler.compile(sumSql, context).getRecordCursorFactory()) {
                final long coldHeldClaims;
                try (BatchMetrics metrics = BatchMetrics.open(); RecordCursor c = factory.getCursor(context)) {
                    Assert.assertTrue(c.hasNext());
                    Assert.assertEquals(expectedSum, c.getRecord().getLong(0));
                    Assert.assertFalse(c.hasNext());
                    coldHeldClaims = metrics.get(PlanAnalysis.Metric.HELD_CLAIMS);
                }
                Assert.assertTrue("cold held claims=" + coldHeldClaims, coldHeldClaims > 0);

                // Warm run: TableReader from pool already has all 4 partitions & active columns open.
                final long warmHeldClaims;
                try (BatchMetrics metrics = BatchMetrics.open(); RecordCursor c = factory.getCursor(context)) {
                    Assert.assertTrue(c.hasNext());
                    Assert.assertEquals(expectedSum, c.getRecord().getLong(0));
                    Assert.assertFalse(c.hasNext());
                    warmHeldClaims = metrics.get(PlanAnalysis.Metric.HELD_CLAIMS);
                }
                Assert.assertEquals("warm held claims=" + warmHeldClaims, 0, warmHeldClaims);
            }

            // 2. Previously unread column `k` is not yet mapped on existing partitions, so cold run holds claims
            //    to open it, while warm run finds it already open; newly added `ALTER TABLE ADD COLUMN` also returns false.
            final String kSql = "SELECT sum(k) FROM t";
            try (RecordCursorFactory factory = compiler.compile(kSql, context).getRecordCursorFactory()) {
                final long coldKClaims;
                try (BatchMetrics metrics = BatchMetrics.open(); RecordCursor c = factory.getCursor(context)) {
                    Assert.assertTrue(c.hasNext());
                    Assert.assertEquals(expectedSum, c.getRecord().getLong(0));
                    Assert.assertFalse(c.hasNext());
                    coldKClaims = metrics.get(PlanAnalysis.Metric.HELD_CLAIMS);
                }
                Assert.assertTrue("unopened column k held claims=" + coldKClaims, coldKClaims > 0);

                final long warmKClaims;
                try (BatchMetrics metrics = BatchMetrics.open(); RecordCursor c = factory.getCursor(context)) {
                    Assert.assertTrue(c.hasNext());
                    Assert.assertEquals(expectedSum, c.getRecord().getLong(0));
                    Assert.assertFalse(c.hasNext());
                    warmKClaims = metrics.get(PlanAnalysis.Metric.HELD_CLAIMS);
                }
                Assert.assertEquals("warm column k held claims=" + warmKClaims, 0, warmKClaims);
            }

            // Two scans sharing one TableReaderSnapshot stay race-free and lock-free when active columns are open.
            final String selfUnionSql = "SELECT sum(v) FROM (SELECT v FROM t UNION ALL SELECT k::LONG v FROM t)";
            try (RecordCursorFactory factory = compiler.compile(selfUnionSql, context).getRecordCursorFactory()) {
                final long sharedClaims;
                try (BatchMetrics metrics = BatchMetrics.open(); RecordCursor c = factory.getCursor(context)) {
                    Assert.assertTrue(c.hasNext());
                    Assert.assertEquals(2 * expectedSum, c.getRecord().getLong(0));
                    Assert.assertFalse(c.hasNext());
                    sharedClaims = metrics.get(PlanAnalysis.Metric.HELD_CLAIMS);
                }
                Assert.assertEquals("shared snapshot held claims=" + sharedClaims, 0, sharedClaims);
            }

            context.getCairoEngine().execute("ALTER TABLE t ADD COLUMN extra LONG", context);
            try (TableReader reader = context.getCairoEngine().getReader("t")) {
                // Newly added column has no mapped file in existing partitions, so helper stays conservatively false.
                Assert.assertFalse(reader.hasAllNativePartitionsAndActiveColumnsOpen());
            }
            final PlanAnalysis coldExtra = PlanAnalysis.forMetrics();
            Assert.assertEquals(0, run("SELECT count(extra) FROM t", coldExtra, compiler, context), 0);
            final long coldExtraClaims = coldExtra.getMetric(PlanAnalysis.Metric.HELD_CLAIMS);
            Assert.assertTrue("added column held claims=" + coldExtraClaims, coldExtraClaims > 0);

            // 3. Reusing a cached join plan with dynamic runtime filter interval pruning across executions:
            //    dynamicIntervalCursor stays non-null after detach(), while origPartitionFrameCursor resets cleanly.
            final String joinSql = "SELECT sum(t.v) FROM t JOIN u ON t.ts = u.ts";
            // t.ts = (x - 1) * 864_000 for x in 1..400_000; u.ts = 86_400_000_000 + (y - 1) * 1_000_000 for y in 1..100.
            // (x - 100_001) * 108 = (y - 1) * 125 has the unique solution y = 1, x = 100_001 since gcd(108, 125) = 1.
            final long expectedJoin = 100_001L;
            try (RecordCursorFactory factory = compiler.compile(joinSql, context).getRecordCursorFactory()) {
                for (int i = 0; i < 3; i++) {
                    try (RecordCursor c = factory.getCursor(context)) {
                        Assert.assertTrue("iter=" + i, c.hasNext());
                        Assert.assertEquals("iter=" + i, expectedJoin, c.getRecord().getLong(0));
                        Assert.assertFalse("iter=" + i, c.hasNext());
                    }
                }
            }
            context.getCairoEngine().execute("DROP TABLE u", context);
            context.getCairoEngine().execute("DROP TABLE t", context);
        });
    }

    private static void assertBetween(String message, long least, long most, long actual) {
        Assert.assertTrue(message + ": " + actual + ", expected " + least + " to " + most, least <= actual && actual <= most);
    }

    /**
     * Expects {@code morsels} morsels and the same bits of the result from {@code leastDrivers} drivers or more, and
     * returns the result.
     */
    private static double assertCuts(String sql, long morsels, int leastDrivers, SqlCompiler compiler, SqlExecutionContext context) throws Exception {
        double result = 0;
        for (int drivers = leastDrivers; drivers <= DRIVERS; drivers++) {
            context.getCairoEngine().getBatchTestHooks().setPlannedDrivers(drivers);
            final PlanAnalysis evidence = PlanAnalysis.forMetrics();
            final double own = run(sql, evidence, compiler, context);
            final String message = sql + ", drivers " + drivers;
            Assert.assertEquals(message, morsels, evidence.getMetric(PlanAnalysis.Metric.MORSELS));
            Assert.assertEquals(message, drivers, evidence.getMetric(PlanAnalysis.Metric.ACTIVE_DRIVERS));
            Assert.assertTrue(message, drivers == leastDrivers || Double.doubleToRawLongBits(own) == Double.doubleToRawLongBits(result));
            result = own;
        }
        return result;
    }

    private static void assertMorsels(String sql, String expected, long least, long most, SqlCompiler compiler, SqlExecutionContext context) throws Exception {
        final PlanAnalysis evidence = PlanAnalysis.forMetrics();
        Assert.assertEquals(sql, Double.parseDouble(expected), run(sql, evidence, compiler, context), 0);
        assertBetween(sql, least, most, evidence.getMetric(PlanAnalysis.Metric.MORSELS));
    }

    private static void assertOnWorkers(CutTest test) throws Exception {
        setProperty(PropertyKey.CAIRO_SQL_PAGE_FRAME_MAX_ROWS, FRAME_ROWS);
        setProperty(PropertyKey.CAIRO_SQL_PAGE_FRAME_MIN_ROWS, 100_000);
        assertMemoryLeak(() -> {
            final TestWorkerPool pool = new TestWorkerPool("morsel-cut", WORKERS, Metrics.DISABLED, WorkerPoolMode.FIBER_HOST);
            TestUtils.execute(pool, (engine, compiler, context) -> {
                final QueryEngine previousEngine = context.getQueryEngine();
                context.setQueryEngine(QueryEngine.BATCH);
                // that of a server
                engine.getBatchTestHooks().setMorselRows(MORSEL_ROWS);
                try {
                    test.run(compiler, context);
                } finally {
                    engine.getBatchTestHooks().setPlannedDrivers(0);
                    context.setQueryEngine(previousEngine);
                }
            }, configuration, LOG);
        });
    }

    /**
     * The morsels of a scan of {@code frames}, rows of each.
     */
    private static long countMorsels(int... frames) {
        return countMorselsOf(MORSEL_ROWS, frames);
    }

    /**
     * The morsels of a scan of {@code frames}, rows of each, that hold {@code morselRows} rows at most.
     */
    static long countMorselsOf(int morselRows, int... frames) {
        long morsels = 0;
        for (int frame : frames) {
            morsels += (frame + morselRows - 1) / morselRows;
        }
        return morsels;
    }

    /**
     * The rows of each frame of a table of {@code rows} rows without partitions.
     */
    private static int[] framesOf(int rows) {
        final int[] frames = new int[(rows + FRAME_ROWS - 1) / FRAME_ROWS];
        Arrays.fill(frames, FRAME_ROWS);
        frames[frames.length - 1] = rows - (frames.length - 1) * FRAME_ROWS;
        return frames;
    }

    private static double run(String sql, PlanAnalysis evidence, SqlCompiler compiler, SqlExecutionContext context) throws Exception {
        try (
                BatchMetrics ignored = BatchMetrics.open(evidence);
                RecordCursorFactory factory = compiler.compile(sql, context).getRecordCursorFactory();
                RecordCursor cursor = factory.getCursor(context)
        ) {
            Assert.assertTrue(cursor.hasNext());
            final double value = switch (ColumnType.tagOf(factory.getMetadata().getColumnType(0))) {
                case ColumnType.LONG -> cursor.getRecord().getLong(0);
                default -> cursor.getRecord().getDouble(0);
            };
            while (cursor.hasNext()) {
                // reads the rest
            }
            return value;
        }
    }

    /**
     * The sum of 1 / 7 to {@code count} / 7, which carries what each addition loses.
     */
    private static double sumOfSevenths(int count) {
        double sum = 0;
        double lost = 0;
        for (int x = 1; x <= count; x++) {
            final double value = x / 7.0 - lost;
            final double next = sum + value;
            lost = next - sum - value;
            sum = next;
        }
        return sum;
    }

    @FunctionalInterface
    private interface CutTest {
        void run(SqlCompiler compiler, SqlExecutionContext context) throws Exception;
    }
}
