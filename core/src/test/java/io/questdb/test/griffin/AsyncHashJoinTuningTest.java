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

package io.questdb.test.griffin;

import io.questdb.PropertyKey;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.engine.join.HashJoinPayloadSource;
import io.questdb.griffin.engine.table.AsyncHashJoinGroupByAtom;
import io.questdb.griffin.engine.table.AsyncHashJoinRecordCursorFactory;
import io.questdb.griffin.engine.table.HashJoinBuildFrames;
import io.questdb.griffin.engine.table.HashJoinBuildStage;
import io.questdb.griffin.engine.table.HashJoinTupleRing;
import io.questdb.test.AbstractCairoTest;
import org.junit.After;
import org.junit.Assert;
import org.junit.Before;
import org.junit.Test;

import static io.questdb.test.griffin.ParallelHashJoinTestUtils.*;

/**
 * The parallel hash join's tuned defaults: the ring budget, which holds the full window of stacks of
 * up to five joins over full-size frames; the Parquet decode budget of each stage's output reader,
 * which takes the whole budget, as the serial join's reader does, while the probe slots' readers keep
 * their shares; and the payload copy, which a probe under a filter that the join stole makes only
 * for a Parquet build that would decode past a probe reader's share. Every result equals the
 * ordinary plan's, in order.
 */
public class AsyncHashJoinTuningTest extends AbstractCairoTest {

    @Override
    @Before
    public void setUp() {
        // A negative LIMIT that can read the tail of the first table alone keeps the serial join. These
        // tests run negative LIMITs over the parallel join, as a bind variable's does, so rule that out.
        setProperty(PropertyKey.CAIRO_SQL_MAX_NEGATIVE_LIMIT, 0);
        super.setUp();
        sqlExecutionContext.setParallelHashJoinEnabled(true);
    }

    @After
    public void restorePageFrameSizes() {
        sqlExecutionContext.restoreToDefaultPageFrameSizes();
        HashJoinTupleRing.setTupleLayoutForTesting(HashJoinTupleRing.TUPLE_LAYOUT_AUTO);
    }

    @Test
    public void testConsumerReadsOfParquetVarcharDecodeEachRowGroupOnce() throws Exception {
        // Row groups of 50 rows, eight of them, whose decoded payload, about 300 bytes a row with the
        // VARCHAR's 250 characters, takes about a third of the budget: the output reader keeps every
        // row group decoded, where a quarter of the budget, a probe reader's share, holds fewer than
        // the eight that the matches go round.
        final long budget = 384 * 1024;
        setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_ROW_GROUP_SIZE, 50);
        setProperty(PropertyKey.CAIRO_SQL_PARQUET_CACHE_MEMORY_SIZE, budget);
        assertMemoryLeak(() -> {
            // d's keys 1 to 400 run through its row groups in order, and t's probe keys step by 53, so
            // that consecutive matches land on row groups far apart. t holds more rows than d, so the
            // join hashes d.
            execute("CREATE TABLE t AS (SELECT ((x * 53) % 400 + 1)::INT k, x v, timestamp_sequence('2024-01-01', 60_000_000) ts " +
                    "FROM long_sequence(800)) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE d AS (SELECT x::INT k, (rpad('v' || x, 250, 'x'))::VARCHAR vc, " +
                    "timestamp_sequence('2024-01-01', 432_000_000) dts FROM long_sequence(400)) TIMESTAMP(dts) PARTITION BY DAY");
            // The active partition stays native: one row whose key no probe row asks for.
            execute("INSERT INTO d VALUES (-1, 'last', '2024-02-01')");
            execute("ALTER TABLE d CONVERT PARTITION TO PARQUET WHERE dts < '2024-02-01'");
            final String sql = "SELECT t.v, d.vc FROM t JOIN d ON t.k = d.k";
            assertParallelHashJoin(sql, sqlExecutionContext);
            try (RecordCursorFactory factory = select(sql)) {
                final AsyncHashJoinRecordCursorFactory join = find(factory);
                Assert.assertNotNull(join);
                final int workerCount = sqlExecutionContext.getSharedQueryWorkerCount();
                for (int execution = 0; execution < 2; execution++) {
                    try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                        long rows = 0;
                        while (cursor.hasNext()) {
                            Assert.assertNotNull(cursor.getRecord().getVarcharA(1));
                            rows++;
                        }
                        Assert.assertEquals(800, rows);
                        final HashJoinBuildStage stage = join.getAtom().getStage(0);
                        // The build reads eight Parquet frames, row groups, and the active partition's.
                        Assert.assertEquals(9, stage.getBuildFrameCount());
                        final HashJoinPayloadSource.Reader output = stage.getPayloadReader(workerCount);
                        Assert.assertEquals(budget, HashJoinBuildFrames.getReaderCacheSize(output));
                        Assert.assertEquals(8, HashJoinBuildFrames.getReaderFrameDecodeCount(output));
                        // The reader keeps every row group it decoded, within its budget.
                        final long cachedBytes = HashJoinBuildFrames.getReaderCachedBytes(output);
                        Assert.assertTrue(String.valueOf(cachedBytes), cachedBytes > 8 * 50 * 250 && cachedBytes <= budget);
                        Assert.assertFalse(stage.isPayloadCopied());
                    }
                }
            }
        });
    }

    @Test
    public void testOutputReaderTakesTheWholeDecodeBudget() throws Exception {
        final long budget = 1024 * 1024;
        setProperty(PropertyKey.CAIRO_SQL_PARQUET_CACHE_MEMORY_SIZE, budget);
        assertMemoryLeak(() -> {
            createProbeTable();
            createBuildTable("dp", true);
            createBuildTable("dn", false);
            final int workerCount = sqlExecutionContext.getSharedQueryWorkerCount();
            Assert.assertTrue(workerCount > 0);
            // Every reader of the probe slots, the owner's and the workers', takes an even share of
            // the budget, but no less than a quarter of it.
            final long share = Math.max(budget / (workerCount + 2), budget / 4);
            for (String sql : new String[]{
                    "SELECT t.v, d.w FROM t JOIN dp d ON t.k = d.k",
                    "SELECT t.v, d.w FROM t LEFT JOIN dn d ON t.k = d.k",
                    // A stack: each stage's output reader takes the whole budget of its own.
                    "SELECT t.v, d.w, e.w ew FROM t LEFT JOIN dp d ON t.k = d.k LEFT JOIN dn e ON t.k = e.k JOIN dp f ON t.k = f.k",
            }) {
                assertParallelHashJoin(sql, sqlExecutionContext);
                try (RecordCursorFactory factory = select(sql)) {
                    final AsyncHashJoinRecordCursorFactory join = find(factory);
                    Assert.assertNotNull(join);
                    try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                        // The probes, and with them their readers, come with the build.
                        Assert.assertNull(join.getAtom().getStage(0).getPayloadReader(workerCount));
                        Assert.assertEquals(0, join.getAtom().getStage(0).getPayloadRecordBindCount());
                        Assert.assertTrue(cursor.hasNext());
                        for (int k = 0, n = join.getSpec().getStageCount(); k < n; k++) {
                            final HashJoinBuildStage stage = join.getAtom().getStage(k);
                            for (int slot = -1; slot < workerCount; slot++) {
                                Assert.assertEquals(sql, share, HashJoinBuildFrames.getReaderCacheSize(stage.getPayloadReader(slot)));
                            }
                            Assert.assertEquals(sql, budget, HashJoinBuildFrames.getReaderCacheSize(stage.getPayloadReader(workerCount)));
                        }
                    }
                }
            }
        });
    }

    @Test
    public void testPayloadCopyRule() throws Exception {
        // Serial builds, and a copy ratio of zero: an unfiltered probe copies any build whose payload
        // fits the copy.
        setProperty(PropertyKey.CAIRO_SQL_PARALLEL_HASH_JOIN_GROUPBY_BUILD_PARALLEL_MIN_ROWS, Long.MAX_VALUE);
        setProperty(PropertyKey.CAIRO_SQL_PARALLEL_HASH_JOIN_GROUPBY_PAYLOAD_COPY_MIN_PROBE_RATIO, "0");
        assertMemoryLeak(() -> {
            createProbeTable();
            createBuildTable("dp", true);
            createBuildTable("dn", false);
            final String unfiltered = "SELECT t.v, d.w FROM t JOIN #d d ON t.k = d.k";
            // The probe input's WHERE, which the join steals, keeps half of t's rows.
            final String filtered = "SELECT t.v, d.w FROM t JOIN #d d ON t.k = d.k WHERE t.v % 2 = 0";
            // An unfiltered probe copies as before, a native and a Parquet build alike; a filtered one
            // copies neither while the Parquet build's frames fit a probe reader's share of the decode
            // budget, the default's here.
            assertCopied(unfiltered.replace("#d", "dn"), true);
            assertCopied(unfiltered.replace("#d", "dp"), true);
            assertCopied(filtered.replace("#d", "dn"), false);
            assertCopied(filtered.replace("#d", "dp"), false);
            // A LEFT join and a stack, whose stages each decide alone.
            assertCopied("SELECT t.v, d.w, e.w ew FROM t LEFT JOIN dn d ON t.k = d.k LEFT JOIN dp e ON t.k = e.k WHERE t.v % 2 = 0", false, false);
            assertCopied("SELECT t.v, d.w, e.w ew FROM t LEFT JOIN dn d ON t.k = d.k LEFT JOIN dp e ON t.k = e.k", true, true);
            // The fused GROUP BY keeps its copy decision, which a probe filter does not change.
            final String groupBy = "SELECT d.w, count(*) c FROM t JOIN dn d ON t.k = d.k WHERE t.v % 2 = 0 ORDER BY d.w";
            sqlExecutionContext.setParallelHashJoinGroupByEnabled(false);
            final String expected;
            try (RecordCursorFactory factory = select(groupBy)) {
                expected = result(factory, sqlExecutionContext);
            } finally {
                sqlExecutionContext.setParallelHashJoinGroupByEnabled(true);
            }
            try (RecordCursorFactory factory = select(groupBy)) {
                final AsyncHashJoinGroupByAtom atom = HashJoinGroupByQualificationTest.fused(factory).getAtom();
                Assert.assertEquals(expected, result(factory, sqlExecutionContext));
                try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                    Assert.assertTrue(cursor.hasNext());
                    Assert.assertTrue(atom.isPayloadCopied());
                }
            }
        });
    }

    @Test
    public void testDeferredPayloadCopyOnWidenPastFirstReadRows() throws Exception {
        // Default serial copy ratio (0.4): a 64-row probe against a 32-row build copies when
        // unbounded (64 >= 12.8), skips copy for firstReadRows = 8 (8 < 12.8), and re-evaluates
        // payload copy once the reader widens past the first window (e.g. a PG portal drain).
        setProperty(PropertyKey.CAIRO_SQL_PARALLEL_HASH_JOIN_GROUPBY_BUILD_PARALLEL_MIN_ROWS, Long.MAX_VALUE);
        setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_ROW_GROUP_SIZE, 8);
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t AS (SELECT (x % 32)::INT k, x v, timestamp_sequence('2024-01-01', 60_000_000) ts " +
                    "FROM long_sequence(64)) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE dn AS (SELECT (x - 1)::INT k, x * 10 w1, x * 20 w2, x * 30 w3, x * 40 w4, " +
                    "timestamp_sequence('2024-01-01', 3_600_000_000) dts FROM long_sequence(32)) TIMESTAMP(dts) PARTITION BY DAY");
            execute("CREATE TABLE dp AS (SELECT (x - 1)::INT k, x * 10 w1, x * 20 w2, x * 30 w3, x * 40 w4, " +
                    "timestamp_sequence('2024-01-01', 3_600_000_000) dts FROM long_sequence(32)) TIMESTAMP(dts) PARTITION BY DAY");
            execute("ALTER TABLE dp CONVERT PARTITION TO PARQUET WHERE dts < '2024-01-02'");
            // Small build (8 rows): already copies eagerly at firstReadRows = 8 (8 >= 3.2).
            execute("CREATE TABLE dsmall AS (SELECT (x - 1)::INT k, x * 5 ws FROM long_sequence(8))");

            for (String dim : new String[]{"dn", "dp"}) {
                final String sql = "SELECT t.v, d.w1, d.w2, d.w3, d.w4 FROM t JOIN " + dim + " d ON t.k = d.k";
                final String expected = ordinary(sql, sqlExecutionContext);

                // 1. Single-frame probe (row-capped at 8): widens inside continueFrame() on row 9.
                sqlExecutionContext.changePageFrameSizes(64, 64);
                try (RecordCursorFactory factory = select(sql)) {
                    final AsyncHashJoinRecordCursorFactory join = find(factory);
                    Assert.assertNotNull(join);
                    sqlExecutionContext.setFirstReadRows(8);
                    try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                        for (int i = 0; i < 8; i++) {
                            Assert.assertTrue(cursor.hasNext());
                            Assert.assertFalse("must not copy within first window", join.getAtom().getStage(0).isPayloadCopied());
                        }
                        // Row 9 widens past firstReadRows and triggers deferred payload copy.
                        Assert.assertTrue(cursor.hasNext());
                        Assert.assertTrue("must copy on widen in continueFrame", join.getAtom().getStage(0).isPayloadCopied());
                        int rows = 9;
                        while (cursor.hasNext()) {
                            rows++;
                        }
                        Assert.assertEquals(64, rows);
                    } finally {
                        sqlExecutionContext.setFirstReadRows(Long.MAX_VALUE);
                    }
                    sqlExecutionContext.setFirstReadRows(8);
                    try {
                        Assert.assertEquals(expected, result(factory, sqlExecutionContext));
                    } finally {
                        sqlExecutionContext.setFirstReadRows(Long.MAX_VALUE);
                    }
                }

                // 2. Multi-frame probe (8 rows/frame): widens inside fetchNextFrame() on frame 1.
                sqlExecutionContext.changePageFrameSizes(8, 8);
                try (RecordCursorFactory factory = select(sql)) {
                    final AsyncHashJoinRecordCursorFactory join = find(factory);
                    Assert.assertNotNull(join);
                    sqlExecutionContext.setFirstReadRows(8);
                    try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                        for (int i = 0; i < 8; i++) {
                            Assert.assertTrue(cursor.hasNext());
                            Assert.assertFalse("must not copy within first frame", join.getAtom().getStage(0).isPayloadCopied());
                        }
                        Assert.assertTrue(cursor.hasNext());
                        Assert.assertTrue("must copy on widen in fetchNextFrame", join.getAtom().getStage(0).isPayloadCopied());
                    } finally {
                        sqlExecutionContext.setFirstReadRows(Long.MAX_VALUE);
                    }
                    sqlExecutionContext.setFirstReadRows(8);
                    try {
                        Assert.assertEquals(expected, result(factory, sqlExecutionContext));
                    } finally {
                        sqlExecutionContext.setFirstReadRows(Long.MAX_VALUE);
                    }
                }

                // 3. calculateSize() after first row under firstReadRows: skips non-enumerated copy.
                sqlExecutionContext.changePageFrameSizes(8, 8);
                try (RecordCursorFactory factory = select(sql)) {
                    final AsyncHashJoinRecordCursorFactory join = find(factory);
                    Assert.assertNotNull(join);
                    sqlExecutionContext.setFirstReadRows(8);
                    try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                        Assert.assertTrue(cursor.hasNext());
                        Assert.assertFalse(join.getAtom().getStage(0).isPayloadCopied());
                        final RecordCursor.Counter counter = new RecordCursor.Counter();
                        cursor.calculateSize(sqlExecutionContext.getCircuitBreaker(), counter);
                        Assert.assertEquals(63, counter.get());
                        Assert.assertFalse("count-only widen must skip non-enumerated copy", join.getAtom().getStage(0).isPayloadCopied());
                    } finally {
                        sqlExecutionContext.setFirstReadRows(Long.MAX_VALUE);
                    }
                }
            }

            // 4. Multi-stage star: stage 0 (dsmall, 8 rows) copies eagerly during build; stage 1
            //    (dp, 32 rows) defers and copies on widen without re-copying stage 0.
            final String starSql = "SELECT t.v, s.ws, d.w1 FROM t LEFT JOIN dsmall s ON t.k = s.k JOIN dp d ON t.k = d.k";
            final String expectedStar = ordinary(starSql, sqlExecutionContext);
            sqlExecutionContext.changePageFrameSizes(64, 64);
            try (RecordCursorFactory factory = select(starSql)) {
                final AsyncHashJoinRecordCursorFactory join = find(factory);
                Assert.assertNotNull(join);
                sqlExecutionContext.setFirstReadRows(8);
                try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                    Assert.assertTrue(cursor.hasNext());
                    Assert.assertTrue(join.getAtom().getStage(0).isPayloadCopied());
                    Assert.assertFalse(join.getAtom().getStage(1).isPayloadCopied());
                    for (int i = 1; i < 8; i++) {
                        Assert.assertTrue(cursor.hasNext());
                    }
                    Assert.assertTrue(cursor.hasNext());
                    Assert.assertTrue(join.getAtom().getStage(0).isPayloadCopied());
                    Assert.assertTrue(join.getAtom().getStage(1).isPayloadCopied());
                } finally {
                    sqlExecutionContext.setFirstReadRows(Long.MAX_VALUE);
                }
                sqlExecutionContext.setFirstReadRows(8);
                try {
                    Assert.assertEquals(expectedStar, result(factory, sqlExecutionContext));
                } finally {
                    sqlExecutionContext.setFirstReadRows(Long.MAX_VALUE);
                }
            }

            // 5. SQL LIMIT 8 (not client firstReadRows): even when a selective join scans past
            //    the first window to collect 8 matches, payload copy stays skipped.
            execute("CREATE TABLE t_sel AS (SELECT CASE WHEN x > 16 THEN (x % 32)::INT ELSE 999 END k, x v, " +
                    "timestamp_sequence('2024-01-01', 60_000_000) ts FROM long_sequence(64)) TIMESTAMP(ts) PARTITION BY DAY");
            sqlExecutionContext.changePageFrameSizes(8, 8);
            final String sqlLimit = "SELECT t_sel.v, d.w1, d.w2, d.w3, d.w4 FROM t_sel JOIN dn d ON t_sel.k = d.k LIMIT 8";
            try (RecordCursorFactory factory = select(sqlLimit)) {
                final AsyncHashJoinRecordCursorFactory join = find(factory);
                Assert.assertNotNull(join);
                try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                    int rows = 0;
                    while (cursor.hasNext()) {
                        rows++;
                    }
                    Assert.assertEquals(8, rows);
                    Assert.assertFalse("SQL LIMIT must not trigger deferred full-probe copy", join.getAtom().getStage(0).isPayloadCopied());
                }
            }

            // 6. Multi-frame first window (firstReadRows = 12 across two 8-row frames -> 2 frames
            //    dispatched), followed by calculateSize() after reading row 1: drains the in-flight
            //    frame before widening payload copy.
            sqlExecutionContext.changePageFrameSizes(8, 8);
            final String pairFiltered = "SELECT t.v, d.w1 FROM t LEFT JOIN dn d ON t.k = d.k AND d.w1 > t.v";
            final long expectedPairCount = ordinaryRowCount(pairFiltered, sqlExecutionContext);
            try (RecordCursorFactory factory = select(pairFiltered)) {
                final AsyncHashJoinRecordCursorFactory join = find(factory);
                Assert.assertNotNull(join);
                sqlExecutionContext.setFirstReadRows(12);
                try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                    Assert.assertTrue(cursor.hasNext());
                    Assert.assertEquals(2, join.getDispatchedFrameCount());
                    Assert.assertFalse(join.getAtom().getStage(0).isPayloadCopied());
                    final RecordCursor.Counter counter = new RecordCursor.Counter();
                    cursor.calculateSize(sqlExecutionContext.getCircuitBreaker(), counter);
                    Assert.assertEquals(expectedPairCount - 1, counter.get());
                    // Enumerated stage copies when calculateSize() widens past the first window.
                    Assert.assertTrue(join.getAtom().getStage(0).isPayloadCopied());
                } finally {
                    sqlExecutionContext.setFirstReadRows(Long.MAX_VALUE);
                }
            }
        });
    }

    @Test
    public void testPayloadCopyRespectsLimitAndFirstReadRows() throws Exception {
        // Default probe ratios (0.4 serial, 0.125 parallel): a 64-row probe against a 32-row build
        // copies when unbounded (64 >= 0.4 * 32 = 12.8), and skips the copy when a SQL LIMIT or
        // client firstReadRows narrows the probe below the threshold.
        setProperty(PropertyKey.CAIRO_SQL_PARALLEL_HASH_JOIN_GROUPBY_BUILD_PARALLEL_MIN_ROWS, Long.MAX_VALUE);
        setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_ROW_GROUP_SIZE, 8);
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t AS (SELECT (x % 32)::INT k, x v, timestamp_sequence('2024-01-01', 60_000_000) ts " +
                    "FROM long_sequence(64)) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE dn AS (SELECT (x - 1)::INT k, x * 10 w1, x * 20 w2, x * 30 w3, x * 40 w4, " +
                    "timestamp_sequence('2024-01-01', 3_600_000_000) dts FROM long_sequence(32)) TIMESTAMP(dts) PARTITION BY DAY");
            // Pure Parquet build: 32 rows across 4 row groups of 8 rows.
            execute("CREATE TABLE dp_all AS (SELECT (x - 1)::INT k, x * 10 w1, x * 20 w2, x * 30 w3, x * 40 w4, " +
                    "timestamp_sequence('2024-01-01', 3_600_000_000) dts FROM long_sequence(32)) TIMESTAMP(dts) PARTITION BY DAY");
            execute("ALTER TABLE dp_all CONVERT PARTITION TO PARQUET WHERE dts < '2024-01-03'");
            // Mixed build: 24 Parquet rows + 8 native rows.
            execute("CREATE TABLE dp_mix AS (SELECT (x - 1)::INT k, x * 10 w1, x * 20 w2, x * 30 w3, x * 40 w4, " +
                    "timestamp_sequence('2024-01-01', 3_600_000_000) dts FROM long_sequence(32)) TIMESTAMP(dts) PARTITION BY DAY");
            execute("ALTER TABLE dp_mix CONVERT PARTITION TO PARQUET WHERE dts < '2024-01-02'");

            for (String dim : new String[]{"dn", "dp_all", "dp_mix"}) {
                final String baseSql = "SELECT t.v, d.w1, d.w2, d.w3, d.w4 FROM t JOIN " + dim + " d ON t.k = d.k";
                // Unbounded copies all three builds.
                assertCopiedWithRowCount(baseSql, 40, true);
                // Small LIMIT below parquetFrameCount (4) and below ratio (12.8) skips copy.
                assertCopiedWithRowCount(baseSql + " LIMIT 2", 40, false);
                // LIMIT >= parquetFrameCount (4) still below ratio (12.8) skips copy even on pure Parquet.
                assertCopiedWithRowCount(baseSql + " LIMIT 8", 40, false);
                // LIMIT lo, hi uses upper bound (10 < 12.8 -> no copy; 20 >= 12.8 -> copies).
                assertCopiedWithRowCount(baseSql + " LIMIT 2, 10", 40, false);
                assertCopiedWithRowCount(baseSql + " LIMIT 2, 20", 40, true);
                // LIMIT >= ratio (16 >= 12.8) or >= probeRows (64) copies.
                assertCopiedWithRowCount(baseSql + " LIMIT 16", 40, true);
                assertCopiedWithRowCount(baseSql + " LIMIT 64", 40, true);
                // Negative LIMIT enters calculateSize() first, which skips payload copy on
                // non-enumerated stages, while an enumerated stage (with a pair filter) still copies.
                assertCopiedWithRowCount(baseSql + " LIMIT -5", 40, false);
                assertCopiedWithRowCount(baseSql + " WHERE d.w1 > t.v LIMIT -5", 40, true);
                // Client pagination (firstReadRows = 8 < 12.8) skips copy; unlimited (Long.MAX_VALUE) copies.
                assertCopiedUnderFirstReadRows(baseSql, 8, false);
                assertCopiedUnderFirstReadRows(baseSql, 20, true);
                assertCopiedUnderFirstReadRows(baseSql, Long.MAX_VALUE, true);
            }

            // Pure Parquet build with LIMIT >= parquetFrameCount (4) still copies when the Parquet
            // frames genuinely exceed the output reader's full decode cache (32 * 36 = 1,152B > 512B).
            setProperty(PropertyKey.CAIRO_SQL_PARQUET_CACHE_MEMORY_SIZE, 512);
            try {
                final String pqSql = "SELECT t.v, d.w1, d.w2, d.w3, d.w4 FROM t JOIN dp_all d ON t.k = d.k";
                assertCopiedWithRowCount(pqSql + " LIMIT 8", 40, true);
                // Below parquetFrameCount (2 < 4): Parquet frames are not in probe reach, so no copy.
                assertCopiedWithRowCount(pqSql + " LIMIT 2", 40, false);
            } finally {
                setProperty(PropertyKey.CAIRO_SQL_PARQUET_CACHE_MEMORY_SIZE, null);
            }

            // Tight per-query memory limit: a LIMIT 5 join against a wide fixed-size build must
            // succeed without allocating a ~16 MiB payload copy.
            execute("CREATE TABLE fact_big AS (SELECT (x % 100_000)::INT k, x v, timestamp_sequence('2024-01-01', 100_000) ts " +
                    "FROM long_sequence(200_000)) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE dim_wide AS (SELECT (x - 1)::INT k, " +
                    "x c1, x c2, x c3, x c4, x c5, x c6, x c7, x c8, " +
                    "x c9, x c10, x c11, x c12, x c13, x c14, x c15, x c16 " +
                    "FROM long_sequence(100_000))");
            final String wideLimitSql = "SELECT fact_big.v, d.c1, d.c2, d.c3, d.c4, d.c5, d.c6, d.c7, d.c8, " +
                    "d.c9, d.c10, d.c11, d.c12, d.c13, d.c14, d.c15, d.c16 " +
                    "FROM fact_big JOIN dim_wide d ON fact_big.k = d.k LIMIT 5";
            final String expectedWide = ordinary(wideLimitSql, sqlExecutionContext);
            // Payload copy would be 100,000 * 136B = ~13.0 MiB on top of the ~4 MiB hash build.
            // A 10 MiB limit passes without copy and would fail if the payload were copied.
            setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 10 * 1024 * 1024);
            try (RecordCursorFactory factory = select(wideLimitSql)) {
                final AsyncHashJoinRecordCursorFactory join = find(factory);
                Assert.assertNotNull(join);
                Assert.assertEquals(expectedWide, result(factory, sqlExecutionContext));
                try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                    Assert.assertTrue(cursor.hasNext());
                    Assert.assertFalse(join.getAtom().getStage(0).isPayloadCopied());
                }
            } finally {
                setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 0);
            }
        });
    }

    @Test
    public void testPayloadCopyRuleOfSwappedRightRowFilter() throws Exception {
        // dp holds 16 rows over keys 0 to 7, 12 of them in Parquet partitions, and t, the probe, 32
        // rows, so an execution of dp JOIN t hashes dp, swapping the inputs. A WHERE conjunct over t
        // and dp's key moves into the first stage, rewritten onto t's key, which a swapped execution
        // checks once per row of t, before it reads any match: the probe readers of dp decode none of
        // its columns, and the payload copy decides as for the same join without the conjunct. A
        // copy ratio that no probe reaches leaves the copy to the Parquet decode budget B alone: with
        // one worker, each probe reader, the owner's and the worker's, takes a share of B / 3 bytes,
        // which its projection of the 12 Parquet rows must fit, while the output reader's, the whole
        // payload of those rows, must fit B.
        setProperty(PropertyKey.CAIRO_SQL_PARALLEL_HASH_JOIN_GROUPBY_BUILD_PARALLEL_MIN_ROWS, Long.MAX_VALUE);
        setProperty(PropertyKey.CAIRO_SQL_PARALLEL_HASH_JOIN_GROUPBY_PAYLOAD_COPY_MIN_PROBE_RATIO, "1000000");
        assertMemoryLeak(() -> {
            Assert.assertEquals(1, sqlExecutionContext.getSharedQueryWorkerCount());
            createProbeTable();
            createBuildTable("dp", true);
            // dpl and tl, as dp and t with LONG keys.
            createBuildTable("dpl", "LONG", true);
            createProbeTable("tl", "LONG");

            // B = 128, a share of 42 bytes: the INT key, 12 * 4 = 48 bytes, would not fit it, while the
            // payload, the key alone, fits B. No copy, as without the conjunct, under a LIMIT too.
            setProperty(PropertyKey.CAIRO_SQL_PARQUET_CACHE_MEMORY_SIZE, 128);
            final String intKey = "SELECT t.v FROM dp d JOIN t ON d.k = t.k WHERE t.v >= d.k::DOUBLE";
            assertCopySize(intKey, true, 0);
            assertCopySize(intKey + " LIMIT 3", true, 0);
            assertCopySize("SELECT t.v FROM dp d JOIN t ON d.k = t.k", true, 0);

            // B = 256, a share of 85 bytes: the LONG key, 12 * 8 = 96 bytes, would not fit it, while
            // the payload, the key and d.w, 12 * 16 = 192 bytes, fits B. No copy, as without the
            // conjunct. An execution that keeps the inputs' roles runs the conjunct as written over
            // each pair, which reads d.w, 96 bytes, past the share: it copies dpl's 16 rows of 16
            // bytes.
            setProperty(PropertyKey.CAIRO_SQL_PARQUET_CACHE_MEMORY_SIZE, 256);
            final String longKey = "SELECT t.v, d.w FROM dpl d JOIN tl t ON d.k = t.k WHERE t.v >= d.k::DOUBLE";
            final String longKeyUnfiltered = "SELECT t.v, d.w FROM dpl d JOIN tl t ON d.k = t.k";
            assertCopySize(longKey, true, 0);
            assertCopySize(longKeyUnfiltered, true, 0);
            assertCopySize("SELECT t.v, d.w FROM tl t JOIN dpl d ON t.k = d.k WHERE d.w >= t.k::DOUBLE", false, 16 * 16);

            // B = 160: the payload, 192 bytes, does not fit B, so both copy, with the conjunct and
            // without.
            setProperty(PropertyKey.CAIRO_SQL_PARQUET_CACHE_MEMORY_SIZE, 160);
            assertCopySize(longKey, true, 16 * 16);
            assertCopySize(longKeyUnfiltered, true, 16 * 16);
        });
    }

    @Test
    public void testPayloadCopyRulePastTheReaderShare() throws Exception {
        // dp holds 12 Parquet rows with k (INT, 4B), w (LONG, 8B), w2 (LONG, 8B) -> 20B/row (240B
        // total for k+w+w2, 144B for k+w). A copy ratio that no probe reaches keeps native builds
        // from copying so every copy decision depends solely on Parquet decode cache overflow.
        setProperty(PropertyKey.CAIRO_SQL_PARALLEL_HASH_JOIN_GROUPBY_BUILD_PARALLEL_MIN_ROWS, Long.MAX_VALUE);
        setProperty(PropertyKey.CAIRO_SQL_PARALLEL_HASH_JOIN_GROUPBY_PAYLOAD_COPY_MIN_PROBE_RATIO, "1000000");
        assertMemoryLeak(() -> {
            createProbeTable();
            execute("CREATE TABLE dp AS (SELECT (x % 8)::INT k, x * 10 w, x * 20 w2, timestamp_sequence('2024-01-01', 14_400_000_000) dts " +
                    "FROM long_sequence(16)) TIMESTAMP(dts) PARTITION BY DAY");
            execute("ALTER TABLE dp CONVERT PARTITION TO PARQUET WHERE dts < '2024-01-03'");
            createBuildTable("dn", false);

            // 1. No pair filter on build columns (probeColumnSet is empty): only outputReader
            // decodes k+w (12 * 12B = 144B) into the full decode budget.
            final String filtered = "SELECT t.v, d.w FROM t JOIN #d d ON t.k = d.k WHERE t.v % 2 = 0";
            final String filteredLeft = "SELECT t.v, d.w FROM t LEFT JOIN #d d ON t.k = d.k WHERE t.v % 2 = 0";
            // Budget 256B: fits outputReader (144B <= 256B) even though a probe reader's share
            // (<= 85B) would not hold 144B -> must NOT copy.
            setProperty(PropertyKey.CAIRO_SQL_PARQUET_CACHE_MEMORY_SIZE, 256);
            assertCopied(filtered.replace("#d", "dp"), false);
            assertCopied(filteredLeft.replace("#d", "dp"), false);
            assertCopied(filtered.replace("#d", "dn"), false);
            // Budget 128B: exceeds outputReader's full budget (144B > 128B) -> copies Parquet, not native.
            setProperty(PropertyKey.CAIRO_SQL_PARQUET_CACHE_MEMORY_SIZE, 128);
            assertCopied(filtered.replace("#d", "dp"), true);
            assertCopied(filteredLeft.replace("#d", "dp"), true);
            assertCopied(filtered.replace("#d", "dn"), false);
            assertCopied("SELECT t.v, d.w FROM t JOIN dp d ON t.k = d.k", true);
            assertCopied("SELECT t.v, d.w FROM t JOIN dn d ON t.k = d.k", false);

            // 2. Pair filter reading d.w (probeColumnSet = {w}, 8B/row -> 12 * 8B = 96B):
            // Budget 256B gives each probe reader at most 256/3 = 85B < 96B, while full payload
            // (144B) fits 256B -> probe reader share is exceeded, so it DOES copy Parquet.
            setProperty(PropertyKey.CAIRO_SQL_PARQUET_CACHE_MEMORY_SIZE, 256);
            final String pairFiltered = "SELECT t.v, d.w FROM t LEFT JOIN #d d ON t.k = d.k AND d.w > t.v WHERE t.v % 2 = 0";
            assertCopied(pairFiltered.replace("#d", "dp"), true);
            assertCopied(pairFiltered.replace("#d", "dn"), false);

            // 3. Pair filter reading only d.k (4B/row -> 12 * 4B = 48B <= 64B share at budget 256B)
            // while SELECT projects d.w and d.w2 (12 * 20B = 240B <= 256B full budget): neither
            // probe reader share nor full budget is exceeded -> must NOT copy.
            final String narrowPairFiltered = "SELECT t.v, d.w, d.w2 FROM t LEFT JOIN dp d ON t.k = d.k AND d.k > t.v % 3 WHERE t.v % 2 = 0";
            assertCopiedWithRowCount(narrowPairFiltered, 24, false);

            // 4. Parallel builds (in rounds) follow the same rule.
            setProperty(PropertyKey.CAIRO_SQL_PARALLEL_HASH_JOIN_GROUPBY_BUILD_PARALLEL_MIN_ROWS, 0);
            setProperty(PropertyKey.CAIRO_SQL_PARALLEL_HASH_JOIN_GROUPBY_PAYLOAD_COPY_PARALLEL_MIN_PROBE_RATIO, "1000000");
            setProperty(PropertyKey.CAIRO_SQL_PARQUET_CACHE_MEMORY_SIZE, 256);
            assertCopied(filtered.replace("#d", "dp"), false);
            assertCopied(pairFiltered.replace("#d", "dp"), true);
            setProperty(PropertyKey.CAIRO_SQL_PARQUET_CACHE_MEMORY_SIZE, 128);
            assertCopied(filtered.replace("#d", "dp"), true);
            assertCopied(filtered.replace("#d", "dn"), false);
        });
    }

    @Test
    public void testRingBudgetDefaultKeepsTheWindowOfFiveWideOrElevenNarrowStages() throws Exception {
        // Frames of four rows, the configured page frame size, and a dispatch limit of four: the
        // default budget holds four frames of tuples of six 8-byte slots, a probe row and five
        // stages' entries, 4 * 4 * 6 * 8 bytes, the most that the wide layout takes, and so four
        // frames of tuples of twelve narrow slots of 4 bytes, eleven stages' entries.
        setProperty(PropertyKey.CAIRO_SQL_PAGE_FRAME_MAX_ROWS, 4);
        setProperty(PropertyKey.CAIRO_SQL_PARALLEL_FILTER_DISPATCH_LIMIT, 4);
        assertMemoryLeak(() -> {
            final int queueCapacity = configuration.getPageFrameReduceQueueCapacity();
            Assert.assertTrue(queueCapacity >= 4);
            Assert.assertEquals(4 * 4 * 6 * Long.BYTES, configuration.getSqlParallelHashJoinTupleRingMaxSize());
            createProbeTable();
            execute("CREATE TABLE u AS (SELECT x::INT k, x * 3 w FROM long_sequence(5))");
            sqlExecutionContext.changePageFrameSizes(4, 4);
            final StringBuilder sql = new StringBuilder("SELECT t.v");
            final StringBuilder joins = new StringBuilder(" FROM t");
            for (int stage = 1; stage <= 12; stage++) {
                sql.append(", u").append(stage).append(".w w").append(stage);
                joins.append(" LEFT JOIN u u").append(stage).append(" ON t.k = u").append(stage).append(".k");
                if (stage == 5 || stage == 6) {
                    // Five stages in wide slots keep the dispatch limit of four frames; six, whose
                    // frames take 4 * 7 * 8 bytes, keep three.
                    HashJoinTupleRing.setTupleLayoutForTesting(HashJoinTupleRing.TUPLE_LAYOUT_WIDE);
                    assertWindow(sql + joins.toString(), stage, Long.BYTES, stage == 5 ? 4 : 3);
                    HashJoinTupleRing.setTupleLayoutForTesting(HashJoinTupleRing.TUPLE_LAYOUT_AUTO);
                }
                if (stage >= 5) {
                    // In narrow slots, eleven stages keep four frames; twelve, whose frames take
                    // 4 * 13 * 4 bytes, keep three.
                    assertWindow(sql + joins.toString(), stage, Integer.BYTES, stage <= 11 ? 4 : 3);
                }
            }
        });
    }

    private static void assertCopied(String sql, boolean... isCopied) throws SqlException {
        assertCopiedWithRowCount(sql, 16, isCopied);
    }

    private static void assertCopiedUnderFirstReadRows(String sql, long firstReadRows, boolean isCopied) throws SqlException {
        final String expected = ordinary(sql, sqlExecutionContext);
        try (RecordCursorFactory factory = select(sql)) {
            final AsyncHashJoinRecordCursorFactory join = find(factory);
            Assert.assertNotNull(sql, join);
            sqlExecutionContext.setFirstReadRows(firstReadRows);
            try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                Assert.assertTrue(cursor.hasNext());
                final HashJoinBuildStage stage = join.getAtom().getStage(0);
                Assert.assertEquals(sql + ", firstReadRows " + firstReadRows, isCopied, stage.isPayloadCopied());
            } finally {
                sqlExecutionContext.setFirstReadRows(Long.MAX_VALUE);
            }
            // Full result matches serial plan under the same firstReadRows.
            sqlExecutionContext.setFirstReadRows(firstReadRows);
            try {
                Assert.assertEquals(sql + ", firstReadRows " + firstReadRows, expected, result(factory, sqlExecutionContext));
            } finally {
                sqlExecutionContext.setFirstReadRows(Long.MAX_VALUE);
            }
        }
    }

    private static void assertCopiedWithRowCount(String sql, long copyRowBytes, boolean... isCopied) throws SqlException {
        assertParallelHashJoin(sql, sqlExecutionContext);
        try (RecordCursorFactory factory = select(sql)) {
            final AsyncHashJoinRecordCursorFactory join = find(factory);
            Assert.assertNotNull(join);
            Assert.assertEquals(sql, isCopied.length, join.getSpec().getStageCount());
            try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                Assert.assertTrue(cursor.hasNext());
                for (int k = 0; k < isCopied.length; k++) {
                    final HashJoinBuildStage stage = join.getAtom().getStage(k);
                    Assert.assertEquals(sql + ", stage " + k, isCopied[k], stage.isPayloadCopied());
                    Assert.assertEquals(sql + ", stage " + k, isCopied[k] ? copyRowBytes * stage.getFrozenBuild().getRowCount() : 0, stage.getPayloadCopySize());
                }
            }
        }
    }

    // Asserts that the query, which runs a parallel hash join of one stage, reads the ordinary plan's
    // rows, and that an execution takes the given orientation and copies its build's payload into the
    // given bytes, none when it copies nothing.
    private static void assertCopySize(String sql, boolean isSwapped, long copySize) throws SqlException {
        assertParallelHashJoin(sql, sqlExecutionContext);
        try (RecordCursorFactory factory = select(sql)) {
            final AsyncHashJoinRecordCursorFactory join = find(factory);
            Assert.assertNotNull(sql, join);
            Assert.assertEquals(sql, 1, join.getSpec().getStageCount());
            try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                Assert.assertTrue(sql, cursor.hasNext());
                Assert.assertEquals(sql, isSwapped, join.getAtom().isSwapped());
                final HashJoinBuildStage stage = join.getAtom().getStage(0);
                Assert.assertEquals(sql, copySize > 0, stage.isPayloadCopied());
                Assert.assertEquals(sql, copySize, stage.getPayloadCopySize());
            }
        }
    }

    // While a cursor of the query reads its rows, its ring holds the stages' tuples in slots of the
    // given bytes, in a window of as many frames as given.
    private static void assertWindow(String sql, int stageCount, int slotBytes, int dispatchLimit) throws SqlException {
        assertParallelHashJoin(sql, sqlExecutionContext);
        try (RecordCursorFactory factory = select(sql)) {
            final AsyncHashJoinRecordCursorFactory join = find(factory);
            Assert.assertNotNull(join);
            Assert.assertEquals(sql, stageCount, join.getSpec().getStageCount());
            try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                Assert.assertTrue(cursor.hasNext());
                Assert.assertEquals(sql, 1 + stageCount, join.getAtom().getRing().getTupleStride());
                Assert.assertEquals(sql, (1 + stageCount) * slotBytes, join.getAtom().getRing().getTupleBytes());
                Assert.assertEquals(sql, dispatchLimit, join.getAtom().getRing().getDispatchLimit());
                while (cursor.hasNext()) {
                    Assert.assertEquals(sql, dispatchLimit, join.getAtom().getRing().getDispatchLimit());
                }
            }
        }
    }

    // A dimension with INT keys.
    private static void createBuildTable(String name, boolean isParquet) throws Exception {
        createBuildTable(name, "INT", isParquet);
    }

    // A dimension of 16 rows over keys 0 to 7 of the given type, two rows a key, in three daily
    // partitions, which all but the active one convert to Parquet for a Parquet build.
    private static void createBuildTable(String name, String keyType, boolean isParquet) throws Exception {
        execute("CREATE TABLE " + name + " AS (SELECT (x % 8)::" + keyType + " k, x * 10 w, timestamp_sequence('2024-01-01', 14_400_000_000) dts " +
                "FROM long_sequence(16)) TIMESTAMP(dts) PARTITION BY DAY");
        if (isParquet) {
            execute("ALTER TABLE " + name + " CONVERT PARTITION TO PARQUET WHERE dts < '2024-01-03'");
        }
    }

    // t, the probe, with INT keys.
    private static void createProbeTable() throws Exception {
        createProbeTable("t", "INT");
    }

    // A probe of 32 rows over keys 0 to 9 of the given type, some of which no dimension holds.
    private static void createProbeTable(String name, String keyType) throws Exception {
        execute("CREATE TABLE " + name + " AS (SELECT (x % 10)::" + keyType + " k, x v, timestamp_sequence('2024-01-01', 60_000_000) ts " +
                "FROM long_sequence(32)) TIMESTAMP(ts) PARTITION BY DAY");
    }
}
