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
import io.questdb.cairo.CairoException;
import io.questdb.cairo.CursorPrinter;
import io.questdb.cairo.GenericRecordMetadata;
import io.questdb.cairo.SqlJitMode;
import io.questdb.cairo.TableReader;
import io.questdb.cairo.sql.AtomicBooleanCircuitBreaker;
import io.questdb.cairo.sql.Function;
import io.questdb.cairo.sql.Record;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.cairo.sql.RecordMetadata;
import io.questdb.cairo.sql.SqlExecutionCircuitBreaker;
import io.questdb.cairo.sql.async.PageFrameReduceTask;
import io.questdb.griffin.HashJoinGroupByKeys;
import io.questdb.griffin.HashJoinKeyLayout;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.SqlExecutionContextImpl;
import io.questdb.griffin.engine.functions.BooleanFunction;
import io.questdb.griffin.engine.join.JoinRecordMetadata;
import io.questdb.griffin.engine.table.AsyncFilterContext;
import io.questdb.griffin.engine.table.AsyncFilterResources;
import io.questdb.griffin.engine.table.AsyncHashJoinAtom;
import io.questdb.griffin.engine.table.AsyncHashJoinRecordCursorFactory;
import io.questdb.griffin.engine.table.AsyncHashJoinSpec;
import io.questdb.griffin.engine.table.HashJoinInput;
import io.questdb.griffin.engine.table.HashJoinStageSpec;
import io.questdb.griffin.engine.table.parquet.ParquetCompression;
import io.questdb.griffin.engine.table.parquet.ParquetVersion;
import io.questdb.griffin.engine.table.parquet.PartitionDescriptor;
import io.questdb.griffin.engine.table.parquet.PartitionEncoder;
import io.questdb.std.BytecodeAssembler;
import io.questdb.std.Files;
import io.questdb.std.IntHashSet;
import io.questdb.std.IntList;
import io.questdb.std.MemoryTag;
import io.questdb.std.Unsafe;
import io.questdb.std.str.Path;
import io.questdb.std.str.StringSink;
import io.questdb.test.AbstractCairoTest;
import io.questdb.test.tools.TestUtils;
import org.jetbrains.annotations.Nullable;
import org.junit.After;
import org.junit.Assert;
import org.junit.Before;
import org.junit.Test;

import static io.questdb.test.griffin.ParallelHashJoinTestUtils.*;

/**
 * Late materialization of a parallel hash join's Parquet probe frames: a probe task decodes the
 * columns it reads itself first, those of the probe filter, the stages' keys and their ON residuals
 * and post-join filters, and the other columns, which only the consumer reads, once it has joined the
 * frame, for the rows the consumer reads. A frame whose rows the filter or the INNER lookups all
 * reject decodes no more. Every query compares with the ordinary plan, in order, and the counts of
 * decoded columns come from the shape of the data.
 * <p>
 * The probe table t holds 120 rows, 30 per daily partition, in Parquet row groups of 10 rows. Its
 * first three partitions convert to Parquet, nine row groups, each a probe frame, and the fourth
 * stays native. In the first two partitions the row groups alternate: the even ones, 0, 2 and 4,
 * keep no row, and the odd ones, 1, 3 and 5, keep one row in ten, {@code f = 1} and a key that hits
 * d; the other rows have {@code f} 0 or 2, so that no row group's statistics let the scan skip it for
 * {@code f = 1}, and a key that misses d. Every row of the third partition's groups, 6, 7 and 8, and
 * of the native one, keeps: {@code f = 1} and a key that hits d. The groups that keep every row
 * come last in the scan, so a task decodes each earlier frame late: the share of a frame's rows that
 * the consumer reads, whose average decides that, stays below a fifth until then. The tests run
 * without query workers, so the owner joins every frame, in the scan's order.
 */
public class AsyncHashJoinLateMaterializationTest extends AbstractCairoTest {
    // The statements that create t and d; see the class documentation.
    static final String[] DDL = {
            """
                    CREATE TABLE t AS (
                        SELECT
                            x id,
                            ((x - 1) / 10)::INT g,
                            CASE WHEN x > 60 OR ((x - 1) / 10 % 2 = 1 AND x % 10 = 5) THEN 1 ELSE ((x % 2) * 2)::INT END f,
                            CASE WHEN x > 60 OR ((x - 1) / 10 % 2 = 1 AND x % 10 = 5) THEN (x % 4)::INT ELSE (100 + x)::INT END k,
                            x v,
                            x / 4.0 d,
                            ('s' || (x % 3))::SYMBOL s,
                            (CASE WHEN x % 7 = 0 THEN NULL WHEN x % 11 = 0 THEN '' ELSE 'vé😀' || x END)::VARCHAR vc,
                            (CASE WHEN x % 5 = 0 THEN NULL ELSE 'str' || x END)::STRING str,
                            ARRAY[x::DOUBLE, x / 2.0] arr,
                            timestamp_sequence('2024-01-01', 2_880_000_000) ts
                        FROM long_sequence(120)
                    ) TIMESTAMP(ts) PARTITION BY DAY
                    """,
            "ALTER TABLE t CONVERT PARTITION TO PARQUET WHERE ts < '2024-01-04'",
            "CREATE TABLE d AS (SELECT (x - 1)::INT k, (x * 10)::INT w, ('dv' || x)::VARCHAR dv FROM long_sequence(4))",
    };
    // The probe frames that read t's Parquet partitions.
    static final int PARQUET_FRAMES = 9;

    @Override
    @Before
    public void setUp() {
        super.setUp();
        // read_parquet() reads files under the input root.
        inputRoot = root;
        sqlExecutionContext.setParallelHashJoinEnabled(true);
        // Three row groups, so three Parquet frames, per partition.
        setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_ROW_GROUP_SIZE, 10);
        // The default dispatch limit follows the host's query workers, two on a two-core host,
        // where a LIMIT's first window holds two frames and caps none after them. The tests pin
        // the limit, so that the frames they count decoded do not depend on the host.
        setProperty(PropertyKey.CAIRO_SQL_PARALLEL_FILTER_DISPATCH_LIMIT, 16);
    }

    @After
    public void restoreContext() {
        sqlExecutionContext.restoreToDefaultPageFrameSizes();
        sqlExecutionContext.setFirstReadRows(Long.MAX_VALUE);
        sqlExecutionContext.setJitMode(SqlJitMode.JIT_MODE_ENABLED);
    }

    @Test
    public void testCancelledTaskDecodesNoMore() throws Exception {
        assertMemoryLeak(() -> {
            createTables();
            // A post-join filter makes the task walk its pairs, and one-row page frames make it check
            // the breaker at each pair; one frame in flight at a time.
            sqlExecutionContext.changePageFrameSizes(1, 1);
            setProperty(PropertyKey.CAIRO_SQL_PARALLEL_FILTER_DISPATCH_LIMIT, 1);
            final String sql = "SELECT t.id, t.vc, t.arr, d.w FROM t JOIN d ON t.k = d.k WHERE d.w + t.v > 0";
            final String expected = ordinary(sql, sqlExecutionContext);
            final SqlExecutionCircuitBreaker previous = sqlExecutionContext.getCircuitBreaker();
            // Groups 1, 3 and 5 check the breaker on their one pair each, and group 6 on each of its
            // rows' pairs: the fifth check cancels the query on group 6's second row, once its task
            // wrote the first row's tuple.
            final ProbeBreaker breaker = new ProbeBreaker(5);
            try (RecordCursorFactory factory = select(sql)) {
                final AsyncHashJoinRecordCursorFactory join = find(factory);
                final AsyncHashJoinAtom atom = join.getAtom();
                final int probeColumns = join.getSpec().getLeftInput().getMetadata().getColumnCount();
                ((SqlExecutionContextImpl) sqlExecutionContext).with(breaker);
                try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                    //noinspection StatementWithEmptyBody
                    while (cursor.hasNext()) {
                    }
                    Assert.fail("expected cancellation");
                } catch (CairoException e) {
                    Assert.assertTrue(e.getMessage(), e.isCancellation());
                    TestUtils.assertContains(e.getFlyweightMessage(), "cancelled by user");
                } finally {
                    ((SqlExecutionContextImpl) sqlExecutionContext).with(previous);
                }
                // The cancelled task decoded no more than its own columns, and no frame after it was
                // read.
                Assert.assertEquals(5, breaker.checks);
                Assert.assertEquals(7, atom.getParquetProbeFrameCount());
                Assert.assertEquals(3 * probeColumns + 4 * 2, atom.getDecodedProbeColumnCount());
                Assert.assertEquals(0, atom.getPerWorkerLocks().getAcquiredSlotCount());
                Assert.assertEquals(0, engine.getBusyReaderCount());
                Assert.assertEquals(expected, result(factory, sqlExecutionContext));
                Assert.assertEquals(PARQUET_FRAMES, atom.getParquetProbeFrameCount());
            }
        });
    }

    @Test
    public void testColumnTops() throws Exception {
        assertMemoryLeak(() -> {
            createTables();
            // A column added after the conversion is absent from the Parquet files, whose frames read
            // it as NULL.
            execute("ALTER TABLE t ADD COLUMN extra INT");
            // The native partition's rows have a column top, and a new native partition holds values.
            execute("INSERT INTO t (id, g, f, k, v, vc, extra, ts) SELECT 200 + x, 20, 1, (x % 4)::INT, 200 + x, 'new' || x, (x % 4)::INT, " +
                    "timestamp_sequence('2024-01-05', 3_600_000_000) FROM long_sequence(10)");
            // The absent column as a column only the consumer reads, as a probe filter column and as
            // a key, which every Parquet row misses.
            assertDecoding("SELECT t.id, t.extra, t.vc, d.w FROM t JOIN d ON t.k = d.k WHERE t.f = 1", 2, 6);
            assertDecoding("SELECT t.id, t.extra, t.vc, d.w FROM t LEFT JOIN d ON t.k = d.k WHERE t.extra IS NULL AND t.f = 1", 3, 6);
            assertDecoding("SELECT t.id, t.vc, d.w FROM t JOIN d ON t.extra = d.k", 1, 0);
            assertDecoding("SELECT t.id, t.vc, d.w FROM t LEFT JOIN d ON t.extra = d.k", 1, PARQUET_FRAMES);
            // A probe table whose Parquet partitions have a column top: the column was added after
            // the first rows of each partition.
            execute("""
                    CREATE TABLE tt AS (
                        SELECT x id, (x % 4)::INT k, ('vé😀' || x)::VARCHAR vc, timestamp_sequence('2024-01-01', 5_760_000_000) ts
                        FROM long_sequence(60)
                    ) TIMESTAMP(ts) PARTITION BY DAY
                    """);
            execute("ALTER TABLE tt ADD COLUMN extra INT");
            execute("INSERT INTO tt SELECT 100 + x, (x % 5)::INT, 'late' || x, timestamp_sequence('2024-01-01T12', 5_760_000_000), (x % 3)::INT FROM long_sequence(60)");
            execute("ALTER TABLE tt CONVERT PARTITION TO PARQUET WHERE ts < '2024-01-04'");
            for (String sql : new String[]{
                    "SELECT tt.id, tt.extra, tt.vc, d.w FROM tt JOIN d ON tt.k = d.k WHERE tt.id % 10 = 3",
                    "SELECT tt.id, tt.extra, tt.vc, d.w FROM tt JOIN d ON tt.extra = d.k",
                    "SELECT tt.id, tt.extra, tt.vc, d.w FROM tt LEFT JOIN d ON tt.k = d.k WHERE tt.extra IS NULL",
            }) {
                for (int jitMode : new int[]{SqlJitMode.JIT_MODE_ENABLED, SqlJitMode.JIT_MODE_DISABLED}) {
                    sqlExecutionContext.setJitMode(jitMode);
                    final String expected = ordinary(sql, sqlExecutionContext);
                    try (RecordCursorFactory factory = select(sql)) {
                        final AsyncHashJoinRecordCursorFactory join = find(factory);
                        Assert.assertNotNull(sql, join);
                        Assert.assertEquals(sql, expected, result(factory, sqlExecutionContext));
                        Assert.assertNotNull(sql, join.getAtom().getProbeTaskColumns());
                        Assert.assertEquals(sql, 9, join.getAtom().getParquetProbeFrameCount());
                    }
                }
            }
        });
    }

    @Test
    public void testContinuations() throws Exception {
        assertMemoryLeak(() -> {
            createTables();
            // Three rows of d2 per key, under a post-join filter, which walks them on the workers: a
            // frame whose ten rows all match writes more tuples than the cap of the frame's ten rows,
            // and leaves the frame's rest to the consumer, whose rows the task decodes too.
            execute("CREATE TABLE d2 AS (SELECT (x % 4)::INT k, x::INT w FROM long_sequence(12))");
            setProperty(PropertyKey.CAIRO_SQL_PARALLEL_HASH_JOIN_TASK_OUTPUT_MAX_ROWS, 1);
            for (String sql : new String[]{
                    "SELECT t.id, t.vc, t.arr, d2.w FROM t JOIN d2 ON t.k = d2.k WHERE d2.w <> t.g",
                    "SELECT t.id, t.vc, t.arr, d2.w FROM t JOIN d2 ON t.k = d2.k WHERE d2.w <> t.g AND t.f = 1",
            }) {
                // The frames of a forward scan that keep rows decode every column, and the third
                // partition's first frame is decoded late, as the two before it.
                final int taskColumns = sql.contains("t.f") ? 3 : 2;
                // Three distinct rows match in the first two Parquet partitions. All 30 in the
                // third either produce a tuple in their task or are left to a continuation.
                final long consumerRows = 33;
                Assert.assertTrue(sql, assertDecoding(sql, taskColumns, PARQUET_FRAMES, 6, consumerRows).getContinuationCount() > 0);
                // A backward scan joins the third partition's frames first, late, the first two that
                // its tasks join, and leaves their rest, the frames' lowest rows, to continuations.
                final String backward = sql + " ORDER BY t.ts DESC";
                TestUtils.assertContains(assertParallelHashJoin(backward, sqlExecutionContext), "Frame backward scan on: t");
                try (RecordCursorFactory factory = select(backward)) {
                    final AsyncHashJoinAtom atom = find(factory).getAtom();
                    Assert.assertEquals(backward, ordinary(backward, sqlExecutionContext), result(factory, sqlExecutionContext));
                    Assert.assertTrue(backward, atom.getContinuationCount() > 0);
                    Assert.assertEquals(backward, PARQUET_FRAMES, atom.getParquetProbeFrameCount());
                    Assert.assertEquals(backward, consumerRows, atom.getConsumerProbeRowCount());
                }
                // A count after the first row counts the rest of the frame on the owner, over the
                // columns that its task decoded, and the cursor then reads every row again.
                for (String query : new String[]{sql, backward}) {
                    final String expected = ordinary(query, sqlExecutionContext);
                    try (RecordCursorFactory factory = select(query)) {
                        try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                            Assert.assertTrue(cursor.hasNext());
                            final RecordCursor.Counter counter = new RecordCursor.Counter();
                            cursor.calculateSize(sqlExecutionContext.getCircuitBreaker(), counter);
                            Assert.assertEquals(query, rowCount(expected) - 1, counter.get());
                        }
                        Assert.assertEquals(query, expected, result(factory, sqlExecutionContext));
                    }
                }
            }
        });
    }

    @Test
    public void testCountOnlyTasksDecodeTheirColumnsAlone() throws Exception {
        assertMemoryLeak(() -> {
            createTables();
            final String sql = "SELECT t.id, t.v, t.vc, t.str, t.arr, d.w FROM t JOIN d ON t.k = d.k WHERE t.f = 1";
            final String expected = ordinary(sql, sqlExecutionContext);
            try (RecordCursorFactory factory = select(sql)) {
                final AsyncHashJoinRecordCursorFactory join = find(factory);
                Assert.assertNotNull(join);
                final AsyncHashJoinAtom atom = join.getAtom();
                final int probeColumns = join.getSpec().getLeftInput().getMetadata().getColumnCount();
                try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                    // A count reads no probe row: every Parquet frame decodes the filter's and the key's
                    // columns alone, whatever rows it keeps.
                    final RecordCursor.Counter counter = new RecordCursor.Counter();
                    cursor.calculateSize(sqlExecutionContext.getCircuitBreaker(), counter);
                    Assert.assertEquals(rowCount(expected), counter.get());
                    // Every frame, the native partition's one included, ran a count-only task.
                    Assert.assertEquals(PARQUET_FRAMES + 1, join.getCountOnlyFrameCount());
                    Assert.assertEquals(PARQUET_FRAMES, atom.getParquetProbeFrameCount());
                    Assert.assertEquals(PARQUET_FRAMES * 2, atom.getDecodedProbeColumnCount());
                    // The rows, read again, decode the rest of the frames that keep rows.
                    cursor.toTop();
                    long rows = 0;
                    while (cursor.hasNext()) {
                        rows++;
                    }
                    Assert.assertEquals(counter.get(), rows);
                    Assert.assertEquals(2 * PARQUET_FRAMES, atom.getParquetProbeFrameCount());
                    Assert.assertEquals(PARQUET_FRAMES * 2 + 6 * probeColumns + 3 * 2, atom.getDecodedProbeColumnCount());
                }
                Assert.assertEquals(expected, result(factory, sqlExecutionContext));
            }
            // One frame in flight: a count that begins once the frames that keep every row stopped the
            // late decoding counts the next frames on count-only tasks, which still decode the task's
            // columns alone.
            setProperty(PropertyKey.CAIRO_SQL_PARALLEL_FILTER_DISPATCH_LIMIT, 1);
            try (RecordCursorFactory factory = select(sql)) {
                final AsyncHashJoinRecordCursorFactory join = find(factory);
                final AsyncHashJoinAtom atom = join.getAtom();
                final int probeColumns = join.getSpec().getLeftInput().getMetadata().getColumnCount();
                try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                    // The rows of groups 1, 3 and 5, one each, those of group 6 and the first of group 7.
                    for (int i = 0; i < 14; i++) {
                        Assert.assertTrue(cursor.hasNext());
                    }
                    final RecordCursor.Counter counter = new RecordCursor.Counter();
                    cursor.calculateSize(sqlExecutionContext.getCircuitBreaker(), counter);
                    Assert.assertEquals(rowCount(expected) - 14, counter.get());
                    // Groups 8 and the native partition ran count-only tasks.
                    Assert.assertEquals(2, join.getCountOnlyFrameCount());
                    Assert.assertEquals(PARQUET_FRAMES, atom.getParquetProbeFrameCount());
                    Assert.assertEquals(5 * probeColumns + 4 * 2, atom.getDecodedProbeColumnCount());
                }
                Assert.assertEquals(expected, result(factory, sqlExecutionContext));
            }
        });
    }

    @Test
    public void testDefaultRowGroupProbeFilteredRowCappedFrames() throws Exception {
        assertMemoryLeak(() -> {
            setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_ROW_GROUP_SIZE, 100_000);
            setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_COMPRESSION_CODEC, "lz4_raw");
            // 1 Parquet partition with 6 row groups of 100,000 rows at the server default,
            // plus a 1-row trailing native partition so the first partition converts cleanly.
            execute("""
                    CREATE TABLE pf AS (
                        SELECT
                            x id,
                            (x % 100)::INT f,
                            (x % 4)::INT k,
                            CASE WHEN x <= 100 THEN (100 + x)::INT ELSE (x % 4)::INT END ks,
                            x v,
                            (CASE WHEN x % 7 = 0 THEN NULL WHEN x % 11 = 0 THEN '' ELSE 'vé😀' || x END)::VARCHAR vc,
                            (CASE WHEN x % 5 = 0 THEN NULL ELSE 'str' || x END)::STRING str,
                            ARRAY[x::DOUBLE, x / 2.0] arr,
                            timestamp_sequence('2024-01-01', 144_000) ts
                        FROM long_sequence(600_000)
                    ) TIMESTAMP(ts) PARTITION BY DAY
                    """);
            execute("INSERT INTO pf VALUES (600_001, -1, 999, 999, 600_001, 'nat', 'nstr', ARRAY[1.0, 2.0], '2024-01-02T00:00:00.000000Z')");
            execute("ALTER TABLE pf CONVERT PARTITION TO PARQUET WHERE ts < '2024-01-02'");
            execute("CREATE TABLE d AS (SELECT (x - 1)::INT k, (x * 10)::INT w FROM long_sequence(4))");
            execute("CREATE TABLE d0 AS (SELECT (x + 1_000)::INT k, (x * 10)::INT w FROM long_sequence(4))");

            final StringSink actual = new StringSink();
            for (int jitMode : new int[]{SqlJitMode.JIT_MODE_ENABLED, SqlJitMode.JIT_MODE_DISABLED}) {
                sqlExecutionContext.setJitMode(jitMode);
                // (a) 0%-pass filter (keptRows == 0, resumePosition < 0): stays late-materialized
                // and decodes 0 remaining columns on frame 0 and all later frames.
                for (String sql : new String[]{
                        "SELECT pf.id, pf.v, pf.vc, pf.str, pf.arr, d.w FROM pf JOIN d ON pf.k = d.k WHERE pf.f % 4 = 3 AND pf.f % 2 = 0",
                        "SELECT pf.id, pf.v, pf.vc, pf.str, pf.arr, d.w FROM (SELECT * FROM pf WHERE f % 4 = 3 AND f % 2 = 0) pf JOIN d ON pf.k = d.k LIMIT 100",
                }) {
                    final String expected = ordinaryRows(sql, sqlExecutionContext);
                    try (RecordCursorFactory factory = select(sql)) {
                        final AsyncHashJoinRecordCursorFactory join = find(factory);
                        Assert.assertNotNull(sql, join);
                        final AsyncHashJoinAtom atom = join.getAtom();
                        try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                            printRows(cursor, factory.getMetadata(), actual, -1);
                            Assert.assertEquals(sql, expected, actual.toString());
                            Assert.assertEquals(sql, 6, atom.getParquetProbeFrameCount());
                            Assert.assertEquals(sql, 6, atom.getLateMaterializedParquetFrameCount());
                            Assert.assertEquals(sql, 6L * 2, atom.getDecodedProbeColumnCount());
                            Assert.assertEquals(sql, 0, atom.getConsumerProbeRowCount());
                            Assert.assertTrue(sql, probeFilterContext(join, atom).getFilteredRows(-1).getCapacity() <= configuration.getPageFrameReduceRowIdListCapacity());
                        }
                    }
                }

                // (b) 1%-pass filter (keptRows == 1,000 <= FIRST_TASK_ROWS, resumePosition < 0 on
                // frame 0): falls through to the normal full-frame selectivity path.
                final String onePctMissSql = "SELECT pf.id, pf.v, pf.vc, pf.str, pf.arr, d0.w FROM pf JOIN d0 ON pf.k = d0.k WHERE pf.f = 50";
                final String expectedOnePctMiss = ordinaryRows(onePctMissSql, sqlExecutionContext);
                try (RecordCursorFactory factory = select(onePctMissSql)) {
                    final AsyncHashJoinRecordCursorFactory join = find(factory);
                    Assert.assertNotNull(join);
                    final AsyncHashJoinAtom atom = join.getAtom();
                    try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                        printRows(cursor, factory.getMetadata(), actual, -1);
                        Assert.assertEquals(expectedOnePctMiss, actual.toString());
                        Assert.assertEquals(6, atom.getParquetProbeFrameCount());
                        Assert.assertEquals(6, atom.getLateMaterializedParquetFrameCount());
                        Assert.assertEquals(6L * 2, atom.getDecodedProbeColumnCount());
                        Assert.assertEquals(0, atom.getConsumerProbeRowCount());
                        Assert.assertTrue(probeFilterContext(join, atom).getFilteredRows(-1).getCapacity() <= configuration.getPageFrameReduceRowIdListCapacity());
                    }
                }

                final String onePctHitSql = "SELECT pf.id, pf.v, pf.vc, pf.str, pf.arr, d.w FROM pf JOIN d ON pf.k = d.k WHERE pf.f = 50";
                final String expectedOnePctHit = ordinaryRows(onePctHitSql, sqlExecutionContext);
                try (RecordCursorFactory factory = select(onePctHitSql)) {
                    final AsyncHashJoinRecordCursorFactory join = find(factory);
                    Assert.assertNotNull(join);
                    final AsyncHashJoinAtom atom = join.getAtom();
                    final int probeColumns = join.getSpec().getLeftInput().getMetadata().getColumnCount();
                    try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                        printRows(cursor, factory.getMetadata(), actual, -1);
                        Assert.assertEquals(expectedOnePctHit, actual.toString());
                        Assert.assertEquals(6, atom.getParquetProbeFrameCount());
                        Assert.assertEquals(6, atom.getLateMaterializedParquetFrameCount());
                        Assert.assertEquals(6L * probeColumns, atom.getDecodedProbeColumnCount());
                        Assert.assertEquals(6_000, atom.getConsumerProbeRowCount());
                        Assert.assertTrue(probeFilterContext(join, atom).getFilteredRows(-1).getCapacity() < 100_000);
                    }
                }

                // (c) 10%-pass and 100%-pass filters (keptRows > FIRST_TASK_ROWS, resumePosition >= 0)
                // combined with a 0%-match join: frame 0 decodes remaining columns directly via
                // keptRows (zero duplicate DirectLongList) and skips SelectivityStats.update(), so
                // frames 1..5 stay late-materialized and decode only taskColumns.
                for (String sql : new String[]{
                        "SELECT pf.id, pf.v, pf.vc, pf.str, pf.arr, d0.w FROM pf JOIN d0 ON pf.k = d0.k WHERE pf.f < 10",
                        "SELECT pf.id, pf.v, pf.vc, pf.str, pf.arr, d0.w FROM pf JOIN d0 ON pf.k = d0.k WHERE pf.f >= 0",
                }) {
                    final String expected = ordinaryRows(sql, sqlExecutionContext);
                    try (RecordCursorFactory factory = select(sql)) {
                        final AsyncHashJoinRecordCursorFactory join = find(factory);
                        Assert.assertNotNull(sql, join);
                        final AsyncHashJoinAtom atom = join.getAtom();
                        final int probeColumns = join.getSpec().getLeftInput().getMetadata().getColumnCount();
                        try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                            printRows(cursor, factory.getMetadata(), actual, -1);
                            Assert.assertEquals(sql, expected, actual.toString());
                            Assert.assertEquals(sql, 6, atom.getParquetProbeFrameCount());
                            Assert.assertEquals(sql, 6, atom.getLateMaterializedParquetFrameCount());
                            Assert.assertEquals(sql, probeColumns + 5L * 2, atom.getDecodedProbeColumnCount());
                            Assert.assertEquals(sql, 0, atom.getConsumerProbeRowCount());
                            Assert.assertTrue(sql, probeFilterContext(join, atom).getFilteredRows(-1).getCapacity() <= configuration.getPageFrameReduceRowIdListCapacity());
                        }
                    }
                }

                // (d) 100%-pass filter + 100%-match join with LIMIT 100 (plus toTop()),
                // backward LIMIT 100, and firstReadRows = 100: reuses keptRows directly with
                // zero ownerFilteredRows growth.
                for (String sql : new String[]{
                        "SELECT pf.id, pf.v, pf.vc, pf.str, pf.arr, d.w FROM (SELECT * FROM pf WHERE f >= 0) pf JOIN d ON pf.k = d.k LIMIT 100",
                        "SELECT pf.id, pf.v, pf.vc, pf.str, pf.arr, d.w FROM (SELECT * FROM pf WHERE f >= 0) pf JOIN d ON pf.k = d.k ORDER BY pf.ts DESC LIMIT 100",
                }) {
                    final String expected = ordinaryRows(sql, sqlExecutionContext);
                    try (RecordCursorFactory factory = select(sql)) {
                        final AsyncHashJoinRecordCursorFactory join = find(factory);
                        Assert.assertNotNull(sql, join);
                        final AsyncHashJoinAtom atom = join.getAtom();
                        final int probeColumns = join.getSpec().getLeftInput().getMetadata().getColumnCount();
                        try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                            for (int pass = 0; pass < 2; pass++) {
                                if (pass == 1) {
                                    cursor.toTop();
                                }
                                printRows(cursor, factory.getMetadata(), actual, -1);
                                Assert.assertEquals(sql, expected, actual.toString());
                                Assert.assertEquals(sql, pass + 1L, atom.getParquetProbeFrameCount());
                                Assert.assertEquals(sql, pass + 1L, atom.getLateMaterializedParquetFrameCount());
                                Assert.assertEquals(sql, (pass + 1L) * probeColumns, atom.getDecodedProbeColumnCount());
                                Assert.assertEquals(sql, 0, atom.getConsumerProbeRowCount());
                                Assert.assertTrue(sql, probeFilterContext(join, atom).getFilteredRows(-1).getCapacity() <= configuration.getPageFrameReduceRowIdListCapacity());
                            }
                        }
                    }
                }

                final String firstReadSql = "SELECT pf.id, pf.v, pf.vc, pf.str, pf.arr, d.w FROM pf JOIN d ON pf.k = d.k WHERE pf.f >= 0";
                final String expectedFirstRead = ordinaryRows(firstReadSql + " LIMIT 100", sqlExecutionContext);
                sqlExecutionContext.setFirstReadRows(100);
                try (RecordCursorFactory factory = select(firstReadSql)) {
                    final AsyncHashJoinRecordCursorFactory join = find(factory);
                    Assert.assertNotNull(join);
                    final AsyncHashJoinAtom atom = join.getAtom();
                    final int probeColumns = join.getSpec().getLeftInput().getMetadata().getColumnCount();
                    try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                        printRows(cursor, factory.getMetadata(), actual, 100);
                        Assert.assertEquals(expectedFirstRead, actual.toString());
                        Assert.assertEquals(1, atom.getParquetProbeFrameCount());
                        Assert.assertEquals(1, atom.getLateMaterializedParquetFrameCount());
                        Assert.assertEquals(probeColumns, atom.getDecodedProbeColumnCount());
                        Assert.assertEquals(0, atom.getConsumerProbeRowCount());
                        Assert.assertTrue(probeFilterContext(join, atom).getFilteredRows(-1).getCapacity() <= configuration.getPageFrameReduceRowIdListCapacity());
                    }
                } finally {
                    sqlExecutionContext.setFirstReadRows(Long.MAX_VALUE);
                }

                // (e) Probe-filtered row-capped frame where all 100 prefix rows miss (tupleCount == 0)
                // while continuation rows match (resumePosition == 100 >= 0, isLateMaterialized == true).
                final String prefixMissSql = "SELECT pf.id, pf.v, pf.vc, pf.str, pf.arr, d.w FROM (SELECT * FROM pf WHERE f >= 0) pf JOIN d ON pf.ks = d.k LIMIT 100";
                final String expectedPrefixMiss = ordinaryRows(prefixMissSql, sqlExecutionContext);
                try (RecordCursorFactory factory = select(prefixMissSql)) {
                    final AsyncHashJoinRecordCursorFactory join = find(factory);
                    Assert.assertNotNull(join);
                    final AsyncHashJoinAtom atom = join.getAtom();
                    final int probeColumns = join.getSpec().getLeftInput().getMetadata().getColumnCount();
                    try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                        printRows(cursor, factory.getMetadata(), actual, -1);
                        Assert.assertEquals(expectedPrefixMiss, actual.toString());
                        Assert.assertTrue(atom.getContinuationCount() > 0);
                        Assert.assertEquals(1, atom.getParquetProbeFrameCount());
                        Assert.assertEquals(1, atom.getLateMaterializedParquetFrameCount());
                        Assert.assertEquals(probeColumns, atom.getDecodedProbeColumnCount());
                        Assert.assertEquals(0, atom.getConsumerProbeRowCount());
                        Assert.assertTrue(probeFilterContext(join, atom).getFilteredRows(-1).getCapacity() <= configuration.getPageFrameReduceRowIdListCapacity());
                    }
                }

                // (f) Mid-frame calculateSize() after 1 row (countFrameRest) on probe-filtered
                // row-capped 100k frame.
                final String countRestSql = "SELECT pf.id, pf.v, pf.vc, d.w FROM (SELECT * FROM pf WHERE f >= 0) pf JOIN d ON pf.k = d.k LIMIT 100";
                try (RecordCursorFactory factory = select(countRestSql)) {
                    final AsyncHashJoinRecordCursorFactory join = find(factory);
                    Assert.assertNotNull(join);
                    final AsyncHashJoinAtom atom = join.getAtom();
                    try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                        Assert.assertTrue(cursor.hasNext());
                        final RecordCursor.Counter counter = new RecordCursor.Counter();
                        cursor.calculateSize(sqlExecutionContext.getCircuitBreaker(), counter);
                        Assert.assertEquals(99, counter.get());
                        Assert.assertEquals(1, atom.getParquetProbeFrameCount());
                        Assert.assertEquals(1, atom.getLateMaterializedParquetFrameCount());
                        Assert.assertTrue(probeFilterContext(join, atom).getFilteredRows(-1).getCapacity() <= configuration.getPageFrameReduceRowIdListCapacity());
                    }
                }
            }

            // (g) isRowCapped && isProbeFiltered && !isLateMaterialized && resumePosition >= 0:
            // frames 0..1 keep all rows (EMA = 1.0 -> whole-frame), so row-capped frame 2 skips
            // late materialization and skips selectivity reporting.
            setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_ROW_GROUP_SIZE, 10);
            execute("DROP TABLE d");
            createTables();
            final String wholeFilteredCappedSql = "SELECT t.id, t.vc, t.arr, d.w FROM (SELECT * FROM t WHERE f >= 0) t LEFT JOIN d ON t.k = d.k LIMIT 25";
            final String expectedWholeFiltered = ordinary(wholeFilteredCappedSql, sqlExecutionContext);
            try (RecordCursorFactory factory = select(wholeFilteredCappedSql)) {
                final AsyncHashJoinRecordCursorFactory join = find(factory);
                Assert.assertNotNull(join);
                final AsyncHashJoinAtom atom = join.getAtom();
                final int probeColumns = join.getSpec().getLeftInput().getMetadata().getColumnCount();
                Assert.assertEquals(expectedWholeFiltered, result(factory, sqlExecutionContext));
                Assert.assertEquals(3, atom.getParquetProbeFrameCount());
                Assert.assertEquals(2, atom.getLateMaterializedParquetFrameCount());
                Assert.assertEquals(3L * probeColumns, atom.getDecodedProbeColumnCount());
                Assert.assertEquals(20, atom.getConsumerProbeRowCount());
            }

            // (h) ALTER COLUMN TYPE and ADD COLUMN column tops on a probe-filtered row-capped 100k table.
            execute("ALTER TABLE pf ADD COLUMN extra INT");
            execute("ALTER TABLE pf ALTER COLUMN k TYPE LONG");
            execute("ALTER TABLE d ALTER COLUMN k TYPE LONG");
            final String alteredSql = "SELECT pf.id, pf.extra, pf.vc, pf.arr, d.w FROM (SELECT * FROM pf WHERE f >= 0) pf JOIN d ON pf.k = d.k LIMIT 100";
            final String expectedAltered = ordinaryRows(alteredSql, sqlExecutionContext);
            try (RecordCursorFactory factory = select(alteredSql)) {
                final AsyncHashJoinRecordCursorFactory join = find(factory);
                Assert.assertNotNull(join);
                final AsyncHashJoinAtom atom = join.getAtom();
                final int probeColumns = join.getSpec().getLeftInput().getMetadata().getColumnCount();
                try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                    printRows(cursor, factory.getMetadata(), actual, -1);
                    Assert.assertEquals(expectedAltered, actual.toString());
                    Assert.assertEquals(1, atom.getParquetProbeFrameCount());
                    Assert.assertEquals(1, atom.getLateMaterializedParquetFrameCount());
                    Assert.assertEquals(probeColumns, atom.getDecodedProbeColumnCount());
                    Assert.assertEquals(0, atom.getConsumerProbeRowCount());
                    Assert.assertTrue(probeFilterContext(join, atom).getFilteredRows(-1).getCapacity() <= configuration.getPageFrameReduceRowIdListCapacity());
                }
            }
        });
    }

    @Test
    public void testDefaultRowGroupSparseProbeFilteredRowCappedFrames() throws Exception {
        assertMemoryLeak(() -> {
            setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_ROW_GROUP_SIZE, 100_000);
            setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_COMPRESSION_CODEC, "lz4_raw");
            // 1 Parquet row group of 100,000 rows plus a 1-row native partition whose key misses d.
            // WHERE f < 10 keeps 10,000 non-contiguous rows (> LIMIT 100), so decodeConsumerColumns()
            // passes keptRows directly to populateRemainingColumns(..., true). Under ORDER BY ts DESC
            // LIMIT 100, the native row misses d so the capped Parquet frame stops at 99 rows and
            // continueFrame() reads the 100th row from the same fill-with-nulls buffers.
            execute("""
                    CREATE TABLE pf AS (
                        SELECT
                            x id,
                            (x % 100)::INT f,
                            (x % 4)::INT k,
                            x v,
                            (CASE WHEN x % 7 = 0 THEN NULL WHEN x % 11 = 0 THEN '' ELSE 'vé😀' || x END)::VARCHAR vc,
                            (CASE WHEN x % 5 = 0 THEN NULL ELSE 'str' || x END)::STRING str,
                            ARRAY[x::DOUBLE, x / 2.0] arr,
                            timestamp_sequence('2024-01-01', 864_000) ts
                        FROM long_sequence(100_000)
                    ) TIMESTAMP(ts) PARTITION BY DAY
                    """);
            execute("INSERT INTO pf VALUES (100_001, -1, 999, 100_001, 'nat', 'nstr', ARRAY[1.0, 2.0], '2024-01-02T00:00:00.000000Z')");
            execute("ALTER TABLE pf CONVERT PARTITION TO PARQUET WHERE ts < '2024-01-02'");
            execute("CREATE TABLE d AS (SELECT (x - 1)::INT k, (x * 10)::INT w FROM long_sequence(4))");

            final StringSink actual = new StringSink();
            final String[] queries = {
                    "SELECT pf.id, pf.v, pf.vc, pf.str, pf.arr, d.w FROM (SELECT * FROM pf WHERE f < 10) pf JOIN d ON pf.k = d.k LIMIT 100",
                    "SELECT pf.id, pf.v, pf.vc, pf.str, pf.arr, d.w FROM (SELECT * FROM pf WHERE f < 10) pf JOIN d ON pf.k = d.k ORDER BY pf.ts DESC LIMIT 100",
            };
            for (int jitMode : new int[]{SqlJitMode.JIT_MODE_ENABLED, SqlJitMode.JIT_MODE_DISABLED}) {
                sqlExecutionContext.setJitMode(jitMode);
                for (String sql : queries) {
                    final boolean isBackward = sql.contains("ORDER BY pf.ts DESC");
                    if (isBackward) {
                        TestUtils.assertContains(assertParallelHashJoin(sql, sqlExecutionContext), "Frame backward scan on: pf");
                    }
                    final String expected = ordinaryRows(sql, sqlExecutionContext);
                    try (RecordCursorFactory factory = select(sql)) {
                        final AsyncHashJoinRecordCursorFactory join = find(factory);
                        Assert.assertNotNull(sql, join);
                        final AsyncHashJoinAtom atom = join.getAtom();
                        final int probeColumns = join.getSpec().getLeftInput().getMetadata().getColumnCount();
                        try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                            printRows(cursor, factory.getMetadata(), actual, -1);
                            Assert.assertEquals(sql, expected, actual.toString());
                            if (isBackward) {
                                Assert.assertTrue(sql, atom.getContinuationCount() > 0);
                            }
                            Assert.assertEquals(sql, 1, atom.getParquetProbeFrameCount());
                            Assert.assertEquals(sql, 1, atom.getLateMaterializedParquetFrameCount());
                            Assert.assertEquals(sql, probeColumns, atom.getDecodedProbeColumnCount());
                            Assert.assertEquals(sql, 0, atom.getConsumerProbeRowCount());
                            Assert.assertTrue(sql, probeFilterContext(join, atom).getFilteredRows(-1).getCapacity() <= configuration.getPageFrameReduceRowIdListCapacity());
                        }
                    }
                }
            }
        });
    }

    @Test
    public void testDefaultRowGroupUnfilteredNoSelectivityPoisoning() throws Exception {
        assertMemoryLeak(() -> {
            setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_ROW_GROUP_SIZE, 100_000);
            setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_COMPRESSION_CODEC, "lz4_raw");
            // 1 Parquet partition with 6 row groups of 100,000 rows at the server default,
            // plus a 1-row trailing native partition.
            execute("""
                    CREATE TABLE p AS (
                        SELECT
                            x id,
                            (x % 4)::INT k0,
                            CASE WHEN x % 100 = 50 THEN (x % 4)::INT ELSE (100 + x % 10)::INT END k1,
                            CASE WHEN x <= 4096 THEN (x % 4)::INT ELSE (100 + x % 10)::INT END ks,
                            x v,
                            (CASE WHEN x % 7 = 0 THEN NULL WHEN x % 11 = 0 THEN '' ELSE 'vé😀' || x END)::VARCHAR vc,
                            timestamp_sequence('2024-01-01', 144_000) ts
                        FROM long_sequence(600_000)
                    ) TIMESTAMP(ts) PARTITION BY DAY
                    """);
            execute("INSERT INTO p VALUES (600_001, 999, 999, 999, 600_001, 'nat', '2024-01-02T00:00:00.000000Z')");
            execute("ALTER TABLE p CONVERT PARTITION TO PARQUET WHERE ts < '2024-01-02'");
            execute("CREATE TABLE d AS (SELECT (x - 1)::INT k, (x * 10)::INT w FROM long_sequence(4))");
            execute("CREATE TABLE d0 AS (SELECT (x + 1_000)::INT k, (x * 10)::INT w FROM long_sequence(4))");

            final StringSink actual = new StringSink();

            // (a) 0%-match non-LIMIT full scan: frame 0 is row-capped (FIRST_TASK_ROWS) so it
            // decodes whole in 1 pass and skips EMA update; frames 1..5 all stay late-materialized
            // and decode only the key column (0 poisoned row groups).
            final String zeroMatchSql = "SELECT p.id, p.v, p.vc, d0.w FROM p JOIN d0 ON p.k0 = d0.k";
            final String expectedZero = ordinaryRows(zeroMatchSql, sqlExecutionContext);
            try (RecordCursorFactory factory = select(zeroMatchSql)) {
                final AsyncHashJoinRecordCursorFactory join = find(factory);
                Assert.assertNotNull(join);
                final AsyncHashJoinAtom atom = join.getAtom();
                final int probeColumns = join.getSpec().getLeftInput().getMetadata().getColumnCount();
                try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                    printRows(cursor, factory.getMetadata(), actual, -1);
                    Assert.assertEquals(expectedZero, actual.toString());
                    Assert.assertEquals(6, atom.getParquetProbeFrameCount());
                    Assert.assertEquals(5, atom.getLateMaterializedParquetFrameCount());
                    Assert.assertEquals(probeColumns + 5L, atom.getDecodedProbeColumnCount());
                    Assert.assertEquals(0, atom.getConsumerProbeRowCount());
                    Assert.assertTrue(probeFilterContext(join, atom).getFilteredRows(-1).getCapacity() <= configuration.getPageFrameReduceRowIdListCapacity());
                }
            }

            // (b) Sparse 1%-match non-LIMIT full scan: frame 0 decodes whole without poisoning EMA,
            // and frames 1..5 stay late-materialized (1,000 matched rows per group).
            final String sparseSql = "SELECT p.id, p.v, p.vc, d.w FROM p JOIN d ON p.k1 = d.k";
            final String expectedSparse = ordinaryRows(sparseSql, sqlExecutionContext);
            try (RecordCursorFactory factory = select(sparseSql)) {
                final AsyncHashJoinRecordCursorFactory join = find(factory);
                Assert.assertNotNull(join);
                final AsyncHashJoinAtom atom = join.getAtom();
                final int probeColumns = join.getSpec().getLeftInput().getMetadata().getColumnCount();
                try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                    printRows(cursor, factory.getMetadata(), actual, -1);
                    Assert.assertEquals(expectedSparse, actual.toString());
                    Assert.assertEquals(6, atom.getParquetProbeFrameCount());
                    Assert.assertEquals(5, atom.getLateMaterializedParquetFrameCount());
                    Assert.assertEquals(6L * probeColumns, atom.getDecodedProbeColumnCount());
                    Assert.assertEquals(5_000, atom.getConsumerProbeRowCount());
                    Assert.assertTrue(probeFilterContext(join, atom).getFilteredRows(-1).getCapacity() < 100_000);
                }
            }

            // (c) Skewed frame 0 (first FIRST_TASK_ROWS all match, rest of frame 0 and frames 1..5
            // all miss): frame 0 does not poison EMA, so frames 1..5 stay late-materialized and
            // decode only the key column.
            final String skewedSql = "SELECT p.id, p.v, p.vc, d.w FROM p JOIN d ON p.ks = d.k";
            final String expectedSkewed = ordinaryRows(skewedSql, sqlExecutionContext);
            try (RecordCursorFactory factory = select(skewedSql)) {
                final AsyncHashJoinRecordCursorFactory join = find(factory);
                Assert.assertNotNull(join);
                final AsyncHashJoinAtom atom = join.getAtom();
                final int probeColumns = join.getSpec().getLeftInput().getMetadata().getColumnCount();
                try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                    printRows(cursor, factory.getMetadata(), actual, -1);
                    Assert.assertEquals(expectedSkewed, actual.toString());
                    Assert.assertEquals(6, atom.getParquetProbeFrameCount());
                    Assert.assertEquals(5, atom.getLateMaterializedParquetFrameCount());
                    Assert.assertEquals(probeColumns + 5L, atom.getDecodedProbeColumnCount());
                    Assert.assertEquals(0, atom.getConsumerProbeRowCount());
                    Assert.assertTrue(probeFilterContext(join, atom).getFilteredRows(-1).getCapacity() <= configuration.getPageFrameReduceRowIdListCapacity());
                }
            }

            // (d) Exact-fit boundary: rowCappedFrameRows == frameRowCount (LIMIT 100_000 on 100k RG
            // and LIMIT 10 on 10-row RG) is not row-capped and stays late-materialized.
            final String exactFit100kSql = "SELECT p.id, p.v, p.vc, d0.w FROM p JOIN d0 ON p.k0 = d0.k LIMIT 100_000";
            try (RecordCursorFactory factory = select(exactFit100kSql)) {
                final AsyncHashJoinRecordCursorFactory join = find(factory);
                Assert.assertNotNull(join);
                final AsyncHashJoinAtom atom = join.getAtom();
                try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                    printRows(cursor, factory.getMetadata(), actual, -1);
                    Assert.assertEquals("", actual.toString());
                    Assert.assertEquals(6, atom.getParquetProbeFrameCount());
                    Assert.assertEquals(6, atom.getLateMaterializedParquetFrameCount());
                    Assert.assertEquals(6L, atom.getDecodedProbeColumnCount());
                    Assert.assertEquals(0, atom.getConsumerProbeRowCount());
                    Assert.assertTrue(probeFilterContext(join, atom).getFilteredRows(-1).getCapacity() <= configuration.getPageFrameReduceRowIdListCapacity());
                }
            }

            setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_ROW_GROUP_SIZE, 10);
            execute("DROP TABLE d");
            createTables();
            final String exactFit10Sql = "SELECT t.id, t.vc, t.arr, d0.w FROM t JOIN d0 ON t.k = d0.k LIMIT 10";
            try (RecordCursorFactory factory = select(exactFit10Sql)) {
                final AsyncHashJoinRecordCursorFactory join = find(factory);
                Assert.assertNotNull(join);
                final AsyncHashJoinAtom atom = join.getAtom();
                Assert.assertEquals(ordinary(exactFit10Sql, sqlExecutionContext), result(factory, sqlExecutionContext));
                Assert.assertEquals(PARQUET_FRAMES, atom.getParquetProbeFrameCount());
                Assert.assertEquals(PARQUET_FRAMES, atom.getLateMaterializedParquetFrameCount());
                Assert.assertEquals(PARQUET_FRAMES, atom.getDecodedProbeColumnCount());
                Assert.assertEquals(0, atom.getConsumerProbeRowCount());
            }
        });
    }

    @Test
    public void testDefaultRowGroupUnfilteredRowCappedFrames() throws Exception {
        assertMemoryLeak(() -> {
            setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_ROW_GROUP_SIZE, 100_000);
            setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_COMPRESSION_CODEC, "uncompressed");
            // 1 Parquet row group of 100,000 rows on day 1 + 10 native rows on day 2, projecting
            // fixed-size and var-size columns.
            execute("""
                    CREATE TABLE u AS (
                        SELECT
                            x id,
                            (x % 4)::INT k,
                            (x % 3)::INT g,
                            x v,
                            x / 4.0 d,
                            ('s' || (x % 3))::SYMBOL s,
                            (CASE WHEN x % 7 = 0 THEN NULL WHEN x % 11 = 0 THEN '' ELSE 'vé😀' || x END)::VARCHAR vc,
                            (CASE WHEN x % 5 = 0 THEN NULL ELSE 'str' || x END)::STRING str,
                            ARRAY[x::DOUBLE, x / 2.0] arr,
                            timestamp_sequence('2024-01-01', 864_000) ts
                        FROM long_sequence(100_000)
                    ) TIMESTAMP(ts) PARTITION BY DAY
                    """);
            writeParquet("u", "u100k.parquet", 100_000);
            execute("""
                    INSERT INTO u
                    SELECT
                        100_000 + x id,
                        (x % 4)::INT k,
                        (x % 3)::INT g,
                        100_000 + x v,
                        x / 4.0 d,
                        ('s' || (x % 3))::SYMBOL s,
                        'nat' || x vc,
                        'nstr' || x str,
                        ARRAY[x::DOUBLE, x / 2.0] arr,
                        timestamp_sequence('2024-01-02', 3_600_000_000) ts
                    FROM long_sequence(10)
                    """);
            execute("ALTER TABLE u CONVERT PARTITION TO PARQUET WHERE ts < '2024-01-02'");

            // LZ4_RAW 100k Parquet partition plus a 1-row trailing native partition whose key
            // misses d, so forward and backward LIMIT 100 scans both cap the Parquet frame.
            setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_COMPRESSION_CODEC, "lz4_raw");
            execute("""
                    CREATE TABLE ul AS (
                        SELECT
                            x id,
                            (x % 4)::INT k,
                            (x % 3)::INT g,
                            x v,
                            x / 4.0 d,
                            ('s' || (x % 3))::SYMBOL s,
                            (CASE WHEN x % 7 = 0 THEN NULL WHEN x % 11 = 0 THEN '' ELSE 'vé😀' || x END)::VARCHAR vc,
                            (CASE WHEN x % 5 = 0 THEN NULL ELSE 'str' || x END)::STRING str,
                            ARRAY[x::DOUBLE, x / 2.0] arr,
                            timestamp_sequence('2024-01-01', 864_000) ts
                        FROM long_sequence(100_000)
                    ) TIMESTAMP(ts) PARTITION BY DAY
                    """);
            execute("INSERT INTO ul VALUES (100_001, 999, 0, 100_001, 1.0, 's0', 'nat', 'nstr', ARRAY[1.0, 2.0], '2024-01-02T00:00:00.000000Z')");
            execute("ALTER TABLE ul CONVERT PARTITION TO PARQUET WHERE ts < '2024-01-02'");

            execute("CREATE TABLE d AS (SELECT (x - 1)::INT k, (x * 10)::INT w FROM long_sequence(4))");
            execute("CREATE TABLE d2 AS (SELECT (x % 4)::INT k, x::INT w FROM long_sequence(12))");
            execute("CREATE TABLE e AS (SELECT (x - 1)::INT g, (x * 100)::INT ew FROM long_sequence(3))");

            final StringSink actual = new StringSink();
            sqlExecutionContext.setParallelReadParquetEnabled(true);

            // (a) LIMIT 1, LIMIT 100 (uncompressed, LZ4_RAW, INNER, LEFT, backward, enumerated
            // post-join WHERE, multi-stage, swapped, read_parquet): decoded whole in 1 pass with
            // zero DirectLongList growth and < 800 KB NATIVE_OFFLOAD delta on the open cursor.
            final String[] cappedQueries = {
                    "SELECT u.id, u.v, u.d, u.s, u.vc, u.str, u.arr, d.w FROM u JOIN d ON u.k = d.k LIMIT 1",
                    "SELECT u.id, u.v, u.d, u.s, u.vc, u.str, u.arr, d.w FROM u JOIN d ON u.k = d.k LIMIT 100",
                    "SELECT u.id, u.v, u.d, u.s, u.vc, u.str, u.arr, d.w FROM u LEFT JOIN d ON u.k = d.k LIMIT 100",
                    "SELECT ul.id, ul.v, ul.d, ul.s, ul.vc, ul.str, ul.arr, d.w FROM ul JOIN d ON ul.k = d.k LIMIT 100",
                    "SELECT ul.id, ul.v, ul.d, ul.s, ul.vc, ul.str, ul.arr, d.w FROM ul JOIN d ON ul.k = d.k ORDER BY ul.ts DESC LIMIT 100",
                    "SELECT ul.id, ul.vc, ul.arr, d2.w FROM ul JOIN d2 ON ul.k = d2.k WHERE d2.w + ul.v > 0 LIMIT 100",
                    "SELECT ul.id, ul.vc, ul.arr, d.w, e.ew FROM ul JOIN d ON ul.k = d.k JOIN e ON ul.g = e.g LIMIT 100",
                    "SELECT d.w, ul.id, ul.vc, ul.arr FROM d JOIN ul ON d.k = ul.k LIMIT 100",
                    "SELECT p.id, p.v, p.d, p.s, p.vc, p.str, p.arr, d.w FROM read_parquet('u100k.parquet') p LEFT JOIN d ON p.k = d.k LIMIT 100",
            };
            for (String sql : cappedQueries) {
                final String expected = ordinaryRows(sql, sqlExecutionContext);
                try (RecordCursorFactory factory = select(sql)) {
                    final AsyncHashJoinRecordCursorFactory join = find(factory);
                    Assert.assertNotNull(sql, join);
                    final AsyncHashJoinAtom atom = join.getAtom();
                    final long offloadBefore = Unsafe.getMemUsedByTag(MemoryTag.NATIVE_OFFLOAD);
                    try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                        for (int pass = 0; pass < 2; pass++) {
                            if (pass == 1) {
                                cursor.toTop();
                            }
                            printRows(cursor, factory.getMetadata(), actual, -1);
                            Assert.assertEquals(sql, expected, actual.toString());
                            final int probeColumns = atom.isSwapped()
                                    ? join.getSpec().getStage(0).getBuildInput().getMetadata().getColumnCount()
                                    : join.getSpec().getLeftInput().getMetadata().getColumnCount();
                            Assert.assertEquals(sql, pass + 1L, atom.getParquetProbeFrameCount());
                            Assert.assertEquals(sql, 0, atom.getLateMaterializedParquetFrameCount());
                            Assert.assertEquals(sql, (pass + 1L) * probeColumns, atom.getDecodedProbeColumnCount());
                            Assert.assertEquals(sql, 0, atom.getConsumerProbeRowCount());
                            Assert.assertTrue(sql, probeFilterContext(join, atom).getFilteredRows(-1).getCapacity() <= configuration.getPageFrameReduceRowIdListCapacity());
                            final long offloadDelta = Unsafe.getMemUsedByTag(MemoryTag.NATIVE_OFFLOAD) - offloadBefore;
                            Assert.assertTrue(sql + " offloadDelta=" + offloadDelta, offloadDelta < 800_000);
                        }
                    }
                }
            }

            // (b) Client firstReadRows = 100 (simulating HTTP /exec and PGWire Execute(maxRows)).
            final String firstReadSql = "SELECT ul.id, ul.v, ul.d, ul.s, ul.vc, ul.str, ul.arr, d.w FROM ul JOIN d ON ul.k = d.k";
            final String expectedFirstRead = ordinaryRows(firstReadSql + " LIMIT 100", sqlExecutionContext);
            sqlExecutionContext.setFirstReadRows(100);
            try (RecordCursorFactory factory = select(firstReadSql)) {
                final AsyncHashJoinRecordCursorFactory join = find(factory);
                Assert.assertNotNull(join);
                final AsyncHashJoinAtom atom = join.getAtom();
                final int probeColumns = join.getSpec().getLeftInput().getMetadata().getColumnCount();
                final long offloadBefore = Unsafe.getMemUsedByTag(MemoryTag.NATIVE_OFFLOAD);
                try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                    printRows(cursor, factory.getMetadata(), actual, 100);
                    Assert.assertEquals(expectedFirstRead, actual.toString());
                    Assert.assertEquals(1, atom.getParquetProbeFrameCount());
                    Assert.assertEquals(0, atom.getLateMaterializedParquetFrameCount());
                    Assert.assertEquals(probeColumns, atom.getDecodedProbeColumnCount());
                    Assert.assertEquals(0, atom.getConsumerProbeRowCount());
                    Assert.assertTrue(probeFilterContext(join, atom).getFilteredRows(-1).getCapacity() <= configuration.getPageFrameReduceRowIdListCapacity());
                    final long offloadDelta = Unsafe.getMemUsedByTag(MemoryTag.NATIVE_OFFLOAD) - offloadBefore;
                    Assert.assertTrue("offloadDelta=" + offloadDelta, offloadDelta < 800_000);
                }
            } finally {
                sqlExecutionContext.setFirstReadRows(Long.MAX_VALUE);
            }

            // (c) Non-LIMIT full scan on 1-RG + native table (FIRST_TASK_ROWS caps frame 0) with toTop().
            final String fullSql = "SELECT u.id, u.v, u.vc, d.w FROM u JOIN d ON u.k = d.k";
            final long expectedFullCount = ordinaryRowCount(fullSql, sqlExecutionContext);
            try (RecordCursorFactory factory = select(fullSql)) {
                final AsyncHashJoinRecordCursorFactory join = find(factory);
                Assert.assertNotNull(join);
                final AsyncHashJoinAtom atom = join.getAtom();
                final int probeColumns = join.getSpec().getLeftInput().getMetadata().getColumnCount();
                try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                    for (int pass = 0; pass < 2; pass++) {
                        if (pass == 1) {
                            cursor.toTop();
                        }
                        long rows = 0;
                        while (cursor.hasNext()) {
                            rows++;
                        }
                        Assert.assertEquals(expectedFullCount, rows);
                        Assert.assertEquals(pass + 1L, atom.getParquetProbeFrameCount());
                        Assert.assertEquals(0, atom.getLateMaterializedParquetFrameCount());
                        Assert.assertEquals((pass + 1L) * probeColumns, atom.getDecodedProbeColumnCount());
                        Assert.assertEquals(0, atom.getConsumerProbeRowCount());
                        Assert.assertTrue(probeFilterContext(join, atom).getFilteredRows(-1).getCapacity() <= configuration.getPageFrameReduceRowIdListCapacity());
                    }
                }
            }

            // (d) calculateSize() before any hasNext() on a 100k row-capped table: count-only task
            // on frame 0 still decodes only taskColumns (isRowCapped is false for count-only).
            try (RecordCursorFactory factory = select(firstReadSql)) {
                final AsyncHashJoinRecordCursorFactory join = find(factory);
                Assert.assertNotNull(join);
                final AsyncHashJoinAtom atom = join.getAtom();
                try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                    final RecordCursor.Counter counter = new RecordCursor.Counter();
                    cursor.calculateSize(sqlExecutionContext.getCircuitBreaker(), counter);
                    Assert.assertEquals(100_000, counter.get());
                    Assert.assertEquals(1, atom.getParquetProbeFrameCount());
                    Assert.assertEquals(1, atom.getLateMaterializedParquetFrameCount());
                    Assert.assertEquals(1, atom.getDecodedProbeColumnCount());
                }
            }

            // (e) Mid-frame calculateSize() after 1 row (countFrameRest) on unfiltered row-capped 100k frame.
            try (RecordCursorFactory factory = select(firstReadSql)) {
                final AsyncHashJoinRecordCursorFactory join = find(factory);
                Assert.assertNotNull(join);
                final AsyncHashJoinAtom atom = join.getAtom();
                try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                    Assert.assertTrue(cursor.hasNext());
                    final RecordCursor.Counter counter = new RecordCursor.Counter();
                    cursor.calculateSize(sqlExecutionContext.getCircuitBreaker(), counter);
                    Assert.assertEquals(99_999, counter.get());
                    Assert.assertEquals(1, atom.getParquetProbeFrameCount());
                    Assert.assertEquals(0, atom.getLateMaterializedParquetFrameCount());
                    Assert.assertTrue(probeFilterContext(join, atom).getFilteredRows(-1).getCapacity() <= configuration.getPageFrameReduceRowIdListCapacity());
                }
            }

            // (f) ALTER COLUMN TYPE and ADD COLUMN column tops on unfiltered row-capped 100k Parquet table.
            execute("ALTER TABLE ul ADD COLUMN extra INT");
            execute("ALTER TABLE ul ALTER COLUMN k TYPE LONG");
            execute("ALTER TABLE d ALTER COLUMN k TYPE LONG");
            final String alteredSql = "SELECT ul.id, ul.extra, ul.vc, ul.arr, d.w FROM ul JOIN d ON ul.k = d.k LIMIT 100";
            final String expectedAltered = ordinaryRows(alteredSql, sqlExecutionContext);
            try (RecordCursorFactory factory = select(alteredSql)) {
                final AsyncHashJoinRecordCursorFactory join = find(factory);
                Assert.assertNotNull(join);
                final AsyncHashJoinAtom atom = join.getAtom();
                final int probeColumns = join.getSpec().getLeftInput().getMetadata().getColumnCount();
                try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                    printRows(cursor, factory.getMetadata(), actual, -1);
                    Assert.assertEquals(expectedAltered, actual.toString());
                    Assert.assertEquals(1, atom.getParquetProbeFrameCount());
                    Assert.assertEquals(0, atom.getLateMaterializedParquetFrameCount());
                    Assert.assertEquals(probeColumns, atom.getDecodedProbeColumnCount());
                    Assert.assertEquals(0, atom.getConsumerProbeRowCount());
                    Assert.assertTrue(probeFilterContext(join, atom).getFilteredRows(-1).getCapacity() <= configuration.getPageFrameReduceRowIdListCapacity());
                }
            }
        });
    }

    @Test
    public void testNonRowCappedTupleCapSwitchesToWholeFrame() throws Exception {
        assertMemoryLeak(() -> {
            // Row group size 200 <= FIRST_TASK_ROWS so no frame is row-capped (!isRowCapped).
            // Only 2 rows per 200-row group match (1% logical selectivity, at rows 10 and 11),
            // giving prefix selectivity 2/12 < 0.2, while high build fan-out (150 rows per key)
            // trips tupleCap at row 12 (restCount == 188, decoded fraction == 190/200 == 0.95).
            // SelectivityStats must see the real decoded fraction (190/200) and switch to 1-pass
            // whole-frame decoding after 2 warm-up frames.
            setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_ROW_GROUP_SIZE, 200);
            setProperty(PropertyKey.CAIRO_SQL_PARALLEL_HASH_JOIN_TASK_OUTPUT_MAX_ROWS, 1);
            execute("""
                    CREATE TABLE tc2 AS (
                        SELECT
                            x id,
                            CASE WHEN ((x - 1) % 200) IN (10, 11) THEN 1::INT ELSE (100 + x % 50)::INT END k,
                            x v,
                            ('vc' || x)::VARCHAR vc,
                            ARRAY[x::DOUBLE, x / 2.0] arr,
                            timestamp_sequence('2024-01-01', 72_000_000) ts
                        FROM long_sequence(1_200)
                    ) TIMESTAMP(ts) PARTITION BY DAY
                    """);
            execute("INSERT INTO tc2 VALUES (1_201, 999, 1_201, 'nat', ARRAY[1.0, 2.0], '2024-01-02T00:00:00.000000Z')");
            execute("ALTER TABLE tc2 CONVERT PARTITION TO PARQUET WHERE ts < '2024-01-02'");
            execute("CREATE TABLE dh AS (SELECT 1::INT k, x::INT w FROM long_sequence(150))");

            final String sql = "SELECT tc2.id, tc2.vc, tc2.arr, dh.w FROM tc2 JOIN dh ON tc2.k = dh.k WHERE dh.w + tc2.v > 0";
            final String expected = ordinaryRows(sql, sqlExecutionContext);
            final StringSink actual = new StringSink();
            try (RecordCursorFactory factory = select(sql)) {
                final AsyncHashJoinRecordCursorFactory join = find(factory);
                Assert.assertNotNull(join);
                final AsyncHashJoinAtom atom = join.getAtom();
                final int probeColumns = join.getSpec().getLeftInput().getMetadata().getColumnCount();
                try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                    printRows(cursor, factory.getMetadata(), actual, -1);
                    Assert.assertEquals(expected, actual.toString());
                    Assert.assertTrue(atom.getContinuationCount() > 0);
                    Assert.assertEquals(6, atom.getParquetProbeFrameCount());
                    Assert.assertEquals(2, atom.getLateMaterializedParquetFrameCount());
                    Assert.assertEquals(6L * probeColumns, atom.getDecodedProbeColumnCount());
                    Assert.assertEquals(6L * 190, atom.getConsumerProbeRowCount());
                }
            }
        });
    }

    @Test
    public void testRowCappedFailurePathsAndMemoryLimit() throws Exception {
        assertMemoryLeak(() -> {
            setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_ROW_GROUP_SIZE, 100_000);
            setProperty(PropertyKey.CAIRO_SQL_PARALLEL_FILTER_DISPATCH_LIMIT, 1);
            // Two 100k Parquet row groups: frame 0 has 1 match at row 1 (inside FIRST_TASK_ROWS),
            // frame 1 has 5 matches at rows 1..5.
            execute("""
                    CREATE TABLE rc AS (
                        SELECT
                            x id,
                            1::INT f,
                            CASE WHEN x = 1 OR (x > 100_000 AND x <= 100_005) THEN 1::INT ELSE (100 + x % 10)::INT END k,
                            x v,
                            ('vc' || x)::VARCHAR vc,
                            ARRAY[x::DOUBLE, x / 2.0] arr,
                            timestamp_sequence('2024-01-01', 432_000) ts
                        FROM long_sequence(200_000)
                    ) TIMESTAMP(ts) PARTITION BY DAY
                    """);
            execute("INSERT INTO rc VALUES (200_001, 0, 999, 200_001, 'nat', ARRAY[1.0, 2.0], '2024-01-02T00:00:00.000000Z')");
            execute("ALTER TABLE rc CONVERT PARTITION TO PARQUET WHERE ts < '2024-01-02'");
            execute("CREATE TABLE d AS (SELECT (x - 1)::INT k, (x * 10)::INT w FROM long_sequence(4))");

            // (a) Cancellation during row-capped frame 0 (unfiltered and probe-filtered) and during
            // later frame 1.
            sqlExecutionContext.changePageFrameSizes(1, 1);
            final SqlExecutionCircuitBreaker previous = sqlExecutionContext.getCircuitBreaker();
            final String[] cancelQueries = {
                    "SELECT rc.id, rc.vc, rc.arr, d.w FROM rc JOIN d ON rc.k = d.k WHERE d.w + rc.v > 0",
                    "SELECT rc.id, rc.vc, rc.arr, d.w FROM rc JOIN d ON rc.k = d.k WHERE rc.f = 1 AND d.w + rc.v > 0",
            };
            for (String sql : cancelQueries) {
                final boolean isFiltered = sql.contains("rc.f = 1");
                final String expected = ordinary(sql, sqlExecutionContext);
                try (RecordCursorFactory factory = select(sql)) {
                    final AsyncHashJoinRecordCursorFactory join = find(factory);
                    Assert.assertNotNull(sql, join);
                    final AsyncHashJoinAtom atom = join.getAtom();
                    final int probeColumns = join.getSpec().getLeftInput().getMetadata().getColumnCount();
                    final int taskColumns = isFiltered ? 3 : 2;
                    // Cancel during row-capped frame 0.
                    final ProbeBreaker frame0Breaker = new ProbeBreaker(1);
                    ((SqlExecutionContextImpl) sqlExecutionContext).with(frame0Breaker);
                    try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                        //noinspection StatementWithEmptyBody
                        while (cursor.hasNext()) {
                        }
                        Assert.fail("expected cancellation on frame 0");
                    } catch (CairoException e) {
                        Assert.assertTrue(e.getMessage(), e.isCancellation());
                        TestUtils.assertContains(e.getFlyweightMessage(), "cancelled by user");
                    } finally {
                        ((SqlExecutionContextImpl) sqlExecutionContext).with(previous);
                    }
                    Assert.assertEquals(sql, 1, atom.getParquetProbeFrameCount());
                    Assert.assertEquals(sql, isFiltered ? 1 : 0, atom.getLateMaterializedParquetFrameCount());
                    Assert.assertEquals(sql, isFiltered ? taskColumns : probeColumns, atom.getDecodedProbeColumnCount());
                    Assert.assertEquals(sql, 0, atom.getPerWorkerLocks().getAcquiredSlotCount());
                    Assert.assertEquals(sql, 0, engine.getBusyReaderCount());

                    // Cancel during later frame 1 (pair 1 in frame 0, pairs 2..3 in frame 1).
                    final ProbeBreaker frame1Breaker = new ProbeBreaker(3);
                    ((SqlExecutionContextImpl) sqlExecutionContext).with(frame1Breaker);
                    try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                        //noinspection StatementWithEmptyBody
                        while (cursor.hasNext()) {
                        }
                        Assert.fail("expected cancellation on frame 1");
                    } catch (CairoException e) {
                        Assert.assertTrue(e.getMessage(), e.isCancellation());
                        TestUtils.assertContains(e.getFlyweightMessage(), "cancelled by user");
                    } finally {
                        ((SqlExecutionContextImpl) sqlExecutionContext).with(previous);
                    }
                    Assert.assertEquals(sql, 2, atom.getParquetProbeFrameCount());
                    Assert.assertEquals(sql, 0, atom.getPerWorkerLocks().getAcquiredSlotCount());
                    Assert.assertEquals(sql, 0, engine.getBusyReaderCount());

                    // Subsequent execution on the same factory succeeds.
                    Assert.assertEquals(sql, expected, result(factory, sqlExecutionContext));
                }
            }
            sqlExecutionContext.restoreToDefaultPageFrameSizes();

            // (b) Per-query memory limit hitting populateRemainingColumns(taskColumns, keptRows, true)
            // on a probe-filtered row-capped frame.
            setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_ROW_GROUP_SIZE, 20);
            execute("""
                    CREATE TABLE rcm AS (
                        SELECT
                            x id,
                            true f,
                            (x % 4)::INT k,
                            rpad('v', 20_000, 'w')::VARCHAR vc,
                            ARRAY[x::DOUBLE, x / 2.0] arr,
                            x / 3.0 d,
                            timestamp_sequence('2024-01-01', 2_880_000_000) ts
                        FROM long_sequence(20)
                    ) TIMESTAMP(ts) PARTITION BY DAY
                    """);
            execute("INSERT INTO rcm VALUES (21, false, 999, 'nat', ARRAY[1.0, 2.0], 1.0, '2024-01-02T00:00:00.000000Z')");
            execute("ALTER TABLE rcm CONVERT PARTITION TO PARQUET WHERE ts < '2024-01-02'");
            final String memSql = "SELECT rcm.id, rcm.vc, rcm.arr, rcm.d, d.w FROM (SELECT * FROM rcm WHERE f) rcm JOIN d ON rcm.k = d.k LIMIT 5";
            final String expectedMem = ordinary(memSql, sqlExecutionContext);
            try (RecordCursorFactory factory = select(memSql)) {
                final AsyncHashJoinRecordCursorFactory join = find(factory);
                Assert.assertNotNull(join);
                final AsyncHashJoinAtom atom = join.getAtom();
                final int probeColumns = join.getSpec().getLeftInput().getMetadata().getColumnCount();
                final int taskColumns = 2;
                long fitting = 1024;
                while (!isFitting(factory, atom, fitting, expectedMem)) {
                    fitting *= 2;
                }
                final long step = Math.max(64, fitting / 2_000);
                int failures = 0;
                int lateFailures = 0;
                for (long limit = step; ; limit += step) {
                    setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, limit);
                    try {
                        Assert.assertEquals(expectedMem, result(factory, sqlExecutionContext));
                        break;
                    } catch (CairoException e) {
                        Assert.assertTrue(e.getMessage(), e.isOutOfMemory());
                        TestUtils.assertContains(e.getFlyweightMessage(), "query memory limit exceeded");
                        failures++;
                        if (atom.getParquetProbeFrameCount() == 1
                                && atom.getLateMaterializedParquetFrameCount() == 1
                                && atom.getJoinedProbeRowCount() == 5
                                && atom.getDecodedProbeColumnCount() == taskColumns) {
                            lateFailures++;
                        }
                    }
                    Assert.assertEquals(0, atom.getPerWorkerLocks().getAcquiredSlotCount());
                    Assert.assertEquals(0, atom.getRing().getAllocatedBytes());
                    Assert.assertNull(atom.getStage(0).getFrozenBuild());
                    Assert.assertEquals(0, engine.getBusyReaderCount());
                }
                Assert.assertTrue("failures: " + failures, lateFailures > 0);
                setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 0);
                Assert.assertEquals(expectedMem, result(factory, sqlExecutionContext));
                Assert.assertEquals(1, atom.getParquetProbeFrameCount());
                Assert.assertEquals(1, atom.getLateMaterializedParquetFrameCount());
                Assert.assertEquals(probeColumns, atom.getDecodedProbeColumnCount());
                Assert.assertEquals(0, atom.getConsumerProbeRowCount());
            }
            assertQuery("SELECT count() FROM rcm WHERE f").noLeakCheck().noRandomAccess().expectSize().returns("count\n20\n");
        });
    }

    @Test
    public void testFilterColumnsThatThePlannerDidNotRecord() throws Exception {
        assertMemoryLeak(() -> {
            createTables();
            // A join planned by hand, as a caller other than the planner may plan it, whose filters
            // come without the columns they read: the tasks then decode whole frames, since any
            // column may be one a filter reads.
            final RecordMetadata probeMetadata = metadata("t");
            final int f = probeMetadata.getColumnIndex("f");
            final int k = probeMetadata.getColumnIndex("k");
            final int v = probeMetadata.getColumnIndex("v");
            final IntHashSet probeFilterColumns = new IntHashSet();
            probeFilterColumns.add(f);
            // The probe filter's columns, recorded and not.
            try (
                    RecordCursorFactory probeQuery = select("SELECT * FROM t");
                    RecordCursorFactory buildQuery = select("SELECT * FROM d");
                    AsyncHashJoinSpec spec = newSpec(probeQuery, buildQuery, new TrueFilter(), probeFilterColumns, null)
            ) {
                assertColumns(spec.newProbeTaskColumns(false), f, k);
                final HashJoinStageSpec stage = spec.getStage(0);
                // The joined row's columns of a post-join filter, recorded and not; t's columns lead
                // the joined row.
                final IntHashSet postFilterColumns = new IntHashSet();
                postFilterColumns.add(v);
                stage.ofPostFilter(new TrueFilter(), null, postFilterColumns);
                assertColumns(spec.newProbeTaskColumns(false), f, k, v);
                stage.ofPostFilter(null, null);
                assertColumns(spec.newProbeTaskColumns(false), f, k);
                stage.ofPostFilter(new TrueFilter(), null);
                Assert.assertNull(spec.newProbeTaskColumns(false));
            }
            try (
                    RecordCursorFactory probeQuery = select("SELECT * FROM t");
                    RecordCursorFactory buildQuery = select("SELECT * FROM d");
                    AsyncHashJoinSpec spec = newSpec(probeQuery, buildQuery, new TrueFilter(), null, null)
            ) {
                Assert.assertNull(spec.newProbeTaskColumns(false));
                try (AsyncHashJoinRecordCursorFactory join = new AsyncHashJoinRecordCursorFactory(
                        engine,
                        configuration,
                        engine.getMessageBus(),
                        spec,
                        () -> new PageFrameReduceTask(configuration, MemoryTag.NATIVE_OFFLOAD),
                        1
                )) {
                    final String expected = ordinary("SELECT * FROM t LEFT JOIN d ON t.k = d.k", sqlExecutionContext);
                    Assert.assertEquals(rows(expected), rows(result(join, sqlExecutionContext)));
                    final AsyncHashJoinAtom atom = join.getAtom();
                    Assert.assertNull(atom.getProbeTaskColumns());
                    Assert.assertEquals(PARQUET_FRAMES, atom.getParquetProbeFrameCount());
                    Assert.assertEquals((long) PARQUET_FRAMES * probeMetadata.getColumnCount(), atom.getDecodedProbeColumnCount());
                    Assert.assertEquals(0, atom.getConsumerProbeRowCount());
                }
            }
            // A LEFT join's ON residual, whose columns are recorded and not, with no probe filter.
            try (
                    RecordCursorFactory probeQuery = select("SELECT * FROM t");
                    RecordCursorFactory buildQuery = select("SELECT * FROM d");
                    AsyncHashJoinSpec spec = newSpec(probeQuery, buildQuery, null, null, new TrueFilter())
            ) {
                Assert.assertNull(spec.newProbeTaskColumns(false));
                final IntHashSet onFilterColumns = new IntHashSet();
                onFilterColumns.add(v);
                // A build column, which the probe scan does not hold.
                onFilterColumns.add(probeMetadata.getColumnCount());
                spec.getStage(0).setOnFilterColumns(onFilterColumns);
                assertColumns(spec.newProbeTaskColumns(false), k, v);
            }
        });
    }

    @Test
    public void testFiltersAndKeysReadBeforeTheRest() throws Exception {
        assertMemoryLeak(() -> {
            createTables();
            // e holds the row groups 1, 3, 6, 7 and 8, so that a second join rejects every row that the
            // first one keeps of group 5, and keeps those of the frames that keep every row, the last
            // ones of the scan.
            execute("CREATE TABLE e AS (SELECT (CASE x WHEN 1 THEN 1 WHEN 2 THEN 3 ELSE x + 3 END)::INT g, x::INT ew FROM long_sequence(5))");
            for (int jitMode : new int[]{SqlJitMode.JIT_MODE_ENABLED, SqlJitMode.JIT_MODE_DISABLED}) {
                sqlExecutionContext.setJitMode(jitMode);
                // A post-join filter reads a probe column that neither a key nor the probe filter
                // reads, and so does a LEFT join's ON residual, which keeps every probe row.
                assertDecoding("SELECT t.id, t.vc, t.arr, d.w FROM t JOIN d ON t.k = d.k WHERE d.w + t.v > 0", 2, 6);
                assertDecoding("SELECT t.id, t.vc, t.arr, d.w FROM t LEFT JOIN d ON t.k = d.k AND d.w < t.v", 2, PARQUET_FRAMES);
                assertDecoding("SELECT t.id, t.vc, d.w FROM t LEFT JOIN d ON t.k = d.k AND d.w < t.v WHERE t.f = 1", 3, 6);
                // A second stage's key and its post-join filter read probe columns too.
                assertDecoding("SELECT t.id, t.vc, d.w, e.ew FROM t JOIN d ON t.k = d.k JOIN e ON t.g = e.g", 2, 5);
                assertDecoding("SELECT t.id, t.vc, d.w, e.ew FROM t JOIN d ON t.k = d.k JOIN e ON t.g = e.g WHERE e.ew < t.d", 3, 5);
                assertDecoding("SELECT t.id, t.vc, d.w, e.ew FROM t JOIN d ON t.k = d.k LEFT JOIN e ON t.g = e.g AND e.ew < t.d", 3, 6);
            }
        });
    }

    @Test
    public void testHighSelectivityNonEnumeratedContinuation() throws Exception {
        assertMemoryLeak(() -> {
            createTables();
            // Frame 2 is capped at 5 rows under LIMIT 25. Frames 0 and 1 each pass all 10 rows to
            // the consumer, and row-capped frame 2 runs whole-frame without reporting selectivity.
            final String leftJoinSql = "SELECT t.id, t.vc, t.arr, d.w FROM t LEFT JOIN d ON t.k = d.k LIMIT 25";
            assertParallelHashJoin(leftJoinSql, sqlExecutionContext);
            try (RecordCursorFactory factory = select(leftJoinSql)) {
                final AsyncHashJoinRecordCursorFactory join = find(factory);
                Assert.assertNotNull(join);
                final AsyncHashJoinAtom atom = join.getAtom();
                final int probeColumns = join.getSpec().getLeftInput().getMetadata().getColumnCount();
                Assert.assertEquals(ordinary(leftJoinSql, sqlExecutionContext), result(factory, sqlExecutionContext));
                Assert.assertNotNull(atom.getProbeTaskColumns());
                Assert.assertEquals(1, atom.getProbeTaskColumns().size());
                Assert.assertEquals(3, atom.getParquetProbeFrameCount());
                Assert.assertEquals(2, atom.getLateMaterializedParquetFrameCount());
                Assert.assertEquals(3L * probeColumns, atom.getDecodedProbeColumnCount());
                Assert.assertEquals(20, atom.getConsumerProbeRowCount());
            }
            // Backward scan: the native fourth partition (30 rows) comes first, then Parquet
            // groups 8, 7 and 6 (10 rows each, all matching). Under LIMIT 55, row-capped group 6
            // runs whole-frame without reporting selectivity.
            final String backwardSql = "SELECT t.id, t.vc, t.arr, d.w FROM t JOIN d ON t.k = d.k ORDER BY t.ts DESC LIMIT 55";
            TestUtils.assertContains(assertParallelHashJoin(backwardSql, sqlExecutionContext), "Frame backward scan on: t");
            try (RecordCursorFactory factory = select(backwardSql)) {
                final AsyncHashJoinRecordCursorFactory join = find(factory);
                Assert.assertNotNull(join);
                final AsyncHashJoinAtom atom = join.getAtom();
                final int probeColumns = join.getSpec().getLeftInput().getMetadata().getColumnCount();
                Assert.assertEquals(ordinary(backwardSql, sqlExecutionContext), result(factory, sqlExecutionContext));
                Assert.assertNotNull(atom.getProbeTaskColumns());
                Assert.assertEquals(1, atom.getProbeTaskColumns().size());
                Assert.assertEquals(3, atom.getParquetProbeFrameCount());
                Assert.assertEquals(2, atom.getLateMaterializedParquetFrameCount());
                Assert.assertEquals(3L * probeColumns, atom.getDecodedProbeColumnCount());
                Assert.assertEquals(20, atom.getConsumerProbeRowCount());
            }
        });
    }

    @Test
    public void testInnerLookupsRejectEveryRowSomeRowsAndNone() throws Exception {
        assertMemoryLeak(() -> {
            createTables();
            // The INNER join keeps no row of the even groups of the first two partitions, one row of
            // the odd ones, and every row of the third partition's.
            assertDecoding("SELECT t.id, t.v, t.d, t.s, t.vc, t.str, t.arr, d.w FROM t JOIN d ON t.k = d.k", 1, 6);
            // Every row misses.
            execute("CREATE TABLE d0 AS (SELECT (x + 1_000)::INT k, x::INT w FROM long_sequence(4))");
            assertDecoding("SELECT t.id, t.v, t.vc, d0.w FROM t JOIN d0 ON t.k = d0.k", 1, 0);
            // A LEFT join keeps every row.
            assertDecoding("SELECT t.id, t.v, t.vc, d0.w FROM t LEFT JOIN d0 ON t.k = d0.k", 1, PARQUET_FRAMES);
            // A second INNER stage that misses every row keeps no row of any frame, and one that
            // keeps every row keeps those the first one keeps.
            assertDecoding("SELECT t.id, t.vc, d.w, d0.w FROM t JOIN d ON t.k = d.k JOIN d0 ON t.k = d0.k", 1, 0);
            assertDecoding("SELECT t.id, t.vc, d.w, d0.w FROM t JOIN d ON t.k = d.k LEFT JOIN d0 ON t.g = d0.k", 2, 6);
        });
    }

    @Test
    public void testLateDecodingStopsOnceMostRowsReachTheConsumer() throws Exception {
        assertMemoryLeak(() -> {
            createTables();
            // A backward scan joins the third partition's frames first, whose rows all reach the
            // consumer: the first two frames decode late, the share of rows the consumer reads then
            // stops being low, and every later frame decodes whole, in one pass, also those that
            // keep no row.
            final String sql = "SELECT t.id, t.v, t.vc, d.w FROM t JOIN d ON t.k = d.k ORDER BY t.ts DESC";
            assertDecoding(sql, 1, PARQUET_FRAMES, PARQUET_FRAMES);
            // A backward scan of the first two partitions alone keeps a low share of rows throughout,
            // and decodes every frame late.
            assertDecoding("SELECT t.id, t.v, t.vc, d.w FROM t JOIN d ON t.k = d.k WHERE t.g % 100 < 6 ORDER BY t.ts DESC", 2, PARQUET_FRAMES, 3);
        });
    }

    @Test
    public void testMemoryLimitInLateDecoding() throws Exception {
        // One frame in flight, whose ring entry the later frames reuse, so that a task of a frame
        // after the first allocates nothing that the query's limit counts between its two decodes.
        setProperty(PropertyKey.CAIRO_SQL_PARALLEL_FILTER_DISPATCH_LIMIT, 1);
        assertMemoryLeak(() -> {
            // Six Parquet frames that keep one row each, so that every frame decodes late and then
            // decodes the rest of its columns for that row: a short text in the first frame and a long
            // one in the later frames, whose second decode then needs more memory than the first
            // frame's whole task.
            execute("""
                    CREATE TABLE tf AS (
                        SELECT x id, x % 10 = 5 f, (x % 4)::INT k,
                            (CASE WHEN x > 10 AND x % 10 = 5 THEN rpad('v', 20_000, 'w') ELSE 'v' || x END)::VARCHAR vc,
                            ARRAY[x::DOUBLE, x / 2.0] arr, x / 3.0 d,
                            timestamp_sequence('2024-01-01', 2_880_000_000) ts
                        FROM long_sequence(90)
                    ) TIMESTAMP(ts) PARTITION BY DAY
                    """);
            execute("ALTER TABLE tf CONVERT PARTITION TO PARQUET WHERE ts < '2024-01-03'");
            execute("CREATE TABLE d AS (SELECT (x - 1)::INT k, (x * 10)::INT w FROM long_sequence(4))");
            final String sql = "SELECT tf.id, tf.vc, tf.arr, tf.d, d.w FROM tf JOIN d ON tf.k = d.k WHERE tf.f";
            final String expected = ordinary(sql, sqlExecutionContext);
            try (RecordCursorFactory factory = select(sql)) {
                final AsyncHashJoinRecordCursorFactory join = find(factory);
                Assert.assertNotNull(join);
                final AsyncHashJoinAtom atom = join.getAtom();
                final int probeColumns = join.getSpec().getLeftInput().getMetadata().getColumnCount();
                final int taskColumns = 2;
                // The first power of two that fits sizes the sweep's steps.
                long fitting = 1024;
                while (!isFitting(factory, atom, fitting, expected)) {
                    fitting *= 2;
                }
                final long step = Math.max(64, fitting / 2_000);
                // Limits from a step up fail the query at every allocation in turn. A failure in the
                // second decode of a frame after the first leaves the frame's first decode counted
                // alone.
                int failures = 0;
                int lateFailures = 0;
                for (long limit = step; ; limit += step) {
                    setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, limit);
                    try {
                        Assert.assertEquals(expected, result(factory, sqlExecutionContext));
                        break;
                    } catch (CairoException e) {
                        Assert.assertTrue(e.getMessage(), e.isOutOfMemory());
                        TestUtils.assertContains(e.getFlyweightMessage(), "query memory limit exceeded");
                        failures++;
                        final long frames = atom.getParquetProbeFrameCount();
                        if (frames > 1 && atom.getDecodedProbeColumnCount() == (frames - 1) * probeColumns + taskColumns) {
                            lateFailures++;
                        }
                    }
                    // Each failure released everything the execution held.
                    Assert.assertEquals(0, atom.getPerWorkerLocks().getAcquiredSlotCount());
                    Assert.assertEquals(0, atom.getRing().getAllocatedBytes());
                    Assert.assertNull(atom.getStage(0).getFrozenBuild());
                    Assert.assertEquals(0, engine.getBusyReaderCount());
                }
                Assert.assertTrue("failures: " + failures, lateFailures > 0);
                setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 0);
                Assert.assertEquals(expected, result(factory, sqlExecutionContext));
                Assert.assertEquals(6, atom.getParquetProbeFrameCount());
                Assert.assertEquals(6 * probeColumns, atom.getDecodedProbeColumnCount());
            }
            // The table still works.
            assertQuery("SELECT count() FROM tf WHERE f").noLeakCheck().noRandomAccess().expectSize().returns("count\n9\n");
        });
    }

    @Test
    public void testNativeProbeAndWholeFrameTasks() throws Exception {
        assertMemoryLeak(() -> {
            createTables();
            // A native probe decodes nothing.
            execute("CREATE TABLE tn AS (SELECT * FROM t) TIMESTAMP(ts) PARTITION BY DAY");
            try (RecordCursorFactory factory = select("SELECT tn.id, tn.vc, d.w FROM tn JOIN d ON tn.k = d.k WHERE tn.f = 1")) {
                final AsyncHashJoinAtom atom = find(factory).getAtom();
                result(factory, sqlExecutionContext);
                Assert.assertEquals(0, atom.getParquetProbeFrameCount());
                Assert.assertEquals(0, atom.getDecodedProbeColumnCount());
            }
            // A probe task that reads every column of the probe scan decodes whole frames, in one
            // pass, and skips collectConsumerRows / selectivity updates.
            execute("CREATE TABLE ds AS (SELECT ('s' || (x - 1))::SYMBOL s, (x * 10)::INT w FROM long_sequence(2))");
            execute("CREATE TABLE dvc AS (SELECT ('vé😀' || (x * 15))::VARCHAR vc, (x * 10)::INT w FROM long_sequence(4))");
            execute("CREATE TABLE d2 AS (SELECT (x % 4)::INT k, x::INT w FROM long_sequence(12))");
            final Object[][] wholeFrameQueries = {
                    {"SELECT t.k, d.w FROM t JOIN d ON t.k = d.k", 1, false},
                    {"SELECT t.k, t.f, d.w FROM t JOIN d ON t.k = d.k WHERE t.f = 1", 2, false},
                    {"SELECT t.k, t.f, d.w FROM t JOIN d ON t.k = d.k WHERE t.f = 1 AND (t.ts::LONG + t.f) > 0 ORDER BY t.ts DESC", 3, false},
                    {"SELECT t.k, d.w FROM t LEFT JOIN d ON t.k = d.k", 1, false},
                    {"SELECT t.s, ds.w FROM t JOIN ds ON t.s = ds.s", 1, false},
                    {"SELECT t.vc, dvc.w FROM t JOIN dvc ON t.vc = dvc.vc", 1, false},
                    {"SELECT t.k, t.g, d2.w FROM t JOIN d2 ON t.k = d2.k WHERE d2.w <> t.g", 2, true},
            };
            setProperty(PropertyKey.CAIRO_SQL_PARALLEL_HASH_JOIN_TASK_OUTPUT_MAX_ROWS, 1);
            for (Object[] query : wholeFrameQueries) {
                final String sql = (String) query[0];
                final int expectedProbeCols = (Integer) query[1];
                final boolean isContinuationExpected = (Boolean) query[2];
                final String plan = assertParallelHashJoin(sql, sqlExecutionContext);
                if (sql.contains("ORDER BY t.ts DESC")) {
                    TestUtils.assertContains(plan, "Frame backward scan on: t");
                }
                final String expected = ordinary(sql, sqlExecutionContext);
                try (RecordCursorFactory factory = select(sql)) {
                    final AsyncHashJoinRecordCursorFactory join = find(factory);
                    Assert.assertNotNull(sql, join);
                    final AsyncHashJoinAtom atom = join.getAtom();
                    Assert.assertEquals(sql, expectedProbeCols, join.getSpec().getLeftInput().getMetadata().getColumnCount());
                    Assert.assertEquals(sql, expected, result(factory, sqlExecutionContext));
                    Assert.assertNull(sql, atom.getProbeTaskColumns());
                    Assert.assertEquals(sql, PARQUET_FRAMES, atom.getParquetProbeFrameCount());
                    Assert.assertEquals(sql, (long) PARQUET_FRAMES * expectedProbeCols, atom.getDecodedProbeColumnCount());
                    Assert.assertEquals(sql, 0, atom.getConsumerProbeRowCount());
                    if (isContinuationExpected) {
                        Assert.assertTrue(sql, atom.getContinuationCount() > 0);
                    }
                }
            }
            // toTop() re-runs the whole-frame query without scanning consumer rows.
            final String keyOnlySql = "SELECT t.k, d.w FROM t JOIN d ON t.k = d.k";
            final String expectedKeyOnly = ordinary(keyOnlySql, sqlExecutionContext);
            try (RecordCursorFactory factory = select(keyOnlySql)) {
                final AsyncHashJoinAtom atom = find(factory).getAtom();
                try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                    long rows = 0;
                    while (cursor.hasNext()) {
                        rows++;
                    }
                    Assert.assertEquals(rowCount(expectedKeyOnly), rows);
                    cursor.toTop();
                    rows = 0;
                    while (cursor.hasNext()) {
                        rows++;
                    }
                    Assert.assertEquals(rowCount(expectedKeyOnly), rows);
                    Assert.assertNull(atom.getProbeTaskColumns());
                    Assert.assertEquals(2L * PARQUET_FRAMES, atom.getParquetProbeFrameCount());
                    Assert.assertEquals(2L * PARQUET_FRAMES, atom.getDecodedProbeColumnCount());
                    Assert.assertEquals(0, atom.getConsumerProbeRowCount());
                }
            }
        });
    }

    @Test
    public void testProbeFilterRejectsEveryRowSomeRowsAndNone() throws Exception {
        assertMemoryLeak(() -> {
            createTables();
            for (int jitMode : new int[]{SqlJitMode.JIT_MODE_ENABLED, SqlJitMode.JIT_MODE_DISABLED}) {
                sqlExecutionContext.setJitMode(jitMode);
                // The LEFT join keeps every row that the filter keeps: none of the even groups of the
                // first two partitions, one of each odd one, and every row of the third partition's.
                assertDecoding("SELECT t.id, t.v, t.d, t.s, t.vc, t.str, t.arr, d.w FROM t LEFT JOIN d ON t.k = d.k WHERE t.f = 1", 2, 6);
                assertDecoding("SELECT t.id, t.v, t.d, t.s, t.vc, t.str, t.arr, d.w FROM t JOIN d ON t.k = d.k WHERE t.f = 1", 2, 6);
                // The filter rejects every row of every frame.
                assertDecoding("SELECT t.id, t.v, t.d, t.s, t.vc, t.str, t.arr, d.w FROM t LEFT JOIN d ON t.k = d.k WHERE t.f % 4 = 3", 2, 0);
                // The filter keeps every row of every frame.
                assertDecoding("SELECT t.id, t.v, t.d, t.s, t.vc, t.str, t.arr, d.w FROM t LEFT JOIN d ON t.k = d.k WHERE t.f >= 0", 2, PARQUET_FRAMES);
                // A filter over several columns, bind variables included.
                bindVariableService.clear();
                bindVariableService.setInt(0, 1);
                bindVariableService.setStr(1, "s1");
                assertDecoding("SELECT t.id, t.v, t.vc, d.w FROM t LEFT JOIN d ON t.k = d.k WHERE t.f = $1 AND t.s <> $2 AND t.g % 100 < 6", 4, 2);
                bindVariableService.clear();
            }
        });
    }

    @Test
    public void testReadParquetProbe() throws Exception {
        assertMemoryLeak(() -> {
            sqlExecutionContext.setParallelReadParquetEnabled(true);
            createTables();
            // The first day of t, in three row groups: the first and the last keep no row, the
            // second one row.
            execute("CREATE TABLE tn AS (SELECT * FROM t WHERE ts < '2024-01-02') TIMESTAMP(ts) PARTITION BY DAY");
            writeParquet("tn", "t.parquet");
            assertDecoding("SELECT p.id, p.vc, p.arr, d.w FROM read_parquet('t.parquet') p LEFT JOIN d ON p.k = d.k WHERE p.f = 1", 2, 3, 1);
            assertDecoding("SELECT p.id, p.vc, p.arr, d.w FROM read_parquet('t.parquet') p LEFT JOIN d ON p.k = d.k", 1, 3, 3);
        });
    }

    @Test
    public void testRowCappedFrameAllPrefixRowsMiss() throws Exception {
        assertMemoryLeak(() -> {
            createTables();
            // Frame 0 (group 0) misses all 10 rows. Under LIMIT 14, the first window caps frame 1
            // (group 1) at 4 rows: rows 0..3 all miss (tupleCount == 0), while row 4 (id=15)
            // matches in continueFrame() (restCount == 6). Because frame 1 is unfiltered and
            // row-capped, probeFrame() decodes it whole in one pass and skips selectivity
            // reporting. Without query workers, the owner reduces frames 0..7 before LIMIT 14
            // stops: frames 0, 2, 4 decode only the key; frames 1, 3, 5, 6, 7 decode all probe
            // columns; frames 0 and 2..7 report 0 + 0 + 1 + 0 + 1 + 10 + 10 = 22 consumer rows.
            final String sql = "SELECT t.id, t.vc, t.arr, d.w FROM t JOIN d ON t.k = d.k LIMIT 14";
            final String expected = ordinary(sql, sqlExecutionContext);
            assertParallelHashJoin(sql, sqlExecutionContext);
            try (RecordCursorFactory factory = select(sql)) {
                final AsyncHashJoinRecordCursorFactory join = find(factory);
                Assert.assertNotNull(join);
                final AsyncHashJoinAtom atom = join.getAtom();
                final int probeColumns = join.getSpec().getLeftInput().getMetadata().getColumnCount();
                Assert.assertEquals(expected, result(factory, sqlExecutionContext));
                Assert.assertTrue(atom.getContinuationCount() > 0);
                Assert.assertEquals(8, atom.getParquetProbeFrameCount());
                Assert.assertEquals(6, atom.getLateMaterializedParquetFrameCount());
                Assert.assertEquals(5L * probeColumns + 3L, atom.getDecodedProbeColumnCount());
                Assert.assertEquals(22, atom.getConsumerProbeRowCount());
            }
            // Same tupleCount == 0 && restCount > 0 boundary after frames 0 and 1 already switched
            // the slot to whole-frame: row-capped frame 2 decodes whole and skips selectivity
            // reporting, so frames 0 and 1 report 20 consumer rows. Day 2 stays native so day 1
            // converts to 3 Parquet frames.
            execute("""
                    CREATE TABLE tc AS (
                        SELECT
                            x id,
                            CASE WHEN x <= 20 OR x >= 25 THEN (x % 4)::INT ELSE (100 + x)::INT END k,
                            ('vc' || x)::VARCHAR vc,
                            ARRAY[x::DOUBLE, x / 2.0] arr,
                            timestamp_sequence('2024-01-01', 2_880_000_000) ts
                        FROM long_sequence(40)
                    ) TIMESTAMP(ts) PARTITION BY DAY
                    """);
            execute("ALTER TABLE tc CONVERT PARTITION TO PARQUET WHERE ts < '2024-01-02'");
            final String wholeFrameCappedSql = "SELECT tc.id, tc.vc, tc.arr, d.w FROM tc JOIN d ON tc.k = d.k LIMIT 24";
            assertParallelHashJoin(wholeFrameCappedSql, sqlExecutionContext);
            try (RecordCursorFactory factory = select(wholeFrameCappedSql)) {
                final AsyncHashJoinRecordCursorFactory join = find(factory);
                Assert.assertNotNull(join);
                final AsyncHashJoinAtom atom = join.getAtom();
                final int probeColumns = join.getSpec().getLeftInput().getMetadata().getColumnCount();
                Assert.assertEquals(ordinary(wholeFrameCappedSql, sqlExecutionContext), result(factory, sqlExecutionContext));
                Assert.assertTrue(atom.getContinuationCount() > 0);
                Assert.assertEquals(3, atom.getParquetProbeFrameCount());
                Assert.assertEquals(2, atom.getLateMaterializedParquetFrameCount());
                Assert.assertEquals(3L * probeColumns, atom.getDecodedProbeColumnCount());
                Assert.assertEquals(20, atom.getConsumerProbeRowCount());
            }
        });
    }

    @Test
    public void testSelectivityRecoveryFromWholeFrameToLateDecoding() throws Exception {
        assertMemoryLeak(() -> {
            createTables();
            // 12 Parquet frames of 10 rows (4 Parquet days + 1 native day 5): frames 0..2 match
            // all 10 rows, frames 3..11 (and native day 5) miss all rows. Frames 0..1 run late
            // (warmup), frame 2 runs whole-frame (EMA = 1.0), frames 3..7 run whole-frame as EMA
            // decays (0.7 -> 0.49 -> 0.343 -> 0.2401 -> 0.16807), and frames 8..11 recover late
            // decoding (0 consumer rows -> skip remaining decode).
            execute("""
                    CREATE TABLE p AS (
                        SELECT
                            x id,
                            ((x - 1) / 10)::INT g,
                            CASE WHEN x <= 30 THEN (x % 4)::INT ELSE (100 + x)::INT END k,
                            ('vc' || x)::VARCHAR vc,
                            ARRAY[x::DOUBLE, x / 2.0] arr,
                            timestamp_sequence('2024-01-01', 2_880_000_000) ts
                        FROM long_sequence(150)
                    ) TIMESTAMP(ts) PARTITION BY DAY
                    """);
            execute("ALTER TABLE p CONVERT PARTITION TO PARQUET WHERE ts < '2024-01-05'");
            execute("CREATE TABLE d2 AS (SELECT (x % 4)::INT k, x::INT w FROM long_sequence(12))");
            // Non-enumerated (!isEnumerated): sink == null takes the O(1) tupleCount + restCount path.
            assertDecoding("SELECT p.id, p.vc, p.arr, d.w FROM p JOIN d ON p.k = d.k", 1, 12, 8, 30);
            // Enumerated (isEnumerated) without continuations: each matching probe row writes 3
            // tuples, so sink == null must deduplicate probe rows to keep EMA at 1.0 and recover
            // late decoding on frame 8.
            final String enumeratedSql = "SELECT p.id, p.vc, p.arr, d2.w FROM p JOIN d2 ON p.k = d2.k WHERE d2.w + p.g > 0";
            assertDecoding(enumeratedSql, 2, 12, 8, 30);
            // Enumerated (isEnumerated) with continuations: frame 2 hits tupleCap while running
            // whole-frame (sink == null, tupleCount > 0 with duplicates, restCount > 0).
            setProperty(PropertyKey.CAIRO_SQL_PARALLEL_HASH_JOIN_TASK_OUTPUT_MAX_ROWS, 1);
            Assert.assertTrue(assertDecoding(enumeratedSql, 2, 12, 8, 30).getContinuationCount() > 0);
        });
    }

    @Test
    public void testSwappedInputs() throws Exception {
        assertMemoryLeak(() -> {
            createTables();
            // The left input is the smaller one, so an execution hashes it and streams t, whose
            // frames the tasks join with the swapped keys.
            execute("CREATE TABLE s AS (SELECT (x - 1)::INT k, x a, (x * 2 - 1)::INT g FROM long_sequence(4))");
            execute("CREATE TABLE e AS (SELECT (x * 2 - 1)::INT g, x::INT ew FROM long_sequence(6))");
            final AsyncHashJoinAtom single = assertDecoding("SELECT s.a, t.id, t.vc, t.arr FROM s JOIN t ON s.k = t.k", 1, 6);
            Assert.assertTrue(single.isSwapped());
            // A later stage's key reads the first stage's payload, the left input's, and its post-join
            // filter reads a column of t, which the swapped probe holds.
            final AsyncHashJoinAtom stack = assertDecoding("SELECT s.a, t.id, t.vc, e.ew FROM s JOIN t ON s.k = t.k JOIN e ON s.g = e.g WHERE e.ew < t.v", 2, 6);
            Assert.assertTrue(stack.isSwapped());
        });
    }

    @Test
    public void testTypeCasts() throws Exception {
        assertMemoryLeak(() -> {
            createTables();
            // Columns whose type changed after the conversion, which the record converts per row: a
            // key, a probe filter column and columns that only the consumer reads.
            execute("ALTER TABLE t ALTER COLUMN k TYPE LONG");
            execute("ALTER TABLE d ALTER COLUMN k TYPE LONG");
            execute("ALTER TABLE t ALTER COLUMN f TYPE SHORT");
            execute("ALTER TABLE t ALTER COLUMN d TYPE VARCHAR");
            execute("ALTER TABLE t ALTER COLUMN v TYPE STRING");
            for (int jitMode : new int[]{SqlJitMode.JIT_MODE_ENABLED, SqlJitMode.JIT_MODE_DISABLED}) {
                sqlExecutionContext.setJitMode(jitMode);
                assertDecoding("SELECT t.id, t.d, t.v, t.vc, d.w FROM t JOIN d ON t.k = d.k WHERE t.f = 1", 2, 6);
                assertDecoding("SELECT t.id, t.d, t.v, t.vc, d.w FROM t LEFT JOIN d ON t.k = d.k WHERE t.f = 1 AND t.d <> '2.5'", 3, 6);
                assertDecoding("SELECT t.id, t.d, t.v, d.w FROM t LEFT JOIN d ON t.k = d.k AND t.v <> '15'", 2, PARQUET_FRAMES);
            }
        });
    }

    @Test
    public void testWholeFrameSwappedAndReuse() throws Exception {
        assertMemoryLeak(() -> {
            // Left input a projects only its join key (probeTaskColumnsA == null); right input b
            // projects extra columns (probeTaskColumnsB != null). Reusing the same factory across
            // data growth flips between orientation A (consumerRowCount == 0) and orientation B
            // (late decoding active, consumerRowCount > 0) and back.
            execute("""
                    CREATE TABLE a AS (
                        SELECT
                            x id,
                            (x % 4)::INT k,
                            timestamp_sequence('2024-01-01', 2_880_000_000) ts
                        FROM long_sequence(120)
                    ) TIMESTAMP(ts) PARTITION BY DAY
                    """);
            execute("ALTER TABLE a CONVERT PARTITION TO PARQUET WHERE ts < '2024-01-04'");
            // b starts with 10 rows on day 1 (1 matching row, converted to 1 Parquet frame) and
            // 10 rows on day 2 (0 matching rows, native active partition): 20 rows < 120 rows of a.
            execute("""
                    CREATE TABLE b AS (
                        SELECT
                            x id,
                            CASE WHEN x = 5 THEN 1::INT ELSE (100 + x)::INT END k,
                            ('bvc' || x)::VARCHAR vc,
                            ARRAY[x::DOUBLE, x / 2.0] arr,
                            timestamp_sequence('2024-01-01', 8_640_000_000) ts
                        FROM long_sequence(20)
                    ) TIMESTAMP(ts) PARTITION BY DAY
                    """);
            execute("ALTER TABLE b CONVERT PARTITION TO PARQUET WHERE ts < '2024-01-02'");
            final String sql = "SELECT a.k, b.id, b.vc, b.arr FROM a JOIN b ON a.k = b.k";
            assertParallelHashJoin(sql, sqlExecutionContext);
            try (RecordCursorFactory factory = select(sql)) {
                final AsyncHashJoinRecordCursorFactory join = find(factory);
                Assert.assertNotNull(join);
                Assert.assertTrue(join.getSpec().isSwapCandidate());
                final AsyncHashJoinAtom atom = join.getAtom();
                // Orientation A: a (120 rows, 9 Parquet frames) is probe, probeTaskColumns == null -> consumerRows == 0.
                Assert.assertEquals(ordinary(sql, sqlExecutionContext), result(factory, sqlExecutionContext));
                Assert.assertFalse(atom.isSwapped());
                Assert.assertNull(atom.getProbeTaskColumns());
                Assert.assertEquals(9, atom.getParquetProbeFrameCount());
                Assert.assertEquals(9, atom.getDecodedProbeColumnCount());
                Assert.assertEquals(0, atom.getConsumerProbeRowCount());
                // Grow b past a: add 180 rows across days 3..8 (18 frames: odd groups have 1 match,
                // even groups have 0 matches) plus 10 rows on day 9 (native active partition).
                execute("""
                        INSERT INTO b
                        SELECT
                            100 + x id,
                            CASE WHEN x <= 180 AND ((x - 1) / 10) % 2 = 1 AND x % 10 = 5 THEN (x % 4)::INT ELSE (100 + x)::INT END k,
                            ('bvc' || (100 + x))::VARCHAR vc,
                            ARRAY[x::DOUBLE, x / 2.0] arr,
                            timestamp_sequence('2024-01-03', 2_880_000_000) ts
                        FROM long_sequence(190)
                        """);
                execute("ALTER TABLE b CONVERT PARTITION TO PARQUET WHERE ts < '2024-01-09'");
                // Orientation B on the same factory: b (210 rows, 20 Parquet frames) is probe,
                // probeTaskColumns != null. Day 1 has 1 match (1 frame), day 2 has 0 matches (1
                // frame), days 3..8 have 9 frames with 1 match and 9 frames with 0 matches -> 10
                // frames decode all columns, 10 decode only the key column.
                final int bProbeColumns = join.getSpec().getStage(0).getBuildInput().getMetadata().getColumnCount();
                Assert.assertEquals(ordinary(sql, sqlExecutionContext), result(factory, sqlExecutionContext));
                Assert.assertTrue(atom.isSwapped());
                Assert.assertNotNull(atom.getProbeTaskColumns());
                Assert.assertEquals(1, atom.getProbeTaskColumns().size());
                Assert.assertEquals(20, atom.getParquetProbeFrameCount());
                Assert.assertEquals(10L * bProbeColumns + 10L, atom.getDecodedProbeColumnCount());
                Assert.assertEquals(10, atom.getConsumerProbeRowCount());
                // Grow a past b (120 + 120 = 240 rows > 210) and reuse the factory: back to
                // orientation A (21 Parquet frames, consumerRows == 0).
                execute("""
                        INSERT INTO a
                        SELECT
                            120 + x id,
                            (x % 4)::INT k,
                            timestamp_sequence('2024-01-05', 2_880_000_000) ts
                        FROM long_sequence(120)
                        """);
                execute("ALTER TABLE a CONVERT PARTITION TO PARQUET WHERE ts < '2024-01-08'");
                Assert.assertEquals(ordinary(sql, sqlExecutionContext), result(factory, sqlExecutionContext));
                Assert.assertFalse(atom.isSwapped());
                Assert.assertNull(atom.getProbeTaskColumns());
                Assert.assertEquals(21, atom.getParquetProbeFrameCount());
                Assert.assertEquals(21, atom.getDecodedProbeColumnCount());
                Assert.assertEquals(0, atom.getConsumerProbeRowCount());
            }
        });
    }

    private static void assertColumns(@Nullable IntHashSet columns, int... expected) {
        Assert.assertNotNull(columns);
        Assert.assertEquals(columns.toString(), expected.length, columns.size());
        for (int column : expected) {
            Assert.assertTrue(columns.toString(), columns.contains(column));
        }
    }

    /**
     * Runs the query with the operator on, twice, compares each execution with the ordinary plan,
     * and asserts that its PARQUET_FRAMES Parquet probe frames decoded the probe task's columns alone,
     * taskColumns of them, except wholeFrames frames, which decoded every column of the probe scan:
     * those whose rows the consumer reads some of, and those that a slot decoded whole.
     */
    private static AsyncHashJoinAtom assertDecoding(String sql, int taskColumns, int wholeFrames) throws SqlException {
        return assertDecoding(sql, taskColumns, PARQUET_FRAMES, wholeFrames);
    }

    private static AsyncHashJoinAtom assertDecoding(String sql, int taskColumns, int parquetFrames, int wholeFrames) throws SqlException {
        return assertDecoding(sql, taskColumns, parquetFrames, wholeFrames, -1);
    }

    private static AsyncHashJoinAtom assertDecoding(String sql, int taskColumns, int parquetFrames, int wholeFrames, long consumerRows) throws SqlException {
        final SqlExecutionContext context = sqlExecutionContext;
        final String expected = ordinary(sql, context);
        try (RecordCursorFactory factory = select(sql)) {
            final AsyncHashJoinRecordCursorFactory join = find(factory);
            Assert.assertNotNull(sql, join);
            final AsyncHashJoinAtom atom = join.getAtom();
            for (int run = 0; run < 2; run++) {
                Assert.assertEquals(sql, expected, result(factory, context));
                final int probeColumns = atom.isSwapped()
                        ? join.getSpec().getStage(0).getBuildInput().getMetadata().getColumnCount()
                        : join.getSpec().getLeftInput().getMetadata().getColumnCount();
                final IntHashSet probeTaskColumns = atom.getProbeTaskColumns();
                Assert.assertNotNull(sql, probeTaskColumns);
                Assert.assertEquals(sql, taskColumns, probeTaskColumns.size());
                Assert.assertTrue(sql, taskColumns < probeColumns);
                Assert.assertEquals(sql, parquetFrames, atom.getParquetProbeFrameCount());
                Assert.assertEquals(
                        sql,
                        (long) wholeFrames * probeColumns + (long) (parquetFrames - wholeFrames) * taskColumns,
                        atom.getDecodedProbeColumnCount()
                );
                if (consumerRows >= 0) {
                    Assert.assertEquals(sql, consumerRows, atom.getConsumerProbeRowCount());
                }
            }
            return atom;
        }
    }

    private static boolean isFitting(RecordCursorFactory factory, AsyncHashJoinAtom atom, long limit, String expected) throws SqlException {
        setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, limit);
        try {
            Assert.assertEquals(expected, result(factory, sqlExecutionContext));
            return true;
        } catch (CairoException e) {
            Assert.assertTrue(e.getMessage(), e.isOutOfMemory());
            Assert.assertEquals(0, atom.getPerWorkerLocks().getAcquiredSlotCount());
            return false;
        }
    }

    // The metadata of the table's scan, as SELECT * reads it.
    private static RecordMetadata metadata(String table) throws SqlException {
        try (RecordCursorFactory factory = select("SELECT * FROM " + table)) {
            final GenericRecordMetadata metadata = new GenericRecordMetadata();
            GenericRecordMetadata.copyColumns(factory.getMetadata(), metadata);
            return metadata;
        }
    }

    // t LEFT JOIN d ON t.k = d.k, planned by hand over the scans of the two queries, which the spec
    // takes, and which the queries' wrappers close again, a no-op. The probe filter, if any, reads the
    // given columns, which, given null, the spec does not know. The ON residual, if any, comes without
    // the columns it reads. The spec takes the filters.
    private static AsyncHashJoinSpec newSpec(
            RecordCursorFactory probeQuery,
            RecordCursorFactory buildQuery,
            @Nullable Function probeFilter,
            @Nullable IntHashSet probeFilterColumns,
            @Nullable Function onFilter
    ) throws SqlException {
        final RecordCursorFactory probe = probeQuery.getBaseFactory();
        final RecordCursorFactory build = buildQuery.getBaseFactory();
        final RecordMetadata probeMetadata = probe.getMetadata();
        final RecordMetadata buildMetadata = build.getMetadata();
        final int probeKey = probeMetadata.getColumnIndex("k");
        final int buildKey = buildMetadata.getColumnIndex("k");
        final HashJoinGroupByKeys keys = new HashJoinGroupByKeys();
        Assert.assertTrue(keys.add(probeKey, probeMetadata.getColumnType(probeKey), buildKey, buildMetadata.getColumnType(buildKey)));
        final IntList probeColumns = identity(probeMetadata.getColumnCount());
        final IntList buildColumns = identity(buildMetadata.getColumnCount());
        final HashJoinKeyLayout keyLayout = new HashJoinKeyLayout(configuration, new BytecodeAssembler(), keys,
                "t", probeMetadata, probeColumns, "d", buildMetadata, buildColumns);
        final JoinRecordMetadata metadata = new JoinRecordMetadata(configuration, probeColumns.size() + buildColumns.size());
        metadata.copyColumnMetadataFrom("t", probeMetadata);
        metadata.copyColumnMetadataFrom("d", buildMetadata);
        final HashJoinStageSpec stage = new HashJoinStageSpec(
                new HashJoinInput(build, buildColumns, new AsyncFilterContext(configuration, new AsyncFilterResources(null, null, null, null, null, null, null), 1, 0, 0, 0)),
                keyLayout,
                true,
                "t.k=d.k",
                metadata,
                onFilter,
                null
        );
        return new AsyncHashJoinSpec(
                new HashJoinInput(probe, probeColumns, new AsyncFilterContext(configuration, new AsyncFilterResources(null, null, null, null, probeFilter, probeFilterColumns, null), 1, 0, 0, 0)),
                stage,
                metadata,
                probe.followedOrderByAdvice(),
                probe.getScanDirection()
        );
    }

    private static void printRows(RecordCursor cursor, RecordMetadata metadata, StringSink sink, long maxRows) {
        sink.clear();
        final Record record = cursor.getRecord();
        long count = 0;
        while ((maxRows < 0 || count < maxRows) && cursor.hasNext()) {
            CursorPrinter.println(record, metadata, sink, true);
            count++;
        }
    }

    private static AsyncFilterContext probeFilterContext(AsyncHashJoinRecordCursorFactory join, AsyncHashJoinAtom atom) {
        return atom.isSwapped()
                ? join.getSpec().getStage(0).getBuildInput().getFilterContext()
                : join.getSpec().getLeftInput().getFilterContext();
    }

    // The rows of a result that ParallelHashJoinTestUtils.result() printed: two lines each, the
    // values and the symbol tables' and B views' readings, after the timestamp index's line and the
    // header's.
    private static long rowCount(String result) {
        long lines = 0;
        for (int i = 0, n = result.length(); i < n; i++) {
            if (result.charAt(i) == '\n') {
                lines++;
            }
        }
        return (lines - 2) / 2;
    }

    // Writes the table's first partition to a Parquet file under the input root, in row groups of
    // ten rows, for read_parquet().
    private static void writeParquet(String table, String file) {
        writeParquet(table, file, 10);
    }

    private static void writeParquet(String table, String file, long rowGroupSize) {
        try (
                Path path = new Path();
                PartitionDescriptor descriptor = new PartitionDescriptor();
                TableReader reader = engine.getReader(table)
        ) {
            path.of(root).concat(file);
            engine.getConfiguration().getFilesFacade().remove(path.$());
            PartitionEncoder.populateFromTableReader(reader, descriptor, 0);
            PartitionEncoder.encodeWithOptions(
                    descriptor,
                    path,
                    ParquetCompression.COMPRESSION_UNCOMPRESSED,
                    true,
                    false,
                    rowGroupSize,
                    0,
                    ParquetVersion.PARQUET_VERSION_V1,
                    0.0
            );
            Assert.assertTrue(Files.exists(path.$()));
        }
    }

    // t and d; see the class documentation.
    private void createTables() throws Exception {
        for (String ddl : DDL) {
            execute(ddl);
        }
        assertQuery("SELECT count() c, sum(isParquet::INT) p FROM table_partitions('t')")
                .noLeakCheck()
                .noRandomAccess()
                .expectSize()
                .returns("""
                        c\tp
                        4\t3
                        """);
    }

    // Cancels the query at the given check of its state that the probe tasks make while they join a
    // frame's rows; the tests run the tasks on the owner alone. A breaker of a class of its own is
    // thread safe, so the tasks consult it directly. The steppers are hidden classes, whose frames a
    // stack walk does not show, so the walk looks for the atom's method that runs them.
    private static class ProbeBreaker extends AtomicBooleanCircuitBreaker {
        private final int cancellingCheck;
        private int checks;

        private ProbeBreaker(int cancellingCheck) {
            super(engine);
            this.cancellingCheck = cancellingCheck;
        }

        @Override
        public int getState() {
            if (checks < cancellingCheck && StackWalker.getInstance().walk(frames -> frames.anyMatch(frame -> frame.getMethodName().equals("joinRows")))) {
                if (++checks == cancellingCheck) {
                    cancel();
                }
            }
            return super.getState();
        }
    }

    // A filter that keeps every row.
    private static final class TrueFilter extends BooleanFunction {

        @Override
        public boolean getBool(Record rec) {
            return true;
        }
    }
}
