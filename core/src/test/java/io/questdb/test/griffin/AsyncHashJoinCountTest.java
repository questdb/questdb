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
import io.questdb.cairo.ImplicitCastException;
import io.questdb.cairo.SqlJitMode;
import io.questdb.cairo.sql.AtomicBooleanCircuitBreaker;
import io.questdb.cairo.sql.Record;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.cairo.sql.RecordMetadata;
import io.questdb.cairo.sql.SqlExecutionCircuitBreaker;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContextImpl;
import io.questdb.griffin.engine.QueryProgress;
import io.questdb.griffin.engine.functions.test.TestLatchedCounterFunctionFactory;
import io.questdb.griffin.engine.join.HashJoinPayloadSource;
import io.questdb.griffin.engine.table.AsyncHashJoinAtom;
import io.questdb.griffin.engine.table.AsyncHashJoinRecordCursorFactory;
import io.questdb.griffin.engine.table.HashJoinBuildFrames;
import io.questdb.griffin.engine.table.HashJoinBuildStage;
import io.questdb.jit.JitUtil;
import io.questdb.mp.WorkerPoolMode;
import io.questdb.std.MemoryTracker;
import io.questdb.std.Misc;
import io.questdb.std.str.StringSink;
import io.questdb.test.AbstractCairoTest;
import io.questdb.test.tools.TestUtils;
import org.jetbrains.annotations.Nullable;
import org.junit.After;
import org.junit.Assert;
import org.junit.Before;
import org.junit.Test;

import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Consumer;

import static io.questdb.test.griffin.ParallelHashJoinTestUtils.*;

/**
 * The parallel hash join's count of its rows, {@code RecordCursor.calculateSize()}, which a negative
 * {@code LIMIT} and {@code count(*)} over the join call: count-only tasks count each frame's joined
 * rows on the workers, the chains of the stages that hand them on count by the lengths that a pass
 * indexes beside their links, once per execution, which leaves the links as they are, and a count
 * that follows some rows first counts what the frames already joined into tuples hold, the rest of a
 * frame left to a continuation included. Every count compares with the rows of the ordinary plan,
 * and the cursor reads the ordinary plan's rows again, in order, after {@code toTop()}.
 */
public class AsyncHashJoinCountTest extends AbstractCairoTest {
    private static final String ATOM = AsyncHashJoinAtom.class.getName();
    // The error of a count whose rows do not fit in a LONG.
    private static final String OVERFLOW = "hash join row count overflow";
    // A LEFT join whose ON residual reads d1 alone, which the build runs over d1's rows: the pairs run
    // no filter, and the stage hands its chains to the consumer, as a stage without a residual does.
    private static final String PUSHED = "SELECT t.v, d1.w FROM t LEFT JOIN d1 ON t.k = d1.k AND d1.w % 2 = 0";
    // Single stages and stacks, each with its rows' shape: unique matches and LEFT misses, which the
    // tuples carry as locators; duplicate keys, NULL keys among them, whose chains the tuples leave
    // to the consumer; residuals and post-join filters, which the workers run per pair, and whose
    // fan-out overflows a task's cap; a residual that the build runs whole, whose chains the tuples
    // leave to the consumer; a JIT compiled probe filter, also over a backward scan of a build whose
    // keys hold one row or several, and under a residual; a backward probe scan; the swapped
    // orientation, which hashes d1 and probes t; two deferred stages, which the consumer walks
    // odometer-style; an enumerated stage ahead of deferred ones; a swapped stack, whose later stage
    // reads its key off the first stage's matches; an INNER join over an empty build; and the swapped
    // orientation under a WHERE conjunct of t and d1's key, which the first stage checks once per
    // probe row and which leaves its chains to the consumer, alone and before a conjunct that stays,
    // which the pairs run.
    private static final String[] SHAPES = {
            "SELECT t.v, u1.w FROM t LEFT JOIN u1 ON t.k = u1.k",
            "SELECT t.v, d1.w FROM t LEFT JOIN d1 ON t.k = d1.k",
            "SELECT t.v, d1.w FROM t LEFT JOIN d1 ON t.k = d1.k AND d1.w > t.v % 9",
            PUSHED,
            "SELECT t.v, d1.w FROM t JOIN d1 ON t.k = d1.k WHERE d1.w + t.v % 5 > 6",
            "SELECT t.v, d1.w FROM t JOIN d1 ON t.k = d1.k WHERE t.v > 7",
            "SELECT t.v, m.w FROM t LEFT JOIN m ON t.k = m.k WHERE t.v > 5 ORDER BY t.ts DESC",
            "SELECT t.v, d1.w FROM t LEFT JOIN d1 ON t.k = d1.k AND d1.w > t.v % 9 WHERE t.v > 3",
            "SELECT t.v, d1.w FROM t LEFT JOIN d1 ON t.k = d1.k ORDER BY t.ts DESC",
            "SELECT d1.w, t.v FROM d1 JOIN t ON d1.k = t.k",
            "SELECT t.v, d1.w, d2.w2 FROM t LEFT JOIN d1 ON t.k = d1.k LEFT JOIN d2 ON t.lk = d2.lk",
            "SELECT t.v, d1.w, d2.w2, d3.w3 FROM t LEFT JOIN d1 ON t.k = d1.k AND d1.w > t.v % 9 JOIN d2 ON t.lk = d2.lk LEFT JOIN d3 ON t.sym = d3.s",
            "SELECT t.v, d1.w, d2.w2 FROM t JOIN d1 ON t.k = d1.k LEFT JOIN d2 ON t.lk = d2.lk WHERE d2.w2 > t.v",
            "SELECT d1.w, t.v, d3.w3 FROM d1 JOIN t ON d1.k = t.k LEFT JOIN d3 ON d1.s = d3.s",
            "SELECT t.v, e.w FROM t JOIN (SELECT * FROM d1 WHERE w < 0) e ON t.k = e.k WHERE t.ts >= '2024'",
            "SELECT d1.w, t.v FROM d1 JOIN t ON d1.k = t.k WHERE (d1.k + 20)::DOUBLE < t.v",
            "SELECT d1.w, t.v FROM d1 JOIN t ON d1.k = t.k WHERE (d1.k + 20)::DOUBLE < t.v AND t.v + d1.w > 0",
    };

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
    public void tearDownCount() {
        TestLatchedCounterFunctionFactory.reset(null);
        sqlExecutionContext.restoreToDefaultPageFrameSizes();
        sqlExecutionContext.setJitMode(SqlJitMode.JIT_MODE_ENABLED);
    }

    @Test
    public void testCountOnlySkipsPayloadReaderPositioningOnUncopiedBuilds() throws Exception {
        // Disable payload copying so every build stays uncopied; count-only stepping on
        // non-enumerated stages must neither touch rowHeap nor position/decode payload readers.
        setProperty(PropertyKey.CAIRO_SQL_PARALLEL_HASH_JOIN_GROUPBY_PAYLOAD_COPY_MIN_PROBE_RATIO, "1000000");
        setProperty(PropertyKey.CAIRO_SQL_PARALLEL_HASH_JOIN_GROUPBY_PAYLOAD_COPY_PARALLEL_MIN_PROBE_RATIO, "1000000");
        assertMemoryLeak(() -> {
            execute("""
                    CREATE TABLE tf AS (
                        SELECT (x % 16)::INT k, (x % 16)::LONG lk, ('s' || (x % 8))::SYMBOL sym, x v,
                            timestamp_sequence('2024-01-01', 60_000_000) ts
                        FROM long_sequence(128)
                    ) TIMESTAMP(ts) PARTITION BY DAY
                    """);
            // Unique Parquet build (1 row per key).
            execute("""
                    CREATE TABLE du AS (
                        SELECT (x - 1)::INT k, (x - 1)::LONG lk, x * 10 w,
                            timestamp_sequence('2024-01-01', 3_600_000_000) ts
                        FROM long_sequence(16)
                    ) TIMESTAMP(ts) PARTITION BY DAY
                    """);
            execute("ALTER TABLE du CONVERT PARTITION TO PARQUET WHERE ts < '2024-01-03'");
            // Non-unique Parquet build (3 rows per key for keys 0..11).
            execute("""
                    CREATE TABLE dm AS (
                        SELECT (x % 12)::INT k, (x % 12)::LONG lk, ('s' || (x % 6))::SYMBOL sym, x * 100 w,
                            timestamp_sequence('2024-01-01', 3_600_000_000) ts
                        FROM long_sequence(36)
                    ) TIMESTAMP(ts) PARTITION BY DAY
                    """);
            execute("ALTER TABLE dm CONVERT PARTITION TO PARQUET WHERE ts < '2024-01-03'");

            sqlExecutionContext.changePageFrameSizes(16, 16);
            sqlExecutionContext.setParallelHashJoinGroupByEnabled(false);

            final String[] queries = {
                    // Unique build, INT key, INNER and LEFT.
                    "SELECT tf.v, du.w FROM tf JOIN du ON tf.k = du.k",
                    "SELECT tf.v, du.w FROM tf LEFT JOIN du ON tf.k = du.k",
                    // Non-unique build, INT key, INNER and LEFT.
                    "SELECT tf.v, dm.w FROM tf JOIN dm ON tf.k = dm.k",
                    "SELECT tf.v, dm.w FROM tf LEFT JOIN dm ON tf.k = dm.k",
                    // Composite staged key (unique and non-unique).
                    "SELECT tf.v, du.w FROM tf JOIN du ON tf.k = du.k AND tf.lk = du.lk",
                    "SELECT tf.v, dm.w FROM tf LEFT JOIN dm ON tf.k = dm.k AND tf.sym = dm.sym",
                    // Multi-stage star (unique + non-unique).
                    "SELECT tf.v, du.w, dm.w w2 FROM tf LEFT JOIN du ON tf.k = du.k JOIN dm ON tf.lk = dm.lk",
            };
            for (String sql : queries) {
                final String countSql = "SELECT count(*) FROM (" + sql + ")";
                final long expectedCount = ordinaryRowCount(sql, sqlExecutionContext);
                try (RecordCursorFactory factory = select(countSql)) {
                    final AsyncHashJoinRecordCursorFactory join = find(factory);
                    Assert.assertNotNull(countSql, join);
                    try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                        Assert.assertTrue(countSql, cursor.hasNext());
                        Assert.assertEquals(countSql, expectedCount, cursor.getRecord().getLong(0));
                        final int workerCount = sqlExecutionContext.getSharedQueryWorkerCount();
                        for (int s = 0, n = join.getSpec().getStageCount(); s < n; s++) {
                            final HashJoinBuildStage stage = join.getAtom().getStage(s);
                            Assert.assertFalse(countSql, stage.isPayloadCopied());
                            for (int slotId = -1; slotId <= workerCount; slotId++) {
                                final HashJoinPayloadSource.Reader reader = stage.getPayloadReader(slotId);
                                Assert.assertNotNull(countSql, reader);
                                Assert.assertEquals(countSql + ", stage " + s + ", slot " + slotId, 0, HashJoinBuildFrames.getRecordBindCount(reader));
                                Assert.assertEquals(countSql + ", stage " + s + ", slot " + slotId, 0, HashJoinBuildFrames.getReaderFrameDecodeCount(reader));
                            }
                        }
                    }
                }
                // Negative LIMIT also runs calculateSize() first and returns exact trailing rows.
                assertParallelHashJoin(sql + " LIMIT -5", sqlExecutionContext);
            }
        });
    }

    @Test
    public void testCalculateSizeSkipsPayloadCopyOnNonEnumeratedStages() throws Exception {
        // Force payload copy whenever a stage is eligible, so any skipped copy proves count-only
        // execution omitted it for non-enumerated stages.
        setProperty(PropertyKey.CAIRO_SQL_PARALLEL_HASH_JOIN_GROUPBY_PAYLOAD_COPY_MIN_PROBE_RATIO, "0");
        setProperty(PropertyKey.CAIRO_SQL_PARALLEL_HASH_JOIN_GROUPBY_PAYLOAD_COPY_PARALLEL_MIN_PROBE_RATIO, "0");
        assertMemoryLeak(() -> {
            createTables();
            sqlExecutionContext.changePageFrameSizes(4, 4);

            // 1. Non-enumerated 3-table star join: calculateSize() skips payload copy on both stages,
            //    while hasNext() copies both; toTop() -> hasNext() after calculateSize() returns exact rows.
            assertCountOnlyPayloadCopy(
                    "SELECT t.v, d1.w, d2.w2 FROM t JOIN d1 ON t.k = d1.k LEFT JOIN d2 ON t.lk = d2.lk",
                    new boolean[]{false, false},
                    new boolean[]{true, true}
            );

            // 2. Mixed enumerated + non-enumerated star join: stage 0 (ON residual) copies,
            //    stages 1 and 2 (non-enumerated) skip copy.
            assertCountOnlyPayloadCopy(
                    "SELECT t.v, d1.w, d2.w2, d3.w3 FROM t LEFT JOIN d1 ON t.k = d1.k AND d1.w > t.v % 9 " +
                            "JOIN d2 ON t.lk = d2.lk LEFT JOIN d3 ON t.sym = d3.s",
                    new boolean[]{true, false, false},
                    new boolean[]{true, true, true}
            );

            // 3. Swapped 3-table star join: stage 0 (swapped left input supplying keys to stage 1)
            //    is enumerated and copies; stage 1 is non-enumerated and skips copy.
            assertCountOnlyPayloadCopy(
                    "SELECT d1.w, t.v, d3.w3 FROM d1 JOIN t ON d1.k = t.k LEFT JOIN d3 ON d1.s = d3.s",
                    new boolean[]{true, false},
                    new boolean[]{true, true}
            );

            // 4. Swapped 2-table join with no filters: stage 0 is non-enumerated and skips copy.
            assertCountOnlyPayloadCopy(
                    "SELECT d1.w, t.v FROM d1 JOIN t ON d1.k = t.k",
                    new boolean[]{false},
                    new boolean[]{true}
            );

            // 5. Pushed build-only ON filter that eliminates the pair residual: stage 0 is
            //    non-enumerated and skips copy.
            assertCountOnlyPayloadCopy(
                    PUSHED,
                    new boolean[]{false},
                    new boolean[]{true}
            );

            // 6. Negative LIMIT over 3-table star join triggers calculateSize() first, skips copy
            //    on non-enumerated stages, and reads the tail accurately after toTop(); positive
            //    LIMIT bounds the probe rows passed to maybeCopyPayload().
            final String negLimitSql = "SELECT t.v, d1.w, d2.w2 FROM t JOIN d1 ON t.k = d1.k LEFT JOIN d2 ON t.lk = d2.lk LIMIT -5";
            final String expectedNegLimit = ordinaryRows(negLimitSql, sqlExecutionContext);
            try (RecordCursorFactory factory = select(negLimitSql)) {
                final AsyncHashJoinRecordCursorFactory join = find(factory);
                Assert.assertNotNull(negLimitSql, join);
                try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                    Assert.assertEquals(negLimitSql, expectedNegLimit, printRows(cursor, factory.getMetadata(), Integer.MAX_VALUE));
                    Assert.assertFalse(negLimitSql + " stage 0 copied", join.getAtom().getStage(0).isPayloadCopied());
                    Assert.assertFalse(negLimitSql + " stage 1 copied", join.getAtom().getStage(1).isPayloadCopied());
                }
            }
            final String posLimitSql = "SELECT t.v, d1.w, d2.w2 FROM t JOIN d1 ON t.k = d1.k LEFT JOIN d2 ON t.lk = d2.lk LIMIT 5";
            final String expectedPosLimit = ordinaryRows(posLimitSql, sqlExecutionContext);
            try (RecordCursorFactory factory = select(posLimitSql)) {
                final AsyncHashJoinRecordCursorFactory join = find(factory);
                Assert.assertNotNull(posLimitSql, join);
                try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                    Assert.assertEquals(posLimitSql, expectedPosLimit, printRows(cursor, factory.getMetadata(), Integer.MAX_VALUE));
                }
            }

            // 7. Swapped 2-table join whose WHERE moves whole into its first stage, which checks it
            //    once per row of t and hands the row's chain on: stage 0 is non-enumerated and skips
            //    copy.
            assertCountOnlyPayloadCopy(
                    "SELECT d1.w, t.v FROM d1 JOIN t ON d1.k = t.k WHERE d1.k::DOUBLE < t.v",
                    new boolean[]{false},
                    new boolean[]{true}
            );

            // 8. The same with a conjunct that stays, which runs over each pair: stage 0 is
            //    enumerated and copies.
            assertCountOnlyPayloadCopy(
                    "SELECT d1.w, t.v FROM d1 JOIN t ON d1.k = t.k WHERE d1.k::DOUBLE < t.v AND t.v + d1.w > 0",
                    new boolean[]{true},
                    new boolean[]{true}
            );
        });
    }

    @Test
    public void testCalculateSizeParquetStarJoinUnderTightMemoryLimit() throws Exception {
        // Wide fixed-size Parquet build tables: each stage holds 16 LONG payload columns (128 B/row)
        // over 1_200 rows (~150 KiB/stage, ~300 KiB across 2 stages if copied). Under a tight
        // per-query memory limit, SELECT count(*) skips copying non-enumerated payloads and succeeds
        // cleanly with zero leaked memory on both FIBER_HOST and LEGACY pools.
        setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_ROW_GROUP_SIZE, 300);
        setProperty(PropertyKey.CAIRO_SQL_PARALLEL_HASH_JOIN_GROUPBY_PAYLOAD_COPY_MIN_PROBE_RATIO, "0");
        setProperty(PropertyKey.CAIRO_SQL_PARALLEL_HASH_JOIN_GROUPBY_PAYLOAD_COPY_PARALLEL_MIN_PROBE_RATIO, "0");
        for (WorkerPoolMode mode : new WorkerPoolMode[]{WorkerPoolMode.FIBER_HOST, WorkerPoolMode.LEGACY}) {
            assertMemoryLeak(() -> executeOnWorkers(mode, 4, null, configuration, LOG, (db, context) -> {
                context.setParallelHashJoinEnabled(true);
                context.changePageFrameSizes(300, 300);
                db.execute("DROP TABLE IF EXISTS f_cnt", context);
                db.execute("DROP TABLE IF EXISTS d1_cnt", context);
                db.execute("DROP TABLE IF EXISTS d2_cnt", context);
                db.execute("CREATE TABLE f_cnt AS (" +
                        "SELECT x id, (x % 1_200 + 1)::INT k1, (x % 1_200 + 1)::INT k2, " +
                        "timestamp_sequence('2024-01-01', 60_000_000) ts FROM long_sequence(2_400)) TIMESTAMP(ts) PARTITION BY DAY", context);
                for (String d : new String[]{"d1_cnt", "d2_cnt"}) {
                    db.execute("CREATE TABLE " + d + " AS (" +
                            "SELECT x::INT k, x c0, x c1, x c2, x c3, x c4, x c5, x c6, x c7, " +
                            "x c8, x c9, x c10, x c11, x c12, x c13, x c14, x c15, " +
                            "timestamp_sequence('2024-01-01', 72_000_000) dts FROM long_sequence(1_201)) TIMESTAMP(dts) PARTITION BY DAY", context);
                    db.execute("ALTER TABLE " + d + " CONVERT PARTITION TO PARQUET WHERE dts < '2024-01-02'", context);
                }

                final String countSql = "SELECT count(*) FROM (" +
                        "SELECT f_cnt.id, d1_cnt.c0 a0, d1_cnt.c1 a1, d1_cnt.c2 a2, d1_cnt.c3 a3, " +
                        "d1_cnt.c4 a4, d1_cnt.c5 a5, d1_cnt.c6 a6, d1_cnt.c7 a7, d1_cnt.c8 a8, d1_cnt.c9 a9, " +
                        "d1_cnt.c10 a10, d1_cnt.c11 a11, d1_cnt.c12 a12, d1_cnt.c13 a13, d1_cnt.c14 a14, d1_cnt.c15 a15, " +
                        "d2_cnt.c0 b0, d2_cnt.c1 b1, d2_cnt.c2 b2, d2_cnt.c3 b3, d2_cnt.c4 b4, d2_cnt.c5 b5, " +
                        "d2_cnt.c6 b6, d2_cnt.c7 b7, d2_cnt.c8 b8, d2_cnt.c9 b9, d2_cnt.c10 b10, d2_cnt.c11 b11, " +
                        "d2_cnt.c12 b12, d2_cnt.c13 b13, d2_cnt.c14 b14, d2_cnt.c15 b15 " +
                        "FROM f_cnt JOIN d1_cnt ON f_cnt.k1 = d1_cnt.k JOIN d2_cnt ON f_cnt.k2 = d2_cnt.k)";
                final long expectedCount = 2_400;

                setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 320 * 1024);
                try (RecordCursorFactory factory = db.select(countSql, context)) {
                    final AsyncHashJoinRecordCursorFactory join = find(factory);
                    Assert.assertNotNull(mode + ": " + countSql, join);
                    final MemoryTracker tracker;
                    try (RecordCursor cursor = factory.getCursor(context)) {
                        tracker = context.getMemoryTracker();
                        Assert.assertNotNull(tracker);
                        Assert.assertTrue(cursor.hasNext());
                        Assert.assertEquals(mode + ": count", expectedCount, cursor.getRecord().getLong(0));
                        Assert.assertFalse(cursor.hasNext());
                        for (int k = 0; k < 2; k++) {
                            final HashJoinBuildStage stage = join.getAtom().getStage(k);
                            Assert.assertFalse(mode + ": stage " + k + " must not copy payload", stage.isPayloadCopied());
                            Assert.assertEquals(mode + ": stage " + k + " copy size", 0, stage.getPayloadCopySize());
                        }
                    }
                    Assert.assertEquals(mode + ": leaked memory", 0, tracker.getUsed());
                } finally {
                    setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 0);
                }
            }));
        }
    }

    private static void assertCountOnlyPayloadCopy(
            String sql,
            boolean[] expectedCopiedOnCount,
            boolean[] expectedCopiedOnRead
    ) throws SqlException {
        final String expected = ordinaryRows(sql, sqlExecutionContext);
        final long expectedRowCount = lineCount(expected);
        try (RecordCursorFactory factory = select(sql)) {
            final AsyncHashJoinRecordCursorFactory join = find(factory);
            Assert.assertNotNull(sql, join);
            final RecordMetadata metadata = factory.getMetadata();

            // Path A: calculateSize() from unbuilt cursor skips copy on non-enumerated stages,
            // and subsequent toTop() -> hasNext() still produces exact rows in order.
            try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                final RecordCursor.Counter counter = new RecordCursor.Counter();
                cursor.calculateSize(sqlExecutionContext.getCircuitBreaker(), counter);
                Assert.assertEquals(sql, expectedRowCount, counter.get());
                for (int k = 0; k < expectedCopiedOnCount.length; k++) {
                    final HashJoinBuildStage stage = join.getAtom().getStage(k);
                    Assert.assertEquals(sql + " count stage " + k, expectedCopiedOnCount[k], stage.isPayloadCopied());
                    Assert.assertEquals(sql + " count stage " + k + " copySize>0", expectedCopiedOnCount[k], stage.getPayloadCopySize() > 0);
                }
                cursor.toTop();
                Assert.assertEquals(sql + " toTop after count", expected, printRows(cursor, metadata, Integer.MAX_VALUE));
            }

            // Path B: hasNext() from unbuilt cursor copies every eligible stage as usual.
            try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                Assert.assertEquals(sql + " read", expected, printRows(cursor, metadata, Integer.MAX_VALUE));
                for (int k = 0; k < expectedCopiedOnRead.length; k++) {
                    final HashJoinBuildStage stage = join.getAtom().getStage(k);
                    Assert.assertEquals(sql + " read stage " + k, expectedCopiedOnRead[k], stage.isPayloadCopied());
                }
            }
        }
    }

    @Test
    public void testCalculateSizeAfterEveryRow() throws Exception {
        // A window of three frames, so that the frames past it count on count-only tasks, and a cap
        // of one tuple per probe row, so that a frame whose pairs outnumber its rows goes on in a
        // continuation.
        setProperty(PropertyKey.CAIRO_SQL_PARALLEL_FILTER_DISPATCH_LIMIT, 3);
        setProperty(PropertyKey.CAIRO_SQL_PARALLEL_HASH_JOIN_TASK_OUTPUT_MAX_ROWS, 1);
        assertMemoryLeak(() -> {
            createTables();
            sqlExecutionContext.changePageFrameSizes(4, 4);
            for (String sql : SHAPES) {
                final int[] counts = assertCountAfterEveryRow(sql);
                if (sql.contains("w < 0")) {
                    // An INNER join over an empty build dispatches no task.
                    Assert.assertArrayEquals(sql, new int[]{0, 0, 0}, counts);
                    continue;
                }
                // Count-only tasks counted the frames past the window, and the count met frames whose
                // tasks joined them into tuples before it began.
                Assert.assertTrue(sql, counts[0] > 0);
                Assert.assertTrue(sql, counts[1] > 0);
                // Every shape that walks its pairs on the workers, with more pairs than rows, leaves
                // continuations, which some counts met before they were joined; a stage whose build
                // ran its whole residual walks none, and neither does a swapped stage whose WHERE
                // conjunct of the probe row alone it checks once per probe row.
                final boolean isEnumerated = !sql.equals(PUSHED)
                        && (sql.contains("%") || sql.contains("d2.w2 > t.v") || sql.contains("d3 ON d1.s") || sql.contains("t.v + d1.w"));
                Assert.assertEquals(sql, isEnumerated, counts[2] > 0);
            }
        });
    }

    @Test
    public void testCalculateSizeAfterEveryRowInOneWindow() throws Exception {
        // The default window takes every frame in the first dispatch, so a count that follows a row
        // meets tuple-carrying tasks alone.
        assertMemoryLeak(() -> {
            createTables();
            sqlExecutionContext.changePageFrameSizes(4, 4);
            for (String sql : SHAPES) {
                assertCountAfterEveryRow(sql);
            }
        });
    }

    @Test
    public void testCalculateSizeOnSharedStepperTemplate() throws Exception {
        setProperty(PropertyKey.CAIRO_SQL_PARALLEL_FILTER_DISPATCH_LIMIT, 3);
        setProperty(PropertyKey.CAIRO_SQL_PARALLEL_HASH_JOIN_TASK_OUTPUT_MAX_ROWS, 1);
        assertMemoryLeak(() -> {
            // A JVM that cannot define hidden classes hands every stage the shared stepper template,
            // whose count runs here.
            useSteppers(false);
            try {
                createTables();
                sqlExecutionContext.changePageFrameSizes(4, 4);
                for (String sql : SHAPES) {
                    try (RecordCursorFactory factory = select(sql)) {
                        Assert.assertFalse(sql, find(factory).getStepperClass(0).isHidden());
                    }
                    assertCountAfterEveryRow(sql);
                }
                // A count from the top indexes the chain lengths of the deferred stage's build before it
                // dispatches its first count-only task, over every row of a frame or over the rows that
                // its probe filter kept, and a cancellation there stops the count before any task.
                for (String sql : new String[]{
                        "SELECT t.v, d1.w FROM t LEFT JOIN d1 ON t.k = d1.k",
                        "SELECT t.v, d1.w FROM t LEFT JOIN d1 ON t.k = d1.k WHERE t.v > 2",
                }) {
                    assertCancelledInsideIndexPass(sql, 0);
                }
            } finally {
                restoreSteppers();
            }
        });
    }

    @Test
    public void testCancellationAfterChainLengthIndexPassInCountOnlyTasks() throws Exception {
        // A window of three frames for the reads, which a count from the top dispatches its count-only
        // tasks past.
        setProperty(PropertyKey.CAIRO_SQL_PARALLEL_FILTER_DISPATCH_LIMIT, 3);
        assertMemoryLeak(() -> {
            createTables();
            sqlExecutionContext.changePageFrameSizes(6, 6);
            // From the top, the count indexes d1's chain lengths, the count-only tasks of t's frames read
            // each key's chain length off the index, and the consumer checks the breaker after each frame
            // it collects: a cancellation there, after the pass, stops the count. Each of t's ten hourly
            // partitions of six rows makes one frame.
            final String sql = "SELECT t.v, d1.w FROM t LEFT JOIN d1 ON t.k = d1.k";
            // The rows of t's first frame.
            final long firstFrameRows = ordinaryRowCount(sql + " WHERE t.v <= 6", sqlExecutionContext);
            for (boolean isCopy : new boolean[]{false, true}) {
                // The factories that compile from here on run the stages' hidden copies from their first
                // task, or, as on a JVM that cannot define hidden classes, the shared template.
                useSteppers(isCopy);
                try {
                    assertCancelledAfterIndexPass(sql, 0, 1, firstFrameRows, join -> {
                        Assert.assertEquals(sql, isCopy, join.getStepperClass(0).isHidden());
                        // In completion-tracked mode, nextReduced() steals frame 0 and returns it
                        // without gang-stealing frames 1..9; the check after frame 0 cancels, so
                        // only frame 0's count-only task ran on the expected stepper.
                        Assert.assertEquals(sql, 10, join.getProbeFrameCount());
                        Assert.assertEquals(sql, 1, join.getCountOnlyFrameCount());
                        Assert.assertEquals(sql, 0, join.getCountedTupleFrameCount());
                        final AsyncHashJoinAtom atom = join.getAtom();
                        Assert.assertEquals(sql, isCopy ? 0 : 1, atom.getStepperRunCount(AsyncHashJoinAtom.STEPPER_RUN_COUNT_TASK, false));
                        Assert.assertEquals(sql, isCopy ? 1 : 0, atom.getStepperRunCount(AsyncHashJoinAtom.STEPPER_RUN_COUNT_TASK, true));
                    });
                } finally {
                    restoreSteppers();
                }
            }
        });
    }

    @Test
    public void testCancellationAfterChainLengthIndexPassInTupleFrameCount() throws Exception {
        // A window of three frames: after the first row, the count meets the frame that the cursor
        // holds and the two after it, whose tasks the first row dispatched to join them into tuples.
        setProperty(PropertyKey.CAIRO_SQL_PARALLEL_FILTER_DISPATCH_LIMIT, 3);
        assertMemoryLeak(() -> {
            createTables();
            sqlExecutionContext.changePageFrameSizes(6, 6);
            // The count indexes m's and d2's chain lengths, reads the length of each chain that the
            // current tuple and the tuples of the frames it collects carry off the index, and checks the
            // breaker after each frame it collects: a cancellation there, after the pass, stops the
            // count. Each of t's ten hourly partitions of six rows makes one frame.
            final String sql = "SELECT t.v, m.w, d2.w2 FROM t JOIN m ON t.k = m.k JOIN d2 ON t.lk = d2.lk";
            // The rows of t's first two frames, less the one read.
            final long countedRows = ordinaryRowCount(sql + " WHERE t.v <= 12", sqlExecutionContext) - 1;
            assertCancelledAfterIndexPass(sql, 1, 2, countedRows, join -> {
                // The count added the rest of the frame that the cursor held and the rows of the next
                // frame, whose task joined it into tuples, before its check met the cancellation.
                Assert.assertEquals(sql, 10, join.getProbeFrameCount());
                Assert.assertEquals(sql, 2, join.getCountedTupleFrameCount());
                Assert.assertEquals(sql, 0, join.getCountOnlyFrameCount());
            });
        });
    }

    @Test
    public void testCancellationInsideChainLengthIndexPass() throws Exception {
        // After the first row, the count indexes the chain lengths of the deferred stages' builds
        // before it counts the chains that the tuples left to the consumer, and checks the breaker
        // once per MiB of build rows there: a cancellation stops the count inside the pass.
        assertMemoryLeak(() -> {
            createTables();
            sqlExecutionContext.changePageFrameSizes(4, 4);
            for (String sql : new String[]{
                    // The tuples after the first one carry chains of m's duplicate keys.
                    "SELECT t.v, m.w FROM t LEFT JOIN m ON t.k = m.k",
                    // The first row's tuple carries two chains, whose builds the pass indexes in turn.
                    "SELECT t.v, m.w, d2.w2 FROM t JOIN m ON t.k = m.k JOIN d2 ON t.lk = d2.lk",
            }) {
                assertCancelledInsideIndexPass(sql, 1);
            }
            // A stage whose build ran its whole ON residual hands its chains on, so a count indexes
            // the chain lengths of d1's rows that the residual kept, from the top and after a row.
            assertCancelledInsideIndexPass(PUSHED, 0);
            assertCancelledInsideIndexPass(PUSHED, 1);
        });
    }

    @Test
    public void testCancellationInsideCount() throws Exception {
        // Frames of eight rows, whose tasks check the breaker every eight pairs, and a cap of one
        // tuple per probe row, which leaves the rest of a frame with more pairs than rows to a
        // continuation.
        setProperty(PropertyKey.CAIRO_SQL_PARALLEL_HASH_JOIN_TASK_OUTPUT_MAX_ROWS, 1);
        setProperty(PropertyKey.CAIRO_SQL_PARALLEL_FILTER_DISPATCH_LIMIT, 1);
        assertMemoryLeak(() -> {
            createTables();
            sqlExecutionContext.changePageFrameSizes(8, 8);
            // The residual, and the post-join filter under a probe filter, read both inputs, so the
            // operator runs them for each pair on the workers, and their first operand counts the pairs.
            for (String sql : new String[]{
                    "SELECT t.v, d1.w FROM t LEFT JOIN d1 ON t.k = d1.k AND (test_latched_counter() OR d1.w = t.v)",
                    "SELECT t.v, d1.w FROM t JOIN d1 ON t.k = d1.k WHERE t.v > 0 AND (test_latched_counter() OR d1.w = t.v)",
            }) {
                assertCancellationInsideCount(sql);
            }
        });
    }

    @Test
    public void testCountAfterRowsAndToTopReadOneIndex() throws Exception {
        assertMemoryLeak(() -> {
            createTables();
            sqlExecutionContext.changePageFrameSizes(4, 4);
            // t's first frame joins into 7 rows, its second into 4 more: the 1st and the 9th rows lie in
            // each.
            final String sql = "SELECT t.v, m.w FROM t JOIN m ON t.k = m.k";
            final String expected = ordinaryRows(sql, sqlExecutionContext);
            final int rowCount = lineCount(expected);
            try (RecordCursorFactory factory = select(sql)) {
                final AsyncHashJoinRecordCursorFactory join = find(factory);
                Assert.assertNotNull(join);
                final HashJoinBuildStage stage = join.getAtom().getStage(0);
                final RecordMetadata metadata = factory.getMetadata();
                for (int prefix : new int[]{1, 9}) {
                    final long passes = stage.getChainLengthIndexCount();
                    final MemoryTracker tracker;
                    try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                        tracker = sqlExecutionContext.getMemoryTracker();
                        Assert.assertNotNull(tracker);
                        Assert.assertTrue(expected.startsWith(printRows(cursor, metadata, prefix)));
                        final RecordCursor.Counter counter = new RecordCursor.Counter();
                        cursor.calculateSize(sqlExecutionContext.getCircuitBreaker(), counter);
                        Assert.assertEquals(rowCount - prefix, counter.get());
                        // Back at the top, the count finds the index of the count before it.
                        cursor.toTop();
                        counter.clear();
                        cursor.calculateSize(sqlExecutionContext.getCircuitBreaker(), counter);
                        Assert.assertEquals(rowCount, counter.get());
                        cursor.toTop();
                        Assert.assertEquals(expected, printRows(cursor, metadata, Integer.MAX_VALUE));
                    }
                    Assert.assertEquals(passes + 1, stage.getChainLengthIndexCount());
                    // The execution's close freed the index with the build.
                    Assert.assertEquals(0, tracker.getUsed());
                }
            }
            // A cached factory over a build table that changed: a read indexes nothing, and a count
            // indexes the new build once.
            execute("CREATE TABLE m2 AS (SELECT * FROM m)");
            final String changing = "SELECT t.v, m2.w FROM t JOIN m2 ON t.k = m2.k";
            try (RecordCursorFactory factory = select(changing)) {
                final AsyncHashJoinRecordCursorFactory join = find(factory);
                Assert.assertNotNull(join);
                final HashJoinBuildStage stage = join.getAtom().getStage(0);
                for (int round = 0; round < 2; round++) {
                    if (round == 1) {
                        // Keys 0 to 2, of four rows each.
                        execute("TRUNCATE TABLE m2");
                        execute("INSERT INTO m2 SELECT (x % 3)::INT, x FROM long_sequence(12)");
                    }
                    final long passes = stage.getChainLengthIndexCount();
                    Assert.assertEquals(changing, ordinary(changing, sqlExecutionContext), result(factory, sqlExecutionContext));
                    Assert.assertEquals(passes, stage.getChainLengthIndexCount());
                    try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                        final RecordCursor.Counter counter = new RecordCursor.Counter();
                        cursor.calculateSize(sqlExecutionContext.getCircuitBreaker(), counter);
                        Assert.assertEquals(changing, ordinaryRowCount(changing, sqlExecutionContext), counter.get());
                    }
                    Assert.assertEquals(passes + 1, stage.getChainLengthIndexCount());
                }
            }
        });
    }

    @Test
    public void testCountIndexesChainsByDataShape() throws Exception {
        assertMemoryLeak(() -> {
            createTables();
            // d22 holds two rows per key, the shortest chain; dn's key column is NULL throughout, one
            // chain of every row, which t's NULL keys meet; te holds no row.
            execute("CREATE TABLE d22 AS (SELECT (x % 5)::INT k, x w FROM long_sequence(10))");
            execute("CREATE TABLE dn AS (SELECT NULL::INT k, x w FROM long_sequence(9))");
            execute("CREATE TABLE te (k INT, v LONG, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY HOUR");
            sqlExecutionContext.changePageFrameSizes(4, 4);
            // An INNER join over an empty build dispatches no task, and an empty probe has no frame:
            // their counts index nothing. Nor do the counts over builds of one row per key: an empty
            // LEFT build, a build of one row, and a stack of builds of one row per key.
            assertCountIndexes("SELECT t.v, e.w FROM t JOIN (SELECT * FROM d1 WHERE w < 0) e ON t.k = e.k WHERE t.ts >= '2024'", 0, null);
            assertCountIndexes("SELECT te.v, d1.w FROM te LEFT JOIN d1 ON te.k = d1.k", 0, null);
            assertCountIndexes("SELECT t.v, e.w FROM t LEFT JOIN (SELECT * FROM d1 WHERE w < 0) e ON t.k = e.k", 0, null);
            assertCountIndexes("SELECT t.v, e.w FROM t JOIN (SELECT * FROM d1 WHERE w = 1) e ON t.k = e.k WHERE t.ts >= '2024'", 0, null);
            assertCountIndexes("SELECT t.v, u1.w, d3.w3 FROM t LEFT JOIN u1 ON t.k = u1.k LEFT JOIN d3 ON t.sym = d3.s", 0, null);
            assertCountIndexes("SELECT t.v, d22.w FROM t JOIN d22 ON t.k = d22.k", 1, null);
            assertCountIndexes("SELECT t.v, dn.w FROM t JOIN dn ON t.k = dn.k", 1, null);
            // The rows of d1 that a residual which the build runs whole keeps repeat keys 0, 4 and
            // NULL; a residual that keeps one row per key leaves nothing to index.
            assertCountIndexes(PUSHED, 1, null);
            assertCountIndexes("SELECT t.v, d1.w FROM t LEFT JOIN d1 ON t.k = d1.k AND d1.w > 15", 0, null);
            // The server's default page frame sizes.
            sqlExecutionContext.restoreToDefaultPageFrameSizes();
            assertCountIndexes("SELECT t.v, m.w, d2.w2 FROM t JOIN m ON t.k = m.k JOIN d2 ON t.lk = d2.lk", 2, null);
        });
    }

    @Test
    public void testCountIndexesChainsInEveryBuildMode() throws Exception {
        assertMemoryLeak(() -> {
            createTables();
            // m's rows under a designated timestamp: mp in Parquet partitions, but for a last row in the
            // active one, and mw in a WAL table. A sub-query's ORDER BY sorts its rows, so no SQL builds
            // over a backward scan; HashJoinChainLengthIndexTest indexes such a build.
            execute("CREATE TABLE mt AS (SELECT k, w, timestamp_sequence('2024-01-01', 3_600_000_000) ts FROM m) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE mp AS (SELECT * FROM mt) TIMESTAMP(ts) PARTITION BY DAY");
            execute("INSERT INTO mp VALUES (99, 99, '2030-01-01')");
            execute("ALTER TABLE mp CONVERT PARTITION TO PARQUET WHERE ts < '2030-01-01'");
            execute("CREATE TABLE mw (k INT, w LONG, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("INSERT INTO mw SELECT * FROM mt");
            drainWalQueue();
            sqlExecutionContext.changePageFrameSizes(4, 4);
            // A lone small stage, which the owner builds.
            assertCountIndexes("SELECT t.v, m.w FROM t JOIN m ON t.k = m.k", 1, join -> Assert.assertFalse(join.getAtom().getStage(0).isBuiltInRounds()));
            assertCountIndexes("SELECT t.v, mp.w FROM t JOIN mp ON t.k = mp.k", 1, null);
            assertCountIndexes("SELECT t.v, mw.w FROM t JOIN mw ON t.k = mw.k", 1, null);
            // Swapped, the first stage hashes d1: alone, it hands its chains on; ahead of a later
            // stage, it walks its matches, and the later stage hands its chains on.
            assertCountIndexes("SELECT d1.w, t.v FROM d1 JOIN t ON d1.k = t.k", 1, join -> Assert.assertTrue(join.getAtom().isSwapped()));
            assertCountIndexes("SELECT d1.w, t.v, m.w mw FROM d1 JOIN t ON d1.k = t.k JOIN m ON d1.k = m.k", 1,
                    join -> Assert.assertTrue(join.getAtom().isSwapped()));
            // A lone stage built in rounds, of many partitions: over the frames' regions of the heap when
            // its frames keep every row, and over chunks when a filter thins them.
            setProperty(PropertyKey.CAIRO_SQL_PARALLEL_HASH_JOIN_GROUPBY_BUILD_PARALLEL_MIN_ROWS, 0);
            setProperty(PropertyKey.CAIRO_SQL_PARALLEL_HASH_JOIN_GROUPBY_BUILD_ROWS_PER_PARTITION, 2);
            for (boolean isFiltered : new boolean[]{false, true}) {
                final String sql = isFiltered
                        ? "SELECT t.v, e.w FROM t JOIN (SELECT * FROM d1 WHERE w > 2) e ON t.k = e.k WHERE t.ts >= '2024'"
                        : "SELECT t.v, d1.w FROM t JOIN d1 ON t.k = d1.k";
                assertCountIndexes(sql, 1, join -> {
                    final HashJoinBuildStage stage = join.getAtom().getStage(0);
                    Assert.assertTrue(sql, stage.isBuiltInRounds());
                    Assert.assertTrue(sql, stage.isBuildPartitioned());
                    Assert.assertEquals(sql, !isFiltered, stage.hasBuildFrameRegions());
                });
            }
        });
    }

    @Test
    public void testCountIndexesChainsInSqlContexts() throws Exception {
        assertMemoryLeak(() -> {
            createTables();
            sqlExecutionContext.changePageFrameSizes(4, 4);
            final String stack = "SELECT t.v, m.w, d2.w2 FROM t JOIN m ON t.k = m.k JOIN d2 ON t.lk = d2.lk";
            // count(*) over a CTE and over a sub-query of the stack: one pass per stage.
            assertResultIndexes("WITH j AS (" + stack + ") SELECT count(*) FROM j", 2);
            assertResultIndexes("SELECT count(*) FROM (" + stack + ")", 2);
            // UNION ALL of two stacks under count(*): each stack's stages.
            assertResultIndexes("SELECT count(*) FROM (" + stack + " UNION ALL SELECT t.v, d1.w, d2.w2 FROM t JOIN d1 ON t.k = d1.k JOIN d2 ON t.lk = d2.lk)", 4);
            // A window function over the join, whose cursor hands the count of a negative LIMIT to the
            // join.
            assertResultIndexes("SELECT t.v, m.w, row_number() OVER () rn FROM t JOIN m ON t.k = m.k LIMIT -5", 1);
            // A probe filter with a bind variable, which each execution binds anew.
            final String bound = "SELECT count(*) FROM (" + stack + " WHERE t.v > :lo)";
            for (long lo : new long[]{10, 30}) {
                sqlExecutionContext.getBindVariableService().clear();
                sqlExecutionContext.getBindVariableService().setLong("lo", lo);
                assertResultIndexes(bound, 2);
            }
            // A WHERE over the build alone, with a bind variable, under a negative LIMIT: the build
            // filters m's rows, which still repeat keys 1 and 3, and the stage hands its chains on.
            final String buildFiltered = "SELECT t.v, m.w FROM t JOIN m ON t.k = m.k WHERE m.w > :lo AND t.ts >= '2024' LIMIT -5";
            for (long lo : new long[]{1, 4}) {
                sqlExecutionContext.getBindVariableService().clear();
                sqlExecutionContext.getBindVariableService().setLong("lo", lo);
                assertQuery(buildFiltered).noLeakCheck().assertsPlanContaining(JitUtil.isJitSupported() ? "buildJitFilter: :lo::long<w" : "buildFilter: :lo::long<w");
                assertResultIndexes(buildFiltered, 1);
            }
        });
    }

    @Test
    public void testCountIndexesChainsOfEveryKeyLayout() throws Exception {
        // A window of three frames, so that a count meets count-only tasks and tuple-carrying ones.
        setProperty(PropertyKey.CAIRO_SQL_PARALLEL_FILTER_DISPATCH_LIMIT, 3);
        assertMemoryLeak(() -> {
            createTables();
            // fk and dk repeat VARCHAR, TIMESTAMP and composite keys, NULL keys among them.
            execute("""
                    CREATE TABLE fk AS (
                        SELECT
                            CASE WHEN x % 11 = 0 THEN NULL ELSE ('v' || (x % 7))::VARCHAR END vk,
                            CASE WHEN x % 13 = 0 THEN NULL ELSE dateadd('s', (x % 6)::INT, '2024-01-01'::TIMESTAMP) END tk,
                            (x % 7)::INT k,
                            (x % 3)::LONG lk,
                            x v,
                            timestamp_sequence('2024-01-01', 600_000_000) ts
                        FROM long_sequence(60)
                    ) TIMESTAMP(ts) PARTITION BY HOUR
                    """);
            execute("""
                    CREATE TABLE dk AS (
                        SELECT
                            CASE WHEN x % 6 = 0 THEN NULL ELSE ('v' || (x % 5))::VARCHAR END vk,
                            CASE WHEN x % 7 = 0 THEN NULL ELSE dateadd('s', (x % 4)::INT, '2024-01-01'::TIMESTAMP) END tk,
                            (x % 5)::INT k,
                            (x % 3)::LONG lk,
                            x w
                        FROM long_sequence(20)
                    )
                    """);
            sqlExecutionContext.changePageFrameSizes(4, 4);
            // count(*) over a single join takes the fused GROUP BY while it is on.
            sqlExecutionContext.setParallelHashJoinGroupByEnabled(false);
            for (String sql : new String[]{
                    // A SYMBOL key, which translates into the build's INT keys; d1's symbols repeat.
                    "SELECT t.v, d1.w FROM t JOIN d1 ON t.sym = d1.s",
                    // Staged LONG, VARCHAR, TIMESTAMP and composite keys.
                    "SELECT t.v, d2.w2 FROM t JOIN d2 ON t.lk = d2.lk",
                    "SELECT fk.v, dk.w FROM fk JOIN dk ON fk.vk = dk.vk",
                    "SELECT fk.v, dk.w FROM fk JOIN dk ON fk.tk = dk.tk",
                    "SELECT fk.v, dk.w FROM fk JOIN dk ON fk.k = dk.k AND fk.lk = dk.lk",
            }) {
                assertCountAfterEveryRowIndexes(sql, 1);
                assertCountStarIndexes(sql, 1);
            }
            final String stack = "SELECT fk.v, a.w aw, b.w bw FROM fk JOIN dk a ON fk.vk = a.vk JOIN dk b ON fk.tk = b.tk";
            assertCountAfterEveryRowIndexes(stack, 2);
            assertCountStarIndexes(stack, 2);
        });
    }

    @Test
    public void testCountOnlyTasksUnderJitProbeFilter() throws Exception {
        assertMemoryLeak(() -> {
            createTables();
            // Frames of 1_000 rows, of which the probe filter keeps all but a few: each count-only task
            // keeps far more rows than the 32 that a task's row list starts with, so a compiled filter
            // that wrote into a list it did not size would overrun it.
            execute("""
                    CREATE TABLE tj AS (
                        SELECT CASE WHEN x % 11 = 0 THEN NULL ELSE (x % 7)::INT END k, (x % 6)::LONG lk, x v,
                            timestamp_sequence('2024-01-01', 10_000_000) ts
                        FROM long_sequence(3_000)
                    ) TIMESTAMP(ts) PARTITION BY DAY
                    """);
            sqlExecutionContext.changePageFrameSizes(1_000, 1_000);
            sqlExecutionContext.setParallelHashJoinGroupByEnabled(false);
            final String[] queries = {
                    "SELECT tj.v, d1.w FROM tj LEFT JOIN d1 ON tj.k = d1.k WHERE tj.v > 5",
                    "SELECT tj.v, d1.w, d2.w2 FROM tj JOIN d1 ON tj.k = d1.k LEFT JOIN d2 ON tj.lk = d2.lk WHERE tj.v > 5",
            };
            for (int jitMode : new int[]{SqlJitMode.JIT_MODE_ENABLED, SqlJitMode.JIT_MODE_DISABLED}) {
                sqlExecutionContext.setJitMode(jitMode);
                final boolean isCompiled = jitMode == SqlJitMode.JIT_MODE_ENABLED && JitUtil.isJitSupported();
                for (String sql : queries) {
                    final String plan = assertCountStar(sql);
                    Assert.assertEquals(plan, isCompiled, plan.contains("Async JIT Hash Join"));
                    TestUtils.assertContains(plan, "filter: 5<v");
                    // A count from the first row and from the middle of the second frame.
                    final long rowCount = ordinaryRowCount(sql, sqlExecutionContext);
                    try (RecordCursorFactory factory = select(sql)) {
                        final AsyncHashJoinRecordCursorFactory join = find(factory);
                        Assert.assertNotNull(join);
                        for (long prefix : new long[]{0, rowCount / 2}) {
                            try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                                for (long i = 0; i < prefix; i++) {
                                    Assert.assertTrue(cursor.hasNext());
                                }
                                final RecordCursor.Counter counter = new RecordCursor.Counter();
                                cursor.calculateSize(sqlExecutionContext.getCircuitBreaker(), counter);
                                Assert.assertEquals(sql, rowCount - prefix, counter.get());
                                Assert.assertEquals(3, join.getProbeFrameCount());
                                if (prefix == 0) {
                                    Assert.assertEquals(sql, 3, join.getCountOnlyFrameCount());
                                }
                            }
                        }
                    }
                }
            }
        });
    }

    @Test
    public void testCountStarAndNegativeLimitOverStagesAndStacks() throws Exception {
        // A window of two frames, and a cap that continues the frames whose pairs outnumber their rows.
        setProperty(PropertyKey.CAIRO_SQL_PARALLEL_FILTER_DISPATCH_LIMIT, 2);
        setProperty(PropertyKey.CAIRO_SQL_PARALLEL_HASH_JOIN_TASK_OUTPUT_MAX_ROWS, 1);
        assertMemoryLeak(() -> {
            createTables();
            sqlExecutionContext.changePageFrameSizes(4, 4);
            for (String sql : SHAPES) {
                // count(*) over a single join takes the fused GROUP BY while it is on, unless the join
                // has a post-join filter.
                for (boolean isFusedGroupBy : new boolean[]{false, true}) {
                    sqlExecutionContext.setParallelHashJoinGroupByEnabled(isFusedGroupBy);
                    if (sql.contains("ORDER BY")) {
                        continue;
                    }
                    final String count = "SELECT count(*) FROM (" + sql + ")";
                    final boolean isFused;
                    try (RecordCursorFactory factory = select(count)) {
                        isFused = plan(factory, sqlExecutionContext).contains("Hash Join Group By");
                        if (isFused) {
                            // The fused GROUP BY builds through the same stage, which prepares its own
                            // build.
                            Assert.assertEquals(count, ordinary(count, sqlExecutionContext), result(factory, sqlExecutionContext));
                        }
                    }
                    // The fused GROUP BY takes count(*) over one join without a residual or a post-join
                    // filter, or with a residual of the build alone, which it runs on the build, or with
                    // WHERE conjuncts of one input and the other's key, while it is on.
                    final boolean hasJoinFilter = sql.contains("%") || sql.contains("t.v + d1.w > 0");
                    Assert.assertEquals(count, isFusedGroupBy && isSingleJoin(sql) && (!hasJoinFilter || sql.equals(PUSHED)), isFused);
                    if (!isFused) {
                        assertCountStar(sql);
                    }
                }
                if (sql.contains("WHERE t.v >")) {
                    // The planner gives a negative LIMIT over a filtered probe input to the input's
                    // filter, which the operator then does not take.
                    continue;
                }
                // A negative LIMIT counts the rows, then reads them again from the top.
                for (String limit : new String[]{" LIMIT -7", " LIMIT -9, -2", " LIMIT 2, -3", " LIMIT -100_000"}) {
                    final String query = sql + limit;
                    final String expected = ordinary(query, sqlExecutionContext);
                    try (RecordCursorFactory factory = select(query)) {
                        final AsyncHashJoinRecordCursorFactory join = find(factory);
                        Assert.assertNotNull(query, join);
                        Assert.assertEquals(query, expected, result(factory, sqlExecutionContext));
                        try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                            //noinspection StatementWithEmptyBody
                            while (cursor.hasNext()) {
                            }
                            // The count ran on count-only tasks alone, before any row was read.
                            Assert.assertEquals(query, join.getProbeFrameCount(), join.getCountOnlyFrameCount());
                            Assert.assertEquals(query, 0, join.getCountedTupleFrameCount());
                        }
                    }
                }
            }
        });
    }

    @Test
    public void testCountOverflowAtTwoToThe63FailsTheCount() throws Exception {
        // A probe row of key 1 meets one row of u, 65_536 rows of key 1 in each of h1 to h3, 32_768 in
        // q4 and two in h5: 2^16 * 2^16 * 2^16 * 2^15 * 2 = 2^64 joined rows. The product of the
        // chains passes what a LONG holds at q4, 2^63, whose 128-bit high half is 0 and whose low half
        // reads as a negative LONG, and h5 multiplies the overflow on: every count fails. With one row
        // in h5, the 2^63 rows still fail the count from the top, and so they do after the LEFT join's
        // first row, key 2's, which leaves all of them; after the INNER join's first row, one of key
        // 1's, the 2^63 - 1 rows left fit exactly.
        assertMemoryLeak(() -> {
            sqlExecutionContext.setParallelHashJoinGroupByEnabled(false);
            // fo holds key 2, which only a LEFT join keeps, then key 1.
            execute("CREATE TABLE fo AS (SELECT (3 - x)::INT k, x v FROM long_sequence(2))");
            execute("CREATE TABLE u AS (SELECT 1 k, 7L w FROM long_sequence(1))");
            for (int i = 1; i <= 3; i++) {
                execute("CREATE TABLE h" + i + " AS (SELECT 1 k, x w FROM long_sequence(65_536))");
            }
            execute("CREATE TABLE q4 AS (SELECT 1 k, x w FROM long_sequence(32_768))");
            execute("CREATE TABLE h5 AS (SELECT 1 k, x w FROM long_sequence(2))");
            final String inner = "SELECT fo.v, u.w, h1.w w1, h2.w w2, h3.w w3, q4.w w4, h5.w w5 FROM fo JOIN u ON fo.k = u.k"
                    + " JOIN h1 ON fo.k = h1.k JOIN h2 ON fo.k = h2.k JOIN h3 ON fo.k = h3.k JOIN q4 ON fo.k = q4.k"
                    + " JOIN h5 ON fo.k = h5.k";
            final String left = inner.replace(" JOIN ", " LEFT JOIN ");
            final String[] queries = {inner, left};
            final RecordCursorFactory[] factories = new RecordCursorFactory[queries.length];
            try {
                for (int i = 0; i < queries.length; i++) {
                    factories[i] = select(queries[i]);
                }
                for (int h5Rows = 2; h5Rows > 0; h5Rows--) {
                    execute("TRUNCATE TABLE h5");
                    execute("INSERT INTO h5 SELECT 1, x FROM long_sequence(" + h5Rows + ")");
                    for (int i = 0; i < queries.length; i++) {
                        final String sql = queries[i];
                        final AsyncHashJoinRecordCursorFactory join = find(factories[i]);
                        Assert.assertNotNull(sql, join);
                        for (String query : new String[]{"SELECT count(*) FROM (" + sql + ")", sql + " LIMIT -1"}) {
                            try (
                                    RecordCursorFactory queryFactory = select(query);
                                    RecordCursor cursor = queryFactory.getCursor(sqlExecutionContext)
                            ) {
                                Assert.assertNotNull(query, find(queryFactory));
                                final String rows = printRows(cursor, queryFactory.getMetadata(), Integer.MAX_VALUE);
                                Assert.fail(query + ": expected the count to overflow, read: " + rows);
                            } catch (CairoException e) {
                                TestUtils.assertContains(e.getFlyweightMessage(), OVERFLOW);
                            }
                        }
                        for (int prefix = 0; prefix < 2; prefix++) {
                            final boolean isFitting = h5Rows == 1 && prefix == 1 && sql.equals(inner);
                            try (RecordCursor cursor = factories[i].getCursor(sqlExecutionContext)) {
                                if (prefix > 0) {
                                    Assert.assertTrue(sql, cursor.hasNext());
                                }
                                final RecordCursor.Counter counter = new RecordCursor.Counter();
                                cursor.calculateSize(sqlExecutionContext.getCircuitBreaker(), counter);
                                Assert.assertTrue(sql + ": expected the count to overflow with " + h5Rows + " rows in h5 after "
                                        + prefix + " rows, counted " + counter.get(), isFitting);
                                Assert.assertEquals(sql, Long.MAX_VALUE, counter.get());
                            } catch (CairoException e) {
                                Assert.assertFalse(sql + ": " + e.getFlyweightMessage(), isFitting);
                                TestUtils.assertContains(e.getFlyweightMessage(), OVERFLOW);
                            }
                            Assert.assertFalse(sql, join.getAtom().isSwapped());
                            assertReleased(join);
                        }
                    }
                }
                // With 32_767 rows in q4 and one in h5, 2^48 * 32_767 = 2^63 - 2^48 rows of key 1 fit, and
                // for the LEFT join one more row, key 2's, without a match. The factories that failed
                // count them.
                execute("TRUNCATE TABLE q4");
                execute("INSERT INTO q4 SELECT 1, x FROM long_sequence(32_767)");
                final long[] expectedCounts = {9_223_090_561_878_065_152L, 9_223_090_561_878_065_153L};
                for (int i = 0; i < queries.length; i++) {
                    try (RecordCursor cursor = factories[i].getCursor(sqlExecutionContext)) {
                        final RecordCursor.Counter counter = new RecordCursor.Counter();
                        cursor.calculateSize(sqlExecutionContext.getCircuitBreaker(), counter);
                        Assert.assertEquals(queries[i], expectedCounts[i], counter.get());
                    }
                    assertQuery("SELECT count(*) FROM (" + queries[i] + ")")
                            .noLeakCheck()
                            .noRandomAccess()
                            .expectSize()
                            .withPlanContaining("Hash Join workers:")
                            .returns("count\n" + expectedCounts[i] + "\n");
                }
            } finally {
                Misc.free(factories);
            }
        });
    }

    @Test
    public void testCountOverflowFailsTheCount() throws Exception {
        // A probe row of key 1 meets one row of u and 65_536 rows of key 1 in each of h1 to h4:
        // 2^64 joined rows, more than a LONG count holds, which the ordinary plan would never finish
        // reading. The count fails rather than return a wrapped number, on the count-only tasks of a
        // count from the top, and on the consumer after the first row, whether the tuple it reads
        // carries the chains or a later tuple of the frame does.
        assertMemoryLeak(() -> {
            sqlExecutionContext.setParallelHashJoinGroupByEnabled(false);
            // fo holds key 2, which only a LEFT join keeps, then key 1.
            execute("CREATE TABLE fo AS (SELECT (3 - x)::INT k, x v FROM long_sequence(2))");
            execute("CREATE TABLE u AS (SELECT 1 k, 7L w FROM long_sequence(1))");
            for (int i = 1; i <= 4; i++) {
                execute("CREATE TABLE h" + i + " AS (SELECT 1 k, x w FROM long_sequence(65_536))");
            }
            final String inner = "SELECT fo.v, u.w, h1.w w1, h2.w w2, h3.w w3, h4.w w4 FROM fo JOIN u ON fo.k = u.k"
                    + " JOIN h1 ON fo.k = h1.k JOIN h2 ON fo.k = h2.k JOIN h3 ON fo.k = h3.k JOIN h4 ON fo.k = h4.k";
            final String left = inner.replace(" JOIN ", " LEFT JOIN ");
            // u is smaller than fo, so the operator hashes u and probes fo; the later stages read their
            // key off u's matches.
            final String swapped = "SELECT u.w, fo.v, h1.w w1, h2.w w2, h3.w w3, h4.w w4 FROM u JOIN fo ON u.k = fo.k"
                    + " JOIN h1 ON u.k = h1.k JOIN h2 ON u.k = h2.k JOIN h3 ON u.k = h3.k JOIN h4 ON u.k = h4.k";
            final String[] queries = {inner, left, swapped};
            final RecordCursorFactory[] factories = new RecordCursorFactory[queries.length];
            try {
                for (int i = 0; i < queries.length; i++) {
                    factories[i] = select(queries[i]);
                    assertCountOverflow(queries[i], factories[i], queries[i] == swapped);
                }
                // With one row of key 1 in h4, the counts fit: 2^48 rows of key 1, and for the LEFT
                // join one more row, key 2's, without a match. The factories that failed count them.
                execute("TRUNCATE TABLE h4");
                execute("INSERT INTO h4 VALUES (1, 1)");
                final long[] expectedCounts = {281_474_976_710_656L, 281_474_976_710_657L, 281_474_976_710_656L};
                for (int i = 0; i < queries.length; i++) {
                    try (RecordCursor cursor = factories[i].getCursor(sqlExecutionContext)) {
                        final RecordCursor.Counter counter = new RecordCursor.Counter();
                        cursor.calculateSize(sqlExecutionContext.getCircuitBreaker(), counter);
                        Assert.assertEquals(queries[i], expectedCounts[i], counter.get());
                    }
                    assertQuery("SELECT count(*) FROM (" + queries[i] + ")")
                            .noLeakCheck()
                            .noRandomAccess()
                            .expectSize()
                            .withPlanContaining("Hash Join workers:")
                            .returns("count\n" + expectedCounts[i] + "\n");
                }
            } finally {
                Misc.free(factories);
            }
        });
    }

    @Test
    public void testCountOverflowOfTheSumFailsTheCount() throws Exception {
        // Each probe row of key 1 stands for 2^16 * 2^16 * 2^15 * 2^15 = 2^62 joined rows, which a
        // LONG holds, and two of them for 2^63, which it does not. The count fails whether the two
        // rows' counts add up in one frame's task or across frames.
        assertMemoryLeak(() -> {
            sqlExecutionContext.setParallelHashJoinGroupByEnabled(false);
            execute("CREATE TABLE fs AS (SELECT 1 k, x v FROM long_sequence(2))");
            execute("CREATE TABLE u AS (SELECT 1 k, 7L w FROM long_sequence(1))");
            execute("CREATE TABLE h1 AS (SELECT 1 k, x w FROM long_sequence(65_536))");
            execute("CREATE TABLE h2 AS (SELECT 1 k, x w FROM long_sequence(65_536))");
            execute("CREATE TABLE q3 AS (SELECT 1 k, x w FROM long_sequence(32_768))");
            execute("CREATE TABLE q4 AS (SELECT 1 k, x w FROM long_sequence(32_768))");
            final String inner = "SELECT fs.v, u.w, h1.w w1, h2.w w2, q3.w w3, q4.w w4 FROM fs JOIN u ON fs.k = u.k"
                    + " JOIN h1 ON fs.k = h1.k JOIN h2 ON fs.k = h2.k JOIN q3 ON fs.k = q3.k JOIN q4 ON fs.k = q4.k";
            for (String sql : new String[]{inner, inner.replace(" JOIN ", " LEFT JOIN ")}) {
                for (int frameRows : new int[]{2, 1}) {
                    sqlExecutionContext.changePageFrameSizes(frameRows, frameRows);
                    try (RecordCursorFactory factory = select(sql)) {
                        final AsyncHashJoinRecordCursorFactory join = find(factory);
                        Assert.assertNotNull(sql, join);
                        try (RecordCursor cursor = getCursorKeptOpenOnFailure(factory)) {
                            final RecordCursor.Counter counter = new RecordCursor.Counter();
                            try {
                                cursor.calculateSize(sqlExecutionContext.getCircuitBreaker(), counter);
                                Assert.fail(sql + ": expected the count to overflow, counted " + counter.get());
                            } catch (CairoException e) {
                                TestUtils.assertContains(e.getFlyweightMessage(), OVERFLOW);
                            }
                            // The two probe rows were in one frame or in two.
                            Assert.assertEquals(sql, frameRows == 2 ? 1 : 2, join.getProbeFrameCount());
                        }
                        assertReleased(join);
                    }
                    // One probe row's 2^62 rows fit.
                    assertQuery("SELECT count(*) FROM (" + sql + " WHERE fs.v = 1)")
                            .noLeakCheck()
                            .noRandomAccess()
                            .expectSize()
                            .withPlanContaining("Hash Join workers:")
                            .returns("count\n4611686018427387904\n");
                }
            }
        });
    }

    @Test
    public void testCountUnderCrossJoinSlave() throws Exception {
        assertMemoryLeak(() -> {
            createTables();
            sqlExecutionContext.changePageFrameSizes(4, 4);
            final String sql = "SELECT t.v, m.w FROM t JOIN m ON t.k = m.k";
            final long rowCount = ordinaryRowCount(sql, sqlExecutionContext);
            final String cross = "SELECT a.x, b.v, b.w FROM (SELECT x FROM long_sequence(3)) a CROSS JOIN (" + sql + ") b";
            // Three rows of a, each with every row of the join.
            assertResultIndexes("SELECT count(*) FROM (" + cross + ")", 1);
            assertQuery("SELECT count(*) FROM (" + cross + ")")
                    .noRandomAccess()
                    .expectSize()
                    .returns("count\n" + 3 * rowCount + "\n");
            // After some rows of a's first row, the cross join counts the rest of the join, takes the
            // join back to the top and counts it again, for a's other rows. Both counts read one index.
            try (RecordCursorFactory factory = select(cross)) {
                TestUtils.assertContains(plan(factory, sqlExecutionContext), "Hash Join workers:");
                for (int prefix : new int[]{1, 9}) {
                    final ChainLengthIndexPassBreaker breaker = new ChainLengthIndexPassBreaker(engine, false, null);
                    final SqlExecutionCircuitBreaker previous = sqlExecutionContext.getCircuitBreaker();
                    ((SqlExecutionContextImpl) sqlExecutionContext).with(breaker);
                    final MemoryTracker tracker;
                    try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                        tracker = sqlExecutionContext.getMemoryTracker();
                        Assert.assertNotNull(tracker);
                        for (int i = 0; i < prefix; i++) {
                            Assert.assertTrue(cursor.hasNext());
                        }
                        final RecordCursor.Counter counter = new RecordCursor.Counter();
                        cursor.calculateSize(sqlExecutionContext.getCircuitBreaker(), counter);
                        Assert.assertEquals(3 * rowCount - prefix, counter.get());
                    } finally {
                        ((SqlExecutionContextImpl) sqlExecutionContext).with(previous);
                    }
                    // m's 8 rows take one check of the one pass of the execution.
                    Assert.assertEquals(1, breaker.getPassCheckCount());
                    Assert.assertEquals(0, tracker.getUsed());
                }
            }
        });
    }

    @Test
    public void testIndexPassChecksTheExecutionBreaker() throws Exception {
        // m and d2 repeat their keys, and their stages hand their chains on. Both are small, so they
        // build at once, in a round of concurrent builds whose tasks, run here by the owner's work
        // stealing, open each build with a wrapper that checks a copy of a breaker that is not
        // thread safe. The pass that indexes their chain lengths for a count checks the cursor's
        // execution breaker instead, on the owner, once per MiB of each build's rows: once per stage
        // here, whichever breaker the caller of the count passes.
        assertMemoryLeak(() -> {
            createTables();
            sqlExecutionContext.changePageFrameSizes(4, 4);
            final String sql = "SELECT t.v, m.w, d2.w2 FROM t JOIN m ON t.k = m.k JOIN d2 ON t.lk = d2.lk";
            final long rowCount = ordinaryRowCount(sql, sqlExecutionContext);
            try (RecordCursorFactory factory = select(sql)) {
                final AsyncHashJoinRecordCursorFactory join = find(factory);
                Assert.assertNotNull(join);
                for (int prefix = 0; prefix < 2; prefix++) {
                    for (boolean isNoopPassed : new boolean[]{false, true}) {
                        final String label = sql + ", after " + prefix + " rows, " + (isNoopPassed ? "a no-op breaker passed" : "the context's breaker passed");
                        final ChainLengthIndexPassBreaker breaker = new ChainLengthIndexPassBreaker(engine, false, null);
                        final long rounds = join.getBuildRoundAtom().getConcurrentBuildRoundCount();
                        final SqlExecutionCircuitBreaker previous = sqlExecutionContext.getCircuitBreaker();
                        ((SqlExecutionContextImpl) sqlExecutionContext).with(breaker);
                        try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                            for (int i = 0; i < prefix; i++) {
                                Assert.assertTrue(label, cursor.hasNext());
                            }
                            final RecordCursor.Counter counter = new RecordCursor.Counter();
                            cursor.calculateSize(isNoopPassed ? SqlExecutionCircuitBreaker.NOOP_CIRCUIT_BREAKER : breaker, counter);
                            Assert.assertEquals(label, rowCount - prefix, counter.get());
                        } finally {
                            ((SqlExecutionContextImpl) sqlExecutionContext).with(previous);
                        }
                        // The two stages built in one round of concurrent builds.
                        Assert.assertEquals(label, rounds + 1, join.getBuildRoundAtom().getConcurrentBuildRoundCount());
                        Assert.assertEquals(label, 2, breaker.getPassCheckCount());
                        Assert.assertTrue(label, breaker.isPassOnlyOn(Thread.currentThread()));
                        assertReleased(join);
                    }
                }
            }
        });
    }

    @Test
    public void testInterruptionInsideCountOfTheLastFrame() throws Exception {
        // A cap of one tuple leaves the rest of the probe's only frame to a continuation, since each
        // of p's twelve rows meets three of b's under a residual that reads both inputs. A count after
        // the first row counts that rest on the owner and meets the interruption there, with no frame
        // left for its loop: the count fails with the interruption's reason, not with a short count.
        setProperty(PropertyKey.CAIRO_SQL_PARALLEL_HASH_JOIN_TASK_OUTPUT_MAX_ROWS, 1);
        assertMemoryLeak(() -> {
            execute("CREATE TABLE p AS (SELECT (x % 3)::INT k, x v FROM long_sequence(12))");
            execute("CREATE TABLE b AS (SELECT (x % 3)::INT k, x w FROM long_sequence(9))");
            final String sql = "SELECT p.k, p.v, b.w FROM p JOIN b ON p.k = b.k AND b.w > p.v - 1_000";
            final String expected = ordinary(sql, sqlExecutionContext);
            try (RecordCursorFactory factory = select(sql)) {
                final AsyncHashJoinRecordCursorFactory join = find(factory);
                Assert.assertNotNull(join);
                // The interruption's reason, STATE_OK for none, and the error it raises.
                final int[] reasons = {
                        SqlExecutionCircuitBreaker.STATE_OK,
                        SqlExecutionCircuitBreaker.STATE_CANCELLED,
                        SqlExecutionCircuitBreaker.STATE_TIMEOUT,
                };
                final String[] errors = {null, "cancelled by user", "timeout, query aborted"};
                for (int i = 0; i < reasons.length; i++) {
                    final int reason = reasons[i];
                    final AtomicBoolean isTripped = new AtomicBoolean();
                    final AtomicBooleanCircuitBreaker breaker = new AtomicBooleanCircuitBreaker(engine) {
                        @Override
                        public int getState() {
                            return isTripped.get() ? reason : super.getState();
                        }

                        @Override
                        public int getState(long millis, long fd) {
                            return isTripped.get() ? reason : super.getState(millis, fd);
                        }
                    };
                    final SqlExecutionCircuitBreaker previous = sqlExecutionContext.getCircuitBreaker();
                    ((SqlExecutionContextImpl) sqlExecutionContext).with(breaker);
                    try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                        Assert.assertTrue(cursor.hasNext());
                        // The cursor holds the probe's last frame, whose task stopped at its cap.
                        Assert.assertEquals(1, join.getProbeFrameCount());
                        Assert.assertTrue(join.getAtom().getRing().getResumePosition(0) > -1);
                        isTripped.set(true);
                        final RecordCursor.Counter counter = new RecordCursor.Counter();
                        try {
                            cursor.calculateSize(sqlExecutionContext.getCircuitBreaker(), counter);
                            if (errors[i] != null) {
                                Assert.fail("expected the interruption: " + errors[i] + ", counted " + counter.get());
                            }
                            // The 36 pairs but the one read.
                            Assert.assertEquals(35, counter.get());
                        } catch (CairoException e) {
                            Assert.assertNotNull(e.getMessage(), errors[i]);
                            Assert.assertTrue(e.isInterruption());
                            Assert.assertEquals(reason, e.getInterruptionReason());
                            TestUtils.assertContains(e.getFlyweightMessage(), errors[i]);
                        }
                        // The count reached the continuation.
                        Assert.assertEquals(1, join.getCountedContinuationCount());
                    } finally {
                        ((SqlExecutionContextImpl) sqlExecutionContext).with(previous);
                    }
                    assertReleased(join);
                    // The factory serves the next execution.
                    Assert.assertEquals(expected, result(factory, sqlExecutionContext));
                }
            }
        });
    }

    @Test
    public void testThrowingFilterInsideCount() throws Exception {
        assertMemoryLeak(() -> {
            createTables();
            // p * 1000 does not fit DECIMAL(4,0) for the one row with p = 10, whose key d1 holds, so a
            // filter that casts it fails on that row's pairs, in a frame between frames that pass.
            execute("CREATE TABLE tp AS (SELECT (x % 7)::INT k, CASE WHEN x = 46 THEN 10 ELSE x % 10 END p, timestamp_sequence('2024-01-01', 600_000_000) ts FROM long_sequence(60)) TIMESTAMP(ts) PARTITION BY HOUR");
            final String poison = "(tp.p * 1000)::DECIMAL(4,0) > d1.w::DECIMAL(4,0)";
            sqlExecutionContext.changePageFrameSizes(3, 3);
            sqlExecutionContext.setParallelHashJoinGroupByEnabled(false);
            for (String sql : new String[]{
                    "SELECT tp.k, tp.p, d1.w FROM tp LEFT JOIN d1 ON tp.k = d1.k AND " + poison,
                    "SELECT tp.k, tp.p, d1.w FROM tp JOIN d1 ON tp.k = d1.k WHERE " + poison,
            }) {
                for (String query : new String[]{"SELECT count(*) FROM (" + sql + ")", sql + " LIMIT -3"}) {
                    final String expected = error(query, false, sqlExecutionContext);
                    TestUtils.assertContains(expected, "inconvertible value: 10000 [LONG -> DECIMAL(4,0)]");
                    Assert.assertEquals(query, expected, error(query, true, sqlExecutionContext));
                }
                // The count of the rows after the first one fails as well, and the factory reads its rows
                // when the filter passes them.
                try (RecordCursorFactory factory = select(sql)) {
                    final AsyncHashJoinRecordCursorFactory join = find(factory);
                    Assert.assertNotNull(join);
                    try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                        Assert.assertTrue(cursor.hasNext());
                        cursor.calculateSize(sqlExecutionContext.getCircuitBreaker(), new RecordCursor.Counter());
                        Assert.fail("expected the filter to fail: " + sql);
                    } catch (CairoException | ImplicitCastException e) {
                        TestUtils.assertContains(e.getFlyweightMessage(), "inconvertible value: 10000 [LONG -> DECIMAL(4,0)]");
                    }
                    assertReleased(join);
                }
            }
            assertCountStar("SELECT tp.k, tp.p, d1.w FROM tp LEFT JOIN d1 ON tp.k = d1.k AND (tp.p * 100)::DECIMAL(4,0) > d1.w::DECIMAL(4,0)");
        });
    }

    // count(*), a negative LIMIT, and the factory's count from the top and after the first row, each
    // fail with the overflow, and release what the execution held.
    private static void assertCountOverflow(String sql, RecordCursorFactory factory, boolean isSwapped) throws Exception {
        final AsyncHashJoinRecordCursorFactory join = find(factory);
        Assert.assertNotNull(sql, join);
        for (String query : new String[]{"SELECT count(*) FROM (" + sql + ")", sql + " LIMIT -1"}) {
            try (RecordCursorFactory queryFactory = select(query)) {
                Assert.assertNotNull(query, find(queryFactory));
                try (RecordCursor cursor = queryFactory.getCursor(sqlExecutionContext)) {
                    final String rows = printRows(cursor, queryFactory.getMetadata(), Integer.MAX_VALUE);
                    Assert.fail(query + ": expected the count to overflow, read: " + rows);
                } catch (CairoException e) {
                    TestUtils.assertContains(e.getFlyweightMessage(), OVERFLOW);
                }
            }
        }
        for (int prefix = 0; prefix < 2; prefix++) {
            try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                if (prefix > 0) {
                    Assert.assertTrue(sql, cursor.hasNext());
                }
                final RecordCursor.Counter counter = new RecordCursor.Counter();
                cursor.calculateSize(sqlExecutionContext.getCircuitBreaker(), counter);
                Assert.fail(sql + ": expected the count to overflow after " + prefix + " rows, counted " + counter.get());
            } catch (CairoException e) {
                TestUtils.assertContains(e.getFlyweightMessage(), OVERFLOW);
            }
            Assert.assertEquals(sql, isSwapped, join.getAtom().isSwapped());
            assertReleased(join);
        }
    }

    // Cancels a count that follows the given number of rows at the first breaker check after the pass
    // that indexes the chain lengths of the deferred stages' builds, one check per build: the count
    // fails with the given rows counted and every pass complete, releases what the execution held, and
    // the factory reads its rows again. The check, given the join, runs once the count failed.
    private static void assertCancelledAfterIndexPass(
            String sql,
            int prefix,
            int indexedStageCount,
            long countedRows,
            Consumer<AsyncHashJoinRecordCursorFactory> afterCancellation
    ) throws SqlException {
        final String expected = ordinary(sql, sqlExecutionContext);
        final AfterIndexPassBreaker breaker = new AfterIndexPassBreaker();
        try (RecordCursorFactory factory = select(sql)) {
            final AsyncHashJoinRecordCursorFactory join = find(factory);
            Assert.assertNotNull(sql, join);
            final long passes = chainLengthIndexCount(join);
            final SqlExecutionCircuitBreaker previous = sqlExecutionContext.getCircuitBreaker();
            ((SqlExecutionContextImpl) sqlExecutionContext).with(breaker);
            try (RecordCursor cursor = getCursorKeptOpenOnFailure(factory)) {
                for (int i = 0; i < prefix; i++) {
                    Assert.assertTrue(sql, cursor.hasNext());
                }
                final RecordCursor.Counter counter = new RecordCursor.Counter();
                try {
                    cursor.calculateSize(sqlExecutionContext.getCircuitBreaker(), counter);
                    Assert.fail("expected cancellation after the pass: " + sql);
                } catch (CairoException e) {
                    Assert.assertTrue(sql + ": " + e.getMessage(), e.isCancellation());
                    TestUtils.assertContains(e.getFlyweightMessage(), "cancelled by user");
                }
                // Every pass checked the breaker once, and the first check after them met the
                // cancellation.
                Assert.assertEquals(sql, indexedStageCount, breaker.getPassCheckCount());
                Assert.assertEquals(sql, 1, breaker.getCheckCountAfterPass());
                Assert.assertEquals(sql, countedRows, counter.get());
                afterCancellation.accept(join);
            } finally {
                ((SqlExecutionContextImpl) sqlExecutionContext).with(previous);
            }
            // The passes completed before the cancellation.
            Assert.assertEquals(sql, passes + indexedStageCount, chainLengthIndexCount(join));
            assertReleased(join);
            Assert.assertEquals(sql, expected, result(factory, sqlExecutionContext));
        }
    }

    // Cancels a count that follows the given number of rows at the first breaker check of the pass
    // that indexes the chain lengths of the deferred stages' builds: the count fails before any
    // count-only task runs, releases what the execution held, and the factory reads its rows again.
    private static void assertCancelledInsideIndexPass(String sql, int prefix) throws SqlException {
        final String expected = ordinary(sql, sqlExecutionContext);
        final ChainLengthIndexPassBreaker breaker = new ChainLengthIndexPassBreaker(engine, true, null);
        try (RecordCursorFactory factory = select(sql)) {
            final AsyncHashJoinRecordCursorFactory join = find(factory);
            Assert.assertNotNull(sql, join);
            final long passes = chainLengthIndexCount(join);
            final SqlExecutionCircuitBreaker previous = sqlExecutionContext.getCircuitBreaker();
            ((SqlExecutionContextImpl) sqlExecutionContext).with(breaker);
            try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                for (int i = 0; i < prefix; i++) {
                    Assert.assertTrue(sql, cursor.hasNext());
                }
                try {
                    cursor.calculateSize(sqlExecutionContext.getCircuitBreaker(), new RecordCursor.Counter());
                    Assert.fail("expected cancellation inside the pass: " + sql);
                } catch (CairoException e) {
                    Assert.assertTrue(sql + ": " + e.getMessage(), e.isCancellation());
                    TestUtils.assertContains(e.getFlyweightMessage(), "cancelled by user");
                }
                // The first check of the pass met the cancellation, before any count-only task.
                Assert.assertEquals(sql, 1, breaker.getPassCheckCount());
                Assert.assertEquals(sql, 0, join.getCountOnlyFrameCount());
            } finally {
                ((SqlExecutionContextImpl) sqlExecutionContext).with(previous);
            }
            // The cancelled pass completed no index.
            Assert.assertEquals(sql, passes, chainLengthIndexCount(join));
            assertReleased(join);
            Assert.assertEquals(sql, expected, result(factory, sqlExecutionContext));
        }
    }

    // Cancels a count after the first row: inside a count-only task, inside the owner's count of the
    // rest of the first frame, which its task left to a continuation, or before the count begins.
    private static void assertCancellationInsideCount(String sql) throws SqlException {
        final String expected = ordinary(sql, sqlExecutionContext);
        for (String method : new String[]{"countRows", "countFrameRest", "before"}) {
            final AtomicBooleanCircuitBreaker breaker = new AtomicBooleanCircuitBreaker(engine);
            final AtomicBoolean isArmed = new AtomicBoolean();
            final AtomicInteger cancelledAt = new AtomicInteger(-1);
            final TestLatchedCounterFunctionFactory.Callback callback = new TestLatchedCounterFunctionFactory.Callback() {
                @Override
                public boolean onGet(Record rec, int count) {
                    if (isArmed.get() && cancelledAt.get() < 0 && isOnStack(method)
                            && (method.equals("countFrameRest") || !isOnStack("countFrameRest"))) {
                        cancelledAt.set(count);
                        breaker.cancel();
                    }
                    return true;
                }
            };
            TestLatchedCounterFunctionFactory.reset(callback);
            try (RecordCursorFactory factory = select(sql)) {
                final AsyncHashJoinRecordCursorFactory join = find(factory);
                Assert.assertNotNull(join);
                TestLatchedCounterFunctionFactory.reset(callback);
                final SqlExecutionCircuitBreaker previous = sqlExecutionContext.getCircuitBreaker();
                ((SqlExecutionContextImpl) sqlExecutionContext).with(breaker);
                try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                    // The first frame's task stopped at its cap.
                    Assert.assertTrue(cursor.hasNext());
                    isArmed.set(true);
                    if (method.equals("before")) {
                        cancelledAt.set(TestLatchedCounterFunctionFactory.getCount());
                        breaker.cancel();
                    }
                    cursor.calculateSize(sqlExecutionContext.getCircuitBreaker(), new RecordCursor.Counter());
                    Assert.fail("expected cancellation: " + method);
                } catch (CairoException e) {
                    Assert.assertTrue(method + ": " + e.getMessage(), e.isCancellation());
                    TestUtils.assertContains(e.getFlyweightMessage(), "cancelled by user");
                } finally {
                    isArmed.set(false);
                    ((SqlExecutionContextImpl) sqlExecutionContext).with(previous);
                }
                Assert.assertTrue(method, cancelledAt.get() > 0);
                if (method.equals("before")) {
                    // No pair ran the residual after the cancellation.
                    Assert.assertEquals(cancelledAt.get(), TestLatchedCounterFunctionFactory.getCount());
                } else {
                    // The stepper observes the cancellation within the eight pairs that follow.
                    Assert.assertTrue(method + ": " + TestLatchedCounterFunctionFactory.getCount(), TestLatchedCounterFunctionFactory.getCount() < cancelledAt.get() + 8);
                }
                // The owner counted the rest of the first frame before any count-only task ran.
                Assert.assertEquals(method, 1, join.getCountedContinuationCount());
                assertReleased(join);
                Assert.assertEquals(sql, expected, result(factory, sqlExecutionContext));
            }
        }
    }

    // Counts the rows after every number of rows read, from none to all, and reads all of them again
    // after toTop(), in the ordinary plan's order. Returns, summed over the counts: the frames that
    // count-only tasks counted, the frames of tuple-carrying tasks that the counts met, and the
    // continuations that the counts counted on the owner.
    private static int[] assertCountAfterEveryRow(String sql) throws SqlException {
        try (RecordCursorFactory factory = select(sql)) {
            return assertCountAfterEveryRow(sql, factory);
        }
    }

    private static int[] assertCountAfterEveryRow(String sql, RecordCursorFactory factory) throws SqlException {
        final String expected = ordinaryRows(sql, sqlExecutionContext);
        final int rowCount = lineCount(expected);
        final int[] counts = new int[3];
        final AsyncHashJoinRecordCursorFactory join = find(factory);
        Assert.assertNotNull(sql, join);
        final RecordMetadata metadata = factory.getMetadata();
        for (int prefix = 0; prefix <= rowCount; prefix++) {
            try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                final String head = printRows(cursor, metadata, prefix);
                Assert.assertTrue(sql, expected.startsWith(head));
                final RecordCursor.Counter counter = new RecordCursor.Counter();
                cursor.calculateSize(sqlExecutionContext.getCircuitBreaker(), counter);
                Assert.assertEquals(sql + ", after " + prefix + " rows", rowCount - prefix, counter.get());
                // The count leaves the cursor at its end, and a second count adds nothing.
                Assert.assertFalse(cursor.hasNext());
                counter.clear();
                cursor.calculateSize(sqlExecutionContext.getCircuitBreaker(), counter);
                Assert.assertEquals(0, counter.get());
                counts[0] += join.getCountOnlyFrameCount();
                counts[1] += join.getCountedTupleFrameCount();
                counts[2] += join.getCountedContinuationCount();
                cursor.toTop();
                Assert.assertEquals(sql + ", after " + prefix + " rows", expected, printRows(cursor, metadata, Integer.MAX_VALUE));
            }
        }
        return counts;
    }

    // Counts the rows after every number of rows read, as assertCountAfterEveryRow() does, and checks
    // that every one of those executions, each of which has rows left to count, indexed the chain
    // lengths of the given number of stages once, however often it counted.
    private static void assertCountAfterEveryRowIndexes(String sql, int indexedStageCount) throws SqlException {
        final long rowCount = ordinaryRowCount(sql, sqlExecutionContext);
        try (RecordCursorFactory factory = select(sql)) {
            final AsyncHashJoinRecordCursorFactory join = find(factory);
            Assert.assertNotNull(sql, join);
            // A read settles the execution's orientation, whose stages the passes count in.
            Assert.assertEquals(sql, ordinary(sql, sqlExecutionContext), result(factory, sqlExecutionContext));
            final long passes = chainLengthIndexCount(join);
            assertCountAfterEveryRow(sql, factory);
            Assert.assertEquals(sql, passes + (rowCount + 1) * indexedStageCount, chainLengthIndexCount(join));
        }
    }

    // Counts the query's rows from the top and after the first row, each count equal to the ordinary
    // plan's, and checks that each indexed the chain lengths of the given number of stages once. The
    // check, when given, runs while the cursor that counted after the first row is open.
    private static void assertCountIndexes(
            String sql,
            int indexedStageCount,
            @Nullable Consumer<AsyncHashJoinRecordCursorFactory> whileOpen
    ) throws SqlException {
        final long rowCount = ordinaryRowCount(sql, sqlExecutionContext);
        try (RecordCursorFactory factory = select(sql)) {
            final AsyncHashJoinRecordCursorFactory join = find(factory);
            Assert.assertNotNull(sql, join);
            // A read settles the execution's orientation, whose stages the passes count in.
            Assert.assertEquals(sql, ordinary(sql, sqlExecutionContext), result(factory, sqlExecutionContext));
            for (int prefix = 0; prefix <= Math.min(1, rowCount); prefix++) {
                final long passes = chainLengthIndexCount(join);
                try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                    for (int i = 0; i < prefix; i++) {
                        Assert.assertTrue(sql, cursor.hasNext());
                    }
                    final RecordCursor.Counter counter = new RecordCursor.Counter();
                    cursor.calculateSize(sqlExecutionContext.getCircuitBreaker(), counter);
                    Assert.assertEquals(sql + ", after " + prefix + " rows", rowCount - prefix, counter.get());
                    if (prefix == 1 && whileOpen != null) {
                        whileOpen.accept(join);
                    }
                }
                Assert.assertEquals(sql + ", after " + prefix + " rows", passes + indexedStageCount, chainLengthIndexCount(join));
            }
        }
    }

    // count(*) over the query, which a Count over the join takes with the fused GROUP BY off, equals
    // the ordinary plan's, and indexes the chain lengths of the given number of stages once per
    // execution; the second execution, whose orientation the first one settled, counts the passes.
    private static void assertCountStarIndexes(String sql, int indexedStageCount) throws SqlException {
        final String count = "SELECT count(*) FROM (" + sql + ")";
        final long rowCount = ordinaryRowCount(sql, sqlExecutionContext);
        try (RecordCursorFactory factory = select(count)) {
            final AsyncHashJoinRecordCursorFactory join = find(factory);
            Assert.assertNotNull(count, join);
            for (int execution = 0; execution < 2; execution++) {
                final long passes = chainLengthIndexCount(join);
                try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                    Assert.assertTrue(count, cursor.hasNext());
                    Assert.assertEquals(count, rowCount, cursor.getRecord().getLong(0));
                    Assert.assertFalse(count, cursor.hasNext());
                }
                if (execution == 1) {
                    Assert.assertEquals(count, passes + indexedStageCount, chainLengthIndexCount(join));
                }
            }
        }
    }

    // The query's result equals the ordinary plan's, on the operator, and its execution indexed the
    // chain lengths of builds of fewer than 65_536 rows in the given number of passes of one check
    // each, all of them on this thread.
    private static void assertResultIndexes(String sql, int passCount) throws SqlException {
        final String expected = ordinary(sql, sqlExecutionContext);
        try (RecordCursorFactory factory = select(sql)) {
            TestUtils.assertContains(plan(factory, sqlExecutionContext), "Hash Join workers:");
            final ChainLengthIndexPassBreaker breaker = new ChainLengthIndexPassBreaker(engine, false, null);
            final SqlExecutionCircuitBreaker previous = sqlExecutionContext.getCircuitBreaker();
            ((SqlExecutionContextImpl) sqlExecutionContext).with(breaker);
            try {
                Assert.assertEquals(sql, expected, result(factory, sqlExecutionContext));
            } finally {
                ((SqlExecutionContextImpl) sqlExecutionContext).with(previous);
            }
            Assert.assertEquals(sql, passCount, breaker.getPassCheckCount());
            Assert.assertTrue(sql, breaker.isPassOnlyOn(Thread.currentThread()));
        }
    }

    // The passes that indexed chain lengths over the factory's executions, summed over the stages of
    // the orientation of its last execution.
    private static long chainLengthIndexCount(AsyncHashJoinRecordCursorFactory join) {
        long count = 0;
        for (int k = 0, n = join.getSpec().getStageCount(); k < n; k++) {
            count += join.getAtom().getStage(k).getChainLengthIndexCount();
        }
        return count;
    }

    // count(*) over the query equals the ordinary plan's count, and the operator counts every frame on
    // count-only tasks. Returns the operator's plan.
    private static String assertCountStar(String sql) throws SqlException {
        final String count = "SELECT count(*) FROM (" + sql + ")";
        final String plan = assertParallelHashJoin(count, sqlExecutionContext);
        TestUtils.assertContains(plan, "Count");
        Assert.assertEquals(count, "timestamp: -1\ncount\n" + ordinaryRowCount(sql, sqlExecutionContext) + ":LONG\n\n", ordinary(count, sqlExecutionContext));
        try (RecordCursorFactory factory = select(count)) {
            final AsyncHashJoinRecordCursorFactory join = find(factory);
            Assert.assertNotNull(count, join);
            try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                Assert.assertTrue(cursor.hasNext());
                Assert.assertEquals(count, ordinaryRowCount(sql, sqlExecutionContext), cursor.getRecord().getLong(0));
                Assert.assertEquals(count, join.getProbeFrameCount(), join.getCountOnlyFrameCount());
                Assert.assertEquals(count, 0, join.getCountedTupleFrameCount());
                Assert.assertEquals(count, 0, join.getCountedContinuationCount());
            }
        }
        return plan;
    }

    // The failure released every slot, reader, build and tuple.
    private static void assertReleased(AsyncHashJoinRecordCursorFactory join) {
        Assert.assertEquals(0, join.getBuildRoundAtom().getPerWorkerLocks().getAcquiredSlotCount());
        Assert.assertEquals(0, join.getAtom().getPerWorkerLocks().getAcquiredSlotCount());
        for (int k = 0, n = join.getSpec().getStageCount(); k < n; k++) {
            Assert.assertNull(join.getAtom().getStage(k).getFrozenBuild());
        }
        Assert.assertEquals(0, join.getAtom().getRing().getAllocatedBytes());
        Assert.assertEquals(0, engine.getBusyReaderCount());
    }

    private static void createTables() throws Exception {
        // t, the fact table: a NULL INT key every eleventh row, and keys that some dimensions lack.
        execute("""
                CREATE TABLE t AS (
                    SELECT
                        CASE WHEN x % 11 = 0 THEN NULL ELSE (x % 7)::INT END k,
                        (x % 6)::LONG lk,
                        ('s' || (x % 4))::SYMBOL sym,
                        x v,
                        timestamp_sequence('2024-01-01', 600_000_000) ts
                    FROM long_sequence(60)
                ) TIMESTAMP(ts) PARTITION BY HOUR
                """);
        // d1 repeats its INT keys, NULL among them, and lacks keys 5 and 6; its symbols are t's texts,
        // and one more.
        execute("""
                CREATE TABLE d1 AS (
                    SELECT CASE WHEN x % 6 = 0 THEN NULL ELSE (x % 5)::INT END k, x w, ('s' || (5 - x % 5))::SYMBOL s
                    FROM long_sequence(20)
                )
                """);
        // d2 repeats its LONG keys, which stage into a map, and lacks key 0.
        execute("CREATE TABLE d2 AS (SELECT 1 + x % 5 lk, x * 10 w2 FROM long_sequence(15))");
        // d3 holds one row per SYMBOL, in another order than t's dictionary, and lacks s0.
        execute("CREATE TABLE d3 AS (SELECT ('s' || (5 - x))::SYMBOL s, x * 100 w3 FROM long_sequence(4))");
        // u1 holds one row per key, and lacks keys 5 and 6.
        execute("CREATE TABLE u1 AS (SELECT (x - 1)::INT k, x * 3 w FROM long_sequence(5))");
        // m holds three rows of key 1, two of key 3 and one of keys 2, 4 and 5.
        execute("CREATE TABLE m AS (SELECT CASE WHEN x <= 3 THEN 1 WHEN x = 4 THEN 2 WHEN x <= 6 THEN 3 ELSE x - 3 END::INT k, x w FROM long_sequence(8))");
    }

    // QueryProgress closes its cursor when calculateSize() fails, and the close resets the join's
    // frame counts. The cursor of the factory under it stays open until the test closes it, so the
    // test reads the frames that the failed count went through.
    private static RecordCursor getCursorKeptOpenOnFailure(RecordCursorFactory factory) throws SqlException {
        final RecordCursorFactory base = factory instanceof QueryProgress ? factory.getBaseFactory() : factory;
        return base.getCursor(sqlExecutionContext);
    }

    private static boolean isOnStack(String methodName) {
        return StackWalker.getInstance().walk(frames -> frames.anyMatch(frame -> frame.getClassName().equals(ATOM) && frame.getMethodName().equals(methodName)));
    }

    // True for a query of one join, whose count(*) the fused GROUP BY takes while it is on.
    private static boolean isSingleJoin(String sql) {
        return sql.indexOf(" JOIN ") == sql.lastIndexOf(" JOIN ");
    }

    private static int lineCount(String text) {
        int count = 0;
        for (int i = 0, n = text.length(); i < n; i++) {
            if (text.charAt(i) == '\n') {
                count++;
            }
        }
        return count;
    }

    // Up to the given number of the cursor's next rows, as CursorPrinter prints them.
    private static String printRows(RecordCursor cursor, RecordMetadata metadata, long maxRows) {
        final StringSink sink = new StringSink();
        for (long rows = 0; rows < maxRows && cursor.hasNext(); rows++) {
            CursorPrinter.println(cursor.getRecord(), metadata, sink, true);
        }
        return sink.toString();
    }

    /**
     * Cancels the query at the first check that it gets once the pass that indexes the chain lengths
     * of the deferred stages' builds returned, and records the pass's checks as its parent does. The
     * frames' tasks check copies of it, which see the cancellation, so the first check that it gets
     * after the pass is the one that the consumer makes after the first frame it fetches for the count.
     */
    private static final class AfterIndexPassBreaker extends ChainLengthIndexPassBreaker {
        private int checkCountAfterPass;

        private AfterIndexPassBreaker() {
            super(engine, false, null);
        }

        @Override
        public void statefulThrowExceptionIfTrippedTimeThrottled() {
            if (getPassCheckCount() > 0 && !isInsidePass()) {
                checkCountAfterPass++;
                if (checkCountAfterPass == 1) {
                    cancel();
                }
            }
            super.statefulThrowExceptionIfTrippedTimeThrottled();
        }

        // The checks that the breaker got after the pass, the first of which cancelled the query.
        int getCheckCountAfterPass() {
            return checkCountAfterPass;
        }
    }
}
