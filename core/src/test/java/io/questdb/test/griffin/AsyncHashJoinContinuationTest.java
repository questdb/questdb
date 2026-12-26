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
import io.questdb.cairo.SqlJitMode;
import io.questdb.cairo.security.AllowAllSecurityContext;
import io.questdb.cairo.sql.AtomicBooleanCircuitBreaker;
import io.questdb.cairo.sql.Record;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.cairo.sql.RecordMetadata;
import io.questdb.cairo.sql.SqlExecutionCircuitBreaker;
import io.questdb.cairo.sql.async.PageFrameReduceTask;
import io.questdb.griffin.HashJoinGroupByKeys;
import io.questdb.griffin.HashJoinKeyLayout;
import io.questdb.griffin.PlanSink;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.SqlExecutionContextImpl;
import io.questdb.griffin.engine.functions.BooleanFunction;
import io.questdb.griffin.engine.join.JoinRecordMetadata;
import io.questdb.griffin.engine.table.AsyncFilterContext;
import io.questdb.griffin.engine.table.AsyncFilterResources;
import io.questdb.griffin.engine.table.AsyncHashJoinRecordCursorFactory;
import io.questdb.griffin.engine.table.AsyncHashJoinSpec;
import io.questdb.griffin.engine.table.HashJoinInput;
import io.questdb.griffin.engine.table.HashJoinStageSpec;
import io.questdb.griffin.engine.table.HashJoinTupleRing;
import io.questdb.std.BytecodeAssembler;
import io.questdb.std.IntList;
import io.questdb.std.MemoryTag;
import io.questdb.std.str.StringSink;
import io.questdb.test.AbstractCairoTest;
import io.questdb.test.tools.TestUtils;
import org.jetbrains.annotations.Nullable;
import org.junit.After;
import org.junit.Assert;
import org.junit.Before;
import org.junit.Test;

import java.util.concurrent.atomic.AtomicBoolean;

import static io.questdb.test.griffin.ParallelHashJoinTestUtils.*;

/**
 * The cap on the tuples that a parallel hash join's probe task writes: a task stops at a probe row's
 * boundary once its frame's tuples reach {@code max(cairo.sql.parallel.hash.join.task.output.max.rows,
 * the frame's rows)}, and the consumer joins the rest of the frame in chunks of the same cap on the
 * owner's slot. Only a stage that walks its matches on the workers, one whose pairs run an ON
 * residual or a post-join filter, can reach the cap: a stage without them writes at most one tuple
 * per probe row, and so does a LEFT join's stage whose build ran its whole ON residual over the
 * build's rows. The rows and their order match the ordinary plan across chunks, scan directions
 * and probe filters, and a cancellation before a chunk or inside one ends the query with the
 * cancellation, leaks nothing, and leaves the factory to run again.
 */
public class AsyncHashJoinContinuationTest extends AbstractCairoTest {
    // LEFT joins whose ON residual reads d alone, which the build runs over d's rows: the stage hands
    // d's chains to the consumer, one tuple per probe row, which never outgrows the cap.
    private static final String[] PUSHED = {
            "SELECT t.k, t.v, d.w, d.s FROM t LEFT JOIN d ON t.k = d.k AND d.w % 2 = 0",
            "SELECT t.k, t.v, d.w, d.s FROM t LEFT JOIN d ON t.sym = d.s AND d.w % 2 = 1",
    };
    // Each probe row of t meets up to six rows of d, under a residual or a post-join filter that the
    // pairs run.
    private static final String[] QUERIES = {
            "SELECT t.k, t.v, d.w, d.s FROM t LEFT JOIN d ON t.k = d.k AND d.w % 2 = t.v % 2",
            "SELECT t.k, t.v, d.w, d.s FROM t LEFT JOIN d ON t.k = d.k AND d.w > t.v",
            "SELECT t.k, t.v, d.w, d.s FROM t LEFT JOIN d ON t.k = d.k WHERE d.w IS NULL OR d.w % 3 <> 0",
            "SELECT t.k, t.v, d.w, d.s FROM t JOIN d ON t.k = d.k WHERE t.v > 1 AND d.w + t.v > 20",
            "SELECT t.k, t.v, d.w, d.s FROM t LEFT JOIN d ON t.sym = d.s AND d.w % 2 <> t.v % 2",
            "SELECT t.k, t.v, d.w, d.s FROM t LEFT JOIN d ON t.k = d.k AND t.sym = d.s WHERE d.w IS NULL OR d.w < t.v",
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
    public void restorePageFrameSizes() {
        sqlExecutionContext.setFirstReadRows(Long.MAX_VALUE);
        sqlExecutionContext.restoreToDefaultPageFrameSizes();
    }

    @Test
    public void testBackwardScanContinues() throws Exception {
        assertMemoryLeak(() -> {
            createTables();
            setProperty(PropertyKey.CAIRO_SQL_PARALLEL_HASH_JOIN_TASK_OUTPUT_MAX_ROWS, 1);
            for (int frameRows : new int[]{3, 8}) {
                sqlExecutionContext.changePageFrameSizes(frameRows, frameRows);
                for (String sql : QUERIES) {
                    // The left input scans backward, and so does each continuation of a frame.
                    final String backward = sql + " ORDER BY t.ts DESC";
                    TestUtils.assertContains(assertParallelHashJoin(backward, sqlExecutionContext), "Frame backward scan on: t");
                    Assert.assertTrue(backward, continuations(backward) > 0);
                }
                for (String sql : PUSHED) {
                    final String backward = sql + " ORDER BY t.ts DESC";
                    TestUtils.assertContains(assertParallelHashJoin(backward, sqlExecutionContext), "Frame backward scan on: t");
                    Assert.assertEquals(backward, 0, continuations(backward));
                }
            }
        });
    }

    @Test
    public void testCancelledBeforeContinuationAndReuse() throws Exception {
        assertMemoryLeak(() -> {
            createTables();
            final String sql = QUERIES[0];
            final String expected = ordinary(sql, sqlExecutionContext);
            sqlExecutionContext.changePageFrameSizes(4, 4);
            setProperty(PropertyKey.CAIRO_SQL_PARALLEL_HASH_JOIN_TASK_OUTPUT_MAX_ROWS, 1);
            // One frame in flight at a time, so that no frame after the first is joined before the
            // cancellation.
            setProperty(PropertyKey.CAIRO_SQL_PARALLEL_FILTER_DISPATCH_LIMIT, 1);
            final SqlExecutionCircuitBreaker previous = sqlExecutionContext.getCircuitBreaker();
            final AtomicBooleanCircuitBreaker breaker = new AtomicBooleanCircuitBreaker(engine, 0);
            try (RecordCursorFactory factory = select(sql)) {
                final AsyncHashJoinRecordCursorFactory join = find(factory);
                ((SqlExecutionContextImpl) sqlExecutionContext).with(breaker);
                try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                    Assert.assertTrue(cursor.hasNext());
                    // The first frame's task stopped at its cap, so its frame goes on in a chunk that
                    // the cancellation keeps from running.
                    Assert.assertTrue(join.getAtom().getRing().getResumePosition(0) > 0);
                    breaker.cancel();
                    //noinspection StatementWithEmptyBody
                    while (cursor.hasNext()) {
                    }
                    Assert.fail("expected cancellation");
                } catch (CairoException e) {
                    Assert.assertTrue(e.isCancellation());
                    TestUtils.assertContains(e.getFlyweightMessage(), "cancelled by user");
                }
                Assert.assertEquals(0, join.getAtom().getContinuationCount());
                Assert.assertEquals(0, engine.getBusyReaderCount());
                breaker.reset();
                Assert.assertEquals(expected, result(factory, sqlExecutionContext));
                Assert.assertTrue(join.getAtom().getContinuationCount() > 0);
            } finally {
                ((SqlExecutionContextImpl) sqlExecutionContext).with(previous);
            }
        });
    }

    @Test
    public void testCancelledInsideChunkAndReuse() throws Exception {
        assertMemoryLeak(() -> {
            // Every probe row of t matches d's three rows of key 1. With frames of four rows, which
            // the breaker is checked every four pairs of, and a cap of four tuples, the first frame's
            // task joins two rows, six pairs, and the first chunk of its continuation starts at the
            // seventh pair.
            execute("CREATE TABLE t AS (SELECT 1 k, x v, timestamp_sequence('2024-01-01', 60_000_000) ts FROM long_sequence(12)) TIMESTAMP(ts) PARTITION BY HOUR");
            execute("CREATE TABLE d AS (SELECT 1 k, x w FROM long_sequence(3))");
            sqlExecutionContext.changePageFrameSizes(4, 4);
            setProperty(PropertyKey.CAIRO_SQL_PARALLEL_HASH_JOIN_TASK_OUTPUT_MAX_ROWS, 1);
            setProperty(PropertyKey.CAIRO_SQL_PARALLEL_FILTER_DISPATCH_LIMIT, 1);
            final String expected = ordinaryRows("SELECT * FROM t LEFT JOIN d ON t.k = d.k", sqlExecutionContext);
            final SqlExecutionCircuitBreaker previous = sqlExecutionContext.getCircuitBreaker();
            final AtomicBooleanCircuitBreaker breaker = new AtomicBooleanCircuitBreaker(engine, 0);
            try {
                ((SqlExecutionContextImpl) sqlExecutionContext).with(breaker);
                // The filter trips the breaker at the chunk's first pair, and the chunk observes it as
                // it counts its fourth pair down, before it runs the filter over that pair.
                assertCancelledAt(breaker, "t", "d", false, 7, 9, 1, expected, 3);
                // Inside the first frame's task, at its second pair: the task observes it at its fourth.
                assertCancelledAt(breaker, "t", "d", false, 2, 3, 0, expected, 3);
                // The same over the rows that a probe filter kept, every row here.
                assertCancelledAt(breaker, "t", "d", true, 7, 9, 1, expected, 3);
                assertCancelledAt(breaker, "t", "d", true, 2, 3, 0, expected, 3);
            } finally {
                ((SqlExecutionContextImpl) sqlExecutionContext).with(previous);
            }
        });
    }

    @Test
    public void testCancelledInsideSingleFrameChunkAndReuse() throws Exception {
        assertMemoryLeak(() -> {
            // Four probe rows in one frame (frameLimit == 0), matching three rows of d under a cap of
            // four tuples: task 0 joins two rows (six pairs), and chunk 1 runs on the owner over the
            // remaining two rows, checking the breaker every four pairs (from pageFrameMaxRows = 4).
            // Cancellation inside chunk 1 leaves no later frame to fetch, so hasNext() exits through
            // its final-frame interruption guard rather than returning truncated EOF.
            execute("CREATE TABLE t1 AS (SELECT 1 k, x v, timestamp_sequence('2024-01-01', 60_000_000) ts FROM long_sequence(4)) TIMESTAMP(ts) PARTITION BY HOUR");
            execute("CREATE TABLE d AS (SELECT 1 k, x w FROM long_sequence(3))");
            sqlExecutionContext.changePageFrameSizes(4, 4);
            setProperty(PropertyKey.CAIRO_SQL_PARALLEL_HASH_JOIN_TASK_OUTPUT_MAX_ROWS, 1);
            setProperty(PropertyKey.CAIRO_SQL_PARALLEL_FILTER_DISPATCH_LIMIT, 1);
            final String expected = ordinaryRows("SELECT * FROM t1 LEFT JOIN d ON t1.k = d.k", sqlExecutionContext);
            final SqlExecutionCircuitBreaker previous = sqlExecutionContext.getCircuitBreaker();
            final AtomicBooleanCircuitBreaker breaker = new AtomicBooleanCircuitBreaker(engine, 0);
            try {
                ((SqlExecutionContextImpl) sqlExecutionContext).with(breaker);
                assertCancelledAt(breaker, "t1", "d", false, 7, 9, 1, expected, 1);
                assertCancelledAt(breaker, "t1", "d", true, 7, 9, 1, expected, 1);
            } finally {
                ((SqlExecutionContextImpl) sqlExecutionContext).with(previous);
            }
        });
    }

    @Test
    public void testCancelledInsideUniqueBuildTaskAndReuse() throws Exception {
        assertMemoryLeak(() -> {
            // A build of one row per key positions its payload on the lookup itself: every probe row
            // has one pair, so the task's fourth pair is its fourth row.
            execute("CREATE TABLE t AS (SELECT (x % 3)::INT k, x v, timestamp_sequence('2024-01-01', 60_000_000) ts FROM long_sequence(12)) TIMESTAMP(ts) PARTITION BY HOUR");
            execute("CREATE TABLE u AS (SELECT (x % 3)::INT k, x w FROM long_sequence(3))");
            sqlExecutionContext.changePageFrameSizes(4, 4);
            setProperty(PropertyKey.CAIRO_SQL_PARALLEL_FILTER_DISPATCH_LIMIT, 1);
            final String expected = ordinaryRows("SELECT * FROM t LEFT JOIN u ON t.k = u.k", sqlExecutionContext);
            final SqlExecutionCircuitBreaker previous = sqlExecutionContext.getCircuitBreaker();
            final AtomicBooleanCircuitBreaker breaker = new AtomicBooleanCircuitBreaker(engine, 0);
            try {
                ((SqlExecutionContextImpl) sqlExecutionContext).with(breaker);
                assertCancelledAt(breaker, "t", "u", false, 2, 3, 0, expected, 3);
            } finally {
                ((SqlExecutionContextImpl) sqlExecutionContext).with(previous);
            }
        });
    }

    @Test
    public void testContinuations() throws Exception {
        assertMemoryLeak(() -> {
            createTables();
            for (int cap : new int[]{1, 7, 20}) {
                setProperty(PropertyKey.CAIRO_SQL_PARALLEL_HASH_JOIN_TASK_OUTPUT_MAX_ROWS, cap);
                for (int frameRows : new int[]{1, 3, 8}) {
                    sqlExecutionContext.changePageFrameSizes(frameRows, frameRows);
                    for (String sql : QUERIES) {
                        assertParallelHashJoin(sql, sqlExecutionContext);
                        // A frame of one row never continues, since a probe row's pairs always finish
                        // in one chunk; with the cap at its floor of a frame's rows, the frames' tuples,
                        // up to six per probe row, outgrow it.
                        final int continuations = continuations(sql);
                        final String label = sql + ", cap " + cap + ", frame rows " + frameRows;
                        if (frameRows == 1) {
                            Assert.assertEquals(label, 0, continuations);
                        } else if (cap == 1) {
                            Assert.assertTrue(label, continuations > 0);
                        }
                    }
                    for (String sql : PUSHED) {
                        assertParallelHashJoin(sql, sqlExecutionContext);
                        Assert.assertEquals(sql + ", cap " + cap + ", frame rows " + frameRows, 0, continuations(sql));
                    }
                }
            }
        });
    }

    @Test
    public void testFrameRowsLiftTheCap() throws Exception {
        assertMemoryLeak(() -> {
            createTables();
            // A cap below the frame's rows takes the frame's rows instead, so a join of at most one
            // match per probe row never needs a continuation: a unique build under a residual and a
            // post-join filter, and a stage without either, which leaves its chains to the consumer.
            setProperty(PropertyKey.CAIRO_SQL_PARALLEL_HASH_JOIN_TASK_OUTPUT_MAX_ROWS, 1);
            sqlExecutionContext.changePageFrameSizes(8, 8);
            for (String sql : new String[]{
                    "SELECT t.k, t.v, u.w FROM t LEFT JOIN u ON t.k = u.k AND u.w > t.v",
                    "SELECT t.k, t.v, u.w FROM t LEFT JOIN u ON t.k = u.k WHERE u.w IS NULL OR u.w > t.v",
                    "SELECT t.k, t.v, d.w FROM t LEFT JOIN d ON t.k = d.k",
            }) {
                assertParallelHashJoin(sql, sqlExecutionContext);
                Assert.assertEquals(sql, 0, continuations(sql));
            }
            // At its default, the cap is a probe frame's most rows, the smaller of the page frame
            // maximum, 1,000,000, and the join's own, 100,000, which no frame of these tables reaches
            // with its tuples.
            setProperty(PropertyKey.CAIRO_SQL_PARALLEL_HASH_JOIN_TASK_OUTPUT_MAX_ROWS, null);
            sqlExecutionContext.restoreToDefaultPageFrameSizes();
            Assert.assertEquals(1_000_000, configuration.getSqlPageFrameMaxRows());
            Assert.assertEquals(100_000, configuration.getSqlParallelHashJoinPageFrameMaxRows());
            Assert.assertEquals(100_000, configuration.getSqlParallelHashJoinTaskOutputMaxRows());
            for (String sql : QUERIES) {
                assertParallelHashJoin(sql, sqlExecutionContext);
                Assert.assertEquals(sql, 0, continuations(sql));
            }
        });
    }

    @Test
    public void testHotKeyOverrunsTheCap() throws Exception {
        assertMemoryLeak(() -> {
            // The first probe row's key matches fifty build rows, which a residual keeps, so the first
            // frame's task writes them all, past the cap of the frame's four rows, and stops after that
            // row: one probe row's pairs always finish in one chunk.
            execute("CREATE TABLE t AS (SELECT CASE WHEN x = 1 THEN 7 ELSE (x % 3)::INT END k, x v, timestamp_sequence('2024-01-01', 60_000_000) ts FROM long_sequence(12)) TIMESTAMP(ts) PARTITION BY HOUR");
            execute("CREATE TABLE d AS (SELECT CASE WHEN x <= 50 THEN 7 ELSE (x % 3)::INT END k, x w FROM long_sequence(56))");
            sqlExecutionContext.changePageFrameSizes(4, 4);
            setProperty(PropertyKey.CAIRO_SQL_PARALLEL_HASH_JOIN_TASK_OUTPUT_MAX_ROWS, 1);
            final String sql = "SELECT t.k, t.v, d.w FROM t LEFT JOIN d ON t.k = d.k AND d.w > t.v - 1_000";
            assertParallelHashJoin(sql, sqlExecutionContext);
            try (RecordCursorFactory factory = select(sql)) {
                final HashJoinTupleRing ring = find(factory).getAtom().getRing();
                try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                    Assert.assertTrue(cursor.hasNext());
                    Assert.assertEquals(50, ring.getTuples(0).size());
                    Assert.assertEquals(1, ring.getResumePosition(0));
                    // The entry's memory, which the hot key grew, is the execution's.
                    Assert.assertTrue(ring.getAllocatedBytes() >= 50L * ring.getTupleBytes());
                }
                Assert.assertEquals(0, ring.getAllocatedBytes());
            }
            // A residual of d alone, which the build runs over d's rows, leaves the pairs no filter:
            // the stage hands the hot key's chain to the consumer, so the first frame's task writes
            // one tuple for each of the frame's four rows and joins the whole frame.
            final String pushed = "SELECT t.k, t.v, d.w FROM t LEFT JOIN d ON t.k = d.k AND d.w > 0";
            assertParallelHashJoin(pushed, sqlExecutionContext);
            try (RecordCursorFactory factory = select(pushed)) {
                final HashJoinTupleRing ring = find(factory).getAtom().getRing();
                try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                    Assert.assertTrue(cursor.hasNext());
                    Assert.assertEquals(4, ring.getTuples(0).size());
                    Assert.assertEquals(-1, ring.getResumePosition(0));
                }
            }
        });
    }

    @Test
    public void testInterruptedBeforeContinuationOfLastFrameInMultiFrameJoinAndReuse() throws Exception {
        assertMemoryLeak(() -> {
            // Two frames of four rows each (frameLimit == 1), where every probe row meets three build
            // rows under an ON residual: frame 0 emits 12 rows (6 from task 0 + 6 from chunk 1), and
            // frame 1 emits 6 rows from task 1 before continuing. Interrupting before frame 1's
            // continuation must throw from hasNext()'s final-frame guard, release all resources, and
            // leave the factory reusable.
            execute("CREATE TABLE t AS (SELECT 1 k, x v, timestamp_sequence('2024-01-01', 60_000_000) ts FROM long_sequence(8)) TIMESTAMP(ts) PARTITION BY HOUR");
            execute("CREATE TABLE d AS (SELECT 1 k, x w FROM long_sequence(3))");
            sqlExecutionContext.changePageFrameSizes(4, 4);
            setProperty(PropertyKey.CAIRO_SQL_PARALLEL_HASH_JOIN_TASK_OUTPUT_MAX_ROWS, 1);
            setProperty(PropertyKey.CAIRO_SQL_PARALLEL_FILTER_DISPATCH_LIMIT, 1);
            final String sql = "SELECT t.k, t.v, d.w FROM t LEFT JOIN d ON t.k = d.k AND d.w > t.v - 1_000";
            final String expected = ordinary(sql, sqlExecutionContext);
            final int[] reasons = {
                    SqlExecutionCircuitBreaker.STATE_CANCELLED,
                    SqlExecutionCircuitBreaker.STATE_TIMEOUT,
                    SqlExecutionCircuitBreaker.STATE_BROKEN_CONNECTION,
            };
            final String[] errors = {
                    "cancelled by user",
                    "timeout, query aborted",
                    "remote disconnected, query aborted",
            };
            final SqlExecutionCircuitBreaker previous = sqlExecutionContext.getCircuitBreaker();
            try (RecordCursorFactory factory = select(sql)) {
                final AsyncHashJoinRecordCursorFactory join = find(factory);
                Assert.assertNotNull(sql, join);
                for (int i = 0; i < reasons.length; i++) {
                    final int reason = reasons[i];
                    final String expectedError = errors[i];
                    final AtomicBoolean isTripped = new AtomicBoolean();
                    final AtomicBooleanCircuitBreaker breaker = newTrippingBreaker(isTripped, reason);
                    ((SqlExecutionContextImpl) sqlExecutionContext).with(breaker);
                    try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                        int rowsRead = 0;
                        // Read all 12 rows of frame 0 plus the first row of frame 1.
                        for (int row = 0; row < 13; row++) {
                            Assert.assertTrue(cursor.hasNext());
                            rowsRead++;
                        }
                        Assert.assertEquals(2, join.getProbeFrameCount());
                        Assert.assertEquals(1, join.getAtom().getContinuationCount());
                        Assert.assertEquals(2, join.getAtom().getRing().getResumePosition(1));
                        isTripped.set(true);
                        try {
                            while (cursor.hasNext()) {
                                rowsRead++;
                            }
                            Assert.fail("expected interruption: " + expectedError + ", rowsRead=" + rowsRead);
                        } catch (CairoException e) {
                            Assert.assertTrue(e.isInterruption());
                            Assert.assertEquals(reason, e.getInterruptionReason());
                            TestUtils.assertContains(e.getFlyweightMessage(), expectedError);
                            Assert.assertEquals(18, rowsRead);
                            Assert.assertEquals(1, join.getAtom().getContinuationCount());
                        }
                    } finally {
                        ((SqlExecutionContextImpl) sqlExecutionContext).with(previous);
                    }
                    assertReleased(join);
                    Assert.assertEquals(expected, result(factory, sqlExecutionContext));
                    Assert.assertEquals(2, join.getAtom().getContinuationCount());
                }
            }
        });
    }

    @Test
    public void testInterruptedBeforeContinuationOfSingleFrameAndReuse() throws Exception {
        assertMemoryLeak(() -> {
            // Default frame sizes (100_000 join frame max, 1_000_000 page frame max, FIRST_TASK_ROWS =
            // 4_096): a single-frame 6,000-row probe table caps task 0 at FIRST_TASK_ROWS and leaves
            // the remaining rows to continueFrame() with frameLimit == 0.
            execute("""
                    CREATE TABLE p AS (
                        SELECT
                            CASE WHEN x % 11 = 0 THEN NULL ELSE (x % 5)::INT END k,
                            x v,
                            ('s' || (x % 6))::SYMBOL sym,
                            timestamp_sequence('2024-01-01', 10_000_000) ts
                        FROM long_sequence(6_000)
                    ) TIMESTAMP(ts) PARTITION BY DAY
                    """);
            execute("CREATE TABLE pp AS (SELECT * FROM p) TIMESTAMP(ts) PARTITION BY DAY WAL");
            drainWalQueue();
            execute("ALTER TABLE pp CONVERT PARTITION TO PARQUET LIST '2024-01-01'");
            drainWalQueue();
            execute("""
                    CREATE TABLE b AS (
                        SELECT
                            (x % 5)::INT k,
                            x * 10 w,
                            ('s' || x)::SYMBOL s
                        FROM long_sequence(5)
                    )
                    """);
            Assert.assertEquals(1_000_000, configuration.getSqlPageFrameMaxRows());
            Assert.assertEquals(100_000, configuration.getSqlParallelHashJoinPageFrameMaxRows());
            Assert.assertEquals(100_000, configuration.getSqlParallelHashJoinTaskOutputMaxRows());
            final String[] queries = {
                    "SELECT p.k, p.v, b.w FROM p JOIN b ON p.k = b.k",
                    "SELECT p.k, p.v, b.w FROM p LEFT JOIN b ON p.k = b.k",
                    "SELECT p.v, b.w, p.sym FROM p JOIN b ON p.sym = b.s",
                    "SELECT p.k, p.v, b.w FROM p LEFT JOIN b ON p.k = b.k ORDER BY p.ts DESC",
                    "SELECT pp.k, pp.v, b.w FROM pp LEFT JOIN b ON pp.k = b.k",
            };
            final int[] expectedFirstChunkRows = {
                    3_724,
                    4_096,
                    3_414,
                    4_096,
                    4_096,
            };
            final int[] reasons = {
                    SqlExecutionCircuitBreaker.STATE_OK,
                    SqlExecutionCircuitBreaker.STATE_CANCELLED,
                    SqlExecutionCircuitBreaker.STATE_TIMEOUT,
                    SqlExecutionCircuitBreaker.STATE_BROKEN_CONNECTION,
            };
            final String[] errors = {
                    null,
                    "cancelled by user",
                    "timeout, query aborted",
                    "remote disconnected, query aborted",
            };
            final SqlExecutionCircuitBreaker previous = sqlExecutionContext.getCircuitBreaker();
            for (int q = 0; q < queries.length; q++) {
                final String sql = queries[q];
                final int firstChunkRows = expectedFirstChunkRows[q];
                final boolean isBackward = sql.endsWith("ORDER BY p.ts DESC");
                final boolean isParquet = sql.contains("FROM pp ");
                final String expected = ordinary(sql, sqlExecutionContext);
                final String expectedRows = ordinaryRows(sql, sqlExecutionContext);
                try (RecordCursorFactory factory = select(sql)) {
                    final AsyncHashJoinRecordCursorFactory join = find(factory);
                    Assert.assertNotNull(sql, join);
                    if (isBackward) {
                        TestUtils.assertContains(plan(factory, sqlExecutionContext), "Frame backward scan on: p");
                    }
                    for (int i = 0; i < reasons.length; i++) {
                        final int reason = reasons[i];
                        final String expectedError = errors[i];
                        final AtomicBoolean isTripped = new AtomicBoolean();
                        final AtomicBooleanCircuitBreaker breaker = newTrippingBreaker(isTripped, reason);
                        ((SqlExecutionContextImpl) sqlExecutionContext).with(breaker);
                        try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                            final StringSink sink = new StringSink();
                            final RecordMetadata metadata = factory.getMetadata();
                            Assert.assertTrue(sql, cursor.hasNext());
                            int rowsRead = 1;
                            if (expectedError == null) {
                                CursorPrinter.println(cursor.getRecord(), metadata, sink, true);
                            }
                            Assert.assertEquals(sql, 1, join.getProbeFrameCount());
                            Assert.assertEquals(sql, AsyncHashJoinRecordCursorFactory.FIRST_TASK_ROWS, join.getAtom().getRing().getResumePosition(0));
                            isTripped.set(true);
                            try {
                                while (cursor.hasNext()) {
                                    rowsRead++;
                                    if (expectedError == null) {
                                        CursorPrinter.println(cursor.getRecord(), metadata, sink, true);
                                    }
                                }
                                if (expectedError != null) {
                                    Assert.fail(sql + ": expected interruption: " + expectedError + ", rowsRead=" + rowsRead);
                                }
                                TestUtils.assertEquals(expectedRows, sink);
                                Assert.assertTrue(sql, join.getAtom().getContinuationCount() > 0);
                            } catch (CairoException e) {
                                Assert.assertNotNull(e.getMessage(), expectedError);
                                Assert.assertTrue(sql, e.isInterruption());
                                Assert.assertEquals(sql, reason, e.getInterruptionReason());
                                TestUtils.assertContains(e.getFlyweightMessage(), expectedError);
                                Assert.assertEquals(sql, firstChunkRows, rowsRead);
                                Assert.assertEquals(sql, 0, join.getAtom().getContinuationCount());
                            }
                        } finally {
                            ((SqlExecutionContextImpl) sqlExecutionContext).with(previous);
                        }
                        if (isParquet) {
                            Assert.assertEquals(sql, 1, join.getAtom().getParquetProbeFrameCount());
                        }
                        assertReleased(join);
                        Assert.assertEquals(sql, expected, result(factory, sqlExecutionContext));
                        Assert.assertTrue(sql, join.getAtom().getContinuationCount() > 0);
                        if (isParquet) {
                            Assert.assertEquals(sql, 1, join.getAtom().getParquetProbeFrameCount());
                        }
                    }
                }
            }
        });
    }

    @Test
    public void testInterruptedBeforeSingleFrameFirstReadContinuationAndReuse() throws Exception {
        assertMemoryLeak(() -> {
            // Default frame sizes with a 500-row single-frame probe table (< FIRST_TASK_ROWS): only
            // the client's firstReadRows hint (as PGWire portals pass for fetchSize) caps frame 0 at
            // 100 rows and leaves the remaining 400 rows to continueFrame() with frameLimit == 0.
            execute("""
                    CREATE TABLE p AS (
                        SELECT
                            (x % 5)::INT k,
                            x v,
                            timestamp_sequence('2024-01-01', 10_000_000) ts
                        FROM long_sequence(500)
                    ) TIMESTAMP(ts) PARTITION BY DAY
                    """);
            execute("CREATE TABLE b AS (SELECT (x % 5)::INT k, x * 10 w FROM long_sequence(5))");
            final String[] queries = {
                    "SELECT p.k, p.v, b.w FROM p JOIN b ON p.k = b.k",
                    "SELECT p.k, p.v, b.w FROM p LEFT JOIN b ON p.k = b.k",
            };
            final int[] reasons = {
                    SqlExecutionCircuitBreaker.STATE_OK,
                    SqlExecutionCircuitBreaker.STATE_CANCELLED,
                    SqlExecutionCircuitBreaker.STATE_TIMEOUT,
                    SqlExecutionCircuitBreaker.STATE_BROKEN_CONNECTION,
            };
            final String[] errors = {
                    null,
                    "cancelled by user",
                    "timeout, query aborted",
                    "remote disconnected, query aborted",
            };
            final SqlExecutionCircuitBreaker previous = sqlExecutionContext.getCircuitBreaker();
            for (String sql : queries) {
                final String expected = ordinary(sql, sqlExecutionContext);
                final String expectedRows = ordinaryRows(sql, sqlExecutionContext);
                try (RecordCursorFactory factory = select(sql)) {
                    final AsyncHashJoinRecordCursorFactory join = find(factory);
                    Assert.assertNotNull(sql, join);
                    Assert.assertTrue(sql, join.isClientRowSource());
                    for (int i = 0; i < reasons.length; i++) {
                        final int reason = reasons[i];
                        final String expectedError = errors[i];
                        final AtomicBoolean isTripped = new AtomicBoolean();
                        final AtomicBooleanCircuitBreaker breaker = newTrippingBreaker(isTripped, reason);
                        ((SqlExecutionContextImpl) sqlExecutionContext).with(breaker);
                        try (RecordCursor cursor = openUnder(factory, 100)) {
                            Assert.assertEquals(sql, 100, AsyncHashJoinRecordCursorFactory.takeLastFirstWindowRowsForTesting());
                            final StringSink sink = new StringSink();
                            final RecordMetadata metadata = factory.getMetadata();
                            for (int row = 0; row < 100; row++) {
                                Assert.assertTrue(sql, cursor.hasNext());
                                if (expectedError == null) {
                                    CursorPrinter.println(cursor.getRecord(), metadata, sink, true);
                                }
                            }
                            Assert.assertEquals(sql, 1, join.getProbeFrameCount());
                            Assert.assertEquals(sql, 100, join.getAtom().getRing().getResumePosition(0));
                            Assert.assertEquals(sql, 0, join.getAtom().getContinuationCount());
                            isTripped.set(true);
                            int extraRows = 0;
                            try {
                                while (cursor.hasNext()) {
                                    extraRows++;
                                    if (expectedError == null) {
                                        CursorPrinter.println(cursor.getRecord(), metadata, sink, true);
                                    }
                                }
                                if (expectedError != null) {
                                    Assert.fail(sql + ": expected interruption: " + expectedError + ", extraRows=" + extraRows);
                                }
                                Assert.assertEquals(sql, 400, extraRows);
                                TestUtils.assertEquals(expectedRows, sink);
                                Assert.assertTrue(sql, join.getAtom().getContinuationCount() > 0);
                            } catch (CairoException e) {
                                Assert.assertNotNull(e.getMessage(), expectedError);
                                Assert.assertTrue(sql, e.isInterruption());
                                Assert.assertEquals(sql, reason, e.getInterruptionReason());
                                TestUtils.assertContains(e.getFlyweightMessage(), expectedError);
                                Assert.assertEquals(sql, 0, extraRows);
                                Assert.assertEquals(sql, 0, join.getAtom().getContinuationCount());
                            }
                        } finally {
                            ((SqlExecutionContextImpl) sqlExecutionContext).with(previous);
                        }
                        assertReleased(join);
                        try (RecordCursor cursor = openUnder(factory, 100)) {
                            Assert.assertEquals(sql, 100, AsyncHashJoinRecordCursorFactory.takeLastFirstWindowRowsForTesting());
                            Assert.assertEquals(sql, expectedRows, printRows(cursor, factory.getMetadata(), Integer.MAX_VALUE));
                        }
                        Assert.assertTrue(sql, join.getAtom().getContinuationCount() > 0);
                        // Without firstReadRows, the 500-row table fits below FIRST_TASK_ROWS and
                        // completes in one task without continuing.
                        Assert.assertEquals(sql, expected, result(factory, sqlExecutionContext));
                        Assert.assertEquals(sql, Long.MAX_VALUE, AsyncHashJoinRecordCursorFactory.takeLastFirstWindowRowsForTesting());
                        Assert.assertEquals(sql, 0, join.getAtom().getContinuationCount());
                    }
                }
            }
        });
    }

    @Test
    public void testLimitAndToTopMidContinuation() throws Exception {
        assertMemoryLeak(() -> {
            createTables();
            sqlExecutionContext.changePageFrameSizes(4, 4);
            setProperty(PropertyKey.CAIRO_SQL_PARALLEL_HASH_JOIN_TASK_OUTPUT_MAX_ROWS, 1);
            for (String sql : QUERIES) {
                final String expected = ordinaryRows(sql, sqlExecutionContext);
                // A LIMIT closes the cursor inside a frame whose continuation is pending. The optimiser
                // gives a LIMIT to the left input's filter, which the join then cannot steal.
                if (!sql.contains("t.v > 1")) {
                    assertParallelHashJoin(sql + " LIMIT 5", sqlExecutionContext);
                    assertParallelHashJoin(sql + " LIMIT -5", sqlExecutionContext);
                }
                try (RecordCursorFactory factory = select(sql)) {
                    final AsyncHashJoinRecordCursorFactory join = find(factory);
                    try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                        // toTop() inside the first frame's first chunk and inside a later chunk each
                        // read the whole result again.
                        for (int stop : new int[]{2, 9, Integer.MAX_VALUE}) {
                            final String rows = printRows(cursor, factory.getMetadata(), stop);
                            Assert.assertTrue(sql + '\n' + rows, expected.startsWith(rows));
                            cursor.toTop();
                        }
                        Assert.assertEquals(expected, printRows(cursor, factory.getMetadata(), Integer.MAX_VALUE));
                    }
                    Assert.assertTrue(sql, join.getAtom().getContinuationCount() > 0);
                }
            }
        });
    }

    @Test
    public void testOwnerFiltersRewindAndClose() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t AS (SELECT (x % 3)::INT k, x v, timestamp_sequence('2024-01-01', 60_000_000) ts FROM long_sequence(12)) TIMESTAMP(ts) PARTITION BY HOUR");
            execute("CREATE TABLE d AS (SELECT (x % 3)::INT k, x w FROM long_sequence(6))");
            final String expected = ordinaryRows("SELECT * FROM t LEFT JOIN d ON t.k = d.k", sqlExecutionContext);
            final AtomicBooleanCircuitBreaker breaker = new AtomicBooleanCircuitBreaker(engine, 0);
            // The owner's residual and post-join filter go back to the top with the cursor, as the
            // serial join's filter and the filter over it do, and learn that the cursor closed, also
            // when one of them fails as it does: the cursor goes on releasing the rest, the build and
            // the scans' readers included, reports the failure, and opens again.
            for (boolean isThrowing : new boolean[]{false, true}) {
                final TrippingFilter onFilter = new TrippingFilter(breaker, -1);
                final TrippingFilter postFilter = new TrippingFilter(breaker, -1);
                postFilter.isThrowingOnClose = isThrowing;
                try (
                        RecordCursorFactory probe = select("SELECT * FROM t");
                        RecordCursorFactory build = select("SELECT * FROM d");
                        AsyncHashJoinRecordCursorFactory factory = newLeftJoin(probe, build, null, onFilter, postFilter)
                ) {
                    final String plan = plan(factory, sqlExecutionContext);
                    TestUtils.assertContains(plan, "onFilter: TrippingFilter");
                    TestUtils.assertContains(plan, "postJoinFilter: TrippingFilter");
                    for (int execution = 1; execution < 3; execution++) {
                        final RecordCursor cursor = factory.getCursor(sqlExecutionContext);
                        Assert.assertTrue(expected.startsWith(printRows(cursor, factory.getMetadata(), 5)));
                        Assert.assertEquals(execution - 1, onFilter.toTops);
                        cursor.toTop();
                        Assert.assertEquals(execution, onFilter.toTops);
                        Assert.assertEquals(execution, postFilter.toTops);
                        Assert.assertEquals(expected, printRows(cursor, factory.getMetadata(), Integer.MAX_VALUE));
                        Assert.assertEquals(execution - 1, postFilter.closedCursors);
                        try {
                            cursor.close();
                            Assert.assertFalse("expected the post-join filter to fail as the cursor closes", isThrowing);
                        } catch (CairoException e) {
                            Assert.assertTrue(isThrowing);
                            TestUtils.assertContains(e.getFlyweightMessage(), "injected cursorClosed failure");
                        }
                        Assert.assertEquals(execution, onFilter.closedCursors);
                        Assert.assertEquals(execution, postFilter.closedCursors);
                        Assert.assertNull(factory.getAtom().getStage(0).getFrozenBuild());
                        Assert.assertEquals(0, engine.getBusyReaderCount());
                    }
                }
            }
        });
    }

    @Test
    public void testProbeFilterContinues() throws Exception {
        assertMemoryLeak(() -> {
            createTables();
            setProperty(PropertyKey.CAIRO_SQL_PARALLEL_HASH_JOIN_TASK_OUTPUT_MAX_ROWS, 1);
            sqlExecutionContext.changePageFrameSizes(8, 8);
            for (int jitMode : new int[]{SqlJitMode.JIT_MODE_ENABLED, SqlJitMode.JIT_MODE_DISABLED}) {
                sqlExecutionContext.setJitMode(jitMode);
                for (String sql : new String[]{
                        // A continuation walks the rows that the probe filter kept, in both scan
                        // directions.
                        "SELECT t.k, t.v, d.w FROM t LEFT JOIN d ON t.k = d.k AND d.w % 2 = t.v % 2 WHERE t.v % 3 <> 0",
                        "SELECT t.k, t.v, d.w FROM t LEFT JOIN d ON t.k = d.k AND d.w % 2 = t.v % 2 WHERE t.v % 3 <> 0 ORDER BY t.ts DESC",
                        "SELECT t.k, t.v, d.w FROM t JOIN d ON t.k = d.k WHERE t.str ~ 'str[12]' AND d.w > t.v",
                        "SELECT t.k, t.v, d.w FROM t JOIN d ON t.k = d.k WHERE t.str ~ 'str[12]' AND d.w > t.v ORDER BY t.ts DESC",
                }) {
                    TestUtils.assertContains(assertParallelHashJoin(sql, sqlExecutionContext), "filter: ");
                    Assert.assertTrue(sql, continuations(sql) > 0);
                }
                // A stage whose build ran its whole residual writes one tuple per kept row.
                for (String sql : new String[]{
                        "SELECT t.k, t.v, d.w FROM t LEFT JOIN d ON t.k = d.k AND d.w % 2 = 0 WHERE t.v % 3 <> 0",
                        "SELECT t.k, t.v, d.w FROM t LEFT JOIN d ON t.k = d.k AND d.w % 2 = 0 WHERE t.v % 3 <> 0 ORDER BY t.ts DESC",
                }) {
                    TestUtils.assertContains(assertParallelHashJoin(sql, sqlExecutionContext), "filter: ");
                    Assert.assertEquals(sql, 0, continuations(sql));
                }
            }
        });
    }

    @Test
    public void testUninterruptibleExecutionIgnoresTheBreaker() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t AS (SELECT 1 k, x v, timestamp_sequence('2024-01-01', 60_000_000) ts FROM long_sequence(12)) TIMESTAMP(ts) PARTITION BY HOUR");
            execute("CREATE TABLE d AS (SELECT 1 k, x w FROM long_sequence(3))");
            sqlExecutionContext.changePageFrameSizes(4, 4);
            setProperty(PropertyKey.CAIRO_SQL_PARALLEL_HASH_JOIN_TASK_OUTPUT_MAX_ROWS, 1);
            setProperty(PropertyKey.CAIRO_SQL_PARALLEL_FILTER_DISPATCH_LIMIT, 1);
            final String expected = ordinaryRows("SELECT * FROM t LEFT JOIN d ON t.k = d.k", sqlExecutionContext);
            final AtomicBooleanCircuitBreaker breaker = new AtomicBooleanCircuitBreaker(engine, 0);
            // An execution that must not be interrupted, as a WAL apply's, reads every row although the
            // breaker trips inside the first frame's task and before its continuation.
            try (
                    SqlExecutionContextImpl context = new SqlExecutionContextImpl(engine, 1) {
                        @Override
                        public boolean isUninterruptible() {
                            return true;
                        }
                    }.with(AllowAllSecurityContext.INSTANCE, bindVariableService, null, -1, breaker);
                    RecordCursorFactory probe = select("SELECT * FROM t");
                    RecordCursorFactory build = select("SELECT * FROM d");
                    AsyncHashJoinRecordCursorFactory factory = newLeftJoin(probe, build, null, new TrippingFilter(breaker, 2))
            ) {
                context.changePageFrameSizes(4, 4);
                Assert.assertEquals(expected, printRows(factory, context));
                Assert.assertTrue(factory.getAtom().getContinuationCount() > 0);
            }
        });
    }

    // Runs a LEFT join of the two tables on their first columns with a post-join filter that trips
    // the breaker at the given pair and passes every pair: the query fails with the cancellation once
    // the filter ran the given number of pairs, after the given number of continuation chunks; then
    // the same factory, with the breaker reset, reads every row. Each stage's stepper is a hidden
    // copy of the template, and then the shared template, as a JVM without hidden classes runs it.
    private static void assertCancelledAt(
            AtomicBooleanCircuitBreaker breaker,
            String probeTable,
            String buildTable,
            boolean isProbeFiltered,
            int tripAt,
            int pairsRun,
            int continuations,
            String expected,
            int expectedProbeFrames
    ) throws SqlException {
        for (boolean isCopy : new boolean[]{true, false}) {
            // The copies run from the first task.
            useSteppers(isCopy);
            final TrippingFilter filter = new TrippingFilter(breaker, tripAt);
            try (
                    RecordCursorFactory probe = select("SELECT * FROM " + probeTable);
                    RecordCursorFactory build = select("SELECT * FROM " + buildTable);
                    AsyncHashJoinRecordCursorFactory factory = newLeftJoin(probe, build, isProbeFiltered ? new PassingFilter() : null, filter)
            ) {
                Assert.assertEquals(isCopy, factory.getStepperClass(0).isHidden());
                try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                    try {
                        //noinspection StatementWithEmptyBody
                        while (cursor.hasNext()) {
                        }
                        Assert.fail("expected cancellation");
                    } catch (CairoException e) {
                        Assert.assertTrue(e.isCancellation());
                        TestUtils.assertContains(e.getFlyweightMessage(), "cancelled by user");
                        Assert.assertEquals(expectedProbeFrames, factory.getProbeFrameCount());
                    }
                }
                Assert.assertEquals(pairsRun, filter.calls);
                Assert.assertEquals(continuations, factory.getAtom().getContinuationCount());
                assertReleased(factory);
                // The cancelled tasks and chunks ran the stepper under test.
                assertStepperRuns(factory, isCopy, probeTable);
                breaker.reset();
                filter.tripAt = -1;
                Assert.assertEquals(expected, printRows(factory, sqlExecutionContext));
            } finally {
                restoreSteppers();
            }
        }
    }

    private static void assertReleased(AsyncHashJoinRecordCursorFactory join) {
        Assert.assertEquals(0, join.getAtom().getRing().getAllocatedBytes());
        Assert.assertEquals(0, join.getAtom().getPerWorkerLocks().getAcquiredSlotCount());
        Assert.assertEquals(0, engine.getBusyReaderCount());
    }

    // The continuation chunks that one execution of the query ran.
    private static int continuations(String sql) throws SqlException {
        try (RecordCursorFactory factory = select(sql)) {
            result(factory, sqlExecutionContext);
            return find(factory).getAtom().getContinuationCount();
        }
    }

    private static void createTables() throws Exception {
        execute("""
                CREATE TABLE t AS (
                    SELECT
                        CASE WHEN x % 11 = 0 THEN NULL ELSE (x % 5)::INT END k,
                        x v,
                        ('s' || (x % 3))::SYMBOL sym,
                        CASE WHEN x % 7 = 0 THEN NULL ELSE 'str' || (x % 4) END str,
                        timestamp_sequence('2024-01-01', 600_000_000) ts
                    FROM long_sequence(40)
                ) TIMESTAMP(ts) PARTITION BY HOUR
                """);
        // Six rows of d share each key, and its symbols have other keys than t's.
        execute("""
                CREATE TABLE d AS (
                    SELECT
                        (x % 5)::INT k,
                        x w,
                        ('s' || (2 - x % 3))::SYMBOL s
                    FROM long_sequence(30)
                )
                """);
        execute("CREATE TABLE u AS (SELECT (x % 5)::INT k, x * 9 w FROM long_sequence(5))");
    }

    // A LEFT join of two compiled scans on their first columns, planned by hand, with a post-join
    // filter of the test's own. The factory takes the scans that the two QueryProgress factories wrap,
    // and the wrappers close them again, which is a no-op.
    private static AsyncHashJoinRecordCursorFactory newLeftJoin(
            RecordCursorFactory probeQuery,
            RecordCursorFactory buildQuery,
            @Nullable BooleanFunction probeFilter,
            BooleanFunction postFilter
    ) throws SqlException {
        return newLeftJoin(probeQuery, buildQuery, probeFilter, null, postFilter);
    }

    // As above, with an ON residual of the test's own too.
    private static AsyncHashJoinRecordCursorFactory newLeftJoin(
            RecordCursorFactory probeQuery,
            RecordCursorFactory buildQuery,
            @Nullable BooleanFunction probeFilter,
            @Nullable BooleanFunction onFilter,
            BooleanFunction postFilter
    ) throws SqlException {
        final RecordCursorFactory probe = probeQuery.getBaseFactory();
        final RecordCursorFactory build = buildQuery.getBaseFactory();
        final HashJoinGroupByKeys keys = new HashJoinGroupByKeys();
        Assert.assertTrue(keys.add(0, probe.getMetadata().getColumnType(0), 0, build.getMetadata().getColumnType(0)));
        final IntList probeColumns = identity(probe.getMetadata().getColumnCount());
        final IntList buildColumns = identity(build.getMetadata().getColumnCount());
        final HashJoinKeyLayout keyLayout = new HashJoinKeyLayout(configuration, new BytecodeAssembler(), keys,
                "t", probe.getMetadata(), probeColumns, "b", build.getMetadata(), buildColumns);
        final JoinRecordMetadata metadata = new JoinRecordMetadata(configuration, probeColumns.size() + buildColumns.size());
        metadata.copyColumnMetadataFrom("t", probe.getMetadata());
        metadata.copyColumnMetadataFrom("b", build.getMetadata());
        metadata.setTimestampIndex(probe.getMetadata().getTimestampIndex());
        final HashJoinStageSpec stage = new HashJoinStageSpec(
                new HashJoinInput(build, buildColumns, new AsyncFilterContext(configuration, new AsyncFilterResources(null, null, null, null, null, null, null), 1, 0, 0, 0)),
                keyLayout,
                true,
                "b.k=t.k",
                metadata,
                onFilter,
                null
        );
        stage.ofPostFilter(postFilter, null);
        final AsyncHashJoinSpec spec = new AsyncHashJoinSpec(
                new HashJoinInput(probe, probeColumns, new AsyncFilterContext(configuration, new AsyncFilterResources(null, null, null, null, probeFilter, null, null), 1, 0, 0, 0)),
                stage,
                metadata,
                probe.followedOrderByAdvice(),
                probe.getScanDirection()
        );
        return new AsyncHashJoinRecordCursorFactory(
                engine,
                configuration,
                engine.getMessageBus(),
                spec,
                () -> new PageFrameReduceTask(configuration, MemoryTag.NATIVE_OFFLOAD),
                1
        );
    }

    private static AtomicBooleanCircuitBreaker newTrippingBreaker(AtomicBoolean isTripped, int reason) {
        return new AtomicBooleanCircuitBreaker(engine) {
            @Override
            public int getState() {
                return isTripped.get() ? reason : super.getState();
            }

            @Override
            public int getState(long millis, long fd) {
                return isTripped.get() ? reason : super.getState(millis, fd);
            }
        };
    }

    // Opens the factory's cursor as a protocol does for a client that reads the given rows first:
    // the hint reaches the getCursor() alone.
    private static RecordCursor openUnder(RecordCursorFactory factory, long firstReadRows) throws SqlException {
        sqlExecutionContext.setFirstReadRows(firstReadRows);
        try {
            return factory.getCursor(sqlExecutionContext);
        } finally {
            sqlExecutionContext.setFirstReadRows(Long.MAX_VALUE);
        }
    }

    private static String printRows(RecordCursorFactory factory, SqlExecutionContext context) throws SqlException {
        try (RecordCursor cursor = factory.getCursor(context)) {
            return printRows(cursor, factory.getMetadata(), Integer.MAX_VALUE);
        }
    }

    // Up to the given number of the cursor's next rows, as CursorPrinter prints them.
    private static String printRows(RecordCursor cursor, RecordMetadata metadata, int maxRows) {
        final StringSink sink = new StringSink();
        for (int rows = 0; rows < maxRows && cursor.hasNext(); rows++) {
            CursorPrinter.println(cursor.getRecord(), metadata, sink, true);
        }
        return sink.toString();
    }

    // A probe filter that keeps every row.
    private static final class PassingFilter extends BooleanFunction {

        @Override
        public boolean getBool(Record rec) {
            return true;
        }

        @Override
        public boolean isThreadSafe() {
            return true;
        }
    }

    // A filter that passes every pair, trips the breaker at the given pair, and counts the times a
    // cursor that runs it goes back to the top and closes, which it may fail.
    private static final class TrippingFilter extends BooleanFunction {
        private final AtomicBooleanCircuitBreaker breaker;
        int calls;
        int closedCursors;
        boolean isThrowingOnClose;
        int toTops;
        int tripAt;

        TrippingFilter(AtomicBooleanCircuitBreaker breaker, int tripAt) {
            this.breaker = breaker;
            this.tripAt = tripAt;
        }

        @Override
        public void cursorClosed() {
            closedCursors++;
            if (isThrowingOnClose) {
                throw CairoException.nonCritical().put("injected cursorClosed failure");
            }
        }

        @Override
        public boolean getBool(Record rec) {
            if (++calls == tripAt) {
                breaker.cancel();
            }
            return true;
        }

        @Override
        public boolean isThreadSafe() {
            return true;
        }

        @Override
        public void toPlan(PlanSink sink) {
            sink.val("TrippingFilter");
        }

        @Override
        public void toTop() {
            toTops++;
        }
    }
}
