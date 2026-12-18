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

package io.questdb.test.griffin.engine.functions;

import io.questdb.PropertyKey;
import io.questdb.cairo.CairoEngine;
import io.questdb.cairo.CairoException;
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.sql.NetworkSqlExecutionCircuitBreaker;
import io.questdb.cairo.sql.PageFrameTouch;
import io.questdb.cairo.sql.Record;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.cairo.sql.SqlExecutionCircuitBreaker;
import io.questdb.cairo.sql.TableReferenceOutOfDateException;
import io.questdb.griffin.DefaultSqlExecutionCircuitBreakerConfiguration;
import io.questdb.griffin.SqlCompiler;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.SqlExecutionContextImpl;
import io.questdb.griffin.engine.table.AsyncFilterAtom;
import io.questdb.mp.WorkerPool;
import io.questdb.std.Files;
import io.questdb.std.FilesFacade;
import io.questdb.std.LongHashSet;
import io.questdb.std.MemoryTag;
import io.questdb.std.Unsafe;
import io.questdb.std.str.LPSZ;
import io.questdb.std.str.Utf8Sequence;
import io.questdb.std.str.Utf8s;
import io.questdb.test.AbstractCairoTest;
import io.questdb.test.cairo.DefaultTestCairoConfiguration;
import io.questdb.test.std.TestFilesFacadeImpl;
import io.questdb.test.tools.TestUtils;
import org.junit.Assert;
import org.junit.Test;

import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;

public class TouchTableFunctionTest extends AbstractCairoTest {

    private static final DefaultSqlExecutionCircuitBreakerConfiguration BREAKER_CONFIGURATION = new DefaultSqlExecutionCircuitBreakerConfiguration() {
        @Override
        public int getCircuitBreakerThrottle() {
            // The server default: a count-throttled check skips the 2M calls after its first.
            return 2_000_000;
        }
    };
    private static final String DDL = "create table x as " +
            "(" +
            "  select" +
            "    rnd_geohash(40) g," +
            "    rnd_double(0)*100 a," +
            "    rnd_symbol(5,4,4,1) b," +
            "    timestamp_sequence(0, 100000000000) k" +
            " from long_sequence(20)" +
            "), index(b) timestamp(k) partition by DAY";

    @Test
    public void testCachedUnreachedQueriesSurviveIoFailureAlterAndDrop() throws Exception {
        final TargetTrackingFilesFacade tff = new TargetTrackingFilesFacade();
        final DefaultTestCairoConfiguration cfg = new DefaultTestCairoConfiguration(root) {
            @Override
            public FilesFacade getFilesFacade() {
                return tff;
            }
        };
        final WorkerPool pool = new WorkerPool(() -> 4);
        TestUtils.execute(
                pool,
                (eng, compiler, ctx) -> {
                    setupLazyTestTables(eng, ctx);

                    final String[][] parallelOrProjectionCases = {
                            {"EXPLAIN SELECT touch(SELECT * FROM target)", "6"},
                            {"EXPLAIN SELECT id FROM t WHERE s ~ 'a' AND touch(SELECT * FROM target) IS NOT NULL", "-1"},
                            {"SELECT touch(SELECT * FROM target) FROM empty_t", "0"},
                            {"SELECT touch(SELECT * FROM target) FROM t LIMIT 0", "0"},
                            {"SELECT touch(SELECT * FROM target) FROM t LIMIT 5, 5", "0"},
                            {"SELECT CASE WHEN false THEN touch(SELECT * FROM target) ELSE 'no' END FROM t", "20"},
                            {"SELECT CASE WHEN id = 999 THEN touch(SELECT * FROM target) ELSE 'no' END FROM t", "20"},
                            {"SELECT touch(SELECT * FROM target) FROM t WHERE id = 999", "0"},
                    };
                    final String[][] serialShortCircuitCases = {
                            {"SELECT id FROM t WHERE id = 999 AND touch(SELECT * FROM target) IS NOT NULL", "0"},
                            {"SELECT id FROM t WHERE id > 0 OR touch(SELECT * FROM target) IS NOT NULL", "20"},
                    };

                    final RecordCursorFactory[] factories = new RecordCursorFactory[parallelOrProjectionCases.length + serialShortCircuitCases.length];
                    final int[] expectedRows = new int[factories.length];
                    try (RecordCursorFactory directTouch = compiler.compile("SELECT touch(SELECT * FROM target)", ctx).getRecordCursorFactory()) {
                        for (int i = 0; i < parallelOrProjectionCases.length; i++) {
                            factories[i] = compiler.compile(parallelOrProjectionCases[i][0], ctx).getRecordCursorFactory();
                            expectedRows[i] = Integer.parseInt(parallelOrProjectionCases[i][1]);
                        }
                        final boolean savedParallel = ctx.isParallelFilterEnabled();
                        ctx.setParallelFilterEnabled(false);
                        try {
                            for (int i = 0; i < serialShortCircuitCases.length; i++) {
                                final int idx = parallelOrProjectionCases.length + i;
                                factories[idx] = compiler.compile(serialShortCircuitCases[i][0], ctx).getRecordCursorFactory();
                                expectedRows[idx] = Integer.parseInt(serialShortCircuitCases[i][1]);
                            }
                        } finally {
                            ctx.setParallelFilterEnabled(savedParallel);
                        }

                        // 1. Simulated openRO EIO (errno=5) on target files: unreached plans succeed
                        // with zero opens, while a reached direct touch fails and leaves the engine usable.
                        eng.releaseAllReaders();
                        tff.reset();
                        tff.isFailTargetOpenRO.set(true);
                        try {
                            for (int i = 0; i < factories.length; i++) {
                                final long rows = drainFactory(factories[i], ctx);
                                if (expectedRows[i] >= 0) {
                                    Assert.assertEquals("unexpected rows for factory " + i, expectedRows[i], rows);
                                } else {
                                    Assert.assertTrue("expected non-empty plan for factory " + i, rows > 0);
                                }
                            }
                            Assert.assertEquals(0, tff.targetOpenRO.get());
                            try {
                                drainFactory(directTouch, ctx);
                                Assert.fail("reached touch() must propagate openRO EIO");
                            } catch (CairoException e) {
                                Assert.assertEquals(5, e.getErrno());
                            }
                        } finally {
                            tff.isFailTargetOpenRO.set(false);
                        }

                        // Engine stays healthy after openRO EIO failure.
                        eng.releaseAllReaders();
                        Assert.assertEquals(1, drainFactory(directTouch, ctx));

                        // 2. ALTER TABLE target: unreached cached plans continue succeeding.
                        eng.execute("ALTER TABLE target ADD COLUMN extra INT", ctx);
                        eng.releaseAllReaders();
                        tff.reset();
                        for (int i = 0; i < factories.length; i++) {
                            final long rows = drainFactory(factories[i], ctx);
                            if (expectedRows[i] >= 0) {
                                Assert.assertEquals("unexpected rows after ALTER for factory " + i, expectedRows[i], rows);
                            } else {
                                Assert.assertTrue(rows > 0);
                            }
                        }
                        Assert.assertEquals(0, tff.targetOpenRO.get());

                        // 3. DROP TABLE target: unreached cached plans continue succeeding.
                        eng.execute("DROP TABLE target", ctx);
                        eng.releaseAllReaders();
                        tff.reset();
                        for (int i = 0; i < factories.length; i++) {
                            final long rows = drainFactory(factories[i], ctx);
                            if (expectedRows[i] >= 0) {
                                Assert.assertEquals("unexpected rows after DROP for factory " + i, expectedRows[i], rows);
                            } else {
                                Assert.assertTrue(rows > 0);
                            }
                        }
                        Assert.assertEquals(0, tff.targetOpenRO.get());
                    } finally {
                        for (RecordCursorFactory f : factories) {
                            if (f != null) {
                                f.close();
                            }
                        }
                    }
                },
                cfg,
                LOG
        );
    }

    @Test
    public void testExplainParallelAndSerialSubqueriesSkipTouch() throws Exception {
        final TargetTrackingFilesFacade tff = new TargetTrackingFilesFacade();
        final DefaultTestCairoConfiguration cfg = new DefaultTestCairoConfiguration(root) {
            @Override
            public FilesFacade getFilesFacade() {
                return tff;
            }

            @Override
            public int getSqlPageFrameMaxRows() {
                return 1_000_000;
            }

            @Override
            public int getSqlPageFrameMinRows() {
                return 100_000;
            }
        };
        final WorkerPool pool = new WorkerPool(() -> 4);
        TestUtils.execute(
                pool,
                (eng, compiler, ctx) -> {
                    setupLazyTestTables(eng, ctx);
                    eng.execute(
                            """
                                    CREATE TABLE inner_t AS (
                                        SELECT
                                            x::int AS id,
                                            ('k' || (x % 5))::symbol AS k,
                                            timestamp_sequence('2024-01-01T00:00:00.000000Z', 864_000_000L) AS ts
                                        FROM long_sequence(1_000)
                                    ) TIMESTAMP(ts) PARTITION BY DAY
                                    """,
                            ctx
                    );

                    final String initialTouch;
                    try (RecordCursorFactory f = compiler.compile("SELECT touch(SELECT * FROM target)", ctx).getRecordCursorFactory();
                         RecordCursor c = f.getCursor(ctx)) {
                        Assert.assertTrue(c.hasNext());
                        initialTouch = c.getRecord().getStrA(0).toString();
                    }
                    final int initialLen = initialTouch.length();
                    Assert.assertTrue(initialLen > 10 && initialLen < 1_000);

                    // Each row: {whereClause, expectedPlanToken, expectedCount}
                    final String[][] cases = {
                            {
                                    "id < (SELECT max(length(touch(SELECT * FROM target))) FROM inner_t)",
                                    "Async Group By workers: 4",
                                    Integer.toString(initialLen - 1),
                            },
                            {
                                    "id < (SELECT sum(id) FROM inner_t WHERE id > 0 AND touch(SELECT * FROM target) != '')",
                                    "Async Group By workers: 4",
                                    "1000",
                            },
                            {
                                    "(SELECT sum(id) > 0 FROM inner_t WHERE id > 0 AND touch(SELECT * FROM target) != '')",
                                    "Async Group By workers: 4",
                                    "1000",
                            },
                            {
                                    "id < (SELECT id FROM inner_t WHERE touch(SELECT * FROM target) != '' AND id = 1000)",
                                    "Async Filter workers: 4",
                                    "999",
                            },
                            {
                                    "id < (SELECT count() FROM inner_t WHERE id > 0 AND touch(SELECT * FROM target) != '' GROUP BY k LIMIT 1)",
                                    "Async Group By workers: 4",
                                    "199",
                            },
                            {
                                    "id < (SELECT count() FROM inner_t GROUP BY length(touch(SELECT * FROM target)) LIMIT 1)",
                                    "Async Group By workers: 4",
                                    "999",
                            },
                            {
                                    "id < (SELECT count() FROM inner_t GROUP BY coalesce(touch(SELECT * FROM target), ''::VARCHAR) LIMIT 1)",
                                    "Async Group By workers: 4",
                                    "999",
                            },
                            {
                                    "ts = (SELECT max(ts) FROM inner_t WHERE touch(SELECT * FROM target) != '' AND id = 1)",
                                    "Interval forward scan on: inner_t",
                                    "1",
                            },
                            {
                                    "k IN (SELECT k FROM inner_t WHERE touch(SELECT * FROM target) != '' AND id = 1000)",
                                    "Async Filter workers: 4",
                                    "200",
                            },
                            {
                                    "id < (SELECT id FROM inner_t WHERE id > 0 AND touch(SELECT * FROM target) != '' ORDER BY id DESC LIMIT 1)",
                                    "Async Top K",
                                    "999",
                            },
                    };

                    // 1. Parallel EXPLAIN on eagerly evaluated subqueries must succeed without crashing or touching target.
                    for (String[] c : cases) {
                        final String explainSql = "EXPLAIN SELECT id FROM inner_t WHERE " + c[0];
                        final String plan = readExplainWithZeroTargetIo(compiler, ctx, eng, tff, explainSql);
                        TestUtils.assertContains(plan, c[1]);
                    }

                    // Self-referencing single-table parallel EXPLAIN shape.
                    final String selfExplain = "EXPLAIN SELECT id FROM inner_t WHERE id < (SELECT max(length(touch(SELECT * FROM inner_t))) FROM inner_t)";
                    try (RecordCursorFactory f = compiler.compile(selfExplain, ctx).getRecordCursorFactory();
                         RecordCursor c = f.getCursor(ctx)) {
                        final StringBuilder plan = new StringBuilder();
                        while (c.hasNext()) {
                            plan.append(c.getRecord().getStrA(0)).append('\n');
                        }
                        TestUtils.assertContains(plan, "Async Group By workers: 4");
                        TestUtils.assertContains(plan, "[state-shared]");
                    }

                    // 2. Serial EXPLAIN on the same eagerly evaluated subqueries must also skip touching target.
                    final boolean savedFilter = ctx.isParallelFilterEnabled();
                    final boolean savedGroupBy = ctx.isParallelGroupByEnabled();
                    final boolean savedTopK = ctx.isParallelTopKEnabled();
                    ctx.setParallelFilterEnabled(false);
                    ctx.setParallelGroupByEnabled(false);
                    ctx.setParallelTopKEnabled(false);
                    try {
                        for (String[] c : cases) {
                            final String explainSql = "EXPLAIN SELECT id FROM inner_t WHERE " + c[0];
                            final String plan = readExplainWithZeroTargetIo(compiler, ctx, eng, tff, explainSql);
                            Assert.assertFalse("expected non-empty plan for " + explainSql, plan.isEmpty());
                        }
                    } finally {
                        ctx.setParallelFilterEnabled(savedFilter);
                        ctx.setParallelGroupByEnabled(savedGroupBy);
                        ctx.setParallelTopKEnabled(savedTopK);
                    }

                    // 3. Regular (non-EXPLAIN) parallel execution still evaluates touch() and returns exact results.
                    for (String[] c : cases) {
                        final String countSql = "SELECT count() FROM inner_t WHERE " + c[0];
                        assertQuery(countSql)
                                .withEngine(eng)
                                .withContext(ctx)
                                .noLeakCheck()
                                .noRandomAccess()
                                .expectSize()
                                .returns("count\n" + c[2] + "\n");
                    }

                    // 4. Cached factory reuse across interleaved EXPLAIN and real runs, plus EIO/ALTER/DROP resilience.
                    final String aggSql = "SELECT count() FROM inner_t WHERE id < (SELECT max(length(touch(SELECT * FROM target))) FROM inner_t)";
                    final String aggExplainSql = "EXPLAIN " + aggSql;
                    try (RecordCursorFactory explainFactory = compiler.compile(aggExplainSql, ctx).getRecordCursorFactory();
                         RecordCursorFactory runFactory = compiler.compile(aggSql, ctx).getRecordCursorFactory()) {
                        for (int i = 0; i < 2; i++) {
                            eng.releaseAllReaders();
                            tff.reset();
                            final long bhBefore = AsyncFilterAtom.PRE_TOUCH_BLACK_HOLE.sum();
                            Assert.assertTrue(drainFactory(explainFactory, ctx) > 0);
                            Assert.assertEquals(0, tff.targetOpenRO.get());
                            Assert.assertEquals(0, tff.targetMmap.get());
                            Assert.assertEquals(0L, AsyncFilterAtom.PRE_TOUCH_BLACK_HOLE.sum() - bhBefore);
                        }

                        // Real run touches target and observes initialLen.
                        eng.releaseAllReaders();
                        tff.reset();
                        try (RecordCursor c = runFactory.getCursor(ctx)) {
                            Assert.assertTrue(c.hasNext());
                            Assert.assertEquals(initialLen - 1, c.getRecord().getLong(0));
                            Assert.assertFalse(c.hasNext());
                        }
                        Assert.assertTrue(tff.targetOpenRO.get() > 0);

                        // Add 14 new daily partitions to target so data_pages crosses from 2 digits to 3 digits.
                        eng.execute(
                                "INSERT INTO target SELECT (10_000 + x)::int, (10_000 + x)::long, 'bbbb', 'k1', "
                                        + "timestamp_sequence('2024-01-10T00:00:00.000000Z', 86_400_000_000L) "
                                        + "FROM long_sequence(14)",
                                ctx
                        );
                        final String updatedTouch;
                        try (RecordCursorFactory f = compiler.compile("SELECT touch(SELECT * FROM target)", ctx).getRecordCursorFactory();
                             RecordCursor c = f.getCursor(ctx)) {
                            Assert.assertTrue(c.hasNext());
                            updatedTouch = c.getRecord().getStrA(0).toString();
                        }
                        Assert.assertTrue(
                                "expected touch() length to grow after adding partitions: before=" + initialTouch + ", after=" + updatedTouch,
                                updatedTouch.length() > initialLen
                        );

                        // Cached EXPLAIN still skips target I/O, and cached real factory refreshes to the new length.
                        eng.releaseAllReaders();
                        tff.reset();
                        Assert.assertTrue(drainFactory(explainFactory, ctx) > 0);
                        Assert.assertEquals(0, tff.targetOpenRO.get());
                        Assert.assertEquals(0, tff.targetMmap.get());

                        try (RecordCursor c = runFactory.getCursor(ctx)) {
                            Assert.assertTrue(c.hasNext());
                            Assert.assertEquals(updatedTouch.length() - 1, c.getRecord().getLong(0));
                            Assert.assertFalse(c.hasNext());
                        }

                        // Cached EXPLAIN survives openRO EIO, ALTER TABLE, and DROP TABLE on target.
                        eng.releaseAllReaders();
                        tff.reset();
                        tff.isFailTargetOpenRO.set(true);
                        try {
                            Assert.assertTrue(drainFactory(explainFactory, ctx) > 0);
                            Assert.assertEquals(0, tff.targetOpenRO.get());
                        } finally {
                            tff.isFailTargetOpenRO.set(false);
                        }

                        eng.execute("ALTER TABLE target ADD COLUMN extra INT", ctx);
                        eng.releaseAllReaders();
                        tff.reset();
                        Assert.assertTrue(drainFactory(explainFactory, ctx) > 0);
                        Assert.assertEquals(0, tff.targetOpenRO.get());

                        eng.execute("DROP TABLE target", ctx);
                        eng.releaseAllReaders();
                        tff.reset();
                        Assert.assertTrue(drainFactory(explainFactory, ctx) > 0);
                        Assert.assertEquals(0, tff.targetOpenRO.get());
                    }

                    assertQuery("SELECT count() FROM inner_t")
                            .withEngine(eng)
                            .withContext(ctx)
                            .noLeakCheck()
                            .noRandomAccess()
                            .expectSize()
                            .returns("count\n1000\n");
                },
                cfg,
                LOG
        );
    }

    @Test
    public void testLazyTouchSkipsExplainZeroRowAndUnreachedBranches() throws Exception {
        final TargetTrackingFilesFacade tff = new TargetTrackingFilesFacade();
        final DefaultTestCairoConfiguration cfg = new DefaultTestCairoConfiguration(root) {
            @Override
            public FilesFacade getFilesFacade() {
                return tff;
            }
        };
        final WorkerPool pool = new WorkerPool(() -> 4);
        TestUtils.execute(
                pool,
                (eng, compiler, ctx) -> {
                    setupLazyTestTables(eng, ctx);

                    // Baseline: getCursor() touches nothing; reading row 1 touches target once.
                    try (RecordCursorFactory factory = compiler.compile("SELECT touch(SELECT * FROM target)", ctx).getRecordCursorFactory()) {
                        eng.releaseAllReaders();
                        tff.reset();
                        final long bhBeforeCursor = AsyncFilterAtom.PRE_TOUCH_BLACK_HOLE.sum();
                        try (RecordCursor cursor = factory.getCursor(ctx)) {
                            Assert.assertEquals(0, tff.targetOpenRO.get());
                            Assert.assertEquals(0, tff.targetMmap.get());
                            Assert.assertEquals(0L, AsyncFilterAtom.PRE_TOUCH_BLACK_HOLE.sum() - bhBeforeCursor);

                            Assert.assertTrue(cursor.hasNext());
                            final String touchJson = cursor.getRecord().getStrA(0).toString();
                            Assert.assertFalse(cursor.hasNext());
                            // target holds 5 daily partitions of 1,000 rows: id (4B), l (8B), str (4B len + 20 UTF-16 chars = 44B data + 8B aux), sym (4B), ts (8B).
                            final long pageSize = Files.PAGE_SIZE;
                            final long expectedDataPagesPerPartition = (1_000L * Integer.BYTES + pageSize - 1) / pageSize
                                    + (1_000L * Long.BYTES + pageSize - 1) / pageSize
                                    + (1_000L * (Integer.BYTES + 20L * Character.BYTES) + pageSize - 1) / pageSize
                                    + (1_000L * Long.BYTES + pageSize - 1) / pageSize
                                    + (1_000L * Integer.BYTES + pageSize - 1) / pageSize
                                    + (1_000L * Long.BYTES + pageSize - 1) / pageSize;
                            TestUtils.assertContains(touchJson, "\"data_pages\": " + (5L * expectedDataPagesPerPartition));
                            Assert.assertTrue(tff.targetOpenRO.get() > 0);
                            Assert.assertTrue(tff.targetMmap.get() > 0);
                        }
                    }

                    // getCursor() reads no page of ones; reading row 1 reads each page once.
                    try (RecordCursorFactory factory = compiler.compile("SELECT touch(SELECT * FROM ones)", ctx).getRecordCursorFactory()) {
                        final long bhBeforeCursor = AsyncFilterAtom.PRE_TOUCH_BLACK_HOLE.sum();
                        try (RecordCursor cursor = factory.getCursor(ctx)) {
                            Assert.assertEquals(0L, AsyncFilterAtom.PRE_TOUCH_BLACK_HOLE.sum() - bhBeforeCursor);
                            Assert.assertTrue(cursor.hasNext());
                            final long dataPages = parseOnesDataPages(cursor.getRecord().getStrA(0).toString());
                            Assert.assertFalse(cursor.hasNext());
                            Assert.assertEquals(dataPages, AsyncFilterAtom.PRE_TOUCH_BLACK_HOLE.sum() - bhBeforeCursor);
                        }
                    }

                    // Parallel EXPLAIN plans still report Async Filter and [state-shared], while touching zero pages.
                    for (String parallelExplain : new String[]{
                            "EXPLAIN SELECT id FROM t WHERE s ~ 'a' AND touch(SELECT * FROM target) IS NOT NULL",
                            "EXPLAIN SELECT id FROM t WHERE id > 0 AND touch(SELECT * FROM target) IS NOT NULL",
                    }) {
                        final String plan = readExplainWithZeroTargetIo(compiler, ctx, eng, tff, parallelExplain);
                        TestUtils.assertContains(plan, "Async Filter workers: 4");
                        TestUtils.assertContains(plan, "[state-shared]");
                    }

                    // Serial EXPLAIN, empty table, LIMIT 0 / empty slice, unreached CASE, and 0-match WHERE
                    // perform zero opens, zero mmaps, and zero page faults on target.
                    assertZeroTargetIo(compiler, ctx, eng, tff, "EXPLAIN SELECT touch(SELECT * FROM target)", 6);
                    assertZeroTargetIo(compiler, ctx, eng, tff, "EXPLAIN SELECT touch(SELECT * FROM target) FROM empty_t", 8);
                    assertZeroTargetIo(compiler, ctx, eng, tff, "SELECT touch(SELECT * FROM target) FROM empty_t", 0);
                    assertZeroTargetIo(compiler, ctx, eng, tff, "SELECT touch(SELECT * FROM target) FROM t LIMIT 0", 0);
                    assertZeroTargetIo(compiler, ctx, eng, tff, "SELECT touch(SELECT * FROM target) FROM t LIMIT 5, 5", 0);
                    assertZeroTargetIo(compiler, ctx, eng, tff, "SELECT CASE WHEN false THEN touch(SELECT * FROM target) ELSE 'no' END FROM t", 20);
                    assertZeroTargetIo(compiler, ctx, eng, tff, "SELECT CASE WHEN id = 999 THEN touch(SELECT * FROM target) ELSE 'no' END FROM t", 20);
                    assertZeroTargetIo(compiler, ctx, eng, tff, "SELECT touch(SELECT * FROM target) FROM t WHERE id = 999", 0);
                    assertZeroTargetIo(compiler, ctx, eng, tff, "SELECT touch(SELECT * FROM target) FROM t WHERE sym = 'missing'", 0);

                    final boolean savedParallel = ctx.isParallelFilterEnabled();
                    ctx.setParallelFilterEnabled(false);
                    try {
                        assertZeroTargetIo(compiler, ctx, eng, tff, "SELECT id FROM t WHERE id = 999 AND touch(SELECT * FROM target) IS NOT NULL", 0);
                        assertZeroTargetIo(compiler, ctx, eng, tff, "SELECT id FROM t WHERE id > 0 OR touch(SELECT * FROM target) IS NOT NULL", 20);
                    } finally {
                        ctx.setParallelFilterEnabled(savedParallel);
                    }
                },
                cfg,
                LOG
        );
    }

    @Test
    public void testMultiRowRewindAndReexecutionTouchOnce() throws Exception {
        final TargetTrackingFilesFacade tff = new TargetTrackingFilesFacade();
        final DefaultTestCairoConfiguration cfg = new DefaultTestCairoConfiguration(root) {
            @Override
            public FilesFacade getFilesFacade() {
                return tff;
            }
        };
        final WorkerPool pool = new WorkerPool(() -> 4);
        TestUtils.execute(
                pool,
                (eng, compiler, ctx) -> {
                    // Empty target table returns zero counts.
                    eng.execute("CREATE TABLE empty_target (id INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY", ctx);
                    assertQuery("SELECT touch(SELECT * FROM empty_target)")
                            .withEngine(eng)
                            .withContext(ctx)
                            .noLeakCheck()
                            .expectSize()
                            .returns("""
                                    touch
                                    {"data_pages": 0, "index_key_pages":0, "index_values_pages": 0}
                                    """);

                    setupLazyTestTables(eng, ctx);

                    // Measure exact 1-touch I/O and blackhole delta.
                    final String expectedTouch;
                    final int singleOpenRO;
                    final int singleMmap;
                    final long singleBhDelta;
                    try (RecordCursorFactory single = compiler.compile("SELECT touch(SELECT * FROM target)", ctx).getRecordCursorFactory()) {
                        eng.releaseAllReaders();
                        tff.reset();
                        final long bh0 = AsyncFilterAtom.PRE_TOUCH_BLACK_HOLE.sum();
                        try (RecordCursor c = single.getCursor(ctx)) {
                            Assert.assertTrue(c.hasNext());
                            expectedTouch = c.getRecord().getStrA(0).toString();
                            Assert.assertFalse(c.hasNext());
                        }
                        singleOpenRO = tff.targetOpenRO.get();
                        singleMmap = tff.targetMmap.get();
                        singleBhDelta = AsyncFilterAtom.PRE_TOUCH_BLACK_HOLE.sum() - bh0;
                    }
                    Assert.assertTrue(singleOpenRO > 0);
                    Assert.assertTrue(singleMmap > 0);

                    // 5,000-row projection touches target once (not 5,000x), and toTop() re-reads cached state.
                    try (RecordCursorFactory multi = compiler.compile("SELECT touch(SELECT * FROM target) FROM long_sequence(5_000)", ctx).getRecordCursorFactory()) {
                        eng.releaseAllReaders();
                        tff.reset();
                        final long bh0 = AsyncFilterAtom.PRE_TOUCH_BLACK_HOLE.sum();
                        try (RecordCursor c = multi.getCursor(ctx)) {
                            Assert.assertEquals(0, tff.targetOpenRO.get());
                            Assert.assertEquals(0, tff.targetMmap.get());
                            Assert.assertEquals(0L, AsyncFilterAtom.PRE_TOUCH_BLACK_HOLE.sum() - bh0);

                            long rows = 0;
                            final Record rec = c.getRecord();
                            while (c.hasNext()) {
                                Assert.assertEquals(expectedTouch, rec.getStrA(0).toString());
                                rows++;
                            }
                            Assert.assertEquals(5_000L, rows);
                            Assert.assertEquals(singleOpenRO, tff.targetOpenRO.get());
                            Assert.assertEquals(singleMmap, tff.targetMmap.get());
                            Assert.assertEquals(singleBhDelta, AsyncFilterAtom.PRE_TOUCH_BLACK_HOLE.sum() - bh0);

                            // Second pass via toTop() reuses the cached result without re-touching.
                            tff.reset();
                            final long bhPass2 = AsyncFilterAtom.PRE_TOUCH_BLACK_HOLE.sum();
                            c.toTop();
                            long pass2Rows = 0;
                            while (c.hasNext()) {
                                Assert.assertEquals(expectedTouch, rec.getStrA(0).toString());
                                pass2Rows++;
                            }
                            Assert.assertEquals(5_000L, pass2Rows);
                            Assert.assertEquals(0, tff.targetOpenRO.get());
                            Assert.assertEquals(0, tff.targetMmap.get());
                            Assert.assertEquals(0L, AsyncFilterAtom.PRE_TOUCH_BLACK_HOLE.sum() - bhPass2);
                        }

                        // Re-execution after inserting a new partition refreshes the touch summary.
                        // One row in a new partition adds 1 data page per column (id, l, str, sym, ts),
                        // 1 auxiliary page for str, and 1 index key + 1 index value page regardless of OS page size.
                        eng.execute(
                                "INSERT INTO target VALUES (9999, 9999L, 'bbbbbbbbbbbbbbbbbbbb', 'k1', '2024-01-09T00:00:00.000000Z')",
                                ctx
                        );
                        try (RecordCursor c = multi.getCursor(ctx)) {
                            Assert.assertTrue(c.hasNext());
                            final String updatedTouch = c.getRecord().getStrA(0).toString();
                            Assert.assertNotEquals(expectedTouch, updatedTouch);
                            Assert.assertEquals(addTouchCounts(expectedTouch, 6, 1, 1), updatedTouch);
                        }
                    }

                    // 5,000 rows read each page of ones once, and toTop() reads none.
                    try (RecordCursorFactory multi = compiler.compile("SELECT touch(SELECT * FROM ones) FROM long_sequence(5_000)", ctx).getRecordCursorFactory()) {
                        final long bh0 = AsyncFilterAtom.PRE_TOUCH_BLACK_HOLE.sum();
                        try (RecordCursor c = multi.getCursor(ctx)) {
                            final Record rec = c.getRecord();
                            Assert.assertTrue(c.hasNext());
                            final String onesTouch = rec.getStrA(0).toString();
                            final long dataPages = parseOnesDataPages(onesTouch);
                            long rows = 1;
                            while (c.hasNext()) {
                                Assert.assertEquals(onesTouch, rec.getStrA(0).toString());
                                rows++;
                            }
                            Assert.assertEquals(5_000L, rows);
                            Assert.assertEquals(dataPages, AsyncFilterAtom.PRE_TOUCH_BLACK_HOLE.sum() - bh0);

                            final long bhPass2 = AsyncFilterAtom.PRE_TOUCH_BLACK_HOLE.sum();
                            c.toTop();
                            long pass2Rows = 0;
                            while (c.hasNext()) {
                                Assert.assertEquals(onesTouch, rec.getStrA(0).toString());
                                pass2Rows++;
                            }
                            Assert.assertEquals(5_000L, pass2Rows);
                            Assert.assertEquals(0L, AsyncFilterAtom.PRE_TOUCH_BLACK_HOLE.sum() - bhPass2);
                        }
                    }
                },
                cfg,
                LOG
        );
    }

    @Test
    public void testNoSegfaultWhenAddingNewColumns() throws Exception {
        assertMemoryLeak(() -> {
            execute("""
                    CREATE TABLE t1 AS (
                      SELECT generate_series as t,\s
                             (generate_series % 123456)::int as i\s
                      FROM generate_series('2025-12-25', '2025-12-26', '1s')
                    ) PARTITION BY DAY WAL;
                    """);

            drainWalQueue();

            String query = "select touch(select * from t1);";

            sink.clear();
            TestUtils.printSql(engine, sqlExecutionContext, query, sink);
            TestUtils.assertContains(sink, "data_pages");

            execute("alter table t1 add column f float;");
            drainWalQueue();

            sink.clear();
            TestUtils.printSql(engine, sqlExecutionContext, query, sink);
            TestUtils.assertContains(sink, "data_pages");

            execute("update t1 set f = 5.2f");
            drainWalQueue();

            sink.clear();
            TestUtils.printSql(engine, sqlExecutionContext, query, sink);
            TestUtils.assertContains(sink, "data_pages");
        });
    }

    @Test
    public void testParallelGroupByAndLikeVarcharStress() throws Exception {
        final WorkerPool pool = new WorkerPool(() -> 4);
        TestUtils.execute(
                pool,
                (eng, compiler, ctx) -> {
                    final int rows = 16_000;
                    eng.execute(
                            """
                                    CREATE TABLE t (
                                        id INT,
                                        s STRING,
                                        ts TIMESTAMP
                                    ) TIMESTAMP(ts) PARTITION BY DAY
                                    """,
                            ctx
                    );
                    eng.execute(
                            "INSERT INTO t "
                                    + "SELECT x::int, 'a' || x, timestamp_sequence('2024-01-01T00:00:00.000000Z', 172_800_000L) "
                                    + "FROM long_sequence(" + rows + ")",
                            ctx
                    );
                    eng.execute(
                            """
                                    CREATE TABLE u (
                                        id INT,
                                        ts TIMESTAMP
                                    ) TIMESTAMP(ts) PARTITION BY DAY
                                    """,
                            ctx
                    );
                    eng.execute(
                            "INSERT INTO u SELECT x::int, timestamp_sequence('2024-01-01T00:00:00.000000Z', 1_000_000L) FROM long_sequence(10)",
                            ctx
                    );

                    final String initialTouchU;
                    try (RecordCursorFactory f = compiler.compile("SELECT touch(SELECT * FROM u)", ctx).getRecordCursorFactory();
                         RecordCursor c = f.getCursor(ctx)) {
                        Assert.assertTrue(c.hasNext());
                        initialTouchU = c.getRecord().getStrA(0).toString();
                    }
                    final String initialTouchT;
                    try (RecordCursorFactory f = compiler.compile("SELECT touch(SELECT * FROM t)", ctx).getRecordCursorFactory();
                         RecordCursor c = f.getCursor(ctx)) {
                        Assert.assertTrue(c.hasNext());
                        initialTouchT = c.getRecord().getStrA(0).toString();
                    }
                    final int initialLenU = initialTouchU.length();
                    TestUtils.assertContains(initialTouchU, "\"data_pages\":");
                    TestUtils.assertContains(initialTouchT, "\"data_pages\":");

                    // 1. Direct stateless ASCII Utf8Sequence contract via unwrapped VARCHAR coalesce.
                    try (RecordCursorFactory f = compiler.compile("SELECT coalesce(touch(SELECT * FROM u), ''::VARCHAR)", ctx).getRecordCursorFactory();
                         RecordCursor c = f.getCursor(ctx)) {
                        Assert.assertTrue(c.hasNext());
                        final Record rec = c.getRecord();
                        final Utf8Sequence v = rec.getVarcharA(0);
                        Assert.assertNotNull(v);
                        Assert.assertTrue(v.isAscii());
                        Assert.assertEquals(initialLenU, v.size());
                        Assert.assertEquals(initialTouchU, v.toString());
                        Assert.assertEquals(initialTouchU, v.asAsciiCharSequence().toString());
                        Assert.assertEquals(initialTouchU, rec.getStrA(0).toString());
                        Assert.assertFalse(c.hasNext());
                    }

                    // 2. Multi-partition parallel WHERE with unwrapped VARCHAR consumers (length_bytes, coalesce, CASE, LIKE).
                    for (int i = 0; i < 3; i++) {
                        assertQuery("SELECT count() FROM t WHERE length_bytes(touch(SELECT * FROM u)) = " + initialLenU)
                                .withEngine(eng)
                                .withContext(ctx)
                                .noLeakCheck()
                                .noRandomAccess()
                                .expectSize()
                                .returns("count\n" + rows + "\n");

                        assertQuery("SELECT count() FROM t WHERE coalesce(touch(SELECT * FROM u), ''::VARCHAR) = coalesce(touch(SELECT * FROM u), ''::VARCHAR)")
                                .withEngine(eng)
                                .withContext(ctx)
                                .noLeakCheck()
                                .noRandomAccess()
                                .expectSize()
                                .returns("count\n" + rows + "\n");

                        assertQuery("SELECT count() FROM t WHERE CASE WHEN id >= 0 THEN touch(SELECT * FROM u) ELSE ''::VARCHAR END = '" + initialTouchU + "'")
                                .withEngine(eng)
                                .withContext(ctx)
                                .noLeakCheck()
                                .noRandomAccess()
                                .expectSize()
                                .returns("count\n" + rows + "\n");

                        assertQuery("SELECT count() FROM t WHERE coalesce(touch(SELECT * FROM u), ''::VARCHAR) LIKE '%data_pages%'")
                                .withEngine(eng)
                                .withContext(ctx)
                                .noLeakCheck()
                                .noRandomAccess()
                                .expectSize()
                                .returns("count\n" + rows + "\n");

                        assertQuery("SELECT count() FROM t WHERE coalesce(touch(SELECT * FROM u), ''::VARCHAR) LIKE '%nonexistent%'")
                                .withEngine(eng)
                                .withContext(ctx)
                                .noLeakCheck()
                                .noRandomAccess()
                                .expectSize()
                                .returns("count\n0\n");
                    }

                    // 3. Parallel GROUP BY: INT key (length_bytes), sole VARCHAR key (UnorderedVarcharMap),
                    // and multi-key (OrderedMap).
                    final StringBuilder expectedOrdered = new StringBuilder("grp\tk\tcount\n");
                    for (int g = 0; g < 8; g++) {
                        expectedOrdered.append(g).append('\t').append(initialTouchT).append('\t').append(rows / 8).append('\n');
                    }
                    for (int i = 0; i < 3; i++) {
                        assertQuery("SELECT length_bytes(touch(SELECT * FROM u)) AS len, count() FROM t ORDER BY len")
                                .withEngine(eng)
                                .withContext(ctx)
                                .noLeakCheck()
                                .expectSize()
                                .withPlanContaining("Async Group By workers: 4")
                                .returns("len\tcount\n" + initialLenU + "\t" + rows + "\n");

                        assertQuery("SELECT coalesce(touch(SELECT * FROM t), ''::VARCHAR) AS k, count() FROM t")
                                .withEngine(eng)
                                .withContext(ctx)
                                .noLeakCheck()
                                .expectSize()
                                .withPlanContaining("Async Group By workers: 4")
                                .returns("k\tcount\n" + initialTouchT + "\t" + rows + "\n");

                        assertQuery("SELECT id % 8 AS grp, coalesce(touch(SELECT * FROM t), ''::VARCHAR) AS k, count() FROM t ORDER BY grp")
                                .withEngine(eng)
                                .withContext(ctx)
                                .noLeakCheck()
                                .expectSize()
                                .withPlanContaining("Async Group By workers: 4")
                                .returns(expectedOrdered.toString());
                    }

                    // 4. Re-executing compiled parallel factories after adding partitions updates worker views via offerStateTo().
                    final String lenSql = "SELECT count() FROM t WHERE length_bytes(touch(SELECT * FROM u)) = " + initialLenU;
                    final String eqSql = "SELECT count() FROM t WHERE coalesce(touch(SELECT * FROM u), ''::VARCHAR) = '" + initialTouchU + "'";
                    try (RecordCursorFactory lenFactory = compiler.compile(lenSql, ctx).getRecordCursorFactory();
                         RecordCursorFactory eqFactory = compiler.compile(eqSql, ctx).getRecordCursorFactory()) {
                        try (RecordCursor c = lenFactory.getCursor(ctx)) {
                            Assert.assertTrue(c.hasNext());
                            Assert.assertEquals(rows, c.getRecord().getLong(0));
                            Assert.assertFalse(c.hasNext());
                        }
                        try (RecordCursor c = eqFactory.getCursor(ctx)) {
                            Assert.assertTrue(c.hasNext());
                            Assert.assertEquals(rows, c.getRecord().getLong(0));
                            Assert.assertFalse(c.hasNext());
                        }

                        // Add 10 new daily partitions to u so data_pages crosses from 1 digit to 2 digits and JSON length grows.
                        eng.execute(
                                "INSERT INTO u SELECT (10 + x)::int, timestamp_sequence('2024-01-02T00:00:00.000000Z', 86_400_000_000L) FROM long_sequence(10)",
                                ctx
                        );
                        final String updatedTouchU;
                        try (RecordCursorFactory f = compiler.compile("SELECT touch(SELECT * FROM u)", ctx).getRecordCursorFactory();
                             RecordCursor c = f.getCursor(ctx)) {
                            Assert.assertTrue(c.hasNext());
                            updatedTouchU = c.getRecord().getStrA(0).toString();
                        }
                        Assert.assertTrue(
                                "expected touch() JSON length to grow after adding partitions: before=" + initialTouchU + ", after=" + updatedTouchU,
                                updatedTouchU.length() > initialLenU
                        );

                        try (RecordCursor c = lenFactory.getCursor(ctx)) {
                            Assert.assertTrue(c.hasNext());
                            Assert.assertEquals(0L, c.getRecord().getLong(0));
                            Assert.assertFalse(c.hasNext());
                        }
                        try (RecordCursor c = eqFactory.getCursor(ctx)) {
                            Assert.assertTrue(c.hasNext());
                            Assert.assertEquals(0L, c.getRecord().getLong(0));
                            Assert.assertFalse(c.hasNext());
                        }
                        assertQuery("SELECT count() FROM t WHERE length_bytes(touch(SELECT * FROM u)) = " + updatedTouchU.length())
                                .withEngine(eng)
                                .withContext(ctx)
                                .noLeakCheck()
                                .noRandomAccess()
                                .expectSize()
                                .returns("count\n" + rows + "\n");
                    }
                },
                configuration,
                LOG
        );
    }

    @Test
    public void testParallelTouchSharedCteExplainAndInvalidation() throws Exception {
        final TargetTrackingFilesFacade tff = new TargetTrackingFilesFacade();
        final DefaultTestCairoConfiguration cfg = new DefaultTestCairoConfiguration(root) {
            @Override
            public FilesFacade getFilesFacade() {
                return tff;
            }
        };
        final WorkerPool pool = new WorkerPool(() -> 4);
        TestUtils.execute(
                pool,
                (eng, compiler, ctx) -> {
                    setupLazyTestTables(eng, ctx);

                    final String initialTouch;
                    try (RecordCursorFactory f = compiler.compile("SELECT touch(SELECT * FROM target)", ctx).getRecordCursorFactory();
                         RecordCursor c = f.getCursor(ctx)) {
                        Assert.assertTrue(c.hasNext());
                        initialTouch = c.getRecord().getStrA(0).toString();
                    }

                    // Shared CTE over AsyncGroupByNotKeyed: CROSS JOIN opens primary before shared consumer,
                    // while hash JOIN opens its build side (shared consumer) before openOwner() initializes
                    // the owner. Both orders must succeed without NPE and produce exact results.
                    assertQuery("""
                            WITH g AS (
                                SELECT max(touch(SELECT * FROM target)) AS m
                                FROM t
                            )
                            SELECT g1.m, g2.m AS m2
                            FROM g g1
                            CROSS JOIN g g2
                            """)
                            .withEngine(eng)
                            .withContext(ctx)
                            .noLeakCheck()
                            .expectSize()
                            .noRandomAccess()
                            .returns("m\tm2\n" + initialTouch + "\t" + initialTouch + "\n");

                    assertQuery("""
                            WITH g AS (
                                SELECT max(touch(SELECT * FROM target)) AS m
                                FROM t
                            )
                            SELECT g1.m, g2.m AS m2
                            FROM g g1
                            JOIN g g2 ON g1.m = g2.m
                            """)
                            .withEngine(eng)
                            .withContext(ctx)
                            .noLeakCheck()
                            .expectSize()
                            .noRandomAccess()
                            .returns("m\tm2\n" + initialTouch + "\t" + initialTouch + "\n");

                    // Shared AsyncGroupByNotKeyed consumer on a LATERAL join opens before the primary
                    // owner runs init(), hitting offerStateTo() while sqlExecutionContext is null.
                    assertQuery("""
                            SELECT o.m, l.c
                            FROM (SELECT max(touch(SELECT * FROM target)) AS m, max(id) AS mx FROM t) o
                            JOIN LATERAL (SELECT count() AS c FROM t t2 WHERE t2.id <= o.mx) l
                            """)
                            .withEngine(eng)
                            .withContext(ctx)
                            .noLeakCheck()
                            .noRandomAccess()
                            .returns("m\tc\n" + initialTouch + "\t20\n");

                    // Interleaved EXPLAIN and real execution on a cached parallel WHERE factory:
                    // EXPLAIN skips touching target, real execution touches once and refreshes after INSERT,
                    // and ALTER TABLE propagates TableReferenceOutOfDateException cleanly.
                    final String parallelSql = "SELECT count() FROM t WHERE s ~ 'a' AND touch(SELECT * FROM target) = '" + initialTouch + "'";
                    final String explainParallelSql = "EXPLAIN " + parallelSql;
                    final String plan = readExplainWithZeroTargetIo(compiler, ctx, eng, tff, explainParallelSql);
                    TestUtils.assertContains(plan, "[state-shared]");

                    try (RecordCursorFactory factory = compiler.compile(parallelSql, ctx).getRecordCursorFactory()) {
                        try (RecordCursor c = factory.getCursor(ctx)) {
                            Assert.assertTrue(c.hasNext());
                            Assert.assertEquals(20L, c.getRecord().getLong(0));
                            Assert.assertFalse(c.hasNext());
                        }

                        // Insert a new partition into target: EXPLAIN still touches nothing,
                        // and the next real execution refreshes and observes the new page count.
                        eng.execute(
                                "INSERT INTO target VALUES (9999, 9999L, 'bbbb', 'k1', '2024-01-09T00:00:00.000000Z')",
                                ctx
                        );
                        readExplainWithZeroTargetIo(compiler, ctx, eng, tff, explainParallelSql);

                        try (RecordCursor c = factory.getCursor(ctx)) {
                            Assert.assertTrue(c.hasNext());
                            Assert.assertEquals(0L, c.getRecord().getLong(0));
                            Assert.assertFalse(c.hasNext());
                        }

                        // Altering target invalidates the cached parallel plan cleanly during offerStateTo().
                        eng.execute("ALTER TABLE target ADD COLUMN extra INT", ctx);
                        try (RecordCursor ignored = factory.getCursor(ctx)) {
                            Assert.fail("expected TableReferenceOutOfDateException after ALTER TABLE target");
                        } catch (TableReferenceOutOfDateException expected) {
                            TestUtils.assertContains(expected.getFlyweightMessage(), "target");
                        }
                    }

                    // Engine stays usable after invalidation.
                    assertQuery("SELECT count() FROM t")
                            .withEngine(eng)
                            .withContext(ctx)
                            .noLeakCheck()
                            .expectSize()
                            .noRandomAccess()
                            .returns("count\n20\n");
                },
                cfg,
                LOG
        );
    }

    @Test
    public void testTouchAllGettersAndParallelVarcharComparison() throws Exception {
        final WorkerPool pool = new WorkerPool(() -> 4);
        TestUtils.execute(
                pool,
                (eng, compiler, ctx) -> {
                    setupLazyTestTables(eng, ctx);

                    final String expectedTouch;
                    try (RecordCursorFactory f = compiler.compile("SELECT touch(SELECT * FROM target)", ctx).getRecordCursorFactory();
                         RecordCursor c = f.getCursor(ctx)) {
                        Assert.assertTrue(c.hasNext());
                        expectedTouch = c.getRecord().getStrA(0).toString();
                    }
                    final int expectedLen = expectedTouch.length();

                    // Exercise each getter as the very first call on a fresh lazy cursor.
                    try (RecordCursorFactory f = compiler.compile("SELECT touch(SELECT * FROM target)", ctx).getRecordCursorFactory()) {
                        try (RecordCursor c = f.getCursor(ctx)) {
                            Assert.assertTrue(c.hasNext());
                            Assert.assertEquals(expectedTouch, c.getRecord().getStrB(0).toString());
                        }
                        try (RecordCursor c = f.getCursor(ctx)) {
                            Assert.assertTrue(c.hasNext());
                            Assert.assertEquals(expectedLen, c.getRecord().getStrLen(0));
                        }
                        try (RecordCursor c = f.getCursor(ctx)) {
                            Assert.assertTrue(c.hasNext());
                            Assert.assertEquals(expectedTouch, Utf8s.toString(c.getRecord().getVarcharA(0)));
                        }
                        try (RecordCursor c = f.getCursor(ctx)) {
                            Assert.assertTrue(c.hasNext());
                            Assert.assertEquals(expectedTouch, Utf8s.toString(c.getRecord().getVarcharB(0)));
                        }
                        try (RecordCursor c = f.getCursor(ctx)) {
                            Assert.assertTrue(c.hasNext());
                            Assert.assertEquals(expectedLen, c.getRecord().getVarcharSize(0));
                        }
                    }

                    // Exercise getStrLen() and getVarcharSize() via SQL.
                    assertQuery("SELECT length(touch(SELECT * FROM target)) AS str_len, length_bytes(touch(SELECT * FROM target)) AS vc_size")
                            .withEngine(eng)
                            .withContext(ctx)
                            .noLeakCheck()
                            .expectSize()
                            .returns("str_len\tvc_size\n" + expectedLen + "\t" + expectedLen + "\n");

                    // Exercise getStrA()/getStrB() and getVarcharA()/getVarcharB() together via SQL.
                    assertQuery("SELECT touch(SELECT * FROM target) = touch(SELECT * FROM target) AS eq")
                            .withEngine(eng)
                            .withContext(ctx)
                            .noLeakCheck()
                            .expectSize()
                            .returns("eq\ntrue\n");

                    assertQuery("SELECT md5(touch(SELECT * FROM target)) = md5(touch(SELECT * FROM target)) AS eq")
                            .withEngine(eng)
                            .withContext(ctx)
                            .noLeakCheck()
                            .expectSize()
                            .returns("eq\ntrue\n");

                    // Exercise getVarcharA() and getVarcharB() across serial and 4-worker parallel filters.
                    eng.execute(
                            "CREATE TABLE vc_t AS ("
                                    + " SELECT x::int AS id,"
                                    + " 'abc' AS s,"
                                    + " CASE WHEN x % 2 = 0 THEN '" + expectedTouch + "'::varchar ELSE 'other'::varchar END AS vc,"
                                    + " timestamp_sequence('2024-01-01T00:00:00.000000Z', 1_000_000L) AS ts"
                                    + " FROM long_sequence(5_000)"
                                    + ") TIMESTAMP(ts) PARTITION BY DAY",
                            ctx
                    );

                    assertQuery("SELECT count() FROM vc_t WHERE vc = touch(SELECT * FROM target)")
                            .withEngine(eng)
                            .withContext(ctx)
                            .noLeakCheck()
                            .noRandomAccess()
                            .expectSize()
                            .returns("count\n2500\n");

                    assertQuery("SELECT count() FROM vc_t WHERE touch(SELECT * FROM target) = vc")
                            .withEngine(eng)
                            .withContext(ctx)
                            .noLeakCheck()
                            .noRandomAccess()
                            .expectSize()
                            .returns("count\n2500\n");

                    assertQuery("SELECT count() FROM vc_t WHERE s ~ 'a' AND vc = touch(SELECT * FROM target)")
                            .withEngine(eng)
                            .withContext(ctx)
                            .noLeakCheck()
                            .noRandomAccess()
                            .expectSize()
                            .returns("count\n2500\n");

                    assertQuery("SELECT count() FROM vc_t WHERE s ~ 'a' AND length_bytes(touch(SELECT * FROM target)) = " + expectedLen + " AND length(touch(SELECT * FROM target)) = " + expectedLen)
                            .withEngine(eng)
                            .withContext(ctx)
                            .noLeakCheck()
                            .noRandomAccess()
                            .expectSize()
                            .returns("count\n5000\n");

                    assertQuery("SELECT count() FROM vc_t WHERE s ~ 'a' AND md5(touch(SELECT * FROM target)) = md5(touch(SELECT * FROM target))")
                            .withEngine(eng)
                            .withContext(ctx)
                            .noLeakCheck()
                            .noRandomAccess()
                            .expectSize()
                            .returns("count\n5000\n");
                },
                configuration,
                LOG
        );
    }

    @Test
    public void testTouchConsecutiveParquetPartitions() throws Exception {
        assertMemoryLeak(() -> {
            setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_ROW_GROUP_SIZE, 1000);
            execute("CREATE TABLE t (x LONG, d DOUBLE, s STRING, v VARCHAR, sym SYMBOL INDEX, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            // 5 row groups in 1970-01-01, 1 row group in 1970-01-02 (fewer than the earlier partition),
            // 3 row groups in 1970-01-03, and a trailing native partition in 1970-01-04.
            execute("INSERT INTO t SELECT rnd_long(), rnd_double(), rnd_str(5, 30, 2), rnd_str(1, 60, 2)::varchar, rnd_symbol('a','b','c'), timestamp_sequence('1970-01-01', 10_000_000L) FROM long_sequence(5000)");
            execute("INSERT INTO t SELECT rnd_long(), rnd_double(), rnd_str(5, 30, 2), rnd_str(1, 60, 2)::varchar, rnd_symbol('a','b','c'), timestamp_sequence('1970-01-02', 10_000_000L) FROM long_sequence(300)");
            execute("INSERT INTO t SELECT rnd_long(), rnd_double(), rnd_str(5, 30, 2), rnd_str(1, 60, 2)::varchar, rnd_symbol('a','b','c'), timestamp_sequence('1970-01-03', 10_000_000L) FROM long_sequence(2500)");
            execute("INSERT INTO t SELECT rnd_long(), rnd_double(), rnd_str(5, 30, 2), rnd_str(1, 60, 2)::varchar, rnd_symbol('a','b','c'), timestamp_sequence('1970-01-04', 3_600_000_000L) FROM long_sequence(10)");
            execute("ALTER TABLE t CONVERT PARTITION TO PARQUET WHERE ts < '1970-01-04'");

            for (String proj : new String[]{"*", "x, v, ts", "s"}) {
                final long[] a = touchCounts("SELECT " + proj + " FROM t WHERE ts IN '1970-01-01'");
                final long[] b = touchCounts("SELECT " + proj + " FROM t WHERE ts IN '1970-01-02'");
                final long[] c = touchCounts("SELECT " + proj + " FROM t WHERE ts IN '1970-01-03'");
                final long[] n = touchCounts("SELECT " + proj + " FROM t WHERE ts IN '1970-01-04'");
                final long[] ab = touchCounts("SELECT " + proj + " FROM t WHERE ts < '1970-01-03'");
                final long[] bc = touchCounts("SELECT " + proj + " FROM t WHERE ts >= '1970-01-02' AND ts < '1970-01-04'");
                final long[] abc = touchCounts("SELECT " + proj + " FROM t WHERE ts < '1970-01-04'");
                final long[] all = touchCounts("SELECT " + proj + " FROM t");
                Assert.assertTrue(a[0] > 0 && b[0] > 0 && c[0] > 0);
                Assert.assertNotEquals(a[0], b[0]);
                for (int i = 0; i < 3; i++) {
                    Assert.assertEquals(a[i] + b[i], ab[i]);
                    Assert.assertEquals(b[i] + c[i], bc[i]);
                    Assert.assertEquals(a[i] + b[i] + c[i], abc[i]);
                    Assert.assertEquals(a[i] + b[i] + c[i] + n[i], all[i]);
                }
            }

            // Two disjoint intervals inside the same row group must touch that row group once.
            final long[] one = touchCounts("SELECT * FROM t WHERE ts IN '1970-01-01T05:40;5m'");
            final long[] two = touchCounts("SELECT * FROM t WHERE ts IN '1970-01-01T05:40;5m;30m;2'");
            Assert.assertEquals(one[0], two[0]);
        });
    }

    @Test
    public void testTouchConsecutiveParquetPartitionsWithDifferentSchemas() throws Exception {
        assertMemoryLeak(() -> {
            setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_ROW_GROUP_SIZE, 1000);
            execute("CREATE TABLE t (x LONG, s STRING, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("INSERT INTO t SELECT rnd_long(), rnd_str(5, 30, 2), timestamp_sequence('1970-01-01', 10_000_000L) FROM long_sequence(2500)");
            execute("INSERT INTO t SELECT rnd_long(), rnd_str(5, 30, 2), timestamp_sequence('1970-01-02', 10_000_000L) FROM long_sequence(500)");
            execute("ALTER TABLE t CONVERT PARTITION TO PARQUET LIST '1970-01-01'");
            execute("ALTER TABLE t ADD COLUMN added LONG");
            execute("UPDATE t SET added = x WHERE ts >= '1970-01-02' AND ts < '1970-01-03'");
            execute("ALTER TABLE t CONVERT PARTITION TO PARQUET LIST '1970-01-02'");

            for (String proj : new String[]{"*", "added, ts", "x, added"}) {
                final long[] a = touchCounts("SELECT " + proj + " FROM t WHERE ts IN '1970-01-01'");
                final long[] b = touchCounts("SELECT " + proj + " FROM t WHERE ts IN '1970-01-02'");
                final long[] ab = touchCounts("SELECT " + proj + " FROM t WHERE ts < '1970-01-03'");
                Assert.assertEquals(a[0] + b[0], ab[0]);
            }
        });
    }

    @Test
    public void testTouchLocalParquetAndNativePartitions() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t AS (SELECT x, 'value'::varchar s, 'a'::symbol sym, timestamp_sequence(0, 3_600_000_000) ts FROM long_sequence(30)), INDEX(sym) TIMESTAMP(ts) PARTITION BY DAY");
            execute("ALTER TABLE t CONVERT PARTITION TO PARQUET LIST '1970-01-01'");
            execute("ALTER TABLE t ADD COLUMN added LONG");
            sink.clear();
            TestUtils.printSql(engine, sqlExecutionContext,
                    "SELECT touch(SELECT x, s, sym, added, ts FROM t WHERE ts IN '1970-01-01')", sink);
            TestUtils.assertContains(sink, "data_pages");
            Assert.assertFalse("parquet chunks must be touched", sink.toString().contains("data_pages\": 0"));
            Assert.assertFalse("parquet partition indexes must be touched", sink.toString().contains("index_key_pages\":0,"));
            sink.clear();
            TestUtils.printSql(engine, sqlExecutionContext, "SELECT touch(SELECT * FROM t)", sink);
            TestUtils.assertContains(sink, "data_pages");
        });
    }

    @Test
    public void testTouchMemoryIncludesUnalignedTailAndChecksCancellation() throws Exception {
        assertMemoryLeak(() -> {
            // Room for two breaker checks, one per 64 pages.
            final long size = 130 * Files.PAGE_SIZE;
            final long address = Unsafe.malloc(size, MemoryTag.NATIVE_DEFAULT);
            try {
                final long boundary = address + Files.PAGE_SIZE - address % Files.PAGE_SIZE;
                Assert.assertEquals(2, PageFrameTouch.touchMemory(boundary - 1, 2, SqlExecutionCircuitBreaker.NOOP_CIRCUIT_BREAKER));
                Assert.assertEquals(1, PageFrameTouch.touchMemory(boundary, Files.PAGE_SIZE, SqlExecutionCircuitBreaker.NOOP_CIRCUIT_BREAKER));
                Assert.assertEquals(0, PageFrameTouch.touchMemory(0, size, SqlExecutionCircuitBreaker.NOOP_CIRCUIT_BREAKER));
                Assert.assertEquals(0, PageFrameTouch.touchMemory(address, 0, SqlExecutionCircuitBreaker.NOOP_CIRCUIT_BREAKER));
                try (CancellingBreaker breaker = new CancellingBreaker(engine, 1)) {
                    try {
                        PageFrameTouch.touchMemory(address, size, breaker);
                        Assert.fail("TOUCH must check cancellation within large chunks");
                    } catch (CairoException e) {
                        Assert.assertTrue(e.isCancellation());
                        Assert.assertEquals(2, breaker.getChecks());
                    }
                }
            } finally {
                Unsafe.free(address, size, MemoryTag.NATIVE_DEFAULT);
            }
        });
    }

    @Test
    public void testTouchStopsAtTheNextCheckAfterCancel() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t AS (SELECT x, 'value'::varchar s, timestamp_sequence(0, 3_600_000_000) ts FROM long_sequence(30)) TIMESTAMP(ts) PARTITION BY DAY");
            execute("ALTER TABLE t CONVERT PARTITION TO PARQUET LIST '1970-01-01'");
            // The parquet frame, one check per parquet column chunk, then the native frame.
            final int checks = 5;
            try (CancellingBreaker breaker = new CancellingBreaker(engine, 0)) {
                touchAll(breaker);
                Assert.assertEquals("time-throttled checks", checks, breaker.getChecks());
            }
            for (int cancelAfter = 1; cancelAfter < checks; cancelAfter++) {
                try (CancellingBreaker breaker = new CancellingBreaker(engine, cancelAfter)) {
                    try {
                        touchAll(breaker);
                        Assert.fail("TOUCH ignored a cancel after check " + cancelAfter);
                    } catch (CairoException e) {
                        Assert.assertTrue(e.isCancellation());
                        Assert.assertEquals(cancelAfter + 1, breaker.getChecks());
                    }
                }
            }
        });
    }

    @Test
    public void testTouchTableNoTimestampColumnSelected() throws Exception {
        assertMemoryLeak(() -> {
            final String query = "select touch(select g,a,b from x where k in '1970-01-22')";
            try {
                execute(DDL, sqlExecutionContext);
                TestUtils.printSql(engine, sqlExecutionContext, query, sink);
            } catch (SqlException ex) {
                TestUtils.assertContains(ex.getFlyweightMessage(), "query does not support framing execution and cannot be pre-touched");
            }
        });
    }

    @Test
    public void testTouchTableThrowOnComplexFilter() throws Exception {
        assertMemoryLeak(() -> {
            final String query = "select touch(select * from x where k in '1970-01-22' and a > 100.0)";
            try {
                execute(DDL, sqlExecutionContext);
                TestUtils.printSql(engine, sqlExecutionContext, query, sink);
            } catch (SqlException ex) {
                TestUtils.assertContains(ex.getFlyweightMessage(), "query does not support framing execution and cannot be pre-touched");
            }
        });
    }

    @Test
    public void testTouchTableTimeInterval() throws Exception {
        assertMemoryLeak(() -> {
            final String query = "select touch(select * from x where k in '1970-01-22')";
            try {
                execute(DDL, sqlExecutionContext);
                TestUtils.printSql(engine, sqlExecutionContext, query, sink);
            } catch (SqlException ex) {
                Assert.fail(ex.getMessage());
            }
        });
    }

    @Test
    public void testTouchTableTimeRange() throws Exception {
        assertMemoryLeak(() -> {
            final String query = "select touch(select * from x where k > '1970-01-18T00:00:00.000000Z')";
            execute(DDL, sqlExecutionContext);
            try {
                TestUtils.printSql(engine, sqlExecutionContext, query, sink);
            } catch (SqlException ex) {
                Assert.fail(ex.getMessage());
            }
        });
    }

    @Test
    public void testTouchUpdateTouchAgain() throws Exception {
        assertMemoryLeak(() -> {

            final String query = "select touch(select * from x)";

            final String ddl2 = "insert into x select * from (" +
                    " select" +
                    " rnd_geohash(40)," +
                    " rnd_double(0)*100," +
                    " 'VTJW'," +
                    " to_timestamp('2019', 'yyyy') t" +
                    " from long_sequence(100)" +
                    ") timestamp (t)";

            try {
                execute(DDL);
                printSql(query);
                execute(ddl2);
                printSql(query);
            } catch (SqlException ex) {
                Assert.fail(ex.getMessage());
            }
        });
    }

    private static String addTouchCounts(String json, long dataDelta, long keyDelta, long valDelta) {
        final long dataPages = parseJsonLong(json, "\"data_pages\": ") + dataDelta;
        final long keyPages = parseJsonLong(json, "\"index_key_pages\":") + keyDelta;
        final long valPages = parseJsonLong(json, "\"index_values_pages\": ") + valDelta;
        return "{\"data_pages\": " + dataPages
                + ", \"index_key_pages\":" + keyPages
                + ", \"index_values_pages\": " + valPages + "}";
    }

    private static void assertZeroTargetIo(
            SqlCompiler compiler,
            SqlExecutionContext ctx,
            CairoEngine eng,
            TargetTrackingFilesFacade tff,
            String sql,
            long expectedRows
    ) throws Exception {
        try (RecordCursorFactory factory = compiler.compile(sql, ctx).getRecordCursorFactory()) {
            eng.releaseAllReaders();
            tff.reset();
            final long bhBefore = AsyncFilterAtom.PRE_TOUCH_BLACK_HOLE.sum();
            final long rows = drainFactory(factory, ctx);
            Assert.assertEquals("unexpected rows for: " + sql, expectedRows, rows);
            Assert.assertEquals("unexpected target openRO for: " + sql, 0, tff.targetOpenRO.get());
            Assert.assertEquals("unexpected target mmap for: " + sql, 0, tff.targetMmap.get());
            Assert.assertEquals("unexpected page touches for: " + sql, 0L, AsyncFilterAtom.PRE_TOUCH_BLACK_HOLE.sum() - bhBefore);
        }
    }

    private static long drainFactory(RecordCursorFactory factory, SqlExecutionContext ctx) throws SqlException {
        long rows = 0;
        try (RecordCursor cursor = factory.getCursor(ctx)) {
            final Record rec = cursor.getRecord();
            final int colCount = factory.getMetadata().getColumnCount();
            final int colType = colCount > 0 ? factory.getMetadata().getColumnType(0) : -1;
            while (cursor.hasNext()) {
                if (colType == ColumnType.STRING) {
                    rec.getStrA(0);
                } else if (colType == ColumnType.INT) {
                    rec.getInt(0);
                }
                rows++;
            }
        }
        return rows;
    }

    private static long parseJsonLong(String json, String key) {
        final int start = json.indexOf(key);
        Assert.assertTrue("missing key " + key + " in " + json, start >= 0);
        int pos = start + key.length();
        int end = pos;
        while (end < json.length() && Character.isDigit(json.charAt(end))) {
            end++;
        }
        return Long.parseLong(json.substring(pos, end));
    }

    // Every byte of ones is 0x01, so touch() adds exactly 1 to PRE_TOUCH_BLACK_HOLE per page it
    // reads. For other tables the sum of signed first bytes depends on the data and the page size.
    private static long parseOnesDataPages(String touchJson) {
        final long dataPages = parseJsonLong(touchJson, "\"data_pages\": ");
        Assert.assertTrue(touchJson, dataPages > 0);
        Assert.assertEquals("{\"data_pages\": " + dataPages + ", \"index_key_pages\":0, \"index_values_pages\": 0}", touchJson);
        return dataPages;
    }

    private static String readExplainWithZeroTargetIo(
            SqlCompiler compiler,
            SqlExecutionContext ctx,
            CairoEngine eng,
            TargetTrackingFilesFacade tff,
            String explainSql
    ) throws Exception {
        final StringBuilder plan = new StringBuilder();
        try (RecordCursorFactory factory = compiler.compile(explainSql, ctx).getRecordCursorFactory()) {
            eng.releaseAllReaders();
            tff.reset();
            final long bhBefore = AsyncFilterAtom.PRE_TOUCH_BLACK_HOLE.sum();
            try (RecordCursor cursor = factory.getCursor(ctx)) {
                final Record rec = cursor.getRecord();
                while (cursor.hasNext()) {
                    plan.append(rec.getStrA(0)).append('\n');
                }
            }
            Assert.assertEquals("unexpected target openRO for: " + explainSql, 0, tff.targetOpenRO.get());
            Assert.assertEquals("unexpected target mmap for: " + explainSql, 0, tff.targetMmap.get());
            Assert.assertEquals("unexpected page touches for: " + explainSql, 0L, AsyncFilterAtom.PRE_TOUCH_BLACK_HOLE.sum() - bhBefore);
        }
        return plan.toString();
    }

    private static void setupLazyTestTables(CairoEngine eng, SqlExecutionContext ctx) throws SqlException {
        eng.execute(
                """
                        CREATE TABLE target AS (
                            SELECT
                                x::int AS id,
                                x::long AS l,
                                'aaaaaaaaaaaaaaaaaaaa' AS str,
                                rnd_symbol('k1', 'k2', 'k3', 'k4') AS sym,
                                timestamp_sequence('2024-01-01T00:00:00.000000Z', 86_400_000_000L / 1000) AS ts
                            FROM long_sequence(5_000)
                        ), INDEX(sym) TIMESTAMP(ts) PARTITION BY DAY
                        """,
                ctx
        );
        eng.execute(
                """
                        CREATE TABLE empty_t (
                            id INT,
                            s STRING,
                            ts TIMESTAMP
                        ) TIMESTAMP(ts) PARTITION BY DAY
                        """,
                ctx
        );
        // 200,000 bytes of 0x01 span several pages at any OS page size, 64 KB on Windows included.
        eng.execute("CREATE TABLE ones AS (SELECT 1::BYTE AS b FROM long_sequence(200_000))", ctx);
        eng.execute(
                """
                        CREATE TABLE t AS (
                            SELECT
                                x::int AS id,
                                'abc' AS s,
                                rnd_symbol('k1', 'k2') AS sym,
                                timestamp_sequence('2024-01-01T00:00:00.000000Z', 60_000_000L) AS ts
                            FROM long_sequence(20)
                        ), INDEX(sym) TIMESTAMP(ts) PARTITION BY DAY
                        """,
                ctx
        );
    }

    private static void touchAll(SqlExecutionCircuitBreaker breaker) throws SqlException {
        final SqlExecutionCircuitBreaker originalBreaker = sqlExecutionContext.getCircuitBreaker();
        ((SqlExecutionContextImpl) sqlExecutionContext).with(breaker);
        try {
            printSql("SELECT touch(SELECT * FROM t)");
        } finally {
            ((SqlExecutionContextImpl) sqlExecutionContext).with(originalBreaker);
        }
    }

    private static long[] touchCounts(String innerQuery) throws SqlException {
        sink.clear();
        TestUtils.printSql(engine, sqlExecutionContext, "SELECT touch(" + innerQuery + ")", sink);
        final String out = sink.toString();
        return new long[]{
                parseJsonLong(out, "\"data_pages\": "),
                parseJsonLong(out, "\"index_key_pages\":"),
                parseJsonLong(out, "\"index_values_pages\": "),
        };
    }

    /**
     * Cancels just after its n-th time-throttled check passes. Count-throttled checks are not
     * counted: at the server default they test once per 2M calls.
     */
    public static class CancellingBreaker extends NetworkSqlExecutionCircuitBreaker {
        private final int cancelAfter;
        private int checks;

        public CancellingBreaker(CairoEngine engine, int cancelAfter) {
            super(engine, BREAKER_CONFIGURATION);
            this.cancelAfter = cancelAfter;
        }

        public int getChecks() {
            return checks;
        }

        @Override
        public void statefulThrowExceptionIfTrippedTimeThrottled() {
            checks++;
            super.statefulThrowExceptionIfTrippedTimeThrottled();
            if (checks == cancelAfter) {
                // A real CANCEL QUERY can land just after a check passes; the next check must see it.
                cancel();
            }
        }
    }

    private static final class TargetTrackingFilesFacade extends TestFilesFacadeImpl {
        // Path writes the separator of the platform, a backslash on Windows.
        private static final String TARGET_DIR = Files.SEPARATOR + "target" + Files.SEPARATOR;
        private static final String TARGET_WAL_DIR = Files.SEPARATOR + "target~";

        final AtomicBoolean isFailTargetOpenRO = new AtomicBoolean();
        final LongHashSet targetFds = new LongHashSet();
        final AtomicInteger targetMmap = new AtomicInteger();
        final AtomicInteger targetOpenRO = new AtomicInteger();

        @Override
        public boolean close(long fd) {
            synchronized (targetFds) {
                targetFds.remove(fd);
            }
            return super.close(fd);
        }

        @Override
        public int errno() {
            if (isFailTargetOpenRO.get()) {
                return 5;
            }
            return super.errno();
        }

        @Override
        public long mmap(long fd, long len, long offset, int flags, int memoryTag) {
            synchronized (targetFds) {
                if (targetFds.contains(fd)) {
                    targetMmap.incrementAndGet();
                }
            }
            return super.mmap(fd, len, offset, flags, memoryTag);
        }

        @Override
        public long openRO(LPSZ name) {
            if (isTargetPath(name)) {
                targetOpenRO.incrementAndGet();
                if (isFailTargetOpenRO.get()) {
                    return -1;
                }
                final long fd = super.openRO(name);
                if (fd > -1) {
                    synchronized (targetFds) {
                        targetFds.add(fd);
                    }
                }
                return fd;
            }
            return super.openRO(name);
        }

        @Override
        public long openRONoCache(LPSZ name) {
            if (isTargetPath(name)) {
                targetOpenRO.incrementAndGet();
                if (isFailTargetOpenRO.get()) {
                    return -1;
                }
                final long fd = super.openRONoCache(name);
                if (fd > -1) {
                    synchronized (targetFds) {
                        targetFds.add(fd);
                    }
                }
                return fd;
            }
            return super.openRONoCache(name);
        }

        void reset() {
            targetOpenRO.set(0);
            targetMmap.set(0);
            synchronized (targetFds) {
                targetFds.clear();
            }
        }

        private static boolean isTargetPath(LPSZ name) {
            if (name == null) {
                return false;
            }
            final String path = name.asAsciiCharSequence().toString();
            return path.contains(TARGET_WAL_DIR) || path.contains(TARGET_DIR);
        }
    }
}
