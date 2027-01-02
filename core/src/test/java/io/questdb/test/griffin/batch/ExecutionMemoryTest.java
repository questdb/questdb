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

import io.questdb.PropertyKey;
import io.questdb.cairo.CairoException;
import io.questdb.cairo.sql.Record;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.griffin.QueryEngine;
import io.questdb.griffin.SqlExecutionContextImpl;
import io.questdb.griffin.batch.ColumnView;
import io.questdb.griffin.batch.ExecutionMemory;
import io.questdb.griffin.batch.KeptDriver;
import io.questdb.griffin.batch.ResultBatch;
import io.questdb.griffin.engine.functions.test.TestLatchedCounterFunctionFactory;
import io.questdb.std.LongList;
import io.questdb.std.MemoryTag;
import io.questdb.std.MemoryTracker;
import io.questdb.std.MemoryTrackerWorkload;
import io.questdb.std.Misc;
import io.questdb.std.ObjList;
import io.questdb.std.QuietCloseable;
import io.questdb.std.Unsafe;
import io.questdb.std.str.StringSink;
import io.questdb.test.tools.TestUtils;
import org.junit.Assert;
import org.junit.Test;

import java.util.Arrays;
import java.util.Objects;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;

/**
 * What the expressions and the runs of the first driver leave to the next execution.
 */
public class ExecutionMemoryTest extends AbstractKeptMemoryTest {
    private static final String FEW_ROWS = "CREATE TABLE f AS (SELECT x v, x::DOUBLE d, timestamp_sequence(0, 1_000_000) ts FROM long_sequence(50))"
            + " TIMESTAMP(ts) PARTITION BY DAY";

    public ExecutionMemoryTest() {
        super(
                false,
                "SELECT v, w FROM t WHERE v <= $1::LONG AND k > 2",
                "SELECT v + k a, v / 3.0 b, w || s c FROM t WHERE v <= $1::LONG",
                "SELECT v, k FROM t WHERE v <= $1::LONG AND s = 's3' AND w LIKE '%1%'",
                "SELECT v % 7 a, upper(w) b FROM t WHERE v <= $1::LONG AND v % 3 = 1",
                "SELECT v FROM t WHERE v <= $1::LONG AND s IN (SELECT s FROM t WHERE v + 1 < 4)",
                "SELECT v + 1 a FROM t WHERE v <= $1::LONG UNION ALL SELECT v - 1 FROM t WHERE v <= $1::LONG AND k = 4"
        );
    }

    /**
     * A defect in a morsel behind the rows that a LIMIT reads may fail the query or not, but the next execution finds
     * nothing of what the failed call may have left half changed.
     */
    @Test(timeout = 60_000)
    public void testADefectBehindALimitLeavesNothing() throws Exception {
        setProperty(PropertyKey.CAIRO_SQL_PAGE_FRAME_MAX_ROWS, 512);
        final AtomicReference<CountDownLatch> defect = new AtomicReference<>();
        final AtomicReference<CountDownLatch> stopReady = new AtomicReference<>();
        final AtomicReference<CountDownLatch> workerAtDefect = new AtomicReference<>();
        final AtomicReference<Thread> ownerThread = new AtomicReference<>();
        final AtomicBoolean waitDefectBeforeLimit = new AtomicBoolean();
        TestLatchedCounterFunctionFactory.reset(new TestLatchedCounterFunctionFactory.Callback() {
            @Override
            public boolean canReadAhead() {
                return true;
            }

            @Override
            public boolean onGet(Record rec, int count) {
                final CountDownLatch failed = defect.get();
                if (failed == null) {
                    return true;
                }
                final CountDownLatch gate = stopReady.get();
                if (rec.getLong(0) > 512) {
                    if (gate != null) {
                        if (Thread.currentThread() == ownerThread.get()) {
                            return true;
                        }
                        final CountDownLatch ready = workerAtDefect.get();
                        if (ready != null) {
                            ready.countDown();
                        }
                        try {
                            Assert.assertTrue(gate.await(20, TimeUnit.SECONDS));
                        } catch (InterruptedException e) {
                            throw new AssertionError(e);
                        }
                    }
                    failed.countDown();
                    throw CairoException.critical(CairoException.KERNEL_DEFECT).put("a kernel panicked");
                }
                if (gate != null) {
                    final CountDownLatch ready = workerAtDefect.get();
                    if (ready != null) {
                        try {
                            Assert.assertTrue(ready.await(20, TimeUnit.SECONDS));
                        } catch (InterruptedException e) {
                            throw new AssertionError(e);
                        }
                    }
                } else if (waitDefectBeforeLimit.get()) {
                    // on odd runs the rows of the LIMIT follow the defect; on even runs the defect fires during stop
                    try {
                        Assert.assertTrue(failed.await(20, TimeUnit.SECONDS));
                    } catch (InterruptedException e) {
                        throw new AssertionError(e);
                    }
                }
                return true;
            }
        });
        try {
            assertOnWorkers((engine, compiler, context) -> {
                ownerThread.set(Thread.currentThread());
                engine.getBatchTestHooks().setSmallDataShared(true);
                final String sql = "SELECT v, v + k a FROM t WHERE v > 0 AND test_latched_counter() LIMIT 5";
                try (RecordCursorFactory factory = compile(sql, compiler, context)) {
                    final long compiled = idleMemory();
                    final String expected = rows(factory, context);
                    Assert.assertEquals(5, expected.lines().count());
                    int silentSuccesses = 0;
                    for (int i = 0; i < 10; i++) {
                        Assert.assertTrue("an execution leaves its objects", idleMemory() > compiled);
                        defect.set(new CountDownLatch(1));
                        final boolean isSilent = (i & 1) == 0;
                        waitDefectBeforeLimit.set(!isSilent);
                        final CountDownLatch gate = isSilent ? new CountDownLatch(1) : null;
                        if (isSilent) {
                            workerAtDefect.set(new CountDownLatch(1));
                            stopReady.set(gate);
                            engine.getBatchTestHooks().setStopWaitObserver(gate::countDown);
                        } else {
                            workerAtDefect.set(null);
                            stopReady.set(null);
                            engine.getBatchTestHooks().setStopWaitObserver(null);
                        }
                        try {
                            Assert.assertEquals(expected, rows(factory, context));
                            silentSuccesses++;
                        } catch (CairoException e) {
                            Assert.assertTrue(e.getFlyweightMessage().toString(), e.isKernelDefect());
                        } finally {
                            if (gate != null) {
                                gate.countDown();
                            }
                            engine.getBatchTestHooks().setStopWaitObserver(null);
                            stopReady.set(null);
                            workerAtDefect.set(null);
                        }
                        Assert.assertEquals(0, defect.get().getCount());
                        Assert.assertEquals(compiled, idleMemory());
                        defect.set(null);
                        Assert.assertEquals(expected, rows(factory, context));
                    }
                    Assert.assertTrue("expected silent defect behind LIMIT", silentSuccesses > 0);
                } finally {
                    engine.getBatchTestHooks().setSmallDataShared(false);
                }
            });
        } finally {
            TestLatchedCounterFunctionFactory.reset(null);
        }
    }

    /**
     * A defect raised while one driver runs alone or during a cursor rewind leaves no kept objects behind.
     */
    @Test(timeout = 60_000)
    public void testADefectInSoloDriverAndRewindLeavesNothing() throws Exception {
        final AtomicBoolean failNow = new AtomicBoolean();
        TestLatchedCounterFunctionFactory.reset(new TestLatchedCounterFunctionFactory.Callback() {
            @Override
            public boolean canReadAhead() {
                return true;
            }

            @Override
            public boolean onGet(Record rec, int count) {
                if (failNow.get()) {
                    throw CairoException.critical(CairoException.KERNEL_DEFECT).put("solo kernel defect");
                }
                return true;
            }
        });
        try {
            assertMemoryLeak(() -> {
                execute(FEW_ROWS);
                final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
                sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
                try (RecordCursorFactory factory = select("SELECT v, v + 1 a FROM f WHERE v > 0 AND test_latched_counter()")) {
                    final long compiled = idleMemory();
                    final String expected = rows(factory, sqlExecutionContext);
                    Assert.assertTrue("warm execution leaves objects", idleMemory() > compiled);
                    // Defect during solo execution (`nextAlone`)
                    failNow.set(true);
                    final CairoException solo = Assert.assertThrows(CairoException.class, () -> rows(factory, sqlExecutionContext));
                    Assert.assertTrue(solo.isKernelDefect());
                    Assert.assertEquals(compiled, idleMemory());
                    // Recover and warm up again, then trigger defect after rewind (`toTop`)
                    failNow.set(false);
                    Assert.assertEquals(expected, rows(factory, sqlExecutionContext));
                    Assert.assertTrue(idleMemory() > compiled);
                    try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                        Assert.assertTrue(cursor.hasNext());
                        failNow.set(true);
                        cursor.toTop();
                        final CairoException rewound = Assert.assertThrows(CairoException.class, () -> {
                            while (cursor.hasNext()) {
                                cursor.getRecord().getLong(0);
                            }
                        });
                        Assert.assertTrue(rewound.isKernelDefect());
                    }
                    Assert.assertEquals(compiled, idleMemory());
                    failNow.set(false);
                    Assert.assertEquals(expected, rows(factory, sqlExecutionContext));
                } finally {
                    sqlExecutionContext.setQueryEngine(previousEngine);
                }
            });
        } finally {
            TestLatchedCounterFunctionFactory.reset(null);
        }
    }

    /**
     * Re-executing a compiled query with a different {@link MemoryTracker}, including when opening fails under a tight
     * limit, releases every {@code KeptBlock} allocation against its original tracker without leaking.
     */
    @Test(timeout = 60_000)
    public void testKeptBlockSwitchesMemoryTracker() throws Exception {
        assertMemoryLeak(() -> {
            execute(FEW_ROWS);
            final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            try (RecordCursorFactory factory = select("SELECT v + 1 a, d * 2 b FROM f WHERE v > 5 AND d < 40")) {
                final String expected = rows(factory, 1L << 30);
                // Alternate between distinct trackers (with and without tight OOM limits) on the same factory
                for (int i = 0; i < 4; i++) {
                    setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 1L << 20);
                    try (
                            MemoryTracker tracker = engine.getMemoryTrackerProvider().acquire(sqlExecutionContext.getSecurityContext(), 1, MemoryTrackerWorkload.QUERY);
                            SqlExecutionContextImpl own = new SqlExecutionContextImpl(engine, 1)
                    ) {
                        own.with(sqlExecutionContext.getSecurityContext(), null, null, -1, null);
                        own.setMemoryTracker(tracker);
                        own.setQueryEngine(QueryEngine.BATCH);
                        Assert.assertEquals(expected, rows(factory, own));
                        Assert.assertEquals(0, tracker.getUsed());
                    }
                    setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 64);
                    try (
                            MemoryTracker tracker = engine.getMemoryTrackerProvider().acquire(sqlExecutionContext.getSecurityContext(), 1, MemoryTrackerWorkload.QUERY);
                            SqlExecutionContextImpl own = new SqlExecutionContextImpl(engine, 1)
                    ) {
                        own.with(sqlExecutionContext.getSecurityContext(), null, null, -1, null);
                        own.setMemoryTracker(tracker);
                        own.setQueryEngine(QueryEngine.BATCH);
                        final CairoException oom = Assert.assertThrows(CairoException.class, () -> rows(factory, own));
                        Assert.assertTrue(oom.getFlyweightMessage().toString(), oom.isOutOfMemory());
                        Assert.assertEquals(0, tracker.getUsed());
                    }
                }
                setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 0);
                Assert.assertEquals(expected, rows(factory, sqlExecutionContext));
            } finally {
                setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 0);
                sqlExecutionContext.setQueryEngine(previousEngine);
            }
        });
    }

    @Test(timeout = 120_000)
    public void testEveryAllocationMayFail() throws Exception {
        // the limit grows by less than an allocation takes, so that it refuses each one of the query in its turn
        final int step = 64;
        assertMemoryLeak(() -> {
            execute("CREATE TABLE f AS (SELECT x::INT k, x v, x::DOUBLE d, 's'::SYMBOL s, timestamp_sequence(0, 1_000_000) ts"
                    + " FROM long_sequence(3)) TIMESTAMP(ts) PARTITION BY DAY");
            sqlExecutionContext.getBindVariableService().setLong(0, 1);
            final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            try {
                // a program that reads no column, and finds all that it needs
                final String constant = "SELECT $1::LONG + 1 a FROM f";
                for (String sql : new String[]{
                        "SELECT v FROM f WHERE v > 1 AND d < 9",
                        "SELECT v + k a, d / 3 b, s FROM f WHERE k > 1 AND s = 's'",
                        constant,
                        "SELECT a.v + b.v x FROM f a JOIN f b ON a.v = b.v WHERE a.k > 1",
                        "SELECT a.v + b.v x FROM f a LEFT JOIN f b ON a.v = b.v AND a.d + b.d > 4 WHERE a.k > 1",
                }) {
                    final String expected;
                    final long idle;
                    try (RecordCursorFactory factory = select(sql)) {
                        final long compiled = operatorMemory();
                        expected = rows(factory, sqlExecutionContext);
                        // under a limit the scan reads its frame through a source, which keeps the addresses of the columns
                        Assert.assertEquals(sql, expected, rows(factory, 1L << 30));
                        Assert.assertEquals(sql, expected, rows(factory, 0));
                        idle = operatorMemory() - compiled;
                    }
                    try (RecordCursorFactory factory = select(sql)) {
                        final long compiled = operatorMemory();
                        // the first execution finds nothing, and neither does one after a failure, so each one pays for all
                        int refused = 0;
                        while (true) {
                            try {
                                Assert.assertEquals(sql, expected, rows(factory, (refused + 1L) * step));
                                break;
                            } catch (CairoException e) {
                                Assert.assertTrue(e.getFlyweightMessage().toString(), e.isOutOfMemory());
                                refused++;
                            }
                        }
                        Assert.assertTrue(sql + ", refused=" + refused, refused > 10);
                        // only the constant program fits in 8 bytes on a warm run; every other query (including the
                        // 3-row filter, whose row-sized BatchMapping takes 12 bytes) fails at 8 bytes and leaves nothing behind
                        try {
                            Assert.assertEquals(sql, expected, rows(factory, Long.BYTES));
                            Assert.assertSame(constant, sql);
                        } catch (CairoException e) {
                            Assert.assertTrue(e.isOutOfMemory());
                            Assert.assertNotSame(constant, sql);
                        }
                        for (int i = 0; i < 3; i++) {
                            Assert.assertEquals(sql, expected, rows(factory, i == 0 ? 1L << 30 : 0));
                        }
                        Assert.assertEquals(sql, idle, operatorMemory() - compiled);
                    }
                }
                // verify the exact warm footprint of the 3-row filter (3 * Integer.BYTES = 12 bytes for BatchMapping)
                // on zero-copy mmap when warmed at a low-share limit that keeps Rust expression state + shifted column descriptors warm
                final String prevMode = configuration.getBatchReadMode().getName();
                setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_MODE, "mmap");
                try {
                    final String smallFilter = "SELECT v FROM f WHERE v > 1 AND d < 9";
                    try (RecordCursorFactory factory = select(smallFilter)) {
                        final String expected = rows(factory, 2560);
                        final long exactWarmBytes = 3L * Integer.BYTES;
                        final CairoException oom = Assert.assertThrows(CairoException.class, () -> rows(factory, exactWarmBytes - 1));
                        Assert.assertTrue(oom.getFlyweightMessage().toString(), oom.isOutOfMemory());
                        // re-warm kept expression state after the failed run, then verify exactWarmBytes succeeds
                        Assert.assertEquals(expected, rows(factory, 2560));
                        Assert.assertEquals(expected, rows(factory, exactWarmBytes));
                    }
                } finally {
                    setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_MODE, prevMode);
                }
            } finally {
                sqlExecutionContext.setQueryEngine(previousEngine);
            }
        });
    }

    @Test
    public void testAReaderKeepsTheOutputsOfALaterExecution() throws Exception {
        assertMemoryLeak(() -> {
            execute(FEW_ROWS);
            final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            try (RecordCursorFactory factory = select("SELECT v + 1 a, d / 3 b FROM f UNION ALL SELECT v, d FROM f")) {
                final String expected = rows(factory, sqlExecutionContext);
                final long idle = idleMemory();
                for (int i = 0; i < 3; i++) {
                    final QuietCloseable pin;
                    final MemoryTracker tracker;
                    final long address;
                    try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                        tracker = sqlExecutionContext.getMemoryTracker();
                        final ResultBatch result = Objects.requireNonNull(ResultBatch.of(cursor));
                        Assert.assertTrue(result.ensureRows());
                        address = result.contiguousAddress(0, 3);
                        pin = Objects.requireNonNull(Objects.requireNonNull(result.denseColumn(0)).retainData());
                    }
                    // the execution pays for all that the reader holds, also for what it found, and the next one makes its own
                    Assert.assertTrue(tracker.getUsed() > 0);
                    Assert.assertEquals(expected, rows(factory, sqlExecutionContext));
                    Assert.assertEquals(2, Unsafe.getLong(address));
                    Assert.assertEquals(51, Unsafe.getLong(address + 49 * Long.BYTES));
                    pin.close();
                    Assert.assertEquals(0, tracker.getUsed());
                    Assert.assertEquals(idle, idleMemory());
                }
            } finally {
                sqlExecutionContext.setQueryEngine(previousEngine);
            }
        });
    }

    @Test(timeout = 120_000)
    public void testAReaderLetsGoOfItsOutputAsTheExecutionEnds() throws Exception {
        final int rounds = 20_000;
        assertMemoryLeak(() -> {
            execute(FEW_ROWS);
            final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            final AtomicReference<QuietCloseable> pin = new AtomicReference<>();
            final AtomicBoolean hasFailed = new AtomicBoolean();
            final Thread reader = new Thread(() -> {
                for (int i = 0; i < rounds; i++) {
                    QuietCloseable pinned;
                    while ((pinned = pin.get()) == null) {
                        if (hasFailed.get()) {
                            return;
                        }
                        Thread.onSpinWait();
                    }
                    // it lets go just before the cursor closes, as it closes, or later
                    final long end = System.nanoTime() + i % 16_000;
                    while (System.nanoTime() < end) {
                        Thread.onSpinWait();
                    }
                    pinned.close();
                    pin.set(null);
                }
            });
            reader.start();
            try (RecordCursorFactory factory = select("SELECT v + 1 a, d / 3 b FROM f UNION ALL SELECT v, d FROM f")) {
                for (int i = 0; i < rounds; i++) {
                    final MemoryTracker tracker;
                    try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                        tracker = sqlExecutionContext.getMemoryTracker();
                        final ResultBatch result = Objects.requireNonNull(ResultBatch.of(cursor));
                        Assert.assertTrue(result.ensureRows());
                        pin.set(Objects.requireNonNull(Objects.requireNonNull(result.denseColumn(0)).retainData()));
                    }
                    while (pin.get() != null) {
                        Thread.onSpinWait();
                    }
                    Assert.assertEquals("round " + i, 0, tracker.getUsed());
                }
            } catch (Throwable th) {
                hasFailed.set(true);
                throw th;
            } finally {
                sqlExecutionContext.setQueryEngine(previousEngine);
                reader.join();
            }
        });
    }

    @Test
    public void testExecutionsOfFewRowsAllocateNothing() throws Exception {
        setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_MODE, "mmap");
        // the first execution leaves its memory to those after it, but for the list of the rows that a filter keeps
        final Object[][] queries = {
                {"SELECT v FROM f", 0},
                {"SELECT v FROM f LIMIT 1", 0},
                {"SELECT v + k a, d / 3 b FROM f", 0},
                {"SELECT w || k a FROM f", 0},
                {"SELECT v FROM f WHERE v > 0", 1},
                {"SELECT v FROM f WHERE v > 0 AND d > 0", 1},
                {"SELECT v, w FROM f WHERE k % 2 = 1 AND d < 700", 1},
                {"SELECT v + k a, d / 3 b FROM f WHERE v > 0", 1},
                // the outputs of a GROUP BY come from the pool of its consumer
                {"SELECT count() c, sum(v) s, max(d) m FROM f", 0},
                {"SELECT w, count() c, sum(v) s FROM f", 0},
                {"SELECT DISTINCT w FROM f", 0},
                // two GROUP BYs share ExecutionMemory.MAX_IDLE_BYTES
                {"SELECT count() c, sum(s) t FROM (SELECT k, sum(v) s FROM f)", 0},
                {"SELECT ts, sum(v) s FROM f SAMPLE BY 1m", 0},
                {"SELECT k, v, w FROM f ORDER BY v DESC", 0},
                {"SELECT k, v, w FROM f ORDER BY v DESC LIMIT 5", 0},
                {"SELECT s, v, w FROM f LATEST ON ts PARTITION BY s ORDER BY v", 0},
                {"SELECT k, v, w FROM f LATEST ON ts PARTITION BY k ORDER BY v", 0},
                {"SELECT k, sum(v) OVER (PARTITION BY k ORDER BY ts) s FROM f", 0},
                {"SELECT a.v, b.v u FROM f a ASOF JOIN f b", 0},
                {"SELECT a.v, b.v u FROM f a ASOF JOIN f b ON (k)", 0},
                {"SELECT a.v, b.v u FROM f a LT JOIN f b", 0},
        };
        assertMemoryLeak(() -> {
            for (int rows : new int[]{1, 10, 50}) {
                execute("CREATE TABLE f AS (SELECT x::INT k, x v, x::DOUBLE d, ('s' || x % 3)::SYMBOL s, 'a longer value'::VARCHAR w, timestamp_sequence(0, 1_000_000) ts"
                        + " FROM long_sequence(" + rows + ")) TIMESTAMP(ts) PARTITION BY DAY");
                for (int q = 0; q < queries.length; q++) {
                    final String sql = (String) queries[q][0];
                    final int expectedAllocations = (int) queries[q][1];
                    final StringSink expected = expectedFewRows(q, rows);
                    final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
                    sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
                    try (RecordCursorFactory factory = select(sql)) {
                        for (int i = 0; i < 5; i++) {
                            final StringSink actual = new StringSink();
                            final long before = Unsafe.getMallocCount() + Unsafe.getReallocCount();
                            try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                                println(factory.getMetadata(), cursor, actual);
                            }
                            final long allocations = Unsafe.getMallocCount() + Unsafe.getReallocCount() - before;
                            TestUtils.assertEquals(sql, expected, actual);
                            // the second one may still hand the lists of its steps around
                            if (i > 1) {
                                Assert.assertEquals(rows + " rows, execution " + i + ": " + sql, expectedAllocations, (int) allocations);
                            }
                        }
                    } finally {
                        sqlExecutionContext.setQueryEngine(previousEngine);
                    }
                }
                execute("DROP TABLE f");
            }
        });
    }

    /**
     * What Java describes to the native code has bytes for each column too. It stays within the bound of all queries, and
     * the drivers after the first keep none of it.
     */
    @Test
    public void testAQueryOfManyColumnsKeepsLittle() throws Exception {
        final int columns = 400;
        final StringBuilder types = new StringBuilder();
        final StringBuilder names = new StringBuilder();
        final StringBuilder sums = new StringBuilder();
        final StringBuilder equal = new StringBuilder();
        for (int i = 0; i < columns; i++) {
            types.append(", (x % ").append(i % 3 + 2).append(")::").append(i % 2 == 0 ? "SYMBOL" : "INT").append(" c").append(i);
            names.append(i > 0 ? ", " : "").append("w.c").append(i);
            sums.append(", w.c").append(i | 1).append(" + ").append(i).append(" s").append(i);
            equal.append(i > 0 ? " AND " : "").append("w.c").append(i).append(" = o.c").append(i);
        }
        final String[] queries = {
                "SELECT v" + sums + " FROM w",
                "SELECT " + names + ", count(*) n FROM w GROUP BY " + names,
                "SELECT DISTINCT " + names + " FROM w",
                "SELECT * FROM w ORDER BY v % 7, v",
                "SELECT count(*) n, max(o.v) m FROM w JOIN w o ON " + equal,
                "SELECT w.*, o.* FROM w JOIN w o ON w.v = o.v",
                "SELECT w.*, o.* FROM w ASOF JOIN w o ON (c0)",
                "SELECT *, sum(v) OVER (PARTITION BY c1 ORDER BY ts) t FROM w",
                "SELECT * FROM w LATEST ON ts PARTITION BY c1",
                "SELECT * FROM w WHERE v > 0 LATEST ON ts PARTITION BY c0, c1, c2, c3, c4, c5",
        };
        assertOnWorkers((engine, compiler, context) -> {
            engine.execute("CREATE TABLE w AS (SELECT x v, timestamp_sequence(0, 1_000_000) ts" + types + " FROM long_sequence(1_000)) TIMESTAMP(ts) PARTITION BY DAY",
                    context);
            engine.getBatchTestHooks().setSmallDataShared(true);
            for (String sql : queries) {
                final String shown = sql.substring(0, 20) + ".." + sql.substring(sql.length() - 20);
                final long before = idleMemory();
                try (RecordCursorFactory factory = compile(sql, compiler, context)) {
                    final long compiled = idleMemory();
                    final String expected = rows(factory, context);
                    Assert.assertFalse(shown, expected.isEmpty());
                    for (int i = 0; i < 3; i++) {
                        // the tracker of a limit is even once the query pays for the descriptions of all drivers
                        setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, i == 1 ? 1L << 30 : 0);
                        Assert.assertEquals(shown, expected, rows(factory, context));
                        final long idle = idleMemory() - compiled;
                        Assert.assertTrue(shown + ", idle=" + idle, idle <= MAX_IDLE_BYTES);
                    }
                }
                Assert.assertEquals(shown, before, idleMemory());
            }
        });
    }

    /**
     * What stays between two executions does not grow with the number of operators.
     */
    @Test
    public void testManyOperatorsKeepAsLittleAsOne() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE f AS (SELECT x v, ('a longer value ' || x)::VARCHAR w FROM long_sequence(10))");
            final String rows = "SELECT v, w FROM f";
            final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            try (RecordCursorFactory single = select(rows)) {
                final String expected = rows(single, 0);
                try (RecordCursorFactory factory = select(rows + (" INTERSECT " + rows).repeat(100))) {
                    final long compiled = idleMemory();
                    for (int i = 0; i < 3; i++) {
                        Assert.assertEquals(expected, rows(factory, 0));
                        final long idle = idleMemory() - compiled;
                        Assert.assertTrue("idle=" + idle, idle <= MAX_IDLE_BYTES);
                    }
                }
            } finally {
                sqlExecutionContext.setQueryEngine(previousEngine);
            }
        });
    }

    /**
     * A reader may pin a column for longer than its execution runs: neither the next executions nor the end of the factory
     * change what it reads, and the query that computed it pays for it until then.
     */
    @Test
    public void testPinnedColumnsOutliveTheirExecution() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE f AS (SELECT x::INT k, x v, timestamp_sequence(0, 1_000_000) ts FROM long_sequence(1_000)) TIMESTAMP(ts) PARTITION BY DAY");
            setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 1L << 30);
            withQueryEngine(QueryEngine.BATCH, () -> {
                // the outputs of expressions, and those of operators
                for (String sql : new String[]{"SELECT v * 3 + $1::LONG a FROM f", "SELECT sum(v) + $1::LONG s, v FROM f", "SELECT sum(v + $1::LONG) s, v FROM f"}) {
                    sqlExecutionContext.getBindVariableService().setLong(0, 7);
                    final long before = operatorMemory();
                    final ObjList<QuietCloseable> pins = new ObjList<>();
                    try {
                        final LongList addresses = new LongList();
                        final LongList values = new LongList();
                        final MemoryTracker tracker;
                        try (RecordCursorFactory factory = select(sql)) {
                            final String expected = rows(factory, sqlExecutionContext);
                            try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                                tracker = sqlExecutionContext.getMemoryTracker();
                                final ResultBatch batch = Objects.requireNonNull(ResultBatch.of(cursor));
                                while (batch.ensureRows()) {
                                    final ColumnView column = Objects.requireNonNull(batch.denseColumn(0));
                                    pins.add(Objects.requireNonNull(column.retainData()));
                                    final long address = column.getDataAddress() + (long) column.getIdentityStart() * Long.BYTES;
                                    for (int row = 0, n = batch.remaining(); row < n; row++) {
                                        addresses.add(address + (long) row * Long.BYTES);
                                        values.add(batch.peekRow(row).getLong(0));
                                    }
                                    batch.skip(batch.remaining());
                                }
                            }
                            Assert.assertEquals(sql, 1_000, values.size());
                            assertPinned(sql, addresses, values);
                            final long pinned = tracker.getUsed();
                            Assert.assertTrue(sql + ", pinned=" + pinned, pinned >= 1_000 * Long.BYTES);
                            // other values in the same places
                            sqlExecutionContext.getBindVariableService().setLong(0, 8);
                            for (int i = 0; i < 2; i++) {
                                Assert.assertNotEquals(sql, expected, rows(factory, sqlExecutionContext));
                            }
                            sqlExecutionContext.getBindVariableService().setLong(0, 7);
                            Assert.assertEquals(sql, expected, rows(factory, sqlExecutionContext));
                            assertPinned(sql, addresses, values);
                            Assert.assertEquals(sql, pinned, tracker.getUsed());
                        }
                        assertPinned(sql, addresses, values);
                        Assert.assertTrue(sql, operatorMemory() - before >= 1_000 * Long.BYTES);
                        Misc.freeObjListAndClear(pins);
                        Assert.assertEquals(sql, 0, tracker.getUsed());
                        Assert.assertEquals(sql, before, operatorMemory());
                    } finally {
                        Misc.freeObjList(pins);
                    }
                }
            });
        });
    }

    @Test
    public void testSubqueriesShareWhatMayStay() throws Exception {
        assertMemoryLeak(() -> {
            execute(FEW_ROWS);
            final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            // each execution of a sub-query may keep a quarter of what the query keeps, and all of them together no more, but
            // for the allocators: six words for each of seven tags, and the bytes of each tag and of what Java writes
            final int executions = 9;
            final long allocators = executions * (7 * 6 + 7 + 1) * Long.BYTES;
            final StringBuilder sql = new StringBuilder("SELECT v FROM f WHERE v = 7");
            for (int i = 1; i < executions; i++) {
                // six rows for each k
                sql.append(" AND v > (SELECT max(c) FROM (SELECT v % ").append(i).append(" k, count(*) c FROM f WHERE d <= ").append(6 * i)
                        .append(" GROUP BY k))");
            }
            final long before = idleMemory();
            try (RecordCursorFactory factory = select(sql)) {
                final long compiled = idleMemory();
                for (int i = 0; i < 4; i++) {
                    Assert.assertEquals("7", rows(factory, sqlExecutionContext));
                    final long idle = idleMemory() - compiled;
                    Assert.assertTrue("idle=" + idle, 4 * 1024 < idle && idle <= 63 * 1024 + allocators);
                }
            } finally {
                sqlExecutionContext.setQueryEngine(previousEngine);
            }
            Assert.assertEquals(before, idleMemory());
        });
    }

    /**
     * Verifies {@code ExecutionMemory.end()} across all three phases: kept operators under {@code MAX_IDLE_BYTES}
     * always renew so subsequent executions reset cleanly (Phase 3), and per-tag excess shrinks (Phase 1) or destroys
     * (Phase 2) oversized operators while preserving exact results across repeated runs.
     */
    @Test
    public void testExecutionMemoryEndRenewsAndEvictsPhases() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE small_g AS (SELECT (x % 3)::INT k, x v FROM long_sequence(15))");
            execute("CREATE TABLE large_g AS (SELECT x::INT k, x v FROM long_sequence(10_000))");
            final String smallSql = "SELECT k, sum(v) s, count() c FROM small_g GROUP BY k ORDER BY k";
            final String largeGroupSql = "SELECT k, sum(v) s FROM large_g GROUP BY k ORDER BY k";
            final String expectedSmall = "k\ts\tc\n0\t45\t5\n1\t35\t5\n2\t40\t5\n";
            final StringSink expectedLarge = new StringSink();
            expectedLarge.put("k\ts\n");
            for (int x = 1; x <= 10_000; x++) {
                expectedLarge.put(x).put('\t').put(x).put('\n');
            }

            final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            try {
                // Phase 3: kept HashGroups stays under MAX_IDLE_BYTES and renews on every execution.
                final long beforeSmall = idleMemory();
                try (RecordCursorFactory factory = select(smallSql)) {
                    final long compiled = idleMemory();
                    for (int run = 0; run < 4; run++) {
                        final StringSink actual = new StringSink();
                        try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                            println(factory.getMetadata(), cursor, actual);
                        }
                        TestUtils.assertEquals("small run " + run, expectedSmall, actual);
                        final long idle = idleMemory() - compiled;
                        Assert.assertTrue("small run " + run + " idle=" + idle, idle > 0 && idle <= MAX_IDLE_BYTES);
                    }
                }
                Assert.assertEquals(beforeSmall, idleMemory());

                // Phase 1 shrink & Phase 2 destroy: 10_000-key HashGroups exceeds MAX_IDLE_BYTES by itself,
                // so ExecutionMemory.end() shrinks/destroys per-tag excess and recreates cleanly next run.
                final long beforeLarge = idleMemory();
                try (RecordCursorFactory factory = select(largeGroupSql)) {
                    final long compiled = idleMemory();
                    for (int run = 0; run < 3; run++) {
                        final StringSink actual = new StringSink();
                        try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                            println(factory.getMetadata(), cursor, actual);
                        }
                        TestUtils.assertEquals("large run " + run, expectedLarge, actual);
                        final long idle = idleMemory() - compiled;
                        Assert.assertTrue("large run " + run + " idle=" + idle, idle <= MAX_IDLE_BYTES);
                    }
                }
                Assert.assertEquals(beforeLarge, idleMemory());
            } finally {
                sqlExecutionContext.setQueryEngine(previousEngine);
            }
        });
    }

    @Test(timeout = 120_000)
    public void testStoredWindowRowsPinConcurrentUnpinAndSubqueryPinnedMemory() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE w_pin AS (SELECT x v, rpad((x % 11)::VARCHAR, 80, 'p')::VARCHAR w, timestamp_sequence(0, 1_000_000) ts FROM long_sequence(80)) TIMESTAMP(ts) PARTITION BY DAY");
            final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            try {
                // 1) Pin StoredWindow.Rows with live SharedOutput across ExecutionMemory.end() (`leavePinned()`).
                final String sql = "SELECT v, w || '_shared' s, row_number() OVER (ORDER BY v DESC) rn FROM w_pin";
                try (RecordCursorFactory factory = select(sql)) {
                    final String expected = rows(factory, sqlExecutionContext);
                    final long idle = idleMemory();
                    for (int i = 0; i < 3; i++) {
                        final QuietCloseable pin;
                        final MemoryTracker tracker;
                        final long firstV;
                        try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                            tracker = sqlExecutionContext.getMemoryTracker();
                            final ResultBatch result = Objects.requireNonNull(ResultBatch.of(cursor));
                            Assert.assertTrue(result.ensureRows());
                            final ColumnView colV = Objects.requireNonNull(result.denseColumn(0));
                            final ColumnView colS = Objects.requireNonNull(result.denseColumn(1));
                            firstV = Unsafe.getLong(result.contiguousAddress(0, 3));
                            pin = Objects.requireNonNull(colS.retainData());
                            Assert.assertEquals(1L, firstV);
                            Assert.assertNotNull(colV);
                        }
                        // Pinned StoredWindow.Rows keeps ExecutionMemory alive while next execution runs on fresh memory.
                        Assert.assertTrue(tracker.getUsed() > 0);
                        Assert.assertEquals(expected, rows(factory, sqlExecutionContext));
                        pin.close();
                        Assert.assertEquals(0, tracker.getUsed());
                        Assert.assertEquals(idle, idleMemory());
                    }
                }

                // 2) Concurrent unpin race: background thread releases pin before/during/after ExecutionMemory.end().
                final int rounds = 2_000;
                final AtomicReference<QuietCloseable> pinRef = new AtomicReference<>();
                final AtomicBoolean failed = new AtomicBoolean();
                final Thread unpinner = new Thread(() -> {
                    for (int i = 0; i < rounds; i++) {
                        QuietCloseable pinned;
                        while ((pinned = pinRef.get()) == null) {
                            if (failed.get()) {
                                return;
                            }
                            Thread.onSpinWait();
                        }
                        final long end = System.nanoTime() + i % 16_000;
                        while (System.nanoTime() < end) {
                            Thread.onSpinWait();
                        }
                        pinned.close();
                        pinRef.set(null);
                    }
                });
                unpinner.start();
                try (RecordCursorFactory factory = select(sql)) {
                    for (int i = 0; i < rounds; i++) {
                        final MemoryTracker tracker;
                        try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                            tracker = sqlExecutionContext.getMemoryTracker();
                            final ResultBatch result = Objects.requireNonNull(ResultBatch.of(cursor));
                            Assert.assertTrue(result.ensureRows());
                            pinRef.set(Objects.requireNonNull(Objects.requireNonNull(result.denseColumn(1)).retainData()));
                        }
                        while (pinRef.get() != null) {
                            Thread.onSpinWait();
                        }
                        Assert.assertEquals("round " + i, 0, tracker.getUsed());
                    }
                } catch (Throwable th) {
                    failed.set(true);
                    throw th;
                } finally {
                    unpinner.join();
                }

                // 3) Subqueries whose own ExecutionMemory ends while feeding computed variable-width text into outer StoredWindow.
                final String[] subQueries = {
                        """
                        SELECT s.v, s.p, row_number() OVER (ORDER BY s.v DESC) rn
                        FROM (
                            SELECT v, w || '_sub1' p FROM w_pin WHERE v <= 40
                            UNION ALL
                            SELECT v, w || '_sub2' p FROM w_pin WHERE v > 40
                        ) s
                        WHERE s.v >= (SELECT min(c) FROM (SELECT v, count(*) c FROM w_pin GROUP BY v))""",
                        """
                        SELECT a.v, a.w || b.sc p,
                            row_number() OVER (ORDER BY a.v DESC) rn
                        FROM w_pin a
                        CROSS JOIN (SELECT w || '_sc' sc FROM w_pin ORDER BY v DESC LIMIT 1) b""",
                        """
                        SELECT a.v, a.p, b.agg, row_number() OVER (ORDER BY a.v DESC) rn
                        FROM (SELECT v, w || '_l' p FROM w_pin) a
                        JOIN (SELECT (v % 10) k, string_agg(w, ',') agg FROM w_pin GROUP BY v % 10) b
                          ON (a.v % 10) = b.k"""
                };
                for (int q = 0; q < subQueries.length; q++) {
                    final String subSql = subQueries[q];
                    final String expectedSub = expectedPinnedSubquery(q);
                    try (RecordCursorFactory batch = select(subSql)) {
                        for (int i = 0; i < 3; i++) {
                            Assert.assertEquals(subSql, expectedSub, rows(batch, sqlExecutionContext));
                        }
                    }
                }
            } finally {
                sqlExecutionContext.setQueryEngine(previousEngine);
            }
        });
    }

    /**
     * The end of an execution costs a query of one row as much as one of many rows, so it does only what the next
     * execution needs: it renews a state once, however the state's owner released it, and none that no execution used.
     */
    @Test
    public void testAnExecutionRenewsOnlyTheStatesItUsed() throws Exception {
        assertMemoryLeak(() -> {
            final ExecutionMemory memory = new ExecutionMemory(null);
            memory.setNext();
            final LongList excesses = new LongList();
            final KeptDriver driver = new KeptDriver(memory) {
                @Override
                public long create(long allocator) {
                    return memory.calloc(64);
                }

                @Override
                public void destroy(long address) {
                    memory.free(address, 64);
                }

                @Override
                public void renew(long address, long excess) {
                    excesses.add(excess);
                }
            };
            memory.begin(null);
            final long state = driver.open(sqlExecutionContext);
            Assert.assertNull(memory.end(false, null));
            Assert.assertEquals("a state that was used", "[0]", excesses.toString());

            memory.begin(null);
            Assert.assertNull(memory.end(false, null));
            Assert.assertEquals("a state that no one used", "[0]", excesses.toString());

            memory.begin(null);
            Assert.assertEquals(state, driver.open(sqlExecutionContext));
            // as an owner does whose state refers to what other owners renew
            driver.renew();
            driver.release();
            Assert.assertNull(memory.end(false, null));
            Assert.assertEquals("a state that its owner renewed", "[0,0]", excesses.toString());

            memory.begin(null);
            // as an owner does that works with the state of a driver that got no rows
            driver.setBusy(true);
            driver.setBusy(false);
            Assert.assertNull(memory.end(false, null));
            Assert.assertEquals("a state that was used without an open", "[0,0,0]", excesses.toString());

            memory.begin(null);
            final long bytes = memory.calloc(ExecutionMemory.MAX_IDLE_BYTES);
            driver.open(sqlExecutionContext);
            driver.renew();
            driver.release();
            Assert.assertNull(memory.end(false, null));
            Assert.assertEquals("a state that has to free memory", 5, excesses.size());
            Assert.assertEquals("[0,0,0,0,64]", excesses.toString());
            Assert.assertEquals("a state that did not", 0, driver.getAddress());
            memory.begin(null);
            memory.free(bytes, ExecutionMemory.MAX_IDLE_BYTES);
            Assert.assertNull(memory.end(false, null));
            memory.close();
        });
    }

    /**
     * An execution that keeps all of its memory does not look at a block, which its next user writes anew. One that fails
     * frees it with the rest.
     */
    @Test
    public void testAnExecutionThatKeepsItsMemoryLeavesBlocksAlone() throws Exception {
        assertMemoryLeak(() -> {
            final ExecutionMemory memory = new ExecutionMemory(null);
            memory.setNext();
            final StringSink calls = new StringSink();
            final class Block implements ExecutionMemory.Kept {
                private final String name;
                private long address;

                private Block(String name) {
                    this.name = name;
                    this.address = memory.calloc(64);
                    memory.add(this);
                }

                @Override
                public void destroy() {
                    calls.put("destroy ").put(name).put(';');
                    address = memory.free(address, 64);
                    memory.remove(this);
                }

                @Override
                public boolean isBlock() {
                    return true;
                }

                @Override
                public boolean isPinned() {
                    calls.put("pinned ").put(name).put(';');
                    return false;
                }

                @Override
                public void renew() {
                    calls.put("renew ").put(name).put(';');
                }
            }
            memory.begin(null);
            final Block a = new Block("a");
            final Block b = new Block("b");
            Assert.assertNull(memory.end(false, null));
            TestUtils.assertEquals("", calls);
            Assert.assertTrue(a.address != 0 && b.address != 0);
            memory.begin(null);
            Assert.assertNull(memory.end(true, null));
            TestUtils.assertEquals("destroy b;destroy a;", calls);
            Assert.assertEquals(0, a.address | b.address);
            memory.close();
        });
    }

    @Override
    long operatorMemory() {
        return Unsafe.getMemUsedByTag(MemoryTag.NATIVE_DEFAULT);
    }

    private static void assertPinned(String sql, LongList addresses, LongList values) {
        for (int i = 0, n = addresses.size(); i < n; i++) {
            Assert.assertEquals(sql, values.getQuick(i), Unsafe.getLong(addresses.getQuick(i)));
        }
    }

    private static StringSink expectedFewRows(int queryIndex, int rows) {
        final StringSink sink = new StringSink();
        final long sum = (long) rows * (rows + 1) / 2;
        switch (queryIndex) {
            case 0, 4, 5 -> {
                sink.put("v\n");
                for (int x = 1; x <= rows; x++) {
                    sink.put(x).put('\n');
                }
            }
            case 1 -> sink.put("v\n1\n");
            case 2, 7 -> {
                sink.put("a\tb\n");
                for (int x = 1; x <= rows; x++) {
                    sink.put(2L * x).put('\t').put((double) x / 3.0).put('\n');
                }
            }
            case 3 -> {
                sink.put("a\n");
                for (int x = 1; x <= rows; x++) {
                    sink.put("a longer value").put(x).put('\n');
                }
            }
            case 6 -> {
                sink.put("v\tw\n");
                for (int x = 1; x <= rows; x += 2) {
                    sink.put(x).put("\ta longer value\n");
                }
            }
            case 8 -> sink.put("c\ts\tm\n").put(rows).put('\t').put(sum).put('\t').put((double) rows).put('\n');
            case 9 -> sink.put("w\tc\ts\n").put("a longer value\t").put(rows).put('\t').put(sum).put('\n');
            case 10 -> sink.put("w\na longer value\n");
            case 11 -> sink.put("c\tt\n").put(rows).put('\t').put(sum).put('\n');
            case 12 -> sink.put("ts\ts\n1970-01-01T00:00:00.000000Z\t").put(sum).put('\n');
            case 13 -> {
                sink.put("k\tv\tw\n");
                for (int x = rows; x >= 1; x--) {
                    sink.put(x).put('\t').put(x).put("\ta longer value\n");
                }
            }
            case 14 -> {
                sink.put("k\tv\tw\n");
                for (int x = rows; x >= Math.max(1, rows - 4); x--) {
                    sink.put(x).put('\t').put(x).put("\ta longer value\n");
                }
            }
            case 15 -> {
                sink.put("s\tv\tw\n");
                for (int x = Math.max(1, rows - 2); x <= rows; x++) {
                    sink.put('s').put(x % 3).put('\t').put(x).put("\ta longer value\n");
                }
            }
            case 16 -> {
                sink.put("k\tv\tw\n");
                for (int x = 1; x <= rows; x++) {
                    sink.put(x).put('\t').put(x).put("\ta longer value\n");
                }
            }
            case 17 -> {
                sink.put("k\ts\n");
                for (int x = 1; x <= rows; x++) {
                    sink.put(x).put('\t').put((double) x).put('\n');
                }
            }
            case 18, 19 -> {
                sink.put("v\tu\n");
                for (int x = 1; x <= rows; x++) {
                    sink.put(x).put('\t').put(x).put('\n');
                }
            }
            case 20 -> {
                sink.put("v\tu\n");
                for (int x = 1; x <= rows; x++) {
                    sink.put(x).put('\t');
                    if (x == 1) {
                        sink.put("null");
                    } else {
                        sink.put(x - 1);
                    }
                    sink.put('\n');
                }
            }
            default -> throw new AssertionError("unexpected queryIndex: " + queryIndex);
        }
        return sink;
    }

    private static String expectedPinnedSubquery(int queryIndex) {
        final String[] w = new String[81];
        for (int v = 1; v <= 80; v++) {
            final String prefix = String.valueOf(v % 11);
            w[v] = prefix + "p".repeat(80 - prefix.length());
        }
        final String[] lines = new String[80];
        switch (queryIndex) {
            case 0 -> {
                for (int v = 1; v <= 80; v++) {
                    lines[v - 1] = v + "\t" + w[v] + (v <= 40 ? "_sub1" : "_sub2") + "\t" + (81 - v);
                }
            }
            case 1 -> {
                final String sc = w[80] + "_sc";
                for (int v = 1; v <= 80; v++) {
                    lines[v - 1] = v + "\t" + w[v] + sc + "\t" + (81 - v);
                }
            }
            case 2 -> {
                final String[] agg = new String[10];
                for (int k = 0; k < 10; k++) {
                    final StringBuilder sb = new StringBuilder();
                    for (int v = 1; v <= 80; v++) {
                        if (v % 10 == k) {
                            if (!sb.isEmpty()) {
                                sb.append(',');
                            }
                            sb.append(w[v]);
                        }
                    }
                    agg[k] = sb.toString();
                }
                for (int v = 1; v <= 80; v++) {
                    lines[v - 1] = v + "\t" + w[v] + "_l\t" + agg[v % 10] + "\t" + (81 - v);
                }
            }
            default -> throw new AssertionError("unexpected queryIndex: " + queryIndex);
        }
        Arrays.sort(lines);
        return String.join("\n", lines);
    }

    /**
     * The rows under a memory limit of {@code limit} bytes, or without one for 0.
     */
    private String rows(RecordCursorFactory factory, long limit) throws Exception {
        setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, limit);
        try {
            return rows(factory, sqlExecutionContext);
        } finally {
            setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 0);
        }
    }
}
