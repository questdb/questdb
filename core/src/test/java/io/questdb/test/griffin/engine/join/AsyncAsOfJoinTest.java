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

package io.questdb.test.griffin.engine.join;

import io.questdb.PropertyKey;
import io.questdb.cairo.CairoEngine;
import io.questdb.cairo.CairoException;
import io.questdb.cairo.CursorPrinter;
import io.questdb.cairo.sql.AtomicBooleanCircuitBreaker;
import io.questdb.cairo.sql.Record;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.cairo.sql.RecordMetadata;
import io.questdb.cairo.sql.SqlExecutionCircuitBreaker;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.engine.PerWorkerLocks;
import io.questdb.griffin.engine.join.AsyncAsOfJoinAtom;
import io.questdb.griffin.engine.join.AsyncAsOfJoinRecordCursorFactory;
import io.questdb.mp.WorkerPool;
import io.questdb.std.Chars;
import io.questdb.std.MemoryTracker;
import io.questdb.std.Rnd;
import io.questdb.std.str.StringSink;
import io.questdb.test.AbstractCairoTest;
import io.questdb.test.mp.TestWorkerPool;
import io.questdb.test.tools.TestUtils;
import org.junit.After;
import org.junit.Assert;
import org.junit.Before;
import org.junit.Test;

import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;

/**
 * Async AsOf Join against the serial ASOF JOIN algorithms, on seeded random data that covers ties in
 * storage order, keys with no prior row, NULL keys, keys the slave never holds, lookback across
 * partitions and frames, TOLERANCE, master filters (compiled and Java), slave filters on the key,
 * projections, LIMIT, column tops and Parquet partitions on either side.
 */
public class AsyncAsOfJoinTest extends AbstractCairoTest {
    private static final String[] MASTER_FILTERS = {
            "",
            " WHERE t.px > 5",
            " WHERE t.sym IN ('f1', 'r3', 'r7', 'z1', 'late')",
            " WHERE t.px > 3 OR t.sym = 'r1'",
            " WHERE length(t.sym) > 2",
            " WHERE t.sym = 'f2'",
            " WHERE t.sym = 'r4'",
    };
    // the parallel and the serial way of keying the join, and the automatic choice between them
    private static final int[] KEYS_MODES = {
            AsyncAsOfJoinAtom.KEYS_PARALLEL,
            AsyncAsOfJoinAtom.KEYS_SERIAL,
            AsyncAsOfJoinAtom.KEYS_AUTO
    };
    // the most quotes a Parquet slave gets: the prevailing scans decode its row groups again for
    // every master frame that passes them, so the cost grows with quotes times trades
    private static final int MAX_PARQUET_SLAVE_QUOTES = 10_000;
    private static final int PAGE_FRAME_MAX_ROWS = 100;
    // the join of createRareKeyTables()
    private static final String RARE_KEY_JOIN = " t.ts, t.sym, q.bid, q.ts qts FROM trades t ASOF JOIN quotes q ON (sym)";
    private static final String[] SERIAL_HINTS = {"asof_linear", "asof_dense"};
    private static final int[] WALK_MODES = {
            AsyncAsOfJoinRecordCursorFactory.WALK_ALWAYS,
            AsyncAsOfJoinRecordCursorFactory.WALK_NEVER,
            AsyncAsOfJoinRecordCursorFactory.WALK_AUTO
    };

    @Override
    @Before
    public void setUp() {
        // small master page frames and small slave time frames: many of both
        setProperty(PropertyKey.CAIRO_SMALL_SQL_PAGE_FRAME_MIN_ROWS, PAGE_FRAME_MAX_ROWS);
        setProperty(PropertyKey.CAIRO_SMALL_SQL_PAGE_FRAME_MAX_ROWS, PAGE_FRAME_MAX_ROWS);
        setProperty(PropertyKey.CAIRO_SQL_PAGE_FRAME_MIN_ROWS, PAGE_FRAME_MAX_ROWS);
        setProperty(PropertyKey.CAIRO_SQL_PAGE_FRAME_MAX_ROWS, PAGE_FRAME_MAX_ROWS);
        setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_ROW_GROUP_SIZE, PAGE_FRAME_MAX_ROWS);
        setProperty(PropertyKey.CAIRO_PAGE_FRAME_SHARD_COUNT, 2);
        setProperty(PropertyKey.CAIRO_PAGE_FRAME_REDUCE_QUEUE_CAPACITY, 4);
        super.setUp();
        AsyncAsOfJoinRecordCursorFactory.WALK_MODE = AsyncAsOfJoinRecordCursorFactory.WALK_AUTO;
        AsyncAsOfJoinAtom.KEYS_MODE = AsyncAsOfJoinAtom.KEYS_AUTO;
    }

    @Override
    @After
    public void tearDown() throws Exception {
        AsyncAsOfJoinRecordCursorFactory.WALK_MODE = AsyncAsOfJoinRecordCursorFactory.WALK_AUTO;
        AsyncAsOfJoinAtom.KEYS_MODE = AsyncAsOfJoinAtom.KEYS_AUTO;
        super.tearDown();
    }

    @Test
    public void testColumnTops() throws Exception {
        assertFuzz(3, false, false, true);
    }

    @Test
    public void testChoice() throws Exception {
        assertMemoryLeak(() -> {
            final WorkerPool pool = new TestWorkerPool(4);
            TestUtils.execute(
                    pool,
                    (engine, compiler, ctx) -> {
                        engine.execute("CREATE TABLE quotes (ts TIMESTAMP, sym SYMBOL INDEX, ex SYMBOL, bid DOUBLE) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL", ctx);
                        engine.execute("INSERT INTO quotes SELECT '2024-01-01'::timestamp + x * 1_000_000L, 'f' || (x % 10), 'X', x FROM long_sequence(100000)", ctx);
                        engine.execute("CREATE TABLE trades (ts TIMESTAMP, sym SYMBOL, ex SYMBOL, px DOUBLE) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL", ctx);
                        engine.execute("INSERT INTO trades SELECT '2024-01-01'::timestamp + x * 10_000_000L, 'f' || (x % 12), 'X', x FROM long_sequence(9000)", ctx);
                        final String join = " t.ts, t.sym, q.bid FROM trades t ASOF JOIN quotes q ON (sym)";
                        // no hint: the serial default (Dense) is replaced
                        assertPlanContains(engine, ctx, "SELECT" + join, "Async AsOf Join workers: 4\n      symbol: sym=sym\n      select: auto");
                        // a confidently small master keeps the #7423 choice: the index scan
                        assertPlanContains(engine, ctx, "SELECT" + join + " WHERE t.ts IN '2024-01-01T00:00:10'", "AsOf Join Indexed Scan");
                        // ... unless the hint asks
                        assertPlanContains(engine, ctx, "SELECT /*+ asof_parallel(t q) */" + join + " WHERE t.ts IN '2024-01-01T00:00:10'", "select: hint");
                        // every other algorithm hint is kept
                        assertPlanContains(engine, ctx, "SELECT /*+ asof_linear(t q) */" + join, "AsOf Join Light");
                        assertPlanContains(engine, ctx, "SELECT /*+ asof_dense(t q) */" + join, "AsOf Join Dense Single Symbol");
                        assertPlanContains(engine, ctx, "SELECT /*+ asof_fast(t q) */" + join, "AsOf Join Fast");
                        assertPlanContains(engine, ctx, "SELECT /*+ asof_memoized(t q) */" + join, "AsOf Join Memoized Scan");
                        // asof_index over an indexed key: the parallel way's index mode
                        assertPlanContains(engine, ctx, "SELECT /*+ asof_index(t q) */" + join, "lookup: index");
                        // two keys, a non-symbol key, no key: serial
                        assertPlanContains(engine, ctx, "SELECT /*+ asof_parallel(t q) */ t.ts, q.bid FROM trades t ASOF JOIN quotes q ON (sym, ex)", "AsOf Join Dense Dual Symbol");
                        assertParallel(engine, ctx, "SELECT /*+ asof_parallel(t q) */ t.ts, q.bid FROM trades t ASOF JOIN (SELECT ts, sym, bid, bid::long bl FROM quotes) q ON (sym) WHERE t.px::long = q.bl", false);
                        assertParallel(engine, ctx, "SELECT /*+ asof_parallel(t q) */ t.ts, q.bid FROM trades t ASOF JOIN quotes q", false);
                        // a slave filter on a column other than the key: serial
                        assertParallel(engine, ctx, "SELECT /*+ asof_parallel(t q) */" + join.replace("quotes q", "(SELECT * FROM quotes WHERE bid > 5) q"), false);
                        // a master that cannot give page frames: serial
                        assertParallel(engine, ctx, "SELECT /*+ asof_parallel(t q) */" + join.replace("trades t", "(SELECT * FROM trades ORDER BY ts LIMIT 100) t"), false);
                        // switched off
                        setProperty(PropertyKey.CAIRO_SQL_PARALLEL_ASOF_JOIN_ENABLED, "false");
                        assertParallel(engine, ctx, "SELECT /*+ asof_parallel(t q) */" + join, false);
                        assertParallel(engine, ctx, "SELECT" + join, false);
                        setProperty(PropertyKey.CAIRO_SQL_PARALLEL_ASOF_JOIN_ENABLED, "true");
                        assertParallel(engine, ctx, "SELECT" + join, true);
                        // the window join machinery switched off for the context switches it off too
                        ctx.setParallelWindowJoinEnabled(false);
                        try {
                            assertParallel(engine, ctx, "SELECT /*+ asof_parallel(t q) */" + join, false);
                        } finally {
                            ctx.setParallelWindowJoinEnabled(true);
                        }
                    },
                    configuration,
                    LOG
            );
        });
        // one worker: no automatic choice, the hint still applies
        assertMemoryLeak(() -> {
            execute("CREATE TABLE quotes1 (ts TIMESTAMP, sym SYMBOL, bid DOUBLE) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL");
            execute("INSERT INTO quotes1 SELECT '2024-01-01'::timestamp + x * 1_000_000L, 'f' || (x % 10), x FROM long_sequence(1000)");
            execute("CREATE TABLE trades1 (ts TIMESTAMP, sym SYMBOL, px DOUBLE) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL");
            execute("INSERT INTO trades1 SELECT '2024-01-01'::timestamp + x * 10_000_000L, 'f' || (x % 12), x FROM long_sequence(90)");
            assertParallel(engine, sqlExecutionContext, "SELECT t.ts, q.bid FROM trades1 t ASOF JOIN quotes1 q ON (sym)", false);
            assertParallel(engine, sqlExecutionContext, "SELECT /*+ asof_parallel(t q) */ t.ts, q.bid FROM trades1 t ASOF JOIN quotes1 q ON (sym)", true);
            TestUtils.assertSqlCursors(
                    engine,
                    sqlExecutionContext,
                    "SELECT /*+ asof_linear(t q) */ t.ts, t.sym, q.bid, q.ts FROM trades1 t ASOF JOIN quotes1 q ON (sym)",
                    "SELECT /*+ asof_parallel(t q) */ t.ts, t.sym, q.bid, q.ts FROM trades1 t ASOF JOIN quotes1 q ON (sym)",
                    LOG
            );
        });
    }

    @Test
    public void testConstantFalseWindowJoinSlave() throws Exception {
        // The slave is a WINDOW JOIN whose ON clause folds to false: the rows of its master with the aggregate
        // columns spliced on after them. The splice offers time frames, but no concurrent time frame cursor, since
        // page frames carry no memory for the spliced columns. So Async AsOf Join declines it, even when the hint
        // asks for it, and the serial join returns the rows. count() reports 0 for an empty window, so the splice
        // runs in its empty-value mode; max() reports NULL.
        assertMemoryLeak(() -> {
            final WorkerPool pool = new TestWorkerPool(4);
            TestUtils.execute(
                    pool,
                    (engine, compiler, ctx) -> {
                        engine.execute("CREATE TABLE quotes (ts TIMESTAMP, sym SYMBOL, bid DOUBLE) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL", ctx);
                        engine.execute("INSERT INTO quotes SELECT '2024-01-01'::timestamp + x * 1_000_000L, 'f' || (x % 10), x FROM long_sequence(20_000)", ctx);
                        engine.execute("CREATE TABLE trades (ts TIMESTAMP, sym SYMBOL, px DOUBLE) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL", ctx);
                        engine.execute("INSERT INTO trades SELECT '2024-01-01'::timestamp + x * 7_000_000L, 'f' || (x % 12), x FROM long_sequence(3_000)", ctx);
                        // the same join over the table itself runs in parallel: only the splice keeps it serial
                        assertParallel(engine, ctx, "SELECT /*+ asof_parallel(t q) */ t.ts, t.sym, q.bid, q.ts qts FROM trades t ASOF JOIN quotes q ON (sym)", true);
                        final String range = " RANGE BETWEEN 1 MINUTE PRECEDING AND CURRENT ROW";
                        final String[][] splices = {
                                {"count()", "ExtraEmptyValueColumnRecord"},
                                {"max(p.bid)", "ExtraNullColumnRecord"}
                        };
                        for (String[] splice : splices) {
                            final String slave = "(SELECT w.*, " + splice[0] + " n FROM (SELECT ts, sym, bid FROM quotes) w "
                                    + "WINDOW JOIN quotes p ON (1 = 0)" + range + ") q";
                            final String body = " t.ts, t.sym, q.bid, q.n, q.ts qts FROM trades t ASOF JOIN " + slave + " ON (sym)";
                            final String hinted = "SELECT /*+ asof_parallel(t q) */" + body;
                            TestUtils.assertSqlCursors(engine, ctx, "SELECT /*+ asof_linear(t q) */" + body, hinted, LOG);
                            assertNotVacuous(engine, ctx, hinted, "qts");
                            assertPlanContains(engine, ctx, hinted, splice[1]);
                            assertParallel(engine, ctx, hinted, false);
                        }
                    },
                    configuration,
                    LOG
            );
        });
    }

    @Test
    public void testToleranceBoundary() throws Exception {
        // a slave row exactly TOLERANCE before the master row joins, one microsecond older does not;
        // in the span scan, the walk and the automatic choice alike
        assertMemoryLeak(() -> {
            final WorkerPool pool = new TestWorkerPool(4);
            TestUtils.execute(
                    pool,
                    (engine, compiler, ctx) -> {
                        engine.execute("CREATE TABLE quotes (ts TIMESTAMP, sym SYMBOL, bid DOUBLE) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL", ctx);
                        // k0 every 100 s, k1 in between
                        engine.execute("INSERT INTO quotes SELECT '2024-01-01'::timestamp + x * 50_000_000L, CASE WHEN x % 2 = 0 THEN 'k0' ELSE 'k1' END, x "
                                + "FROM long_sequence(2000)", ctx);
                        engine.execute("CREATE TABLE trades (ts TIMESTAMP, sym SYMBOL, px DOUBLE) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL", ctx);
                        // k0 trades 30 s after a k0 quote, every other one a microsecond later
                        engine.execute("INSERT INTO trades SELECT '2024-01-01'::timestamp + x * 100_000_000L + 30_000_000L + (x % 2), 'k0', x "
                                + "FROM long_sequence(900)", ctx);
                        final String body = " t.ts, t.px, q.ts qts, q.bid FROM trades t ASOF JOIN quotes q ON (sym) TOLERANCE 30s";
                        final String parallel = "SELECT /*+ asof_parallel(t q) */" + body;
                        assertParallel(engine, ctx, parallel, true);
                        final StringSink sink = new StringSink();
                        TestUtils.printSql(engine, ctx, "SELECT count(), count(qts) FROM (" + parallel + ")", sink);
                        TestUtils.assertEquals("count\tcount1\n900\t450\n", sink);
                        for (int mode : WALK_MODES) {
                            AsyncAsOfJoinRecordCursorFactory.WALK_MODE = mode;
                            TestUtils.assertSqlCursors(engine, ctx, "SELECT /*+ asof_linear(t q) */" + body, parallel, LOG);
                        }
                    },
                    configuration,
                    LOG
            );
        });
    }

    @Test
    public void testToTopAndSize() throws Exception {
        assertMemoryLeak(() -> {
            final WorkerPool pool = new TestWorkerPool(4);
            TestUtils.execute(
                    pool,
                    (engine, compiler, ctx) -> {
                        createTables(engine, ctx, new Rnd(), false, false, false);
                        for (String where : new String[]{"", " WHERE t.px > 4"}) {
                            final String body = " t.ts, t.sym, q.bid, q.cond, q.st FROM trades t ASOF JOIN quotes q ON (sym)" + where;
                            final String parallel = "SELECT /*+ asof_parallel(t q) */" + body;
                            final StringSink expected = new StringSink();
                            TestUtils.printSql(engine, ctx, "SELECT /*+ asof_linear(t q) */" + body, expected);
                            try (RecordCursorFactory factory = engine.select(parallel, ctx)) {
                                findAtom(factory);
                                try (RecordCursor cursor = factory.getCursor(ctx)) {
                                    // a part, then toTop() and the whole of it, twice
                                    for (int i = 0; i < 1000 && cursor.hasNext(); i++) {
                                        cursor.getRecord().getDouble(2);
                                    }
                                    for (int pass = 0; pass < 2; pass++) {
                                        cursor.toTop();
                                        final StringSink actual = new StringSink();
                                        CursorPrinter.println(cursor, factory.getMetadata(), actual);
                                        TestUtils.assertEquals(expected, actual);
                                    }
                                    // the size, counted without joining
                                    cursor.toTop();
                                    final RecordCursor.Counter counter = new RecordCursor.Counter();
                                    cursor.calculateSize(ctx.getCircuitBreaker(), counter);
                                    Assert.assertEquals(expected.toString().split("\n").length - 1, counter.get());
                                    Assert.assertFalse(cursor.hasNext());
                                }
                            }
                            TestUtils.assertSqlCursors(engine, ctx, "SELECT count() FROM (SELECT /*+ asof_linear(t q) */" + body + ")", "SELECT count() FROM (" + parallel + ")", LOG);
                        }
                    },
                    configuration,
                    LOG
            );
        });
    }

    @Test
    public void testWalkOrSpanScan() throws Exception {
        // the walk serves frames with few master rows against long spans, and is given up for the
        // span scan where every slave row's key joins and the walk would read about as many rows
        setProperty(PropertyKey.CAIRO_SMALL_SQL_PAGE_FRAME_MIN_ROWS, 10_000);
        setProperty(PropertyKey.CAIRO_SMALL_SQL_PAGE_FRAME_MAX_ROWS, 100_000);
        setProperty(PropertyKey.CAIRO_SQL_PAGE_FRAME_MIN_ROWS, 10_000);
        setProperty(PropertyKey.CAIRO_SQL_PAGE_FRAME_MAX_ROWS, 100_000);
        assertMemoryLeak(() -> {
            final WorkerPool pool = new TestWorkerPool(4);
            TestUtils.execute(
                    pool,
                    (engine, compiler, ctx) -> {
                        engine.execute("CREATE TABLE quotes (ts TIMESTAMP, sym SYMBOL, bid DOUBLE) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL", ctx);
                        engine.execute("INSERT INTO quotes SELECT '2024-01-01'::timestamp + x * 100_000L, CASE WHEN x % 2 = 0 THEN 'k0' ELSE 'k' || (x % 400) END, x "
                                + "FROM long_sequence(400000)", ctx);
                        engine.execute("CREATE TABLE trades (ts TIMESTAMP, sym SYMBOL, px DOUBLE) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL", ctx);
                        engine.execute("INSERT INTO trades SELECT '2024-01-01'::timestamp + x * 20_000L + 7, 'k' || ((x * 7) % 400), x FROM long_sequence(2000000)", ctx);
                        final String selective = "SELECT /*+ asof_parallel(t q) */ t.ts, t.sym, q.bid FROM trades t ASOF JOIN quotes q ON (sym) WHERE t.sym = 'k0'";
                        final String dense = "SELECT /*+ asof_parallel(t q) */ t.ts, t.sym, q.bid FROM trades t ASOF JOIN quotes q ON (sym)";
                        try (RecordCursorFactory factory = engine.select(selective, ctx)) {
                            drain(factory, ctx);
                            final AsyncAsOfJoinAtom atom = findAtom(factory);
                            Assert.assertTrue("the walk must serve a selective master", atom.getStatFramesWalk() > 0);
                            Assert.assertEquals(0, atom.getStatWalkAborts());
                        }
                        try (RecordCursorFactory factory = engine.select(dense, ctx)) {
                            drain(factory, ctx);
                            final AsyncAsOfJoinAtom atom = findAtom(factory);
                            Assert.assertTrue("the walk must give up on a dense master", atom.getStatWalkAborts() > 0);
                            Assert.assertTrue(atom.getStatFramesSpan() > 0);
                        }
                        TestUtils.assertSqlCursors(engine, ctx, selective.replace("asof_parallel", "asof_linear"), selective, LOG);
                        TestUtils.assertSqlCursors(engine, ctx, dense.replace("asof_parallel", "asof_dense"), dense, LOG);
                    },
                    configuration,
                    LOG
            );
        });
    }

    // Under each limit the serial ASOF JOIN completes under, the parallel join must complete too and
    // return the rows it returns without a limit; a query that switched to the serial way holds no
    // workers' state and no prevailing summaries by its end. The limits ascend: the serial join's
    // memory does not depend on the limit, so it completes under every limit above the first it
    // completes under. True when some limit made the parallel join switch.
    private static boolean assertCompletesWhereSerialJoinCompletes(
            CairoEngine engine,
            SqlExecutionContext ctx,
            String parallel,
            long... limits
    ) throws SqlException {
        final String serial = parallel.contains("asof_parallel")
                ? parallel.replace("asof_parallel", "asof_linear")
                : parallel.replaceFirst("SELECT", "SELECT /*+ asof_linear(t q) */");
        final StringSink expected = new StringSink();
        TestUtils.printSql(engine, ctx, serial, expected);
        final StringSink actual = new StringSink();
        boolean isSerialCompleting = false;
        boolean switchSeen = false;
        for (int i = 0; i < limits.length; i++) {
            final long limit = limits[i];
            Assert.assertTrue(i == 0 || limits[i - 1] < limit);
            setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, limit);
            try {
                if (!isSerialCompleting) {
                    try {
                        TestUtils.printSql(engine, ctx, serial, actual);
                    } catch (CairoException e) {
                        Assert.assertTrue(e.getFlyweightMessage().toString(), e.isOutOfMemory());
                        LOG.info().$("serial join fails under limit [limit=").$(limit).$(", error=").$(e.getFlyweightMessage()).I$();
                        continue;
                    }
                    TestUtils.assertEquals("serial, limit=" + limit, expected, actual);
                    isSerialCompleting = true;
                }
                try (RecordCursorFactory factory = engine.select(parallel, ctx)) {
                    final AsyncAsOfJoinAtom atom = findAtom(factory);
                    try (RecordCursor cursor = factory.getCursor(ctx)) {
                        try {
                            CursorPrinter.println(cursor, factory.getMetadata(), actual);
                        } catch (CairoException e) {
                            throw new AssertionError("parallel join failed under limit=" + limit + ", where the serial join completes", e);
                        }
                        // the key arrays were built, and the join still went serial
                        final boolean switched = atom.getJoinableCount() > 0 && atom.isSerial();
                        LOG.info().$("limit [limit=").$(limit).$(", switched=").$(switched).$(", serialFrames=").$(atom.getStatFramesSerial()).I$();
                        if (switched) {
                            assertParallelStateReleased(atom);
                        } else {
                            Assert.assertFalse(atom.isParallelStateReleased());
                        }
                        switchSeen |= switched;
                    }
                }
                TestUtils.assertEquals("limit=" + limit, expected, actual);
            } finally {
                setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 0);
            }
        }
        return switchSeen;
    }

    // 10 keys quoted every second for three days and 200 rare keys quoted once, on day 1; trades
    // from day 3, one every 5 seconds: a frame's rare keys find their prevailing rows in the summaries
    private static void createRareKeyTables(CairoEngine engine, SqlExecutionContext ctx, int tradeCount) throws SqlException {
        engine.execute("CREATE TABLE quotes (ts TIMESTAMP, sym SYMBOL, bid DOUBLE) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL", ctx);
        engine.execute("INSERT INTO quotes SELECT '2024-01-01'::timestamp + x * 1_000_000L, 'f' || (x % 10), x FROM long_sequence(250000)", ctx);
        engine.execute("INSERT INTO quotes SELECT '2024-01-01'::timestamp + x * 1_000_000L + 1, 'r' || x, x FROM long_sequence(200)", ctx);
        engine.execute("CREATE TABLE trades (ts TIMESTAMP, sym SYMBOL, px DOUBLE) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL", ctx);
        engine.execute("INSERT INTO trades SELECT '2024-01-03'::timestamp + x * 5_000_000L, CASE WHEN x % 3 = 0 THEN 'f' || (x % 10) "
                + "ELSE 'r' || (x % 230 + 1) END, x FROM long_sequence(" + tradeCount + ")", ctx);
    }

    private static CairoException assertThrows(AsyncAsOfJoinAtom atom, CairoException error, SqlExecutionContext ctx) {
        try {
            atom.switchToSerialOrThrow(error, ctx.getCircuitBreaker());
        } catch (CairoException e) {
            return e;
        }
        throw new AssertionError("expected " + error.getFlyweightMessage() + " to be thrown on");
    }

    // the switched serial way: the workers' per-key state and prevailing caches and the prevailing
    // summaries are freed
    private static void assertParallelStateReleased(AsyncAsOfJoinAtom atom) {
        Assert.assertTrue(atom.isSerial());
        Assert.assertTrue(atom.isParallelStateReleased());
        Assert.assertFalse(atom.getPrevailingSummaries().isAllocated());
        for (int slot = 0, n = atom.getSlotCount(); slot < n; slot++) {
            Assert.assertEquals("slot=" + slot, 0, atom.getKeyTable(slot).getCapacity());
            Assert.assertEquals("slot=" + slot, 0, atom.getPrevailingCache(slot).getCache().capacity());
        }
    }

    private static void drain(RecordCursorFactory factory, SqlExecutionContext ctx) throws SqlException {
        try (RecordCursor cursor = factory.getCursor(ctx)) {
            //noinspection StatementWithEmptyBody
            while (cursor.hasNext()) {
            }
        }
    }

    @Test
    public void testExplain() throws Exception {
        assertMemoryLeak(() -> {
            final WorkerPool pool = new TestWorkerPool(4);
            TestUtils.execute(
                    pool,
                    (engine, compiler, ctx) -> {
                        engine.execute("CREATE TABLE quotes (ts TIMESTAMP, sym SYMBOL, bid DOUBLE) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL", ctx);
                        engine.execute("CREATE TABLE trades (ts TIMESTAMP, sym SYMBOL, px DOUBLE) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL", ctx);
                        assertPlan(
                                engine,
                                ctx,
                                "SELECT /*+ asof_parallel(t q) */ t.ts, t.sym, q.bid FROM trades t ASOF JOIN quotes q ON (sym) TOLERANCE 1m WHERE t.px > 1",
                                """
                                        SelectedRecord
                                            Async AsOf Join workers: 4
                                              symbol: sym=sym
                                              select: hint
                                              tolerance: 60000000
                                              master filter: 1<px
                                                PageFrame
                                                    Row forward scan
                                                    Frame forward scan on: trades
                                                PageFrame
                                                    Row forward scan
                                                    Frame forward scan on: quotes
                                        """
                        );
                        assertPlan(
                                engine,
                                ctx,
                                "SELECT t.ts, t.sym, q.bid FROM trades t ASOF JOIN (SELECT ts, sym, bid FROM quotes WHERE sym IN ('a', 'b')) q ON (sym)",
                                """
                                        SelectedRecord
                                            Async AsOf Join workers: 4
                                              symbol: sym=sym
                                              select: auto
                                              slave key filter: sym in [a,b]
                                                PageFrame
                                                    Row forward scan
                                                    Frame forward scan on: trades
                                                SelectedRecord
                                                    PageFrame
                                                        Row forward scan
                                                        Frame forward scan on: quotes
                                        """
                        );
                    },
                    configuration,
                    LOG
            );
        });
    }

    @Test
    public void testMemoryLimitFallsBackToSerialJoin() throws Exception {
        // 300k master symbols that only grow the master's symbol table: the parallel way's key arrays
        // need 1.2 MB. Under limits that refuse them the query joins serially, holding only the keys
        // it meets, and must return what it returns without a limit, wherever the serial ASOF JOIN
        // completes too.
        AsyncAsOfJoinAtom.KEYS_MODE = AsyncAsOfJoinAtom.KEYS_PARALLEL;
        assertMemoryLeak(() -> {
            final WorkerPool pool = new TestWorkerPool(4);
            TestUtils.execute(
                    pool,
                    (engine, compiler, ctx) -> {
                        engine.execute("CREATE TABLE quotes (ts TIMESTAMP, sym SYMBOL, bid DOUBLE) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL", ctx);
                        engine.execute("INSERT INTO quotes SELECT '2024-01-01'::timestamp + x * 1_000_000L, 'f' || (x % 10), x FROM long_sequence(250000)", ctx);
                        engine.execute("INSERT INTO quotes SELECT '2024-01-01'::timestamp + x * 1_000_000L + 1, 'r' || x, x FROM long_sequence(200)", ctx);
                        // the capacity keeps the symbol hash chains short while one INSERT writes 300k symbols
                        engine.execute("CREATE TABLE trades (ts TIMESTAMP, sym SYMBOL CAPACITY 524_288, px DOUBLE) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL", ctx);
                        engine.execute("INSERT INTO trades SELECT '2023-12-31'::timestamp + x, 'm' || x, 0.0 FROM long_sequence(300000)", ctx);
                        engine.execute("INSERT INTO trades SELECT '2024-01-03'::timestamp + x * 10_000_000L, CASE WHEN x % 3 = 0 THEN 'f' || (x % 10) "
                                + "ELSE 'r' || (x % 230 + 1) END, x FROM long_sequence(3000)", ctx);
                        final String body = " t.ts, t.sym, q.bid, q.ts qts FROM trades t ASOF JOIN quotes q ON (sym) WHERE t.ts >= '2024-01-03'";
                        final String parallel = "SELECT /*+ asof_parallel(t q) */" + body;
                        final String serial = "SELECT /*+ asof_linear(t q) */" + body;
                        assertParallel(engine, ctx, parallel, true);
                        final StringSink expected = new StringSink();
                        TestUtils.printSql(engine, ctx, serial, expected);
                        assertNotVacuous(engine, ctx, parallel, "bid");
                        // no limit: the parallel way
                        try (RecordCursorFactory factory = engine.select(parallel, ctx)) {
                            drain(factory, ctx);
                            Assert.assertEquals(0, findAtom(factory).getStatFramesSerial());
                        }
                        final StringSink actual = new StringSink();
                        boolean serialSeen = false;
                        for (long limit : new long[]{512L << 10, 1L << 20, 2L << 20, 64L << 20}) {
                            setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, limit);
                            try {
                                try {
                                    TestUtils.printSql(engine, ctx, serial, actual);
                                } catch (Throwable th) {
                                    // the serial ASOF JOIN does not complete under this limit either
                                    LOG.info().$("serial join fails under limit [limit=").$(limit).$(", error=").$(th.getMessage()).I$();
                                    continue;
                                }
                                try (RecordCursorFactory factory = engine.select(parallel, ctx)) {
                                    try (RecordCursor cursor = factory.getCursor(ctx)) {
                                        CursorPrinter.println(cursor, factory.getMetadata(), actual);
                                    }
                                    final AsyncAsOfJoinAtom atom = findAtom(factory);
                                    if (atom.getJoinableCount() == 0) {
                                        // serial from the open: there was no parallel state to free
                                        Assert.assertFalse(atom.isParallelStateReleased());
                                    }
                                    serialSeen |= atom.getStatFramesSerial() > 0;
                                } catch (Throwable th) {
                                    throw new AssertionError("parallel join failed under limit=" + limit, th);
                                }
                                TestUtils.assertEquals("limit=" + limit, expected, actual);
                            } finally {
                                setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 0);
                            }
                        }
                        Assert.assertTrue("no limit made the join fall back to the serial way", serialSeen);
                    },
                    configuration,
                    LOG
            );
        });
    }

    @Test
    public void testMemoryLimitInsideFrameFallsBackToSerialJoin() throws Exception {
        // The parallel way's key arrays fit the limit, the workers' per-key state (60k joinable keys,
        // about 3 MB per slot with its prevailing cache) does not all fit: a worker that the tracker
        // refuses leaves its frame to the query's thread, which joins the rest serially once it has
        // freed the workers' state and the prevailing summaries (16.8 MB, which fit some limits on
        // their own). Wherever the serial ASOF JOIN completes, the parallel join completes too.
        AsyncAsOfJoinAtom.KEYS_MODE = AsyncAsOfJoinAtom.KEYS_PARALLEL;
        AsyncAsOfJoinRecordCursorFactory.WALK_MODE = AsyncAsOfJoinRecordCursorFactory.WALK_NEVER;
        setProperty(PropertyKey.CAIRO_SMALL_SQL_PAGE_FRAME_MIN_ROWS, 10_000);
        setProperty(PropertyKey.CAIRO_SMALL_SQL_PAGE_FRAME_MAX_ROWS, 10_000);
        assertMemoryLeak(() -> {
            final WorkerPool pool = new TestWorkerPool(4);
            TestUtils.execute(
                    pool,
                    (engine, compiler, ctx) -> {
                        engine.execute("CREATE TABLE quotes (ts TIMESTAMP, sym SYMBOL CAPACITY 131072, bid DOUBLE) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL", ctx);
                        engine.execute("INSERT INTO quotes SELECT '2024-01-01'::timestamp + x * 100_000L, 's' || (x % 60000), x FROM long_sequence(600000)", ctx);
                        engine.execute("CREATE TABLE trades (ts TIMESTAMP, sym SYMBOL CAPACITY 131072, px DOUBLE) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL", ctx);
                        engine.execute("INSERT INTO trades SELECT '2024-01-01'::timestamp + x * 200_000L + 7, 's' || ((x * 37) % 60000), x FROM long_sequence(300000)", ctx);
                        final long[] limits = new long[21];
                        for (int i = 0; i < limits.length; i++) {
                            limits[i] = (8L + 2L * i) << 20;
                        }
                        Assert.assertTrue(
                                "no limit made a worker hand its frame to the query's thread",
                                assertCompletesWhereSerialJoinCompletes(
                                        engine,
                                        ctx,
                                        "SELECT /*+ asof_parallel(t q) */ t.ts, t.sym, q.bid, q.ts qts FROM trades t ASOF JOIN quotes q ON (sym)",
                                        limits
                                )
                        );
                    },
                    configuration,
                    LOG
            );
        });
    }

    @Test
    public void testMemoryLimitInsideFrameFallsBackToSerialJoinByDefault() throws Exception {
        // No hint, the default modes: the planner picks the parallel join for 30k keys, and it must
        // complete wherever the serial ASOF JOIN does, from limits that refuse most of the workers'
        // state to limits where only the prevailing summaries are in the way.
        setProperty(PropertyKey.CAIRO_SMALL_SQL_PAGE_FRAME_MIN_ROWS, 10_000);
        setProperty(PropertyKey.CAIRO_SMALL_SQL_PAGE_FRAME_MAX_ROWS, 10_000);
        assertMemoryLeak(() -> {
            final WorkerPool pool = new TestWorkerPool(4);
            TestUtils.execute(
                    pool,
                    (engine, compiler, ctx) -> {
                        engine.execute("CREATE TABLE quotes (ts TIMESTAMP, sym SYMBOL CAPACITY 65536, bid DOUBLE) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL", ctx);
                        engine.execute("INSERT INTO quotes SELECT '2024-01-01'::timestamp + x * 100_000L, 's' || (x % 30000), x FROM long_sequence(600000)", ctx);
                        engine.execute("CREATE TABLE trades (ts TIMESTAMP, sym SYMBOL CAPACITY 65536, px DOUBLE) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL", ctx);
                        engine.execute("INSERT INTO trades SELECT '2024-01-01'::timestamp + x * 200_000L + 7, 's' || ((x * 37) % 30000), x FROM long_sequence(300000)", ctx);
                        final String sql = "SELECT t.ts, t.sym, q.bid, q.ts qts FROM trades t ASOF JOIN quotes q ON (sym)";
                        assertParallel(engine, ctx, sql, true);
                        final long[] limits = new long[11];
                        for (int i = 0; i < limits.length; i++) {
                            limits[i] = (4L + 2L * i) << 20;
                        }
                        Assert.assertTrue(
                                "no limit made a worker hand its frame to the query's thread",
                                assertCompletesWhereSerialJoinCompletes(engine, ctx, sql, limits)
                        );
                    },
                    configuration,
                    LOG
            );
        });
    }

    @Test
    public void testMemoryLimitInsideFrameFreesParquetSlaveRowGroups() throws Exception {
        // A Parquet slave: the workers' slave cursors cache the row groups they decoded (1.8 MB each,
        // up to 4 per cursor), and the query's thread decodes them again to read a row's slave
        // columns. A switch to the serial way frees the workers' row groups, and a decode the limit
        // refuses the query's thread itself switches the query too, then runs again. Under the
        // limits below the query's thread has room for its own row groups.
        AsyncAsOfJoinAtom.KEYS_MODE = AsyncAsOfJoinAtom.KEYS_PARALLEL;
        AsyncAsOfJoinRecordCursorFactory.WALK_MODE = AsyncAsOfJoinRecordCursorFactory.WALK_NEVER;
        setProperty(PropertyKey.CAIRO_SMALL_SQL_PAGE_FRAME_MIN_ROWS, 10_000);
        setProperty(PropertyKey.CAIRO_SMALL_SQL_PAGE_FRAME_MAX_ROWS, 10_000);
        setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_ROW_GROUP_SIZE, 50_000);
        assertMemoryLeak(() -> {
            final WorkerPool pool = new TestWorkerPool(4);
            TestUtils.execute(
                    pool,
                    (engine, compiler, ctx) -> {
                        engine.execute("CREATE TABLE quotes (ts TIMESTAMP, sym SYMBOL, bid DOUBLE, a LONG, b LONG) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL", ctx);
                        engine.execute("INSERT INTO quotes SELECT '2024-01-01'::timestamp + x * 100_000L, 'k' || (x % 2000), x, x, x FROM long_sequence(2000000)", ctx);
                        engine.execute("ALTER TABLE quotes CONVERT PARTITION TO PARQUET WHERE ts < '2024-01-03'", ctx);
                        engine.execute("CREATE TABLE trades (ts TIMESTAMP, sym SYMBOL, px DOUBLE) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL", ctx);
                        engine.execute("INSERT INTO trades SELECT '2024-01-01'::timestamp + x * 1_800_000L + 7, 'k' || ((x * 37) % 2000), x FROM long_sequence(100000)", ctx);
                        Assert.assertTrue(
                                "no limit made the join switch to the serial way",
                                assertCompletesWhereSerialJoinCompletes(
                                        engine,
                                        ctx,
                                        "SELECT /*+ asof_parallel(t q) */ t.ts, t.sym, q.bid, q.a, q.b, q.ts qts FROM trades t ASOF JOIN quotes q ON (sym)",
                                        20L << 20, 24L << 20, 28L << 20, 32L << 20
                                )
                        );
                    },
                    configuration,
                    LOG
            );
        });
    }

    @Test
    public void testMemoryLimitInsideFrameFreesPrevailingSummaries() throws Exception {
        // 210 joinable keys over 10k slave time frames: the prevailing summaries take 8.4 MB, the
        // workers' per-key state next to nothing, and each frame's output 650 KB. A worker refused
        // an output leaves its frame to the query's thread, which needs that output too: only the
        // summaries' memory, given back at the switch, makes room for it.
        AsyncAsOfJoinAtom.KEYS_MODE = AsyncAsOfJoinAtom.KEYS_PARALLEL;
        AsyncAsOfJoinRecordCursorFactory.WALK_MODE = AsyncAsOfJoinRecordCursorFactory.WALK_NEVER;
        setProperty(PropertyKey.CAIRO_SMALL_SQL_PAGE_FRAME_MIN_ROWS, 10_000);
        setProperty(PropertyKey.CAIRO_SMALL_SQL_PAGE_FRAME_MAX_ROWS, 10_000);
        assertMemoryLeak(() -> {
            final WorkerPool pool = new TestWorkerPool(4);
            TestUtils.execute(
                    pool,
                    (engine, compiler, ctx) -> {
                        engine.execute("CREATE TABLE quotes (ts TIMESTAMP, sym SYMBOL, bid DOUBLE, a LONG, b LONG, c LONG, d LONG) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL", ctx);
                        engine.execute("INSERT INTO quotes SELECT '2024-01-01'::timestamp + x * 200_000L, 'f' || (x % 10), x, x, x, x, x FROM long_sequence(1000000)", ctx);
                        engine.execute("INSERT INTO quotes SELECT '2024-01-01'::timestamp + x * 1_000_000L + 1, 'r' || x, x, x, x, x, x FROM long_sequence(200)", ctx);
                        engine.execute("CREATE TABLE trades (ts TIMESTAMP, sym SYMBOL, px DOUBLE) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL", ctx);
                        engine.execute("INSERT INTO trades SELECT '2024-01-02'::timestamp + x * 500_000L, CASE WHEN x % 3 = 0 THEN 'f' || (x % 10) "
                                + "ELSE 'r' || (x % 200 + 1) END, x FROM long_sequence(300000)", ctx);
                        Assert.assertTrue(
                                "no limit made a worker hand its frame to the query's thread",
                                assertCompletesWhereSerialJoinCompletes(
                                        engine,
                                        ctx,
                                        "SELECT /*+ asof_parallel(t q) */ t.ts, t.sym, q.bid, q.a, q.b, q.c, q.d, q.ts qts FROM trades t ASOF JOIN quotes q ON (sym)",
                                        9L << 20, 10L << 20, 11L << 20, 12L << 20, 13L << 20
                                )
                        );
                    },
                    configuration,
                    LOG
            );
        });
    }

    @Test
    public void testMemoryLimitScale() throws Exception {
        // Under a limit that refuses the parallel way's key arrays, the join must cost about what the
        // serial ASOF JOIN costs: not a backward scan per master row. A third of the master's keys are
        // never quoted, a third only on day 1; the slave has 1M rows before the master's day.
        AsyncAsOfJoinAtom.KEYS_MODE = AsyncAsOfJoinAtom.KEYS_PARALLEL;
        setProperty(PropertyKey.CAIRO_SMALL_SQL_PAGE_FRAME_MIN_ROWS, 10_000);
        setProperty(PropertyKey.CAIRO_SMALL_SQL_PAGE_FRAME_MAX_ROWS, 100_000);
        setProperty(PropertyKey.CAIRO_SQL_PAGE_FRAME_MIN_ROWS, 10_000);
        setProperty(PropertyKey.CAIRO_SQL_PAGE_FRAME_MAX_ROWS, 1_000_000);
        assertMemoryLeak(() -> {
            final WorkerPool pool = new TestWorkerPool(4);
            TestUtils.execute(
                    pool,
                    (engine, compiler, ctx) -> {
                        engine.execute("CREATE TABLE quotes (ts TIMESTAMP, sym SYMBOL, bid DOUBLE) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL", ctx);
                        engine.execute("INSERT INTO quotes SELECT '2024-01-01'::timestamp + x * 400_000L, 'f' || (x % 10), x FROM long_sequence(1000000)", ctx);
                        engine.execute("INSERT INTO quotes SELECT '2024-01-01'::timestamp + x * 60_000_000L + 3, 'r' || (x % 20), x FROM long_sequence(100)", ctx);
                        // the capacity keeps the symbol hash chains short while one INSERT writes 300k symbols
                        engine.execute("CREATE TABLE trades (ts TIMESTAMP, sym SYMBOL CAPACITY 524_288, px DOUBLE) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL", ctx);
                        engine.execute("INSERT INTO trades SELECT '2023-12-31'::timestamp + x, 'm' || x, 0.0 FROM long_sequence(300000)", ctx);
                        engine.execute("INSERT INTO trades SELECT '2024-01-05'::timestamp + x * 10_000_000L, CASE WHEN x % 3 = 0 THEN 'f' || (x % 10) "
                                + "WHEN x % 3 = 1 THEN 'zz' || (x % 7) ELSE 'r' || (x % 20) END, x FROM long_sequence(3000)", ctx);
                        final String body = " t.ts, t.sym, q.bid, q.ts qts FROM trades t ASOF JOIN quotes q ON (sym) WHERE t.ts >= '2024-01-05'";
                        final StringSink expected = new StringSink();
                        long serialNanos = Long.MAX_VALUE;
                        for (int i = 0; i < 3; i++) {
                            final long t0 = System.nanoTime();
                            expected.clear();
                            TestUtils.printSql(engine, ctx, "SELECT /*+ asof_linear(t q) */" + body, expected);
                            serialNanos = Math.min(serialNanos, System.nanoTime() - t0);
                        }
                        setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 512L << 10);
                        try {
                            final StringSink actual = new StringSink();
                            long parallelNanos = Long.MAX_VALUE;
                            try (RecordCursorFactory factory = engine.select("SELECT /*+ asof_parallel(t q) */" + body, ctx)) {
                                for (int i = 0; i < 3; i++) {
                                    final long t0 = System.nanoTime();
                                    actual.clear();
                                    try (RecordCursor cursor = factory.getCursor(ctx)) {
                                        CursorPrinter.println(cursor, factory.getMetadata(), actual);
                                    }
                                    parallelNanos = Math.min(parallelNanos, System.nanoTime() - t0);
                                    Assert.assertTrue("the limit must refuse the parallel way", findAtom(factory).getStatFramesSerial() > 0);
                                }
                            }
                            TestUtils.assertEquals(expected, actual);
                            // a backward scan per master row took seconds here; the bound is loose
                            Assert.assertTrue(
                                    "serial way ms=" + parallelNanos / 1_000_000 + ", asof_linear ms=" + serialNanos / 1_000_000,
                                    parallelNanos < 20 * serialNanos + 500_000_000L
                            );
                        } finally {
                            setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 0);
                        }
                    },
                    configuration,
                    LOG
            );
        });
    }

    @Test
    public void testReleaseParallelStateWaitsForWorkers() throws Exception {
        // The query's thread frees the workers' state only while it holds every slot: a worker inside
        // a frame holds its slot, here the test does. A query that has not switched keeps its state.
        // While the slot is held the release waits, consulting the query's circuit breaker: tripped,
        // it gives up holding no slot and having freed nothing; once the slot is free, it frees.
        AsyncAsOfJoinAtom.KEYS_MODE = AsyncAsOfJoinAtom.KEYS_PARALLEL;
        setProperty(PropertyKey.CAIRO_SMALL_SQL_PAGE_FRAME_MIN_ROWS, 1000);
        setProperty(PropertyKey.CAIRO_SMALL_SQL_PAGE_FRAME_MAX_ROWS, 1000);
        assertMemoryLeak(() -> {
            final WorkerPool pool = new TestWorkerPool(4);
            TestUtils.execute(
                    pool,
                    (engine, compiler, ctx) -> {
                        createRareKeyTables(engine, ctx, 20_000);
                        try (RecordCursorFactory factory = engine.select("SELECT /*+ asof_parallel(t q) */" + RARE_KEY_JOIN, ctx)) {
                            final AsyncAsOfJoinAtom atom = findAtom(factory);
                            try (RecordCursor cursor = factory.getCursor(ctx)) {
                                //noinspection StatementWithEmptyBody
                                while (cursor.hasNext()) {
                                }
                                Assert.assertFalse(atom.isSerial());
                                Assert.assertTrue(atom.getPrevailingSummaries().isAllocated());
                                // a query that has not switched keeps its parallel state
                                atom.releaseParallelState(ctx.getCircuitBreaker());
                                Assert.assertFalse(atom.isParallelStateReleased());
                                Assert.assertTrue(atom.getPrevailingSummaries().isAllocated());

                                // the test takes a slot, as a worker inside a frame holds one
                                final PerWorkerLocks locks = atom.getPerWorkerLocks();
                                Assert.assertEquals(0, locks.acquireSlot(0, SqlExecutionCircuitBreaker.NOOP_CIRCUIT_BREAKER));
                                final AtomicReference<Throwable> failure = new AtomicReference<>();
                                final Thread releaser;
                                try {
                                    atom.switchToSerial();

                                    final SlotWaitBreaker cancelling = new SlotWaitBreaker(engine, true);
                                    try {
                                        atom.releaseParallelState(cancelling);
                                        Assert.fail("expected the release to stop on a cancelled query");
                                    } catch (CairoException e) {
                                        Assert.assertTrue(e.getFlyweightMessage().toString(), e.isCancellation());
                                    }
                                    Assert.assertEquals(0, cancelling.waiting.getCount());
                                    Assert.assertFalse(atom.isParallelStateReleased());
                                    Assert.assertEquals(1, locks.getAcquiredSlotCount());
                                    Assert.assertTrue(atom.getPrevailingSummaries().isAllocated());

                                    final SlotWaitBreaker waiting = new SlotWaitBreaker(engine, false);
                                    releaser = new Thread(() -> {
                                        try {
                                            atom.releaseParallelState(waiting);
                                        } catch (Throwable th) {
                                            failure.set(th);
                                        }
                                    });
                                    releaser.start();
                                    // the release holds the other slots and waits for this one
                                    while (!waiting.waiting.await(10, TimeUnit.MILLISECONDS)) {
                                        Assert.assertTrue("the release did not wait for the held slot", releaser.isAlive());
                                    }
                                    Assert.assertEquals(atom.getSlotCount(), locks.getAcquiredSlotCount());
                                    Assert.assertFalse(atom.isParallelStateReleased());
                                    Assert.assertTrue(atom.getPrevailingSummaries().isAllocated());
                                } finally {
                                    locks.releaseSlot(0);
                                }
                                releaser.join();
                                Assert.assertNull(failure.get());
                                assertParallelStateReleased(atom);
                                Assert.assertEquals(0, locks.getAcquiredSlotCount());
                            }
                        }
                    },
                    configuration,
                    LOG
            );
        });
    }

    @Test
    public void testSwitchToSerialOrThrow() throws Exception {
        // The query's thread refused memory for its own work: in the parallel way the query goes on
        // serially, its workers' state freed, for the work to run again. A refusal with nothing left
        // to free - once that state is freed, or in a query serial from its open - and any other
        // error are thrown on.
        setProperty(PropertyKey.CAIRO_SMALL_SQL_PAGE_FRAME_MIN_ROWS, 1000);
        setProperty(PropertyKey.CAIRO_SMALL_SQL_PAGE_FRAME_MAX_ROWS, 1000);
        assertMemoryLeak(() -> {
            final WorkerPool pool = new TestWorkerPool(4);
            TestUtils.execute(
                    pool,
                    (engine, compiler, ctx) -> {
                        createRareKeyTables(engine, ctx, 20_000);
                        final CairoException refusal = CairoException.nonCritical().setOutOfMemory(true).put("refused");
                        final CairoException failure = CairoException.nonCritical().put("failed");
                        try (RecordCursorFactory factory = engine.select("SELECT /*+ asof_parallel(t q) */" + RARE_KEY_JOIN, ctx)) {
                            final AsyncAsOfJoinAtom atom = findAtom(factory);
                            AsyncAsOfJoinAtom.KEYS_MODE = AsyncAsOfJoinAtom.KEYS_PARALLEL;
                            try (RecordCursor cursor = factory.getCursor(ctx)) {
                                //noinspection StatementWithEmptyBody
                                while (cursor.hasNext()) {
                                }
                                Assert.assertSame(failure, assertThrows(atom, failure, ctx));
                                Assert.assertFalse(atom.isSerial());
                                Assert.assertFalse(atom.isParallelStateReleased());
                                Assert.assertTrue(atom.getPrevailingSummaries().isAllocated());

                                atom.switchToSerialOrThrow(refusal, ctx.getCircuitBreaker());
                                assertParallelStateReleased(atom);

                                Assert.assertSame(refusal, assertThrows(atom, refusal, ctx));
                                assertParallelStateReleased(atom);
                            }
                            AsyncAsOfJoinAtom.KEYS_MODE = AsyncAsOfJoinAtom.KEYS_SERIAL;
                            try (RecordCursor cursor = factory.getCursor(ctx)) {
                                //noinspection StatementWithEmptyBody
                                while (cursor.hasNext()) {
                                }
                                Assert.assertTrue(atom.isSerial());
                                Assert.assertEquals(0, atom.getJoinableCount());
                                Assert.assertSame(refusal, assertThrows(atom, refusal, ctx));
                                Assert.assertFalse(atom.isParallelStateReleased());
                            }
                        }
                    },
                    configuration,
                    LOG
            );
        });
    }

    @Test
    public void testSwitchToSerialMidQuery() throws Exception {
        // switchToSerial() does what a worker that the limit refuses does. Before the query's thread
        // joins the first frame left to it, it frees the workers' state and the prevailing summaries,
        // which the first frame used (its rare keys' prevailing rows lie two days back). The rows are
        // the serial ASOF JOIN's: on that pass, after toTop(), which joins every frame on the query's
        // thread, and when the factory runs again, in parallel with all of its state back.
        AsyncAsOfJoinAtom.KEYS_MODE = AsyncAsOfJoinAtom.KEYS_PARALLEL;
        setProperty(PropertyKey.CAIRO_SMALL_SQL_PAGE_FRAME_MIN_ROWS, 1000);
        setProperty(PropertyKey.CAIRO_SMALL_SQL_PAGE_FRAME_MAX_ROWS, 1000);
        assertMemoryLeak(() -> {
            final WorkerPool pool = new TestWorkerPool(4);
            TestUtils.execute(
                    pool,
                    (engine, compiler, ctx) -> {
                        createRareKeyTables(engine, ctx, 20_000);
                        final StringSink expected = new StringSink();
                        TestUtils.printSql(engine, ctx, "SELECT /*+ asof_linear(t q) */" + RARE_KEY_JOIN, expected);
                        final StringSink actual = new StringSink();
                        try (RecordCursorFactory factory = engine.select("SELECT /*+ asof_parallel(t q) */" + RARE_KEY_JOIN, ctx)) {
                            final AsyncAsOfJoinAtom atom = findAtom(factory);
                            final RecordMetadata metadata = factory.getMetadata();
                            try (RecordCursor cursor = factory.getCursor(ctx)) {
                                final Record record = cursor.getRecord();
                                actual.clear();
                                CursorPrinter.println(metadata, actual);
                                Assert.assertTrue(cursor.hasNext());
                                CursorPrinter.println(record, metadata, actual);
                                Assert.assertFalse(atom.isSerial());
                                Assert.assertTrue(atom.getPrevailingSummaries().isAllocated());
                                atom.switchToSerial();
                                while (cursor.hasNext()) {
                                    CursorPrinter.println(record, metadata, actual);
                                }
                                TestUtils.assertEquals(expected, actual);
                                assertParallelStateReleased(atom);
                                final long serialFrames = atom.getStatFramesSerial();
                                Assert.assertTrue(serialFrames > 0);

                                cursor.toTop();
                                CursorPrinter.println(cursor, metadata, actual);
                                TestUtils.assertEquals(expected, actual);
                                assertParallelStateReleased(atom);
                                Assert.assertTrue(atom.getStatFramesSerial() > serialFrames);
                            }
                            try (RecordCursor cursor = factory.getCursor(ctx)) {
                                CursorPrinter.println(cursor, metadata, actual);
                                TestUtils.assertEquals(expected, actual);
                                Assert.assertFalse(atom.isSerial());
                                Assert.assertFalse(atom.isParallelStateReleased());
                                Assert.assertEquals(0, atom.getStatFramesSerial());
                                Assert.assertTrue(atom.getPrevailingSummaries().isAllocated());
                            }
                        }
                    },
                    configuration,
                    LOG
            );
        });
    }

    @Test
    public void testOutputChargedToQueryTracker() throws Exception {
        // a frame's output (a slave row id and 20 gathered columns per master row) sits in a pooled
        // reduce task's row list: the query's tracker must be charged for it, and settled at close
        setProperty(PropertyKey.CAIRO_SMALL_SQL_PAGE_FRAME_MIN_ROWS, 100_000);
        setProperty(PropertyKey.CAIRO_SMALL_SQL_PAGE_FRAME_MAX_ROWS, 100_000);
        setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 1L << 30);
        assertMemoryLeak(() -> {
            final WorkerPool pool = new TestWorkerPool(4);
            TestUtils.execute(
                    pool,
                    (engine, compiler, ctx) -> {
                        final StringBuilder columns = new StringBuilder();
                        final StringBuilder values = new StringBuilder();
                        for (int i = 0; i < 18; i++) {
                            columns.append(", l").append(i).append(" LONG");
                            values.append(", x + ").append(i);
                        }
                        engine.execute("CREATE TABLE quotes (ts TIMESTAMP, sym SYMBOL" + columns + ") TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL", ctx);
                        engine.execute("INSERT INTO quotes SELECT '2024-01-01'::timestamp + x * 100_000L, 'f' || (x % 10)" + values + " FROM long_sequence(200000)", ctx);
                        engine.execute("CREATE TABLE trades (ts TIMESTAMP, sym SYMBOL, px DOUBLE) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL", ctx);
                        engine.execute("INSERT INTO trades SELECT '2024-01-01'::timestamp + x * 200_000L + 1, 'f' || (x % 10), x FROM long_sequence(50000)", ctx);
                        try (RecordCursorFactory factory = engine.select("SELECT /*+ asof_parallel(t q) */ * FROM trades t ASOF JOIN quotes q ON (sym)", ctx)) {
                            findAtom(factory);
                            final MemoryTracker tracker;
                            try (RecordCursor cursor = factory.getCursor(ctx)) {
                                tracker = ctx.getMemoryTracker();
                                Assert.assertNotNull(tracker);
                                Assert.assertTrue(cursor.hasNext());
                                // one 50k-row frame: 50k x (1 + 20) longs
                                final long outputBytes = 50_000L * 21 * Long.BYTES;
                                Assert.assertTrue("used=" + tracker.getUsed(), tracker.getUsed() >= outputBytes);
                                //noinspection StatementWithEmptyBody
                                while (cursor.hasNext()) {
                                }
                            }
                            Assert.assertEquals(0, tracker.getUsed());
                        }
                    },
                    configuration,
                    LOG
            );
        });
    }

    @Test
    public void testParallelWayHashedKeys() throws Exception {
        // the parallel way with more joinable keys than the per-key array takes: each slot's state is
        // then hashed, in the span scan and in the walk
        AsyncAsOfJoinAtom.KEYS_MODE = AsyncAsOfJoinAtom.KEYS_PARALLEL;
        // the forced walk reads a frame's span back for nearly every master row, as few keys repeat
        // within a frame: its cost grows with the frame's rows squared, so the frames stay small
        setProperty(PropertyKey.CAIRO_SMALL_SQL_PAGE_FRAME_MIN_ROWS, 1_000);
        setProperty(PropertyKey.CAIRO_SMALL_SQL_PAGE_FRAME_MAX_ROWS, 1_000);
        assertMemoryLeak(() -> {
            final WorkerPool pool = new TestWorkerPool(4);
            TestUtils.execute(
                    pool,
                    (engine, compiler, ctx) -> {
                        engine.execute("CREATE TABLE quotes (ts TIMESTAMP, sym SYMBOL CAPACITY 131072, bid DOUBLE) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL", ctx);
                        // 80k symbols, two rows each; every 7th row a NULL key. A quote every 1.5s against a trade
                        // every 0.7s keeps a master frame's span to about 470 slave rows, which bounds what
                        // the forced walk (WALK_ALWAYS) reads back per key
                        engine.execute("INSERT INTO quotes SELECT '2024-01-01'::timestamp + x * 1_500_000L, CASE WHEN x % 7 = 0 THEN NULL ELSE 's' || (x % 80000) END, x "
                                + "FROM long_sequence(160_000)", ctx);
                        engine.execute("CREATE TABLE trades (ts TIMESTAMP, sym SYMBOL CAPACITY 131072, px DOUBLE) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL", ctx);
                        // keys quoted recently, keys whose last quote is days back, NULL, and keys never quoted
                        engine.execute("INSERT INTO trades SELECT '2024-01-01'::timestamp + x * 700_000L + 3, CASE WHEN x % 11 = 0 THEN NULL "
                                + "WHEN x % 13 = 0 THEN 'z' || x ELSE 's' || ((x * 37) % 80000) END, x FROM long_sequence(110000)", ctx);
                        final String body = " t.ts, t.sym, q.bid, q.ts qts FROM trades t ASOF JOIN quotes q ON (sym)";
                        for (int mode : WALK_MODES) {
                            AsyncAsOfJoinRecordCursorFactory.WALK_MODE = mode;
                            final String parallel = "SELECT /*+ asof_parallel(t q) */" + body;
                            try (RecordCursorFactory factory = engine.select(parallel, ctx)) {
                                final AsyncAsOfJoinAtom atom = findAtom(factory);
                                drain(factory, ctx);
                                Assert.assertFalse(atom.isSerial());
                                Assert.assertTrue(atom.getSpanSlotCount() > 65_536);
                            }
                            TestUtils.assertSqlCursors(engine, ctx, "SELECT /*+ asof_linear(t q) */" + body, parallel, LOG);
                            TestUtils.assertSqlCursors(engine, ctx, "SELECT /*+ asof_linear(t q) */" + body + " TOLERANCE 1h", parallel + " TOLERANCE 1h", LOG);
                        }
                        assertNotVacuous(engine, ctx, "SELECT /*+ asof_parallel(t q) */" + body, "bid");
                    },
                    configuration,
                    LOG
            );
        });
    }

    @Test
    public void testSmallMasterAutoChoice() throws Exception {
        // a master small against the slave by the rows its intervals select keeps a serial plan, the
        // slave filtered on its key or not; the same master without the interval takes the parallel join
        assertMemoryLeak(() -> {
            final WorkerPool pool = new TestWorkerPool(4);
            TestUtils.execute(
                    pool,
                    (engine, compiler, ctx) -> {
                        engine.execute("CREATE TABLE quotes (ts TIMESTAMP, sym SYMBOL, bid DOUBLE) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL", ctx);
                        engine.execute("INSERT INTO quotes SELECT '2024-01-01'::timestamp + x * 100_000L, 's' || (x % 20000), x FROM long_sequence(200000)", ctx);
                        engine.execute("CREATE TABLE trades (ts TIMESTAMP, sym SYMBOL, px DOUBLE) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL", ctx);
                        engine.execute("INSERT INTO trades SELECT '2024-01-01'::timestamp + x * 100_000L + 1, 's' || (x % 20000), x FROM long_sequence(200000)", ctx);
                        for (String slave : new String[]{"quotes q", "(SELECT * FROM quotes WHERE sym != 's5') q"}) {
                            final String join = "SELECT t.ts, t.sym, q.bid FROM trades t ASOF JOIN " + slave + " ON (sym)";
                            assertParallel(engine, ctx, join + " WHERE t.ts IN '2024-01-01T03:00:00.000001'", false);
                            // a minute (0.3% of the slave) is small, an hour (18%) is not
                            assertParallel(engine, ctx, join + " WHERE t.ts IN '2024-01-01T03:00'", false);
                            assertParallel(engine, ctx, join + " WHERE t.ts IN '2024-01-01T03'", true);
                            assertParallel(engine, ctx, join, true);
                            // the hint still applies
                            assertParallel(engine, ctx, join.replace("SELECT", "SELECT /*+ asof_parallel(t q) */") + " WHERE t.ts IN '2024-01-01T03:00:00.000001'", true);
                        }
                    },
                    configuration,
                    LOG
            );
        });
    }

    @Test
    public void testSmallMasterHighCardinality() throws Exception {
        // 200k symbols on each side and a master of one row: the automatic choice is a serial plan,
        // filtered slave or not; with the hint, the join keys itself the serial way and holds the
        // one key it meets, not the 200k it could join
        setProperty(PropertyKey.CAIRO_SMALL_SQL_PAGE_FRAME_MIN_ROWS, 10_000);
        setProperty(PropertyKey.CAIRO_SMALL_SQL_PAGE_FRAME_MAX_ROWS, 100_000);
        setProperty(PropertyKey.CAIRO_SQL_PAGE_FRAME_MIN_ROWS, 10_000);
        setProperty(PropertyKey.CAIRO_SQL_PAGE_FRAME_MAX_ROWS, 1_000_000);
        assertMemoryLeak(() -> {
            final WorkerPool pool = new TestWorkerPool(4);
            TestUtils.execute(
                    pool,
                    (engine, compiler, ctx) -> {
                        engine.execute("CREATE TABLE quotes (ts TIMESTAMP, sym SYMBOL CAPACITY 262144, bid DOUBLE) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL", ctx);
                        engine.execute("INSERT INTO quotes SELECT '2024-01-01'::timestamp + x * 100_000L, 's' || x, x FROM long_sequence(200000)", ctx);
                        engine.execute("CREATE TABLE trades (ts TIMESTAMP, sym SYMBOL CAPACITY 262144, px DOUBLE) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL", ctx);
                        engine.execute("INSERT INTO trades SELECT '2024-01-01'::timestamp + x * 100_000L + 1, 's' || x, x FROM long_sequence(200000)", ctx);
                        final String[] bodies = {
                                " t.ts, t.sym, q.bid, q.ts qts FROM trades t ASOF JOIN quotes q ON (sym) WHERE t.ts IN '2024-01-01T03:00:00.000001'",
                                " t.ts, t.sym, q.bid, q.ts qts FROM trades t ASOF JOIN (SELECT * FROM quotes WHERE sym != 's5') q ON (sym) WHERE t.ts IN '2024-01-01T03:00:00.000001'",
                        };
                        for (String body : bodies) {
                            assertParallel(engine, ctx, "SELECT" + body, false);
                            final String parallel = "SELECT /*+ asof_parallel(t q) */" + body;
                            assertParallel(engine, ctx, parallel, true);
                            try (RecordCursorFactory factory = engine.select(parallel, ctx)) {
                                final AsyncAsOfJoinAtom atom = findAtom(factory);
                                for (int run = 0; run < 2; run++) {
                                    try (RecordCursor cursor = factory.getCursor(ctx)) {
                                        final StringSink actual = new StringSink();
                                        CursorPrinter.println(cursor, factory.getMetadata(), actual);
                                        TestUtils.assertEquals(
                                                "ts\tsym\tbid\tqts\n" +
                                                        "2024-01-01T03:00:00.000001Z\ts108000\t108000.0\t2024-01-01T03:00:00.000000Z\n",
                                                actual
                                        );
                                        Assert.assertTrue(atom.isSerial());
                                        Assert.assertEquals(1, atom.getStatFramesSerial());
                                        // no key arrays; the state holds the key met, in its smallest table
                                        Assert.assertEquals(0, atom.getJoinableCount());
                                        Assert.assertTrue(atom.getKeyTable(-1).getCapacity() <= 1024);
                                    }
                                }
                            }
                            TestUtils.assertSqlCursors(engine, ctx, "SELECT /*+ asof_linear(t q) */" + body, parallel, LOG);
                        }
                        // an hour of the master: still small against 400k keys, so serial, and 36k keys
                        // met past the array's limit, so hashed
                        final String hour = "SELECT /*+ asof_parallel(t q) */ t.ts, t.sym, q.bid, q.ts qts FROM trades t ASOF JOIN quotes q ON (sym) "
                                + "WHERE t.ts IN '2024-01-01T03'";
                        try (RecordCursorFactory factory = engine.select(hour, ctx)) {
                            final AsyncAsOfJoinAtom atom = findAtom(factory);
                            try (RecordCursor cursor = factory.getCursor(ctx)) {
                                //noinspection StatementWithEmptyBody
                                while (cursor.hasNext()) {
                                }
                                Assert.assertTrue(atom.isSerial());
                                Assert.assertFalse(atom.getKeyTable(-1).isDirect());
                            }
                        }
                        TestUtils.assertSqlCursors(engine, ctx, hour.replace("asof_parallel", "asof_linear"), hour, LOG);
                    },
                    configuration,
                    LOG
            );
        });
    }

    @Test
    public void testStatsPerExecution() throws Exception {
        // a cached factory's walk statistics start from zero on every execution: the walk's give-up
        // ratio compares one execution's give-ups with the same execution's walked frames
        setProperty(PropertyKey.CAIRO_SMALL_SQL_PAGE_FRAME_MIN_ROWS, 10_000);
        setProperty(PropertyKey.CAIRO_SMALL_SQL_PAGE_FRAME_MAX_ROWS, 100_000);
        setProperty(PropertyKey.CAIRO_SQL_PAGE_FRAME_MIN_ROWS, 10_000);
        setProperty(PropertyKey.CAIRO_SQL_PAGE_FRAME_MAX_ROWS, 100_000);
        assertMemoryLeak(() -> {
            final WorkerPool pool = new TestWorkerPool(4);
            TestUtils.execute(
                    pool,
                    (engine, compiler, ctx) -> {
                        engine.execute("CREATE TABLE quotes (ts TIMESTAMP, sym SYMBOL, bid DOUBLE) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL", ctx);
                        engine.execute("INSERT INTO quotes SELECT '2024-01-01'::timestamp + x * 100_000L, CASE WHEN x % 2 = 0 THEN 'k0' ELSE 'k' || (x % 400) END, x "
                                + "FROM long_sequence(400000)", ctx);
                        engine.execute("CREATE TABLE trades (ts TIMESTAMP, sym SYMBOL, px DOUBLE) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL", ctx);
                        engine.execute("INSERT INTO trades SELECT '2024-01-01'::timestamp + x * 20_000L + 7, 'k' || ((x * 7) % 400), x FROM long_sequence(2000000)", ctx);
                        for (String sql : new String[]{
                                "SELECT /*+ asof_parallel(t q) */ t.ts, t.sym, q.bid FROM trades t ASOF JOIN quotes q ON (sym) WHERE t.sym = 'k0'",
                                "SELECT /*+ asof_parallel(t q) */ t.ts, t.sym, q.bid FROM trades t ASOF JOIN quotes q ON (sym)"
                        }) {
                            try (RecordCursorFactory factory = engine.select(sql, ctx)) {
                                final AsyncAsOfJoinAtom atom = findAtom(factory);
                                drain(factory, ctx);
                                // every frame is joined once, by the walk or the span scan (which of
                                // the two can vary with the order the workers take the frames in)
                                final long frames = atom.getStatFramesWalk() + atom.getStatFramesSpan();
                                Assert.assertTrue(frames > 0);
                                Assert.assertTrue(atom.getStatWalkAborts() <= frames);
                                drain(factory, ctx);
                                Assert.assertEquals(sql, frames, atom.getStatFramesWalk() + atom.getStatFramesSpan());
                                Assert.assertTrue(sql, atom.getStatWalkAborts() <= frames);
                            }
                        }
                    },
                    configuration,
                    LOG
            );
        });
    }

    @Test
    public void testWalkUnreadableFramesNotGivenUp() throws Exception {
        // a slave frame the walk cannot read (Parquet) is not a give-up: two of them must not stop the
        // walk for the native frames that follow
        setProperty(PropertyKey.CAIRO_SMALL_SQL_PAGE_FRAME_MIN_ROWS, 10_000);
        setProperty(PropertyKey.CAIRO_SMALL_SQL_PAGE_FRAME_MAX_ROWS, 100_000);
        setProperty(PropertyKey.CAIRO_SQL_PAGE_FRAME_MIN_ROWS, 10_000);
        setProperty(PropertyKey.CAIRO_SQL_PAGE_FRAME_MAX_ROWS, 100_000);
        setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_ROW_GROUP_SIZE, 100_000);
        assertMemoryLeak(() -> {
            final WorkerPool pool = new TestWorkerPool(4);
            TestUtils.execute(
                    pool,
                    (engine, compiler, ctx) -> {
                        engine.execute("CREATE TABLE quotes (ts TIMESTAMP, sym SYMBOL, bid DOUBLE) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL", ctx);
                        // four days; the first two in Parquet
                        engine.execute("INSERT INTO quotes SELECT '2024-01-01'::timestamp + x * 1_000_000L, CASE WHEN x % 2 = 0 THEN 'k0' ELSE 'k' || (x % 400) END, x "
                                + "FROM long_sequence(345000)", ctx);
                        engine.execute("ALTER TABLE quotes CONVERT PARTITION TO PARQUET WHERE ts < '2024-01-03'", ctx);
                        engine.execute("CREATE TABLE trades (ts TIMESTAMP, sym SYMBOL, px DOUBLE) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL", ctx);
                        engine.execute("INSERT INTO trades SELECT '2024-01-01'::timestamp + x * 200_000L + 7, 'k' || ((x * 7) % 400), x FROM long_sequence(1700000)", ctx);
                        final String selective = "SELECT /*+ asof_parallel(t q) */ t.ts, t.sym, q.bid FROM trades t ASOF JOIN quotes q ON (sym) WHERE t.sym = 'k0'";
                        try (RecordCursorFactory factory = engine.select(selective, ctx)) {
                            drain(factory, ctx);
                            final AsyncAsOfJoinAtom atom = findAtom(factory);
                            Assert.assertEquals(0, atom.getStatWalkAborts());
                            Assert.assertTrue("the walk must serve the native days", atom.getStatFramesWalk() > 0);
                        }
                        TestUtils.assertSqlCursors(engine, ctx, selective.replace("asof_parallel", "asof_linear"), selective, LOG);
                    },
                    configuration,
                    LOG
            );
        });
    }

    @Test
    public void testMixedTimestampTypes() throws Exception {
        assertMemoryLeak(() -> {
            final WorkerPool pool = new TestWorkerPool(4);
            TestUtils.execute(
                    pool,
                    (engine, compiler, ctx) -> {
                        engine.execute("CREATE TABLE quotes (ts TIMESTAMP_NS, sym SYMBOL, bid DOUBLE) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL", ctx);
                        // ns quotes, some 1 ns past a trade's microsecond, some exactly at it
                        engine.execute("INSERT INTO quotes SELECT ('2024-01-01'::timestamp + x * 700_000L)::timestamp_ns + (x % 3), "
                                + "CASE WHEN x % 17 = 0 THEN NULL ELSE 'f' || (x % 7) END, x FROM long_sequence(20000)", ctx);
                        engine.execute("CREATE TABLE trades (ts TIMESTAMP, sym SYMBOL, px DOUBLE) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL", ctx);
                        engine.execute("INSERT INTO trades SELECT '2024-01-01'::timestamp + x * 2_100_000L, CASE WHEN x % 13 = 0 THEN NULL ELSE 'f' || (x % 9) END, x "
                                + "FROM long_sequence(6000)", ctx);
                        for (String tolerance : new String[]{"", " TOLERANCE 1s", " TOLERANCE 500000n"}) {
                            final String body = " t.ts, t.sym, q.bid, q.ts qts FROM trades t ASOF JOIN quotes q ON (sym)" + tolerance;
                            assertParallel(engine, ctx, "SELECT /*+ asof_parallel(t q) */" + body, true);
                            TestUtils.assertSqlCursors(engine, ctx, "SELECT /*+ asof_linear(t q) */" + body, "SELECT /*+ asof_parallel(t q) */" + body, LOG);
                            // and the other way round: ns master, us slave
                            final String reversed = " q.ts, q.sym, t.px, t.ts tts FROM quotes q ASOF JOIN trades t ON (sym)" + tolerance;
                            assertParallel(engine, ctx, "SELECT /*+ asof_parallel(q t) */" + reversed, true);
                            TestUtils.assertSqlCursors(engine, ctx, "SELECT /*+ asof_linear(q t) */" + reversed, "SELECT /*+ asof_parallel(q t) */" + reversed, LOG);
                        }
                    },
                    configuration,
                    LOG
            );
        });
    }

    @Test
    public void testFilteredSlaveTieSeed() throws Exception {
        // the seed under which Filtered AsOf Join Fast (what asof_dense becomes over a filtered slave)
        // returned the previous quote for a trade at a tied quote's timestamp; the parallel join must
        // return the tied quote, as asof_linear does
        assertSeed(-6594363827363572523L, 6896577435544079398L, AsyncAsOfJoinRecordCursorFactory.WALK_AUTO, false, false, false);
    }

    @Test
    public void testNative() throws Exception {
        assertFuzz(6, false, false, false);
    }

    @Test
    public void testParquetMaster() throws Exception {
        assertFuzz(3, false, true, false);
    }

    @Test
    public void testParquetSlave() throws Exception {
        assertFuzz(3, true, false, false);
    }

    static AsyncAsOfJoinAtom findAtom(RecordCursorFactory factory) {
        for (RecordCursorFactory f = factory; f != null; f = f.getBaseFactory()) {
            if (f instanceof AsyncAsOfJoinRecordCursorFactory asof) {
                return asof.getAtom();
            }
        }
        throw new AssertionError("no Async AsOf Join");
    }

    static void assertPlan(CairoEngine engine, SqlExecutionContext ctx, String sql, String expected) throws SqlException {
        final StringSink plan = new StringSink();
        TestUtils.printSql(engine, ctx, "EXPLAIN " + sql, plan);
        TestUtils.assertEquals("QUERY PLAN\n" + expected, plan);
    }

    static boolean planContains(CairoEngine engine, SqlExecutionContext ctx, String sql, String fragment) throws SqlException {
        final StringSink plan = new StringSink();
        TestUtils.printSql(engine, ctx, "EXPLAIN " + sql, plan);
        return Chars.contains(plan, fragment);
    }

    static void assertPlanContains(CairoEngine engine, SqlExecutionContext ctx, String sql, String expected) throws SqlException {
        final StringSink plan = new StringSink();
        TestUtils.printSql(engine, ctx, "EXPLAIN " + sql, plan);
        if (!Chars.contains(plan, expected.replace("\\n", "\n"))) {
            Assert.fail("plan of " + sql + " does not contain " + expected + ":\n" + plan);
        }
    }

    static void assertNotVacuous(CairoEngine engine, SqlExecutionContext ctx, String sql, String slaveColumn) throws SqlException {
        final StringSink sink = new StringSink();
        TestUtils.printSql(engine, ctx, "SELECT count(), count(" + slaveColumn + ") FROM (" + sql + ")", sink);
        final String[] counts = sink.toString().split("\n")[1].split("\t");
        final long rows = Long.parseLong(counts[0]);
        final long matched = Long.parseLong(counts[1]);
        Assert.assertTrue("no rows: " + sql, rows > 0);
        Assert.assertTrue("no matches: " + sql, matched > 0);
        Assert.assertTrue("every row matched, the no-prior-row case is not exercised: " + sql, matched < rows);
    }

    public static void assertParallel(CairoEngine engine, SqlExecutionContext ctx, String sql, boolean expected) throws SqlException {
        try (RecordCursorFactory factory = engine.select(sql, ctx)) {
            boolean found = false;
            for (RecordCursorFactory f = factory; f != null; f = f.getBaseFactory()) {
                found |= f instanceof AsyncAsOfJoinRecordCursorFactory;
            }
            if (found != expected) {
                final StringSink plan = new StringSink();
                TestUtils.printSql(engine, ctx, "EXPLAIN " + sql, plan);
                Assert.fail((expected ? "Async AsOf Join expected: " : "Async AsOf Join not expected: ") + sql + "\n" + plan);
            }
        }
    }

    static void createTables(
            CairoEngine engine,
            SqlExecutionContext ctx,
            Rnd rnd,
            boolean parquetSlave,
            boolean parquetMaster,
            boolean columnTops
    ) throws SqlException {
        // quotes: four days. f0..f9 quote all the time, r0..r29 only on day 1, 'late' only on day 4;
        // NULL keys; ties: several rows per timestamp, and copies of rows at the same timestamp
        long step = 5_000_000L + rnd.nextInt(30) * 1_000_000L;
        final int perTimestamp = 1 + rnd.nextInt(3);
        if (parquetSlave) {
            // the same four days, with fewer quotes
            step = Math.max(step, 4 * 86_400_000_000L * perTimestamp / MAX_PARQUET_SLAVE_QUOTES);
        }
        final int quoteCount = (int) (4 * 86_400_000_000L / step) * perTimestamp;
        engine.execute(
                "CREATE TABLE quotes (ts TIMESTAMP, sym SYMBOL, ex SYMBOL, bid DOUBLE, bsz INT, ok BOOLEAN, b BYTE, sh SHORT, " +
                        "c CHAR, l LONG, f FLOAT, d DATE, ip IPv4, g GEOHASH(4c), g1 GEOHASH(1c), dc8 DECIMAL(2,1), dc16 DECIMAL(4,1), " +
                        "dc32 DECIMAL(9,2), dc64 DECIMAL(12,2), tn TIMESTAMP_NS, u UUID, st STRING, v VARCHAR, cond SYMBOL" +
                        ") TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL",
                ctx
        );
        final String quoteValues = "CASE WHEN x % " + (13 + rnd.nextInt(80)) + " = 0 THEN NULL ELSE 'f' || (x % 10) END, " +
                "'X' || (x % 3), x::double, (x % 1000)::int, x % 3 = 0, (x % 120)::byte, (x % 30000)::short, rnd_char(), " +
                "CASE WHEN x % 5 = 0 THEN NULL ELSE x * 1000003 END, CASE WHEN x % 4 = 0 THEN NULL ELSE (x / 3.0)::float END, " +
                "(x * 86400000)::date, CASE WHEN x % 13 = 0 THEN NULL ELSE rnd_ipv4() END, rnd_geohash(20), rnd_geohash(5), " +
                "rnd_decimal(2,1,5), rnd_decimal(4,1,5), rnd_decimal(9,2,5), rnd_decimal(12,2,5), (x * 1000)::timestamp_ns, rnd_uuid4(), " +
                "CASE WHEN x % 10 = 0 THEN NULL ELSE 's' || x END, CASE WHEN x % 8 = 0 THEN NULL ELSE 'v' || x END, " +
                "CASE WHEN x % 7 = 0 THEN NULL ELSE 'c' || (x % 5) END";
        engine.execute("INSERT INTO quotes SELECT '2024-01-01'::timestamp + (x / " + perTimestamp + ") * " + step + "L, "
                + quoteValues + " FROM long_sequence(" + quoteCount + ")", ctx);
        // same-key ties: copies at the same timestamp, appended later (storage order decides)
        engine.execute("INSERT INTO quotes SELECT ts, sym, ex, -bid, bsz, ok, b, sh, c, l, f, d, ip, g, g1, dc8, dc16, dc32, dc64, tn, u, st, v, cond " +
                "FROM quotes WHERE bid % " + (199 + rnd.nextInt(300)) + " = 0", ctx);
        // rare keys, only on day 1
        engine.execute("INSERT INTO quotes SELECT '2024-01-01'::timestamp + x * 60_000_000L + 3, 'r' || (x % 30), 'X1', x::double + 0.5, "
                + "1, true, 1::byte, 1::short, 'r', x, 1.5::float, (x * 86400000)::date, '1.1.1.1', rnd_geohash(20), rnd_geohash(5), "
                + "rnd_decimal(2,1,0), rnd_decimal(4,1,0), rnd_decimal(9,2,0), rnd_decimal(12,2,0), (x * 1000)::timestamp_ns, rnd_uuid4(), 'rs', 'rv', 'rc' "
                + "FROM long_sequence(" + (60 + rnd.nextInt(120)) + ")", ctx);
        engine.execute("INSERT INTO quotes SELECT '2024-01-04T20:00:00.000000Z'::timestamp + x, 'late', 'X0', 7.5, 2, false, 2::byte, 2::short, 'l', 2, "
                + "2.5::float, (x * 86400000)::date, '2.2.2.2', rnd_geohash(20), rnd_geohash(5), rnd_decimal(2,1,0), rnd_decimal(4,1,0), "
                + "rnd_decimal(9,2,0), rnd_decimal(12,2,0), (x * 1000)::timestamp_ns, rnd_uuid4(), 'ls', 'lv', 'lc' FROM long_sequence(3)", ctx);
        if (columnTops) {
            // a column added after the first days: NULL above its top
            engine.execute("ALTER TABLE quotes ADD COLUMN late_px DOUBLE", ctx);
            engine.execute("ALTER TABLE quotes ADD COLUMN late_sym SYMBOL", ctx);
            engine.execute("INSERT INTO quotes (ts, sym, ex, bid, late_px, late_sym) SELECT '2024-01-04T10:00:00.000000Z'::timestamp + x * 1_000_000L, "
                    + "'f' || (x % 10), 'X2', x::double, x * 2.0, 'k' || (x % 4) FROM long_sequence(500)", ctx);
        }
        if (parquetSlave) {
            engine.execute("ALTER TABLE quotes CONVERT PARTITION TO PARQUET WHERE ts < '2024-01-04'", ctx);
        }

        // trades: the same four days; f*, r*, z* (never quoted), 'late', NULL; one trade before any quote
        engine.execute("CREATE TABLE trades (ts TIMESTAMP, sym SYMBOL, ex SYMBOL, px DOUBLE) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL", ctx);
        engine.execute("INSERT INTO trades VALUES ('2023-12-31T23:00:00.000000Z', 'f1', 'X0', 1.0)", ctx);
        final long tradeStep = 15_000_000L + rnd.nextInt(60) * 1_000_000L;
        final int tradeCount = (int) (4 * 86_400_000_000L / tradeStep);
        engine.execute("INSERT INTO trades SELECT '2024-01-01'::timestamp + x * " + tradeStep + "L + (x % 3), "
                + "CASE WHEN x % 31 = 0 THEN NULL WHEN x % 5 = 0 THEN 'r' || (x % 40) WHEN x % 11 = 0 THEN 'z' || (x % 3) "
                + "WHEN x % 13 = 0 THEN 'late' ELSE 'f' || (x % 10) END, 'X' || (x % 4), (x % 10)::double FROM long_sequence(" + tradeCount + ")", ctx);
        // trades exactly at quote timestamps (ties with the slave)
        engine.execute("INSERT INTO trades SELECT ts, sym, 'X0', 9.0 FROM quotes WHERE bid % 997 = 0 AND sym IS NOT NULL", ctx);
        if (columnTops) {
            engine.execute("ALTER TABLE trades ADD COLUMN late_sym SYMBOL", ctx);
            engine.execute("INSERT INTO trades (ts, sym, ex, px, late_sym) SELECT '2024-01-04T10:00:00.000000Z'::timestamp + x * 3_000_000L + 1, "
                    + "'f' || (x % 10), 'X0', 4.0, CASE WHEN x % 9 = 0 THEN NULL ELSE 'k' || (x % 5) END FROM long_sequence(200)", ctx);
        }
        if (parquetMaster) {
            engine.execute("ALTER TABLE trades CONVERT PARTITION TO PARQUET WHERE ts < '2024-01-04'", ctx);
        }
    }

    private void assertFuzz(int seeds, boolean parquetSlave, boolean parquetMaster, boolean columnTops) throws Exception {
        final Rnd seedRnd = TestUtils.generateRandom(LOG);
        for (int s = 0; s < seeds; s++) {
            // the walk and the span scan forced, then the automatic choice between them; the parallel and
            // the serial way of keying the join, then the automatic choice
            AsyncAsOfJoinAtom.KEYS_MODE = KEYS_MODES[(s + 1) % KEYS_MODES.length];
            assertSeed(seedRnd.nextLong(), seedRnd.nextLong(), WALK_MODES[s % WALK_MODES.length], parquetSlave, parquetMaster, columnTops);
        }
    }

    private void assertSeed(long s0, long s1, int walkMode, boolean parquetSlave, boolean parquetMaster, boolean columnTops) throws Exception {
        LOG.info().$("seed [s0=").$(s0).$(", s1=").$(s1).$(", walkMode=").$(walkMode).$(", keysMode=").$(AsyncAsOfJoinAtom.KEYS_MODE).I$();
        AsyncAsOfJoinRecordCursorFactory.WALK_MODE = walkMode;
        assertMemoryLeak(() -> {
            final WorkerPool pool = new TestWorkerPool(4);
            TestUtils.execute(
                    pool,
                    (engine, compiler, ctx) -> {
                        final Rnd rnd = new Rnd(s0, s1);
                        ctx.setRandom(new Rnd(s0, s1));
                        engine.execute("DROP TABLE IF EXISTS quotes", ctx);
                        engine.execute("DROP TABLE IF EXISTS trades", ctx);
                        createTables(engine, ctx, rnd, parquetSlave, parquetMaster, columnTops);
                        assertQueries(engine, ctx, rnd, columnTops);
                    },
                    configuration,
                    LOG
            );
        });
    }

    private void assertQueries(CairoEngine engine, SqlExecutionContext ctx, Rnd rnd, boolean columnTops) throws SqlException {
        final String[] slaves = {
                "quotes q",
                // a projection
                "(SELECT ts, sym, bid, cond, st FROM quotes) q",
                // a filter on the key column alone
                "(SELECT * FROM quotes WHERE sym IN ('f1', 'f3', 'r3', 'r4', 'late')) q",
                // the same under a projection
                "(SELECT ts, sym, bid, cond, st FROM quotes WHERE sym IN ('f1', 'f3', 'r3', 'r4', 'late') OR sym IS NULL) q",
        };
        final String[] tolerances = {"", " TOLERANCE 30m", " TOLERANCE 3h"};
        for (String slave : slaves) {
            final boolean isFullSlave = slave.startsWith("quotes") || slave.contains("SELECT *");
            final String slaveColumns = isFullSlave
                    ? "q.ts qts, q.sym qsym, q.ex, q.bid, q.bsz, q.ok, q.b, q.sh, q.c, q.l, q.f, q.d, q.ip, q.g, q.g1, q.dc8, q.dc16, q.dc32, "
                      + "q.dc64, q.tn, q.u, q.st, q.v, q.cond" + (columnTops ? ", q.late_px, q.late_sym" : "")
                    : "q.ts qts, q.sym qsym, q.bid, q.cond, q.st";
            for (String masterFilter : MASTER_FILTERS) {
                final String tolerance = tolerances[rnd.nextInt(tolerances.length)];
                final String body = " t.ts, t.sym, t.px, " + slaveColumns + " FROM trades t ASOF JOIN " + slave + " ON (sym)" + tolerance + masterFilter;
                final String parallel = "SELECT /*+ asof_parallel(t q) */" + body;
                assertParallel(engine, ctx, parallel, true);
                for (String hint : SERIAL_HINTS) {
                    final String serial = "SELECT /*+ " + hint + "(t q) */" + body;
                    // asof_dense is not honoured over a filtered slave: the plan is then Filtered AsOf Join
                    // Fast, which misses a tied slave row at the master timestamp in some layouts;
                    // asof_linear is the oracle there
                    if (!hint.equals("asof_dense") || planContains(engine, ctx, serial, "AsOf Join Dense")) {
                        TestUtils.assertSqlCursors(engine, ctx, serial, parallel, LOG);
                    }
                }
                // LIMIT over the join
                TestUtils.assertSqlCursors(
                        engine,
                        ctx,
                        "SELECT /*+ asof_linear(t q) */" + body + " LIMIT 7",
                        parallel + " LIMIT 7",
                        LOG
                );
                TestUtils.assertSqlCursors(
                        engine,
                        ctx,
                        "SELECT /*+ asof_linear(t q) */" + body + " LIMIT 50, 75",
                        parallel + " LIMIT 50, 75",
                        LOG
                );
                TestUtils.assertSqlCursors(
                        engine,
                        ctx,
                        "SELECT /*+ asof_linear(t q) */" + body + " LIMIT -9",
                        parallel + " LIMIT -9",
                        LOG
                );
            }
        }
        // a master written as a filtered projection
        final String shape = " t.sym, t.ts, t.px, q.bid, q.cond FROM (SELECT sym, ts, px FROM trades WHERE sym IN ('f1', 'r2', 'z1', 'late')) t "
                + "ASOF JOIN (SELECT sym, ts, bid, cond FROM quotes) q ON (sym)";
        assertParallel(engine, ctx, "SELECT /*+ asof_parallel(t q) */" + shape, true);
        TestUtils.assertSqlCursors(engine, ctx, "SELECT /*+ asof_linear(t q) */" + shape, "SELECT /*+ asof_parallel(t q) */" + shape, LOG);
        assertNotVacuous(engine, ctx, "SELECT /*+ asof_parallel(t q) */" + shape, "bid");
        assertNotVacuous(engine, ctx, "SELECT /*+ asof_parallel(t q) */ t.ts, q.bid FROM trades t ASOF JOIN quotes q ON (sym)", "bid");
        if (columnTops) {
            // a key column with a column top on both sides
            final String tops = " t.ts, t.late_sym, q.bid, q.late_px FROM trades t ASOF JOIN quotes q ON (late_sym)";
            assertParallel(engine, ctx, "SELECT /*+ asof_parallel(t q) */" + tops, true);
            TestUtils.assertSqlCursors(engine, ctx, "SELECT /*+ asof_linear(t q) */" + tops, "SELECT /*+ asof_parallel(t q) */" + tops, LOG);
            TestUtils.assertSqlCursors(engine, ctx, "SELECT /*+ asof_dense(t q) */" + tops, "SELECT /*+ asof_parallel(t q) */" + tops, LOG);
        }
    }

    // The query's circuit breaker as the release of the parallel state consults it: only while it
    // waits for a slot someone else holds. Counts the wait and, when cancelling, trips.
    private static class SlotWaitBreaker extends AtomicBooleanCircuitBreaker {
        private final boolean isCancelling;
        private final CountDownLatch waiting = new CountDownLatch(1);

        SlotWaitBreaker(CairoEngine engine, boolean isCancelling) {
            super(engine);
            this.isCancelling = isCancelling;
        }

        @Override
        public void statefulThrowExceptionIfTrippedOrYield() {
            waiting.countDown();
            if (isCancelling) {
                cancel();
            }
            super.statefulThrowExceptionIfTrippedOrYield();
        }
    }
}
