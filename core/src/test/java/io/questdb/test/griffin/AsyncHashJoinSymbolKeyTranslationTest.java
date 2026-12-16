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
import io.questdb.cairo.CairoEngine;
import io.questdb.cairo.CairoException;
import io.questdb.cairo.CursorPrinter;
import io.questdb.cairo.SqlJitMode;
import io.questdb.cairo.TableReader;
import io.questdb.cairo.TableToken;
import io.questdb.cairo.lv.LiveViewRefreshJob;
import io.questdb.cairo.mv.MatViewState;
import io.questdb.cairo.sql.Record;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.cairo.sql.SqlExecutionCircuitBreaker;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.SqlExecutionContextImpl;
import io.questdb.griffin.engine.join.SymbolKeyTranslator;
import io.questdb.griffin.engine.table.AsyncHashJoinGroupByRecordCursorFactory;
import io.questdb.griffin.engine.table.AsyncHashJoinRecordCursorFactory;
import io.questdb.griffin.engine.table.HashJoinBuildStage;
import io.questdb.mp.WorkerPoolMode;
import io.questdb.std.MemoryTracker;
import io.questdb.std.ObjList;
import io.questdb.std.datetime.microtime.MicrosFormatUtils;
import io.questdb.std.str.StringSink;
import io.questdb.test.AbstractCairoTest;
import io.questdb.test.tools.CountingSqlExecutionCircuitBreaker;
import io.questdb.test.tools.TestUtils;
import org.jetbrains.annotations.Nullable;
import org.junit.After;
import org.junit.Assert;
import org.junit.Before;
import org.junit.Test;

import java.util.concurrent.atomic.AtomicLong;
import java.util.function.BooleanSupplier;

import static io.questdb.test.griffin.ParallelHashJoinTestUtils.*;

/**
 * The SYMBOL key translation of the parallel hash join, by the rows that each execution's probe
 * reads and the keys that its build holds, at most as many as the build dictionary's texts. A join
 * whose build holds the keys of at most an eighth of the probe column's texts translates, once its
 * probe reads at least one row per four of those keys, through the build map, which every slot
 * shares: the execution looks the text of each key up in the probe dictionary, and the map holds
 * the build key of each probe text that a build row holds. Any other join translates
 * through one cache that every slot shares, of four bytes per probe text, which the slots fill,
 * once its probe reads one row per probe text. Below either bound, a join translates through a lazy
 * cache of each slot's own, as the ordinary plan's SymbolTranslatingRecord does, which costs nothing
 * until the slot meets a key. f.sym holds 300,000 texts, and dp's rows hold its 20,000, which fill
 * the build map, so it opens for 5,000 probe rows or more: the probe's frame rows, or a LIMIT's rows
 * when fewer. dk's 100,000 texts, a third of f.sym's, fill it only once a filter keeps few of them. Every
 * query compares its rows, in order, with the ordinary plan's, and asserts each SYMBOL key's mode
 * and the shared translation's size while the cursor is open.
 */
public class AsyncHashJoinSymbolKeyTranslationTest extends AbstractCairoTest {
    // The probe rows from which dp's 20,000 texts fill the build map: one per four texts.
    static final long BUILD_MAP_PROBE_ROWS = 20_000 / 4;
    // The build map of dp's texts, which holds the 903 that f.sym holds, as d's do: 2,048 slots of
    // eight bytes, as the map doubles from 32 slots whenever its entries reach half its slots.
    static final long BUILD_MAP_SIZE = 8 * 2_048;
    // f.sym's texts: k1 to k299947, and the 53 texts of the March rows that the January rows lack.
    static final int PROBE_KEY_COUNT = 300_000;
    // The selective probe: the 1,000 rows of f's March partition, 1,000 < 5,000.
    static final String SELECTIVE = " WHERE f.ts IN '2024-03-01'";
    // The shared cache of f.sym, which a build of more than 37,500 texts opens unresolved: four bytes
    // per text.
    static final long SHARED_CACHE_SIZE = 4L * PROBE_KEY_COUNT;
    private static final String EMOJI = "\uD83D\uDE00a";
    private static final String LONG_TEXT = "L".repeat(1_000);
    private static final int WORKER_COUNT = 4;

    @Override
    @Before
    public void setUp() {
        // A negative LIMIT that can read the tail of the first table alone keeps the serial join. These
        // tests run negative LIMITs over the parallel join, as a bind variable's does, so rule that out.
        setProperty(PropertyKey.CAIRO_SQL_MAX_NEGATIVE_LIMIT, 0);
        super.setUp();
        sqlExecutionContext.setParallelHashJoinEnabled(true);
        // The default dispatch limit follows the host's query workers, two on a two-core host,
        // while the reduce queue holds at least eight frames on any host, so the tests pin a
        // window of eight frames: enough for the five probe frames that a LIMIT of 299,999 rows
        // spans, and the four that a client's first 200 rows span in frames of 64 rows.
        setProperty(PropertyKey.CAIRO_SQL_PARALLEL_FILTER_DISPATCH_LIMIT, 8);
    }

    @After
    public void restoreContext() {
        sqlExecutionContext.restoreToDefaultPageFrameSizes();
        sqlExecutionContext.setJitMode(configuration.getSqlJitMode());
    }

    @Test
    public void testBindVariablesPickTheModeOfEachExecution() throws Exception {
        assertMemoryLeak(() -> {
            createTables();
            // One factory, whose LIMIT decides each execution's reach: 4,999 rows translate through the
            // slots, 5,000 open the build map, and 4,999 go back to the slots.
            final String limitSql = "SELECT f.ts, f.sym, d.w FROM f LEFT JOIN dp d ON f.sym = d.sym LIMIT $1";
            bindVariableService.clear();
            bindVariableService.setLong(0, BUILD_MAP_PROBE_ROWS - 1);
            try (RecordCursorFactory factory = select(limitSql)) {
                final AsyncHashJoinRecordCursorFactory join = find(factory);
                Assert.assertNotNull(join);
                for (long limit : new long[]{BUILD_MAP_PROBE_ROWS - 1, BUILD_MAP_PROBE_ROWS, BUILD_MAP_PROBE_ROWS - 1}) {
                    bindVariableService.setLong(0, limit);
                    final String expected = ordinary(limitSql, sqlExecutionContext);
                    Assert.assertEquals(limit, rowCount(expected));
                    assertExecution(factory, join, expected, limit < BUILD_MAP_PROBE_ROWS ? AsyncHashJoinSymbolKeyTranslationTest::assertSlotCached : AsyncHashJoinSymbolKeyTranslationTest::assertBuildMap);
                }
            }
            // An interval of bind variables: the March partition's 1,000 rows, every row, then the March
            // partition again.
            final String intervalSql = "SELECT f.ts, f.sym, d.w FROM f JOIN dp d ON f.sym = d.sym WHERE f.ts BETWEEN $1 AND $2";
            final String[][] intervals = {
                    {"2024-03-01T00:00:00.000000Z", "2024-03-01T23:59:59.999999Z"},
                    {"2024-01-01T00:00:00.000000Z", "2024-03-02T00:00:00.000000Z"},
                    {"2024-03-01T00:00:00.000000Z", "2024-03-01T23:59:59.999999Z"},
            };
            bindVariableService.clear();
            bindVariableService.setTimestamp(0, MicrosFormatUtils.parseTimestamp(intervals[0][0]));
            bindVariableService.setTimestamp(1, MicrosFormatUtils.parseTimestamp(intervals[0][1]));
            try (RecordCursorFactory factory = select(intervalSql)) {
                final AsyncHashJoinRecordCursorFactory join = find(factory);
                Assert.assertNotNull(join);
                for (String[] interval : intervals) {
                    bindVariableService.setTimestamp(0, MicrosFormatUtils.parseTimestamp(interval[0]));
                    bindVariableService.setTimestamp(1, MicrosFormatUtils.parseTimestamp(interval[1]));
                    final boolean isMarch = interval[0].startsWith("2024-03");
                    assertExecution(factory, join, ordinary(intervalSql, sqlExecutionContext),
                            isMarch ? AsyncHashJoinSymbolKeyTranslationTest::assertSlotCached : AsyncHashJoinSymbolKeyTranslationTest::assertBuildMap);
                }
            }
            bindVariableService.clear();
        });
    }

    @Test
    public void testBuildMapOpensAtOneProbeRowPerFourBuildTexts() throws Exception {
        assertMemoryLeak(() -> {
            createTables();
            // dp's 20,000 texts fill the build map, so 20,000 / 4 = 5,000: a LIMIT, and an interval, of
            // 4,999 rows translate through the slots, and of 5,000 rows open the build map. The
            // interval's rows hold k1 to k4999 or k5000, and dp holds k1 to k96 twice, so the LEFT join
            // returns 96 more rows than the interval holds.
            for (int rows : new int[]{4_999, 5_000}) {
                final TranslationCheck check = rows < BUILD_MAP_PROBE_ROWS ? AsyncHashJoinSymbolKeyTranslationTest::assertSlotCached : AsyncHashJoinSymbolKeyTranslationTest::assertBuildMap;
                Assert.assertEquals(rows, rowCount(assertTranslation("SELECT f.ts, f.sym, d.w FROM f LEFT JOIN dp d ON f.sym = d.sym LIMIT " + rows, check)));
                final String bound = rows == 4_999 ? "2024-01-01T01:23:19" : "2024-01-01T01:23:20";
                Assert.assertEquals(rows + 96, rowCount(assertTranslation("SELECT f.ts, f.sym, d.w FROM f LEFT JOIN dp d ON f.sym = d.sym WHERE f.ts >= '2024-01-01' AND f.ts < '" + bound + "'", check)));
            }
            // dm's 37,500 texts, an eighth of f.sym's and more than the 32,768 that fill the fused GROUP
            // BY's cache, fill the build map from 9,375 rows: f's first 9,374 rows translate through the
            // slots, its first 9,375 rows open the map of dm's texts, all of which f.sym holds.
            execute("CREATE TABLE dm AS (SELECT ('k' || x)::SYMBOL sym, x w FROM long_sequence(37_500))");
            for (int rows : new int[]{9_374, 9_375}) {
                final String sql = "SELECT f.ts, f.sym, dm.w FROM f LEFT JOIN dm ON f.sym = dm.sym LIMIT " + rows;
                Assert.assertEquals(rows, rowCount(assertTranslation(sql, rows < 9_375
                        ? AsyncHashJoinSymbolKeyTranslationTest::assertSlotCached
                        // 37,500 entries in 131,072 slots of eight bytes.
                        : join -> assertBuildMap(join.getAtom().getStage(0), 0, 8L * 131_072))));
            }
        });
    }

    @Test
    public void testCachedFactoryAcrossInsertTruncateAndAlter() throws Exception {
        assertMemoryLeak(() -> {
            createTables();
            final String sql = "SELECT f.ts, f.sym, d.w FROM f LEFT JOIN dp d ON f.sym = d.sym" + SELECTIVE;
            try (RecordCursorFactory factory = select(sql)) {
                final AsyncHashJoinRecordCursorFactory join = find(factory);
                Assert.assertNotNull(join);
                assertExecution(factory, join, ordinary(sql, sqlExecutionContext), AsyncHashJoinSymbolKeyTranslationTest::assertSlotCached);
                // 4,000 more March rows of known texts: 5,000 >= 5,000, so the same factory opens the
                // build map.
                execute("INSERT INTO f SELECT 'k' || x, 's3_' || (x % 50), (x % 100)::INT, x, timestamp_sequence('2024-03-01T01', 1_000_000) FROM long_sequence(4_000)");
                assertProbeKeyCount("f", PROBE_KEY_COUNT);
                assertExecution(factory, join, ordinary(sql, sqlExecutionContext), AsyncHashJoinSymbolKeyTranslationTest::assertBuildMap);
                // TRUNCATE drops the texts, which come back in another order, under other keys.
                execute("TRUNCATE TABLE f");
                execute(marchRows("f", "2024-03-01"));
                execute("INSERT INTO f SELECT 'k' || (299_948 - x), 's3_' || (x % 50), (x % 100)::INT, x, timestamp_sequence('2024-01-01', 1_000_000) FROM long_sequence(299_947)");
                assertProbeKeyCount("f", PROBE_KEY_COUNT);
                assertExecution(factory, join, ordinary(sql, sqlExecutionContext), AsyncHashJoinSymbolKeyTranslationTest::assertSlotCached);
            }
            // A column added after the rows changes the table's structure, so the query compiles anew.
            execute("ALTER TABLE f ADD COLUMN z INT");
            assertTranslation(sql, AsyncHashJoinSymbolKeyTranslationTest::assertSlotCached);
        });
    }

    @Test
    public void testCancellationAtEachCheckOfTheWidening() throws Exception {
        assertMemoryLeak(() -> {
            createTables();
            // The LIMIT's first window translates its probe rows through the slots, and the join reads
            // past them, see testReadPastTheFirstWindowWidensTheTranslation(): the widening fills the
            // build map from dp's 20,000 texts, and checks the breaker before each 1,024 of them. A
            // cancellation at each check fails the execution, which leaves nothing behind, and the
            // factory runs on.
            final String sql = "SELECT f.ts, f.sym, d.w FROM f JOIN dp d ON f.sym = d.sym LIMIT 1171";
            final String expected = ordinary(sql, sqlExecutionContext);
            try (RecordCursorFactory factory = select(sql)) {
                final AsyncHashJoinRecordCursorFactory join = find(factory);
                Assert.assertNotNull(join);
                final SqlExecutionCircuitBreaker previous = sqlExecutionContext.getCircuitBreaker();
                final TrippingCircuitBreaker counting = new TrippingCircuitBreaker(previous, Long.MAX_VALUE, TrippingCircuitBreaker::isWidening);
                ((SqlExecutionContextImpl) sqlExecutionContext).with(counting);
                try {
                    Assert.assertEquals(expected, result(factory, sqlExecutionContext));
                } finally {
                    ((SqlExecutionContextImpl) sqlExecutionContext).with(previous);
                }
                // Before dp's texts 0, 1,024, ..., 19,456.
                final long checks = counting.checks.get();
                Assert.assertEquals(20, checks);
                for (long tripAt = 1; tripAt <= checks; tripAt++) {
                    final TrippingCircuitBreaker breaker = new TrippingCircuitBreaker(previous, tripAt, TrippingCircuitBreaker::isWidening);
                    ((SqlExecutionContextImpl) sqlExecutionContext).with(breaker);
                    MemoryTracker tracker = null;
                    try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                        tracker = sqlExecutionContext.getMemoryTracker();
                        //noinspection StatementWithEmptyBody
                        while (cursor.hasNext()) {
                        }
                        Assert.fail("expected a cancellation at check " + tripAt);
                    } catch (CairoException e) {
                        Assert.assertTrue(e.getMessage(), e.isCancellation());
                        Assert.assertTrue(isThrownInWidening(e));
                    } finally {
                        ((SqlExecutionContextImpl) sqlExecutionContext).with(previous);
                    }
                    Assert.assertNotNull(tracker);
                    Assert.assertEquals("tracked after check " + tripAt, 0, tracker.getUsed());
                    Assert.assertNull(join.getAtom().getStage(0).getFrozenBuild());
                    Assert.assertEquals(0, join.getAtom().getPerWorkerLocks().getAcquiredSlotCount());
                    Assert.assertEquals(0, engine.getBusyReaderCount());
                }
                Assert.assertEquals(expected, result(factory, sqlExecutionContext));
            }
        });
    }

    @Test
    public void testCancellationAtEachCheckOfTheWideningIntoAFilteredBuild() throws Exception {
        assertMemoryLeak(() -> {
            createTables();
            createManyTextTable();
            // Each LIMIT's first window translates through the slots, and the join reads past the first
            // frame, January 1st's, for the rest of the LIMIT's rows, see
            // testReadPastTheFirstWindowWidensTheTranslation(). The first filter keeps dk's 124 even texts
            // up to k248 and its 876 texts from k99125, fewer than one per 16 of its 100,000, which fill
            // the build map from 250 probe rows: the widening walks the build's key table of 2,048 slots
            // after a check, and looks the keys up in the table's order after another. The second keeps
            // the 1,249 even texts up to k2498 and the 9,000 from k91001, at least one per 16, which fill
            // it from 2,563 rows: the widening clears a bitmap of dk's keys, 12,504 bytes, after a check,
            // walks the key table of 32,768 slots after another, and looks the keys up in dk's order
            // after a check per 1,024 of them, eleven. A cancellation at each check fails the execution,
            // which leaves nothing behind, and the factory runs on.
            final String join = "SELECT f.ts, f.sym, d.v FROM f JOIN (SELECT * FROM dk WHERE v % 2 = 0 AND v <= ";
            final String[] queries = {
                    join + "248 OR v > 99_124) d ON f.sym = d.sym LIMIT 249",
                    join + "2_498 OR v > 91_000) d ON f.sym = d.sym LIMIT 2_562"
            };
            final long[] checkCounts = {2, 13};
            for (int q = 0; q < queries.length; q++) {
                final String sql = queries[q];
                final String expected = ordinary(sql, sqlExecutionContext);
                try (RecordCursorFactory factory = select(sql)) {
                    final AsyncHashJoinRecordCursorFactory join1 = find(factory);
                    Assert.assertNotNull(join1);
                    final SqlExecutionCircuitBreaker previous = sqlExecutionContext.getCircuitBreaker();
                    final TrippingCircuitBreaker counting = new TrippingCircuitBreaker(previous, Long.MAX_VALUE, TrippingCircuitBreaker::isWidening);
                    ((SqlExecutionContextImpl) sqlExecutionContext).with(counting);
                    try {
                        Assert.assertEquals(expected, result(factory, sqlExecutionContext));
                    } finally {
                        ((SqlExecutionContextImpl) sqlExecutionContext).with(previous);
                    }
                    final long checks = counting.checks.get();
                    Assert.assertEquals(sql, checkCounts[q], checks);
                    for (long tripAt = 1; tripAt <= checks; tripAt++) {
                        final TrippingCircuitBreaker breaker = new TrippingCircuitBreaker(previous, tripAt, TrippingCircuitBreaker::isWidening);
                        ((SqlExecutionContextImpl) sqlExecutionContext).with(breaker);
                        MemoryTracker tracker = null;
                        try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                            tracker = sqlExecutionContext.getMemoryTracker();
                            //noinspection StatementWithEmptyBody
                            while (cursor.hasNext()) {
                            }
                            Assert.fail("expected a cancellation at check " + tripAt + ": " + sql);
                        } catch (CairoException e) {
                            Assert.assertTrue(e.getMessage(), e.isCancellation());
                            Assert.assertTrue(isThrownInWidening(e));
                        } finally {
                            ((SqlExecutionContextImpl) sqlExecutionContext).with(previous);
                        }
                        Assert.assertNotNull(tracker);
                        Assert.assertEquals("tracked after check " + tripAt + ": " + sql, 0, tracker.getUsed());
                        Assert.assertNull(join1.getAtom().getStage(0).getFrozenBuild());
                        Assert.assertEquals(0, join1.getAtom().getPerWorkerLocks().getAcquiredSlotCount());
                        Assert.assertEquals(0, engine.getBusyReaderCount());
                    }
                    Assert.assertEquals(expected, result(factory, sqlExecutionContext));
                }
            }
        });
    }

    @Test
    public void testCancellationAtEachCheckWithSlotCaches() throws Exception {
        assertMemoryLeak(() -> executeOnWorkers(WorkerPoolMode.LEGACY, WORKER_COUNT, bindVariableService, configuration, LOG, (db, context) -> {
            createTables(db, context);
            context.changePageFrameSizes(64, 64);
            final String sql = "SELECT f.ts, f.sym, d.w FROM f LEFT JOIN dp d ON f.sym = d.sym" + SELECTIVE;
            final String expected = ordinary(sql, context);
            context.setParallelHashJoinEnabled(true);
            try (RecordCursorFactory factory = db.select(sql, context)) {
                final AsyncHashJoinRecordCursorFactory join = find(factory);
                Assert.assertNotNull(join);
                assertExecution(factory, join, expected, AsyncHashJoinSymbolKeyTranslationTest::assertSlotCached, context);
                final SqlExecutionCircuitBreaker previous = context.getCircuitBreaker();
                final TrippingCircuitBreaker counting = new TrippingCircuitBreaker(previous, Long.MAX_VALUE);
                context.with(counting);
                try {
                    Assert.assertEquals(expected, result(factory, context));
                } finally {
                    context.with(previous);
                }
                final long checks = counting.checks.get();
                Assert.assertTrue("checks: " + checks, checks > 2);
                int cancellations = 0;
                // The cancellations of an open cursor, whose tracker tells what the execution left.
                int trackedCancellations = 0;
                for (long tripAt = 1; tripAt <= checks; tripAt++) {
                    final TrippingCircuitBreaker breaker = new TrippingCircuitBreaker(previous, tripAt);
                    context.with(breaker);
                    // Stays null when the check cancels the cursor's opening, before any slot translates.
                    MemoryTracker tracker = null;
                    try (RecordCursor cursor = factory.getCursor(context)) {
                        tracker = context.getMemoryTracker();
                        Assert.assertNotNull(tracker);
                        //noinspection StatementWithEmptyBody
                        while (cursor.hasNext()) {
                        }
                        // The owner's checks vary with the workers' pace, so an execution may end before
                        // the check.
                        Assert.assertTrue("ended past check " + tripAt, breaker.checks.get() < tripAt);
                    } catch (CairoException e) {
                        Assert.assertTrue(e.getMessage(), e.isCancellation());
                        cancellations++;
                        if (tracker != null) {
                            trackedCancellations++;
                        }
                    } finally {
                        context.with(previous);
                    }
                    // The closed cursor released every byte that its execution charged, the caches that
                    // the slots grew before the cancellation included.
                    if (tracker != null) {
                        Assert.assertEquals("tracked after check " + tripAt, 0, tracker.getUsed());
                    }
                    Assert.assertNull(join.getAtom().getStage(0).getFrozenBuild());
                    Assert.assertEquals(0, join.getAtom().getPerWorkerLocks().getAcquiredSlotCount());
                    Assert.assertEquals(0, join.getBuildRoundAtom().getPerWorkerLocks().getAcquiredSlotCount());
                    Assert.assertEquals(0, db.getBusyReaderCount());
                }
                Assert.assertTrue("cancellations: " + cancellations, cancellations > 2);
                Assert.assertTrue("tracked cancellations: " + trackedCancellations, trackedCancellations > 0);
                Assert.assertEquals(expected, result(factory, context));
            }
        }));
    }

    @Test
    public void testCapacityAndContinuationsOnTheOwnersSlot() throws Exception {
        assertMemoryLeak(() -> {
            createTables();
            // A cap of one tuple, which a task lifts to its frame's rows: the frames whose rows meet d's
            // repeated keys continue on the owner's slot, which translates the rest of their keys.
            setProperty(PropertyKey.CAIRO_SQL_PARALLEL_HASH_JOIN_TASK_OUTPUT_MAX_ROWS, 1);
            sqlExecutionContext.changePageFrameSizes(64, 64);
            final String sql = "SELECT f.ts, f.sym, d.w FROM f LEFT JOIN dp d ON f.sym = d.sym AND d.w > f.v - 1_000_000" + SELECTIVE;
            for (int capacity : new int[]{1_000_000, 4, 0}) {
                setProperty(PropertyKey.CAIRO_SQL_JOIN_SYMBOL_TRANSLATION_CACHE_CAPACITY, capacity);
                assertTranslation(sql, join -> {
                    assertSlotCached(join);
                    Assert.assertTrue("continuations: " + join.getAtom().getContinuationCount(), join.getAtom().getContinuationCount() > 0);
                    Assert.assertTrue("frames: " + join.getProbeFrameCount(), join.getProbeFrameCount() > 1);
                });
            }
        });
    }

    @Test
    public void testCountWidensTheTranslationBeforeItDispatches() throws Exception {
        assertMemoryLeak(() -> {
            createTables();
            // dp's 20,000 texts fill the build map from 5,000 probe rows, past the first frame's head.
            final String sql = "SELECT f.ts, f.sym, d.w FROM f LEFT JOIN dp d ON f.sym = d.sym";
            final long rowCount = ordinaryRowCount(sql, sqlExecutionContext);
            try (RecordCursorFactory factory = select(sql)) {
                final AsyncHashJoinRecordCursorFactory join = find(factory);
                Assert.assertNotNull(join);
                // The build narrows the translation to the first frame's head, and a count from the top
                // widens it before its first count-only task: every frame's task counts.
                try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                    final RecordCursor.Counter counter = new RecordCursor.Counter();
                    cursor.calculateSize(sqlExecutionContext.getCircuitBreaker(), counter);
                    Assert.assertEquals(rowCount, counter.get());
                    assertBuildMap(join);
                    Assert.assertEquals(join.getProbeFrameCount(), join.getCountOnlyFrameCount());
                }
                // Ten rows of the head translate through the slots, and the count of the rest widens.
                try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                    Assert.assertEquals(10, printRows(cursor, factory, 10, new StringSink()));
                    assertSlotCached(join);
                    final RecordCursor.Counter counter = new RecordCursor.Counter();
                    cursor.calculateSize(sqlExecutionContext.getCircuitBreaker(), counter);
                    Assert.assertEquals(rowCount - 10, counter.get());
                    assertBuildMap(join);
                    Assert.assertEquals(1, join.getCountedTupleFrameCount());
                    Assert.assertEquals(join.getProbeFrameCount() - 1, join.getCountOnlyFrameCount());
                }
            }
            // Frames of 64 rows, under the 100 rows that a client reads first: the first window's two
            // frames, of 64 rows and of the first 36 of the next frame, go out at once. A count after
            // the first row collects the second one, which the cursor dispatched before the count
            // began, then widens the translation and dispatches the rest.
            sqlExecutionContext.changePageFrameSizes(64, 64);
            try (RecordCursorFactory factory = select(sql)) {
                final AsyncHashJoinRecordCursorFactory join = find(factory);
                Assert.assertNotNull(join);
                for (int execution = 0; execution < 2; execution++) {
                    final MemoryTracker tracker;
                    try (RecordCursor cursor = openCursor(factory, 100, sqlExecutionContext)) {
                        Assert.assertTrue(cursor.hasNext());
                        assertSlotCached(join);
                        Assert.assertTrue(join.getAtom().getRing().getDispatchLimit() >= 2);
                        Assert.assertEquals(2, join.getDispatchedFrameCount());
                        final RecordCursor.Counter counter = new RecordCursor.Counter();
                        cursor.calculateSize(sqlExecutionContext.getCircuitBreaker(), counter);
                        Assert.assertEquals(rowCount - 1, counter.get());
                        assertBuildMap(join);
                        Assert.assertEquals(2, join.getCountedTupleFrameCount());
                        Assert.assertEquals(join.getProbeFrameCount() - 2, join.getCountOnlyFrameCount());
                        tracker = sqlExecutionContext.getMemoryTracker();
                    }
                    Assert.assertEquals(0, tracker.getUsed());
                }
            }
        });
    }

    @Test
    public void testDataShapes() throws Exception {
        assertMemoryLeak(() -> {
            createTables();
            // No probe row: a reach of 0 translates through the slots, which meet no key.
            for (String join : new String[]{" JOIN ", " LEFT JOIN "}) {
                final String empty = "SELECT f.ts, f.sym, d.w FROM f" + join + "dp d ON f.sym = d.sym WHERE f.ts IN '2024-02-01'";
                Assert.assertEquals(0, rowCount(assertTranslation(empty, AsyncHashJoinSymbolKeyTranslationTest::assertSlotCached)));
            }
            // One probe row, k121's, which d holds once, and the 10 rows of a day whose keys are all NULL,
            // which match d's NULL row.
            Assert.assertEquals(1, rowCount(assertTranslation("SELECT f.ts, f.sym, d.w FROM f JOIN dp d ON f.sym = d.sym WHERE f.ts = '2024-03-01T00:02:00'",
                    AsyncHashJoinSymbolKeyTranslationTest::assertSlotCached)));
            execute("INSERT INTO f SELECT NULL, 's3_' || (x % 50), (x % 100)::INT, x, timestamp_sequence('2024-02-15', 1_000_000) FROM long_sequence(10)");
            Assert.assertEquals(10, rowCount(assertTranslation("SELECT f.ts, f.sym, d.w FROM f JOIN dp d ON f.sym = d.sym WHERE f.ts IN '2024-02-15'",
                    AsyncHashJoinSymbolKeyTranslationTest::assertSlotCached)));
            // A probe column of NULLs alone has an empty dictionary, fewer than eight texts per build text,
            // which the shared cache covers with no byte: 0 rows reach it.
            execute("CREATE TABLE fnull AS (SELECT NULL::SYMBOL sym, x v, timestamp_sequence('2024-01-01', 1_000_000) ts FROM long_sequence(100)) TIMESTAMP(ts) PARTITION BY DAY");
            assertProbeKeyCount("fnull", 0);
            Assert.assertEquals(100, rowCount(assertTranslation("SELECT fnull.ts, fnull.v, d.w FROM fnull JOIN dp d ON fnull.sym = d.sym WHERE fnull.ts IN '2024-01-01'",
                    join -> assertSharedCache(join.getAtom().getStage(0), 0, 0))));
            // An INNER join whose build has no row returns none and binds nothing; a LEFT one translates
            // its probe's keys, all of which miss.
            final String noBuild = "SELECT f.ts, f.sym, d.w FROM f JOIN (SELECT * FROM dp WHERE w < 0) d ON f.sym = d.sym" + SELECTIVE;
            Assert.assertEquals(0, rowCount(assertTranslation(noBuild, join -> {
                final HashJoinBuildStage stage = join.getAtom().getStage(0);
                Assert.assertEquals(0, stage.getFrozenBuild().getRowCount());
                Assert.assertFalse(stage.isSymbolKeySlotCached(0));
                Assert.assertFalse(stage.isSymbolKeyCacheFilledFromBuild(0));
                Assert.assertEquals(0, stage.getSymbolKeyCacheSizeInBytes(0));
            })));
            // An empty build holds no key, so a LEFT join opens an empty build map, its first 32 slots,
            // which every probe key misses.
            final String missingBuild = "SELECT f.ts, f.sym, d.w FROM f LEFT JOIN (SELECT * FROM dp WHERE w < 0) d ON f.sym = d.sym" + SELECTIVE;
            Assert.assertEquals(1_000, rowCount(assertTranslation(missingBuild, join -> assertBuildMap(join.getAtom().getStage(0), 0, 8L * 32))));
            // Frames of 64 rows, whose keys repeat across frames.
            sqlExecutionContext.changePageFrameSizes(64, 64);
            assertTranslation("SELECT f.ts, f.sym, d.w FROM f JOIN dp d ON f.sym = d.sym" + SELECTIVE, join -> {
                assertSlotCached(join);
                Assert.assertTrue("frames: " + join.getProbeFrameCount(), join.getProbeFrameCount() > 1);
            });
        });
    }

    @Test
    public void testDroppedPartitionDictionaryFillsTheBuildMapFromItsRows() throws Exception {
        assertMemoryLeak(() -> {
            createTables();
            // dd holds d's 1,000 rows, whose 903 texts and NULL make 904 keys, under a dictionary that also
            // holds the 19,097 texts of a day that the table dropped: 20,000 texts. The build map fills
            // from the 904 keys once the probe reads ceil(904 / 4) = 226 rows, where the dictionary's
            // texts took 5,000, and holds the 903 texts, which f.sym holds, in 2,048 slots.
            execute("CREATE TABLE dd (sym SYMBOL, w LONG, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL");
            execute("INSERT INTO dd (sym, ts) SELECT 'pad' || x, '2023-12-01'::TIMESTAMP + x FROM long_sequence(19_097)");
            execute("INSERT INTO dd SELECT sym, w, timestamp_sequence('2024-01-01', 1) FROM d");
            execute("ALTER TABLE dd DROP PARTITION LIST '2023-12-01'");
            assertProbeKeyCount("dd", 20_000);
            for (int rows : new int[]{225, 226}) {
                Assert.assertEquals(rows, rowCount(assertTranslation("SELECT f.ts, f.sym, dd.w FROM f LEFT JOIN dd ON f.sym = dd.sym LIMIT " + rows,
                        rows < 226 ? AsyncHashJoinSymbolKeyTranslationTest::assertSlotCached : AsyncHashJoinSymbolKeyTranslationTest::assertBuildMap)));
            }
            // A table of 30,000 texts, a tenth of f.sym's, filtered to 100 rows, joined with f's first
            // January day, 86,400 rows: the map of the 100 texts in 256 slots, where the dictionary's
            // 30,000 texts filled 65,536.
            execute("CREATE TABLE d30k AS (SELECT ('k' || x)::SYMBOL sym, x v FROM long_sequence(30_000))");
            Assert.assertEquals(100, rowCount(assertTranslation(
                    "SELECT f.ts, f.sym, d.v FROM f JOIN d30k d ON f.sym = d.sym WHERE f.ts IN '2024-01-01' AND d.v <= 100",
                    join -> assertBuildMap(join.getAtom().getStage(0), 0, 8L * 256)
            )));
        });
    }

    @Test
    public void testExecutionModes() throws Exception {
        assertMemoryLeak(() -> {
            createTables();
            // JIT on and off, under a probe filter whose frames still hold 1,000 rows, and whose frames
            // over every row open the build map.
            for (int jitMode : new int[]{SqlJitMode.JIT_MODE_ENABLED, SqlJitMode.JIT_MODE_DISABLED}) {
                sqlExecutionContext.setJitMode(jitMode);
                assertTranslation("SELECT f.ts, f.sym, d.w FROM f JOIN dp d ON f.sym = d.sym" + SELECTIVE + " AND f.v % 3 = 0",
                        AsyncHashJoinSymbolKeyTranslationTest::assertSlotCached);
                assertTranslation("SELECT f.ts, f.sym, d.w FROM f JOIN dp d ON f.sym = d.sym WHERE f.v % 3 = 0",
                        AsyncHashJoinSymbolKeyTranslationTest::assertBuildMap);
            }
            sqlExecutionContext.setJitMode(SqlJitMode.JIT_MODE_ENABLED);
            // The owner's build, and builds in rounds, which shrink the frames to a few rows.
            for (HashJoinBuildMode mode : HashJoinBuildMode.values()) {
                mode.apply(node1.getConfigurationOverrides(), sqlExecutionContext);
                assertTranslation("SELECT f.ts, f.sym, d.w FROM f LEFT JOIN dp d ON f.sym = d.sym" + SELECTIVE,
                        AsyncHashJoinSymbolKeyTranslationTest::assertSlotCached);
                sqlExecutionContext.restoreToDefaultPageFrameSizes();
            }
            // A Parquet March partition: a later row keeps it from being the last one.
            execute("INSERT INTO f VALUES ('k1', 's3_1', 1, 1, '2024-04-01')");
            execute("ALTER TABLE f CONVERT PARTITION TO PARQUET LIST '2024-03-01'");
            assertTranslation("SELECT f.ts, f.sym, f.v, d.w FROM f LEFT JOIN dp d ON f.sym = d.sym" + SELECTIVE,
                    AsyncHashJoinSymbolKeyTranslationTest::assertSlotCached);
            assertTranslation("SELECT f.ts, f.sym, f.v, d.w FROM f JOIN dp d ON f.sym = d.sym", AsyncHashJoinSymbolKeyTranslationTest::assertBuildMap);
            // A probe key column added after the rows: the March rows hold no s2, which reads NULL and
            // matches d's NULL row, and 300,000 later rows give s2 a dictionary of 300,000 texts.
            execute("ALTER TABLE f ADD COLUMN s2 SYMBOL CAPACITY 524288");
            execute("INSERT INTO f (sym, s2, v, ts) SELECT 'k1', 'n' || x, x, timestamp_sequence('2024-05-01', 1_000_000) FROM long_sequence(300_000)");
            assertProbeKeyCount("f", 5, PROBE_KEY_COUNT);
            Assert.assertEquals(1_000, rowCount(assertTranslation("SELECT f.ts, f.sym, d.w FROM f JOIN dp d ON f.s2 = d.sym" + SELECTIVE,
                    AsyncHashJoinSymbolKeyTranslationTest::assertSlotCached)));
            // The 300,000 later rows open the build map, which holds none of dp's texts: its first 32 slots.
            Assert.assertEquals(0, rowCount(assertTranslation("SELECT f.ts, f.sym, d.w FROM f JOIN dp d ON f.s2 = d.sym WHERE f.ts >= '2024-05-01'",
                    join -> assertBuildMap(join.getAtom().getStage(0), 0, 8L * 32))));
            // A WAL table.
            execute("CREATE TABLE fw (sym SYMBOL CAPACITY 524288, v LONG, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("INSERT INTO fw SELECT sym, v, ts FROM f WHERE ts < '2024-04-01'");
            drainWalQueue();
            assertProbeKeyCount("fw", 0, PROBE_KEY_COUNT);
            assertTranslation("SELECT fw.ts, fw.sym, d.w FROM fw JOIN dp d ON fw.sym = d.sym WHERE fw.ts IN '2024-03-01'",
                    AsyncHashJoinSymbolKeyTranslationTest::assertSlotCached);
            assertTranslation("SELECT fw.ts, fw.sym, d.w FROM fw JOIN dp d ON fw.sym = d.sym", AsyncHashJoinSymbolKeyTranslationTest::assertBuildMap);
            // A table without partitions, read under a LIMIT of 100 rows.
            execute("CREATE TABLE f2 AS (SELECT sym, v FROM f WHERE ts < '2024-04-01')");
            assertProbeKeyCount("f2", 0, PROBE_KEY_COUNT);
            assertTranslation("SELECT f2.sym, f2.v, d.w FROM f2 JOIN dp d ON f2.sym = d.sym LIMIT 100",
                    AsyncHashJoinSymbolKeyTranslationTest::assertSlotCached);
            assertTranslation("SELECT f2.sym, f2.v, d.w FROM f2 JOIN dp d ON f2.sym = d.sym", AsyncHashJoinSymbolKeyTranslationTest::assertBuildMap);
        });
    }

    @Test
    public void testFilteredBuildExecutionModes() throws Exception {
        assertMemoryLeak(() -> {
            createTables();
            createManyTextTable();
            // Each filter keeps 100 rows, whose texts f.sym holds and which fill the build map once the probe
            // reads 25 rows: 100 entries in 256 slots.
            final TranslationCheck isMapOf100 = join -> assertBuildMap(join.getAtom().getStage(0), 0, 8L * 256);
            // The owner's build, and builds in rounds, of d's first 100 rows, k900 down to k801, at least
            // one key per 16 of d's 903 texts.
            for (HashJoinBuildMode mode : HashJoinBuildMode.values()) {
                mode.apply(node1.getConfigurationOverrides(), sqlExecutionContext);
                assertTranslation("SELECT f.ts, f.sym, d.w FROM f JOIN (SELECT * FROM d WHERE w <= 100) d ON f.sym = d.sym" + SELECTIVE, join -> {
                    isMapOf100.check(join);
                    Assert.assertEquals(mode == HashJoinBuildMode.PARALLEL, join.getAtom().getStage(0).isBuiltInRounds());
                });
                sqlExecutionContext.restoreToDefaultPageFrameSizes();
            }
            node1.getConfigurationOverrides().setProperty(PropertyKey.CAIRO_SQL_PARALLEL_HASH_JOIN_GROUPBY_BUILD_PARALLEL_MIN_ROWS, null);
            node1.getConfigurationOverrides().setProperty(PropertyKey.CAIRO_SQL_PARALLEL_HASH_JOIN_GROUPBY_BUILD_ROWS_PER_PARTITION, null);
            // A WAL table of dk's rows, partitioned by day.
            execute("CREATE TABLE dkw (sym SYMBOL, v LONG, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("INSERT INTO dkw SELECT sym, v, timestamp_sequence('2024-01-01', 10_000_000) FROM dk");
            drainWalQueue();
            assertTranslation("SELECT f.ts, f.sym, d.v FROM f JOIN dkw d ON f.sym = d.sym" + SELECTIVE + " AND d.v <= 100", isMapOf100);
            // Parquet partitions of the joined table, the first of which holds the rows the filter keeps, and
            // of the probe: a later row keeps the March partition from being the last one.
            execute("CREATE TABLE dkp (sym SYMBOL, v LONG, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL");
            execute("INSERT INTO dkp SELECT sym, v, timestamp_sequence('2024-01-01', 10_000_000) FROM dk");
            execute("ALTER TABLE dkp CONVERT PARTITION TO PARQUET WHERE ts < '2024-01-05'");
            final String parquetJoin = "SELECT f.ts, f.sym, f.v, d.v dv FROM f LEFT JOIN (SELECT * FROM dkp WHERE v <= 100) d ON f.sym = d.sym" + SELECTIVE;
            assertTranslation(parquetJoin, isMapOf100);
            execute("INSERT INTO f VALUES ('k1', 's3_1', 1, 1, '2024-04-01')");
            execute("ALTER TABLE f CONVERT PARTITION TO PARQUET LIST '2024-03-01'");
            assertTranslation(parquetJoin, isMapOf100);
            // A key column that the joined table added after its first 1,000 rows, which read NULL, and whose
            // 99,000 later rows hold k1 to k99000: the filter keeps the 1,000 NULL keys and k1 to k100, 101
            // keys, which fill the map from the texts of 100, and f's March NULL row meets the 1,000 NULLs.
            execute("CREATE TABLE dkc AS (SELECT x v FROM long_sequence(1_000))");
            execute("ALTER TABLE dkc ADD COLUMN s2 SYMBOL");
            execute("INSERT INTO dkc SELECT 1_000 + x, 'k' || x FROM long_sequence(99_000)");
            assertProbeKeyCount("dkc", 1, 99_000);
            Assert.assertEquals(1_000 + 146, rowCount(assertTranslation(
                    "SELECT f.ts, f.sym, d.v FROM f JOIN dkc d ON f.sym = d.s2" + SELECTIVE + " AND d.v <= 1_100",
                    isMapOf100
            )));
        });
    }

    @Test
    public void testFilteredBuildInSqlContexts() throws Exception {
        assertMemoryLeak(() -> {
            createTables();
            createManyTextTable();
            // The March rows of k1 to k100 and k1 to k46 meet the 100 rows of dk that the filter keeps, whose
            // texts fill the build map once the probe reads 25 rows: 100 entries in 256 slots.
            final TranslationCheck isMapOf100 = join -> assertBuildMap(join.getAtom().getStage(0), 0, 8L * 256);
            final String inner = "SELECT f.ts, f.sym, f.v, d.v dv FROM f JOIN dk d ON f.sym = d.sym" + SELECTIVE + " AND d.v <= 100";
            Assert.assertEquals(146, rowCount(assertTranslation(inner, isMapOf100)));
            Assert.assertEquals(1_000, rowCount(assertTranslation(
                    "SELECT f.ts, f.sym, d.v FROM f LEFT JOIN (SELECT * FROM dk WHERE v <= 100) d ON f.sym = d.sym" + SELECTIVE, isMapOf100)));
            // An ON condition that restricts the joined table runs over its rows in the build.
            Assert.assertEquals(1_000, rowCount(assertTranslation("SELECT f.ts, f.sym, d.v FROM f LEFT JOIN dk d ON f.sym = d.sym AND d.v <= 100" + SELECTIVE, join -> {
                Assert.assertTrue(join.getAtom().getStage(0).isBuildOnFilterApplied());
                isMapOf100.check(join);
            })));
            assertTranslation("WITH dd AS (SELECT * FROM dk WHERE v <= 100) SELECT f.ts, f.sym, dd.v FROM f JOIN dd ON f.sym = dd.sym" + SELECTIVE, isMapOf100);
            // The outer filter on dk's column runs in the build too: 50 keys, in 128 slots.
            assertTranslation("SELECT * FROM (" + inner + ") WHERE dv > 50", join -> assertBuildMap(join.getAtom().getStage(0), 0, 8L * 128));
            // A LIMIT of five rows reaches the join, which reads them first, below the 25 rows that open the
            // map; a negative LIMIT counts from the end, which takes every row.
            assertTranslation(inner + " ORDER BY f.ts DESC LIMIT 5", AsyncHashJoinSymbolKeyTranslationTest::assertSlotCached);
            assertTranslation(inner + " LIMIT -5", isMapOf100);
            assertTranslation("SELECT f.ts, d.v, row_number() OVER (PARTITION BY d.v) rn FROM f JOIN dk d ON f.sym = d.sym" + SELECTIVE + " AND d.v <= 100",
                    isMapOf100);
            sqlExecutionContext.setParallelHashJoinGroupByEnabled(false);
            try {
                assertTranslation("SELECT d.v % 10 g, count() c FROM f JOIN dk d ON f.sym = d.sym" + SELECTIVE + " AND d.v <= 100 ORDER BY g", isMapOf100);
            } finally {
                sqlExecutionContext.setParallelHashJoinGroupByEnabled(configuration.isSqlParallelHashJoinGroupByEnabled());
            }
            // An empty build: the INNER join returns no row and binds nothing, and the LEFT one opens an empty
            // map, its first 32 slots, which every probe key misses.
            Assert.assertEquals(0, rowCount(assertTranslation("SELECT f.ts, f.sym, d.v FROM f JOIN (SELECT * FROM dk WHERE v < 0) d ON f.sym = d.sym" + SELECTIVE, join -> {
                final HashJoinBuildStage stage = join.getAtom().getStage(0);
                Assert.assertEquals(0, stage.getFrozenBuild().getRowCount());
                Assert.assertFalse(stage.isSymbolKeySlotCached(0));
                Assert.assertFalse(stage.isSymbolKeyBuildMapped(0));
                Assert.assertEquals(0, stage.getSymbolKeyCacheSizeInBytes(0));
            })));
            Assert.assertEquals(1_000, rowCount(assertTranslation("SELECT f.ts, f.sym, d.v FROM f LEFT JOIN (SELECT * FROM dk WHERE v < 0) d ON f.sym = d.sym" + SELECTIVE,
                    join -> assertBuildMap(join.getAtom().getStage(0), 0, 8L * 32))));
            // NULL keys on both sides. d's last 100 rows hold '', the two long texts, NULL and k1 to k96: 100
            // keys, at least one per 16 of d's 903 texts, whose 99 texts fill the map, in 256 slots. dp's rows
            // past its 903rd of d's hold NULL and k1 to k96: 97 keys, fewer than one per 16 of its 20,000
            // texts, whose 96 texts fill it in 256 slots. f's March NULL row meets the NULL row of either.
            assertTranslation("SELECT f.ts, f.sym, d.w FROM f JOIN (SELECT * FROM d WHERE w > 900) d ON f.sym = d.sym" + SELECTIVE, isMapOf100);
            assertTranslation("SELECT f.ts, f.sym, d.w FROM f JOIN (SELECT * FROM dp WHERE w > 903) d ON f.sym = d.sym" + SELECTIVE, isMapOf100);
            // Both branches of a UNION ALL.
            final String union = inner + " UNION ALL " + inner;
            assertParallelHashJoin(union, sqlExecutionContext);
            try (RecordCursorFactory factory = select(union)) {
                final ObjList<AsyncHashJoinRecordCursorFactory> joins = findAll(factory, sqlExecutionContext);
                Assert.assertEquals(2, joins.size());
                try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                    //noinspection StatementWithEmptyBody
                    while (cursor.hasNext()) {
                    }
                    isMapOf100.check(joins.getQuick(0));
                    isMapOf100.check(joins.getQuick(1));
                }
            }
            // EXPLAIN shows the build's filter and the SYMBOL key.
            try (RecordCursorFactory factory = select(inner)) {
                final String plan = plan(factory, sqlExecutionContext);
                TestUtils.assertContains(plan, "symbolKeyJoin: true");
                TestUtils.assertContains(plan, "buildJitFilter: 100>=v");
            }
        });
    }

    @Test
    public void testFilteredBuildPicksTheModeOfEachExecution() throws Exception {
        assertMemoryLeak(() -> {
            createTables();
            createManyTextTable();
            // One factory over f's first hour, 3,600 rows, whose bound filter keeps dk's first 100 rows, then
            // 10,000, then every row, then 100 again. 100 keys, fewer than one per 16 of dk's 100,000 texts,
            // fill the build map in the build's order, 256 slots; 10,000, at least one per 16, fill it in
            // dk's order, 32,768 slots; every row holds dk's 100,000 texts, more than an eighth of f.sym's,
            // which leave the 3,600 rows to the slots.
            final String sql = "SELECT f.ts, f.sym, d.v FROM f JOIN dk d ON f.sym = d.sym WHERE f.ts IN '2024-01-01T00' AND d.v <= $1";
            bindVariableService.clear();
            bindVariableService.setLong(0, 100);
            try (RecordCursorFactory factory = select(sql)) {
                final AsyncHashJoinRecordCursorFactory join = find(factory);
                Assert.assertNotNull(join);
                for (long bound : new long[]{100, 10_000, 100_000, 100}) {
                    bindVariableService.setLong(0, bound);
                    assertExecution(factory, join, ordinary(sql, sqlExecutionContext), bound == 100_000
                            ? AsyncHashJoinSymbolKeyTranslationTest::assertSlotCached
                            : join1 -> assertBuildMap(join1.getAtom().getStage(0), 0, bound == 100 ? 8L * 256 : 8L * 32_768));
                }
            }
            bindVariableService.clear();
            // dk's 124 even texts up to k248 and its 876 texts from k99125 fill the map from 250 probe rows,
            // in 2,048 slots. A LIMIT of 249 rows translates its first window, k1 to k249, through the
            // slots, and once the reader has read their 124 rows, the join reads past January 1st's frame,
            // whose other rows miss, and the translation widens to f's rows, into the map. The rows that a
            // client reads first narrow the first window as the LIMIT does, and the client reads on.
            final String split = "SELECT f.ts, f.sym, d.v FROM f JOIN (SELECT * FROM dk WHERE v % 2 = 0 AND v <= 248 OR v > 99_124) d ON f.sym = d.sym";
            final TranslationCheck isSplitMap = join -> assertBuildMap(join.getAtom().getStage(0), 0, 8L * 2_048);
            assertTranslationAcrossRead(split + " LIMIT 249", Long.MAX_VALUE, 124, AsyncHashJoinSymbolKeyTranslationTest::assertSlotCached,
                    isSplitMap, sqlExecutionContext);
            assertTranslationAcrossRead(split, 249, 124, AsyncHashJoinSymbolKeyTranslationTest::assertSlotCached, isSplitMap, sqlExecutionContext);
        });
    }

    @Test
    public void testFilteredJoinedTableFillsTheBuildMapFromItsRows() throws Exception {
        assertMemoryLeak(() -> {
            createTables();
            createManyTextTable();
            // f's first hour, 3,600 rows of k1 to k3600, joined with dk under a filter on dk, which the JIT
            // compiles or not. The filter's 100 rows fill the build map from their texts, fewer than one
            // per 16 of dk's 100,000, once the probe reads 25 rows: 100 entries in 256 slots. Its 10,000
            // rows, at least one per 16 texts, fill it from 2,500 rows: 10,000 entries in 32,768 slots.
            // Every row holds dk's 100,000 texts, more than an eighth of f.sym's, which leave the 3,600
            // rows to the slots' caches, as without a filter.
            final String sql = "SELECT f.ts, f.sym, d.v FROM f JOIN dk d ON f.sym = d.sym WHERE f.ts IN '2024-01-01T00' AND d.v <= ";
            for (int jitMode : new int[]{SqlJitMode.JIT_MODE_ENABLED, SqlJitMode.JIT_MODE_DISABLED}) {
                sqlExecutionContext.setJitMode(jitMode);
                Assert.assertEquals(100, rowCount(assertTranslation(sql + 100, join -> assertBuildMap(join.getAtom().getStage(0), 0, 8L * 256))));
                Assert.assertEquals(3_600, rowCount(assertTranslation(sql + "10_000", join -> assertBuildMap(join.getAtom().getStage(0), 0, 8L * 32_768))));
                Assert.assertEquals(3_600, rowCount(assertTranslation(sql + "100_000", AsyncHashJoinSymbolKeyTranslationTest::assertSlotCached)));
            }
        });
    }

    @Test
    public void testFirstReadPicksTheModeOfEachExecution() throws Exception {
        assertMemoryLeak(() -> {
            createTables();
            // The rows that the client reads first bound the execution's reach, as a LIMIT does: one
            // factory reads them under each bound, and 4,999 rows read first translate through the
            // slots, 5,000 open the build map, and 4,999 go back to the slots. A client that then
            // reads on, as a PostgreSQL portal does, reads past the first window, and every join's
            // translation widens to f's 300,947 rows, which open the build map. Without a bound, the
            // first rows are those of the first frame's head, which a full read reads past too.
            // The join alone, as the master of an ASOF join, and as both branches of a UNION ALL,
            // whose first rows come from the first branch.
            final String join = "SELECT f.ts, f.sym, d.w FROM f LEFT JOIN dp d ON f.sym = d.sym";
            for (String sql : new String[]{
                    join,
                    "SELECT f.ts, f.sym, d.w, g.v gv FROM f LEFT JOIN dp d ON f.sym = d.sym ASOF JOIN f g",
                    join + " UNION ALL " + join,
            }) {
                final String expected = ordinaryRows(sql, sqlExecutionContext);
                try (RecordCursorFactory factory = select(sql)) {
                    final ObjList<AsyncHashJoinRecordCursorFactory> joins = findAll(factory, sqlExecutionContext);
                    Assert.assertEquals(sql, sql.contains(" UNION ALL ") ? 2 : 1, joins.size());
                    for (long firstRead : new long[]{BUILD_MAP_PROBE_ROWS - 1, BUILD_MAP_PROBE_ROWS, Long.MAX_VALUE, BUILD_MAP_PROBE_ROWS - 1}) {
                        final MemoryTracker tracker;
                        try (RecordCursor cursor = openCursor(factory, firstRead, sqlExecutionContext)) {
                            final StringSink rows = new StringSink();
                            if (firstRead < Long.MAX_VALUE) {
                                Assert.assertEquals(sql, firstRead, printRows(cursor, factory, firstRead, rows));
                                final AsyncHashJoinRecordCursorFactory firstJoin = joins.getQuick(0);
                                Assert.assertTrue(sql, firstJoin.isClientRowSource());
                                if (firstRead < BUILD_MAP_PROBE_ROWS) {
                                    assertSlotCached(firstJoin);
                                } else {
                                    assertBuildMap(firstJoin);
                                }
                            }
                            printRows(cursor, factory, Long.MAX_VALUE, rows);
                            TestUtils.assertEquals(sql, expected, rows);
                            tracker = sqlExecutionContext.getMemoryTracker();
                            Assert.assertNotNull(tracker);
                            for (int i = 0, n = joins.size(); i < n; i++) {
                                assertBuildMap(joins.getQuick(i));
                            }
                        }
                        Assert.assertEquals(sql, 0, tracker.getUsed());
                    }
                }
            }
        });
    }

    @Test
    public void testFullScanFillsTheBuildMap() throws Exception {
        assertMemoryLeak(() -> {
            createTables();
            // 300,947 probe rows: the build map opens, filled from dp's 20,000 texts.
            for (String join : new String[]{" JOIN ", " LEFT JOIN "}) {
                assertTranslation("SELECT f.ts, f.sym, d.w FROM f" + join + "dp d ON f.sym = d.sym", AsyncHashJoinSymbolKeyTranslationTest::assertBuildMap);
            }
        });
    }

    @Test
    public void testHeadOfAnExecutionWithoutALimitTranslatesThroughTheSlots() throws Exception {
        assertMemoryLeak(() -> {
            createTables();
            // Without a LIMIT, the first frame's task joins the frame's first 4,096 rows alone, whose
            // keys translate through the slots: dp's 20,000 texts fill the build map from 5,000 rows.
            // Those probe rows yield 4,192 rows, as dp holds k1 to k96 twice. A reader that stops
            // within them opens no build map; one that reads on widens the translation to f's 300,947
            // rows, which open the build map, before the owner joins the rest of the frame. toTop()
            // reads the head again, and keeps the translation as it found it.
            final String sql = "SELECT f.ts, f.sym, d.w FROM f LEFT JOIN dp d ON f.sym = d.sym";
            final String expected = ordinaryRows(sql, sqlExecutionContext);
            final long headRows = AsyncHashJoinRecordCursorFactory.FIRST_TASK_ROWS + 96;
            try (RecordCursorFactory factory = select(sql)) {
                final AsyncHashJoinRecordCursorFactory join = find(factory);
                Assert.assertNotNull(join);
                for (int execution = 0; execution < 2; execution++) {
                    final MemoryTracker tracker;
                    try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                        final StringSink head = new StringSink();
                        Assert.assertEquals(headRows, printRows(cursor, factory, headRows, head));
                        Assert.assertTrue(join.getProbeFrameRowCount(0) > AsyncHashJoinRecordCursorFactory.FIRST_TASK_ROWS);
                        assertSlotCached(join);
                        cursor.toTop();
                        final StringSink rows = new StringSink();
                        Assert.assertEquals(headRows, printRows(cursor, factory, headRows, rows));
                        TestUtils.assertEquals(head, rows);
                        assertSlotCached(join);
                        Assert.assertEquals(1, printRows(cursor, factory, 1, rows));
                        assertBuildMap(join);
                        printRows(cursor, factory, Long.MAX_VALUE, rows);
                        TestUtils.assertEquals(expected, rows);
                        cursor.toTop();
                        rows.clear();
                        printRows(cursor, factory, Long.MAX_VALUE, rows);
                        TestUtils.assertEquals(expected, rows);
                        assertBuildMap(join);
                        tracker = sqlExecutionContext.getMemoryTracker();
                    }
                    Assert.assertEquals(0, tracker.getUsed());
                }
            }
            // A window function, which no LIMIT reaches, reads ten rows of the head.
            Assert.assertEquals(10, rowCount(assertTranslation(
                    "SELECT f.ts, f.sym, d.w, row_number() OVER () rn FROM f LEFT JOIN dp d ON f.sym = d.sym LIMIT 10",
                    AsyncHashJoinSymbolKeyTranslationTest::assertSlotCached
            )));
        });
    }

    @Test
    public void testLimitBeyondTheWindowTranslatesForTheWholeProbe() throws Exception {
        assertMemoryLeak(() -> {
            createTables();
            // Frames of 64 rows: the window's frames hold fewer rows than a LIMIT of 4,999, so the
            // execution sends the whole window out at once, with no first window that would narrow
            // the translation, which opens for f's 300,947 rows from the start.
            sqlExecutionContext.changePageFrameSizes(64, 64);
            assertTranslationAcrossRead(
                    "SELECT f.ts, f.sym, d.w FROM f LEFT JOIN dp d ON f.sym = d.sym LIMIT 4_999",
                    Long.MAX_VALUE,
                    1,
                    join -> {
                        Assert.assertTrue(64L * join.getAtom().getRing().getEntryCount() < 4_999);
                        assertBuildMap(join);
                    },
                    AsyncHashJoinSymbolKeyTranslationTest::assertBuildMap,
                    sqlExecutionContext
            );
        });
    }

    @Test
    public void testLiveViewProbeTranslatesLazilyOverAFilteredBuild() throws Exception {
        assertMemoryLeak(() -> {
            createTables();
            // A live view served from memory can hold a text under two keys, so its dictionary never fills
            // the build map, however few keys the build holds: d's two rows of w 850 and 851, k51 and k50,
            // would fill it from the view's 100 texts once the probe read one row. The view's 300 rows, a
            // row per text at least, open the shared cache unresolved instead.
            execute("CREATE TABLE base (ts TIMESTAMP, sym SYMBOL, y DOUBLE) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("CREATE LIVE VIEW lv FLUSH EVERY 100ms START FROM BEGINNING AS SELECT ts, sym, y, sum(y) OVER (PARTITION BY sym ORDER BY ts ROWS BETWEEN 10 PRECEDING AND CURRENT ROW) sy FROM base");
            try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                execute("INSERT INTO base SELECT timestamp_sequence('2024-01-01', 1_000_000), 'k' || (x % 100 + 1), x FROM long_sequence(300)");
                drainWalQueue();
                //noinspection StatementWithEmptyBody
                for (int i = 0; i < 64 && job.run(); i++) {
                }
                drainWalQueue();
            }
            Assert.assertEquals(300, rowCount(assertTranslation("SELECT lv.y, lv.sym, d.w FROM lv LEFT JOIN (SELECT * FROM d WHERE w BETWEEN 850 AND 851) d ON lv.sym = d.sym", join -> {
                final HashJoinBuildStage stage = join.getAtom().getStage(0);
                Assert.assertFalse(stage.isSymbolKeySlotCached(0));
                Assert.assertFalse(stage.isSymbolKeyBuildMapped(0));
                Assert.assertFalse(stage.isSymbolKeyCacheFilledFromBuild(0));
            })));
        });
    }

    @Test
    public void testMaterializedViewRefreshOverAFilteredBuild() throws Exception {
        setProperty(PropertyKey.DEV_MODE_ENABLED, "true");
        setProperty(PropertyKey.CAIRO_SQL_PARALLEL_HASH_JOIN_ENABLED, "true");
        setProperty(PropertyKey.CAIRO_MAT_VIEW_PARALLEL_SQL_ENABLED, "true");
        assertMemoryLeak(() -> {
            createTables();
            createManyTextTable();
            execute("CREATE TABLE fw (sym SYMBOL CAPACITY 524288, v LONG, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("INSERT INTO fw SELECT sym, v, ts FROM f");
            drainWalQueue();
            // first() keeps the GROUP BY off the fused hash join, so the refresh runs the join, whose
            // filter keeps dk's first 100 rows of its 100,000 texts.
            final String view = "SELECT fw.ts, d.v, first(fw.v) fv, count() c FROM fw JOIN dk d ON fw.sym = d.sym WHERE d.v <= 100 SAMPLE BY 1h";
            execute("CREATE MATERIALIZED VIEW mv WITH BASE fw AS (" + view + ") PARTITION BY DAY");
            drainWalAndMatViewQueues();
            Assert.assertTrue(isOperatorCached("mv"));
            // One hour of 360 rows, which the next refresh reads alone, k1 to k360: the 100 texts fill the
            // build map from 25 rows.
            execute("INSERT INTO fw SELECT 'k' || x, x, timestamp_sequence('2024-03-02T05', 10_000_000) FROM long_sequence(360)");
            drainWalAndMatViewQueues();
            Assert.assertTrue(isOperatorCached("mv"));
            final StringSink actual = new StringSink();
            printSql("SELECT * FROM mv ORDER BY ts, v", actual);
            final boolean isEnabledBefore = sqlExecutionContext.isParallelHashJoinEnabled();
            sqlExecutionContext.setParallelHashJoinEnabled(false);
            try {
                final StringSink expected = new StringSink();
                printSql("SELECT * FROM (" + view + ") ORDER BY ts, v", expected);
                TestUtils.assertEquals(expected, actual);
            } finally {
                sqlExecutionContext.setParallelHashJoinEnabled(isEnabledBefore);
            }
        });
    }

    @Test
    public void testMaterializedViewRefreshOverASelectiveProbe() throws Exception {
        setProperty(PropertyKey.DEV_MODE_ENABLED, "true");
        setProperty(PropertyKey.CAIRO_SQL_PARALLEL_HASH_JOIN_ENABLED, "true");
        setProperty(PropertyKey.CAIRO_MAT_VIEW_PARALLEL_SQL_ENABLED, "true");
        assertMemoryLeak(() -> {
            createTables();
            execute("CREATE TABLE fw (sym SYMBOL CAPACITY 524288, v LONG, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("INSERT INTO fw SELECT sym, v, ts FROM f");
            drainWalQueue();
            // first() keeps the GROUP BY off the fused hash join, so the refresh runs the join.
            final String view = "SELECT fw.ts, d.w, first(fw.v) fv, count() c FROM fw JOIN d ON fw.sym = d.sym SAMPLE BY 1h";
            execute("CREATE MATERIALIZED VIEW mv WITH BASE fw AS (" + view + ") PARTITION BY DAY");
            drainWalAndMatViewQueues();
            Assert.assertTrue(isOperatorCached("mv"));
            // One hour of 360 rows, which the next refresh reads alone, joined with d, whose 903 texts
            // fill the build map from 226 rows.
            execute("INSERT INTO fw SELECT 'k' || x, x, timestamp_sequence('2024-03-02T05', 10_000_000) FROM long_sequence(360)");
            drainWalAndMatViewQueues();
            Assert.assertTrue(isOperatorCached("mv"));
            assertProbeKeyCount("fw", 0, PROBE_KEY_COUNT);
            final StringSink actual = new StringSink();
            printSql("SELECT * FROM mv ORDER BY ts, w", actual);
            final boolean isEnabledBefore = sqlExecutionContext.isParallelHashJoinEnabled();
            sqlExecutionContext.setParallelHashJoinEnabled(false);
            try {
                final StringSink expected = new StringSink();
                printSql("SELECT * FROM (" + view + ") ORDER BY ts, w", expected);
                TestUtils.assertEquals(expected, actual);
            } finally {
                sqlExecutionContext.setParallelHashJoinEnabled(isEnabledBefore);
            }
        });
    }

    @Test
    public void testMemoryLimitAtTheWidening() throws Exception {
        assertMemoryLeak(() -> {
            createTables();
            // A client reads the 4,999 rows that it reads first, and the 96 more rows of their probe
            // rows' second matches, through the slots. The next row widens the translation, whose
            // build map of 16,384 bytes a per-query limit of one byte less than the memory held then
            // and the map refuses, as the map's last doubling holds its 8,192 bytes before too. The
            // execution fails with nothing left behind, and the factory runs on under no limit.
            final String sql = "SELECT f.ts, f.sym, d.w FROM f LEFT JOIN dp d ON f.sym = d.sym";
            final String expected = ordinaryRows(sql, sqlExecutionContext);
            final long firstRows = BUILD_MAP_PROBE_ROWS - 1 + 96;
            try (RecordCursorFactory factory = select(sql)) {
                final AsyncHashJoinRecordCursorFactory join = find(factory);
                Assert.assertNotNull(join);
                final long used;
                try (RecordCursor cursor = openCursor(factory, BUILD_MAP_PROBE_ROWS - 1, sqlExecutionContext)) {
                    Assert.assertEquals(firstRows, printRows(cursor, factory, firstRows, new StringSink()));
                    assertSlotCached(join);
                    used = sqlExecutionContext.getMemoryTracker().getUsed();
                }
                final MemoryTracker tracker;
                setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, used + BUILD_MAP_SIZE - 1);
                try (RecordCursor cursor = openCursor(factory, BUILD_MAP_PROBE_ROWS - 1, sqlExecutionContext)) {
                    Assert.assertEquals(firstRows, printRows(cursor, factory, firstRows, new StringSink()));
                    tracker = sqlExecutionContext.getMemoryTracker();
                    Assert.assertEquals(used, tracker.getUsed());
                    try {
                        cursor.hasNext();
                        Assert.fail("expected the widening to breach the limit");
                    } catch (CairoException e) {
                        Assert.assertTrue(e.getMessage(), e.isOutOfMemory());
                        TestUtils.assertContains(e.getFlyweightMessage(), "query memory limit exceeded");
                        Assert.assertTrue(isThrownInWidening(e));
                    }
                    // The widening released the map that it failed to fill.
                    Assert.assertEquals(0, join.getAtom().getStage(0).getSymbolKeyCacheSizeInBytes(0));
                } finally {
                    setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 0);
                }
                Assert.assertEquals(0, tracker.getUsed());
                Assert.assertNull(join.getAtom().getStage(0).getFrozenBuild());
                Assert.assertEquals(0, join.getAtom().getPerWorkerLocks().getAcquiredSlotCount());
                Assert.assertEquals(0, engine.getBusyReaderCount());
                try (RecordCursor cursor = openCursor(factory, BUILD_MAP_PROBE_ROWS - 1, sqlExecutionContext)) {
                    final StringSink rows = new StringSink();
                    printRows(cursor, factory, Long.MAX_VALUE, rows);
                    TestUtils.assertEquals(expected, rows);
                    assertBuildMap(join);
                }
            }
        });
    }

    @Test
    public void testMemoryLimitAtTheWideningIntoAFilteredBuild() throws Exception {
        assertMemoryLeak(() -> {
            createTables();
            createManyTextTable();
            // A client reads the rows of the probe rows that it reads first through the slots, and the next
            // row widens the translation into the build map of the build's keys, which a per-query limit
            // just below what it needs refuses. The first filter keeps dk's 1,000 even texts up to k2000,
            // fewer than one per 16 of its 100,000, which fill the map from 250 probe rows: its last
            // doubling, to 16,384 bytes, holds the 8,192 bytes before too. The second keeps the 10,000
            // even texts up to k20000, at least one per 16, which fill it from 2,500 rows, through a
            // bitmap of dk's keys, 12,504 bytes, after the map's first 256. Each execution fails with
            // nothing left behind, and the factory runs on under no limit.
            // The filtered build grows its heap by doubling on the owner, and each doubling holds the old
            // block and the new one at once: under the second filter, more than the widening needs on top
            // of what the execution holds once built. The payload copy, which the builds of 1,000 and
            // 10,000 rows take only for a probe of at least 400 and 4,000 rows, more than the 249 and
            // 2,499 that the client reads first, follows the build and holds its bytes through the
            // widening. A probe ratio of 0 takes the copy, which lifts the limit above the build's peak.
            setProperty(PropertyKey.CAIRO_SQL_PARALLEL_HASH_JOIN_GROUPBY_PAYLOAD_COPY_MIN_PROBE_RATIO, "0");
            final String join = "SELECT f.ts, f.sym, d.v FROM f LEFT JOIN (SELECT * FROM dk WHERE v % 2 = 0 AND v <= ";
            final String[] queries = {join + "2_000) d ON f.sym = d.sym", join + "20_000) d ON f.sym = d.sym"};
            final long[] firstReadRows = {249, 2_499};
            final long[] widenedSizes = {8L * 2_048, 8L * 32_768};
            final long[] refusedBytes = {8L * 2_048 + 8L * 1_024, 256 + 12_504};
            for (int q = 0; q < queries.length; q++) {
                final String sql = queries[q];
                final String expected = ordinaryRows(sql, sqlExecutionContext);
                try (RecordCursorFactory factory = select(sql)) {
                    final AsyncHashJoinRecordCursorFactory join1 = find(factory);
                    Assert.assertNotNull(join1);
                    final long used;
                    try (RecordCursor cursor = openCursor(factory, firstReadRows[q], sqlExecutionContext)) {
                        Assert.assertEquals(firstReadRows[q], printRows(cursor, factory, firstReadRows[q], new StringSink()));
                        assertSlotCached(join1);
                        Assert.assertTrue(sql, join1.getAtom().getStage(0).isPayloadCopied());
                        used = sqlExecutionContext.getMemoryTracker().getUsed();
                    }
                    final MemoryTracker tracker;
                    setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, used + refusedBytes[q] - 1);
                    try (RecordCursor cursor = openCursor(factory, firstReadRows[q], sqlExecutionContext)) {
                        Assert.assertEquals(firstReadRows[q], printRows(cursor, factory, firstReadRows[q], new StringSink()));
                        tracker = sqlExecutionContext.getMemoryTracker();
                        Assert.assertEquals(used, tracker.getUsed());
                        try {
                            cursor.hasNext();
                            Assert.fail("expected the widening to breach the limit: " + sql);
                        } catch (CairoException e) {
                            Assert.assertTrue(e.getMessage(), e.isOutOfMemory());
                            TestUtils.assertContains(e.getFlyweightMessage(), "query memory limit exceeded");
                            Assert.assertTrue(isThrownInWidening(e));
                        }
                        // The widening released the map and the bitmap that it failed to fill.
                        Assert.assertEquals(0, join1.getAtom().getStage(0).getSymbolKeyCacheSizeInBytes(0));
                    } finally {
                        setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 0);
                    }
                    Assert.assertEquals(0, tracker.getUsed());
                    Assert.assertNull(join1.getAtom().getStage(0).getFrozenBuild());
                    Assert.assertEquals(0, join1.getAtom().getPerWorkerLocks().getAcquiredSlotCount());
                    Assert.assertEquals(0, engine.getBusyReaderCount());
                    try (RecordCursor cursor = openCursor(factory, firstReadRows[q], sqlExecutionContext)) {
                        final StringSink rows = new StringSink();
                        printRows(cursor, factory, Long.MAX_VALUE, rows);
                        TestUtils.assertEquals(sql, expected, rows);
                        assertBuildMap(join1.getAtom().getStage(0), 0, widenedSizes[q]);
                    }
                }
            }
        });
    }

    @Test
    public void testPresizedBuildOfFewKeysWalksItsKeyList() throws Exception {
        assertMemoryLeak(() -> {
            createTables();
            createFewKeyTable(engine, sqlExecutionContext);
            // b's 299,999 rows build on the owner, presized for min(299,999, 300,010 + 1) keys: one table of 2^20
            // slots, 8 MiB, whose list holds 65,536 keys, beside the heap of 299,999 rows of a link and a row id.
            // The list holds b's 11 keys, so the opening of the translation, from ceil(11 / 4) = 3 probe rows,
            // reads them after one check, where a walk of the slots checks 8 times, and checks once more before
            // the fill's first lookup. The build map holds k1's text, the one of b's texts that f.sym holds.
            final String[] queries = {
                    "SELECT f.ts, f.sym, b.v FROM f JOIN b ON f.sym = b.sym LIMIT 3",
                    "SELECT f.ts, f.sym, b.v FROM f JOIN b ON f.sym = b.sym LIMIT 25",
                    "SELECT f.ts, f.sym, b.v FROM f JOIN b ON f.sym = b.sym" + SELECTIVE,
                    "SELECT f.ts, f.sym, b.v FROM f LEFT JOIN b ON f.sym = b.sym" + SELECTIVE,
            };
            final long serialBuildBytes = (1L << 20) * 8 + 299_999L * 16 + 65_536L * 4;
            for (String sql : queries) {
                assertFewKeyBuild(sql, false, 11, 1, 2, serialBuildBytes);
            }
            // A filter on b leaves its build on the owner without a presize: its table keeps its 64 slots, which
            // hold the 10 keys that the filter keeps, NULL's and z1 to z9's, and lists none.
            final String filtered = "SELECT f.ts, f.sym, b.v FROM f LEFT JOIN (SELECT * FROM b WHERE v % 2 = 0) b ON f.sym = b.sym" + SELECTIVE;
            assertFewKeyBuild(filtered, false, 0, 1, 2, -1);
            // In rounds of 16 partitions of 32,768 rows, each table presized by its rows, at most 37,500, and its
            // list holds its keys, each of at least 33 rows: a check before each table's walk, the list's or the
            // empty table's slots, 16, as for a walk of slots of a MiB at most, and one before the fill's lookups.
            setProperty(PropertyKey.CAIRO_SQL_PARALLEL_HASH_JOIN_GROUPBY_BUILD_PARALLEL_MIN_ROWS, 0);
            for (String sql : queries) {
                assertFewKeyBuild(sql, true, 11, 16, 17, -1);
            }
            // The filter keeps the 149,999 rows of even v, those of NULL and z1 to z9, but none of k1's: 8
            // partitions, presized by the rows they keep, which list the 10 keys.
            assertFewKeyBuild(filtered, true, 10, 8, 9, -1);
        });
    }

    @Test
    public void testBuildsOfFewKeysThatListNothing() throws Exception {
        assertMemoryLeak(() -> {
            createTables();
            createFewKeyTable(engine, sqlExecutionContext);
            // b2 holds 400,000 rows of k1 and z1 to z9, more than f's 300,947: its build is not presized, so no
            // table of it lists its keys.
            execute("CREATE TABLE b2 AS (SELECT (CASE WHEN x % 10_000 = 1 THEN 'k1' ELSE 'z' || (1 + x % 9) END)::SYMBOL sym, x v FROM long_sequence(400_000))");
            assertTranslation("SELECT f.ts, f.sym, b2.v FROM f LEFT JOIN b2 ON f.sym = b2.sym" + SELECTIVE, join -> {
                final HashJoinBuildStage stage = join.getAtom().getStage(0);
                Assert.assertFalse(stage.isKeyCapacityPresized());
                Assert.assertEquals(0, stage.getListedKeyCount());
                assertBuildMap(stage, 0, 8L * 32);
            });
            // An INT key of b, which no translation reads: the build is presized for its 299,999 rows, 2^20 slots,
            // and lists nothing. b.k holds 1 on k1's 40 rows, which meet f's 10 March rows of k 1, and 1,000 to
            // 1,009 elsewhere, which f.k lacks.
            Assert.assertEquals(400, rowCount(assertTranslation("SELECT f.ts, f.k, b.v FROM f JOIN b ON f.k = b.k" + SELECTIVE, join -> {
                final HashJoinBuildStage stage = join.getAtom().getStage(0);
                Assert.assertFalse(stage.isSymbolKey());
                Assert.assertTrue(stage.isKeyCapacityPresized());
                Assert.assertEquals(0, stage.getListedKeyCount());
                Assert.assertEquals((1L << 20) * 8 + 299_999L * 16, stage.getFrozenBuild().getSizeInBytes());
            })));
            // A staged key of b's SYMBOL and INT columns, whose map lists nothing: f's March row of k1 and k 1
            // meets k1's 40 rows, and f's other March row of k1, of k 55, and its NULL row meet none.
            Assert.assertEquals(40, rowCount(assertTranslation("SELECT f.ts, f.sym, b.v FROM f JOIN b ON f.sym = b.sym AND f.k = b.k" + SELECTIVE, join -> {
                final HashJoinBuildStage stage = join.getAtom().getStage(0);
                Assert.assertTrue(stage.isKeyStaged());
                Assert.assertEquals(0, stage.getListedKeyCount());
            })));
            // The fused GROUP BY presizes b's build for the same keys, and lists none of them. f's two March rows of
            // k1 meet its 40 rows, whose v % 10 is 1, and f's March NULL row its 40 NULL rows, whose v % 10 is 2.
            final String groupBy = "SELECT b.v % 10 g, count() c FROM f JOIN b ON f.sym = b.sym" + SELECTIVE + " ORDER BY g";
            sqlExecutionContext.setParallelGroupByEnabled(true);
            sqlExecutionContext.setParallelHashJoinGroupByEnabled(true);
            try (RecordCursorFactory factory = select(groupBy)) {
                final AsyncHashJoinGroupByRecordCursorFactory fused = findFused(factory);
                Assert.assertNotNull(groupBy, fused);
                try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                    final StringSink rows = new StringSink();
                    final Record record = cursor.getRecord();
                    while (cursor.hasNext()) {
                        rows.put(record.getLong(0)).put('\t').put(record.getLong(1)).put('\n');
                    }
                    TestUtils.assertEquals("1\t80\n2\t40\n", rows);
                    final HashJoinBuildStage stage = fused.getAtom().getBuildingStage();
                    Assert.assertTrue(stage.isSymbolKey());
                    Assert.assertTrue(stage.isKeyCapacityPresized());
                    Assert.assertEquals(0, stage.getListedKeyCount());
                    Assert.assertEquals((1L << 20) * 8 + 299_999L * 16, stage.getFrozenBuild().getSizeInBytes());
                }
            } finally {
                sqlExecutionContext.setParallelHashJoinGroupByEnabled(configuration.isSqlParallelHashJoinGroupByEnabled());
                sqlExecutionContext.setParallelGroupByEnabled(configuration.isSqlParallelGroupByEnabled());
            }
        });
    }

    @Test
    public void testWideningIntoAPresizedBuildOfFewKeys() throws Exception {
        assertMemoryLeak(() -> {
            createTables();
            createFewKeyTable(engine, sqlExecutionContext);
            // A client that reads one row first narrows the translation to that row, fewer than the ceil(11 / 4) = 3
            // from which b's keys fill the build map, so the slots translate it through caches of their own. Reading
            // on widens the translation to the March day's 1,000 rows, which fill the map from b's 11 keys, which the
            // list of its presized table holds: a check before the list's first key, and one before the fill's first
            // lookup, where a walk of the table's 2^20 slots checks 8 times. A cancellation at each check fails the
            // execution, which leaves nothing behind, and the factory runs on.
            final String sql = "SELECT f.ts, f.sym, b.v FROM f LEFT JOIN b ON f.sym = b.sym" + SELECTIVE;
            final TranslationCheck isFewKeyMap = join -> {
                Assert.assertEquals(11, join.getAtom().getStage(0).getListedKeyCount());
                assertBuildMap(join.getAtom().getStage(0), 0, 8L * 32);
            };
            assertTranslationAcrossRead(sql, 1, 1, AsyncHashJoinSymbolKeyTranslationTest::assertSlotCached, isFewKeyMap, sqlExecutionContext);
            final String expected = ordinaryRows(sql, sqlExecutionContext);
            try (RecordCursorFactory factory = select(sql)) {
                final AsyncHashJoinRecordCursorFactory join = find(factory);
                Assert.assertNotNull(join);
                final SqlExecutionCircuitBreaker previous = sqlExecutionContext.getCircuitBreaker();
                final TrippingCircuitBreaker counting = new TrippingCircuitBreaker(previous, Long.MAX_VALUE, TrippingCircuitBreaker::isWidening);
                ((SqlExecutionContextImpl) sqlExecutionContext).with(counting);
                try (RecordCursor cursor = openCursor(factory, 1, sqlExecutionContext)) {
                    TestUtils.assertEquals(expected, printRows(cursor, factory));
                } finally {
                    ((SqlExecutionContextImpl) sqlExecutionContext).with(previous);
                }
                Assert.assertEquals(2, counting.checks.get());
                for (long tripAt = 1; tripAt <= 2; tripAt++) {
                    final TrippingCircuitBreaker breaker = new TrippingCircuitBreaker(previous, tripAt, TrippingCircuitBreaker::isWidening);
                    ((SqlExecutionContextImpl) sqlExecutionContext).with(breaker);
                    MemoryTracker tracker = null;
                    try (RecordCursor cursor = openCursor(factory, 1, sqlExecutionContext)) {
                        tracker = sqlExecutionContext.getMemoryTracker();
                        //noinspection StatementWithEmptyBody
                        while (cursor.hasNext()) {
                        }
                        Assert.fail("expected a cancellation at check " + tripAt);
                    } catch (CairoException e) {
                        Assert.assertTrue(e.getMessage(), e.isCancellation());
                        Assert.assertTrue(isThrownInWidening(e));
                    } finally {
                        ((SqlExecutionContextImpl) sqlExecutionContext).with(previous);
                    }
                    Assert.assertNotNull(tracker);
                    Assert.assertEquals("tracked after check " + tripAt, 0, tracker.getUsed());
                    Assert.assertNull(join.getAtom().getStage(0).getFrozenBuild());
                    Assert.assertEquals(0, join.getAtom().getPerWorkerLocks().getAcquiredSlotCount());
                    Assert.assertEquals(0, engine.getBusyReaderCount());
                }
                try (RecordCursor cursor = openCursor(factory, 1, sqlExecutionContext)) {
                    TestUtils.assertEquals(expected, printRows(cursor, factory));
                }
            }
        });
    }

    @Test
    public void testCachedFactoryOverAPresizedBuildOfFewKeys() throws Exception {
        assertMemoryLeak(() -> {
            createTables();
            createFewKeyTable(engine, sqlExecutionContext);
            final String sql = "SELECT f.ts, f.sym, b.v FROM f LEFT JOIN b ON f.sym = b.sym" + SELECTIVE;
            try (RecordCursorFactory factory = select(sql)) {
                final AsyncHashJoinRecordCursorFactory join = find(factory);
                Assert.assertNotNull(join);
                assertExecution(factory, join, ordinary(sql, sqlExecutionContext), j -> assertListedKeys(j, false, 11));
                // 40 rows of k2 and 40 of k3, on the next day: 300,079 rows, past the 300,000 from which the build
                // runs in rounds, still fewer than f's. Each of the 13 keys holds at least 33 rows, so each partition
                // table that holds one lists its keys. f's March rows of k2 and k3 meet them.
                execute("INSERT INTO b SELECT CASE WHEN x % 2 = 0 THEN 'k2' ELSE 'k3' END, 2, x, timestamp_sequence('2024-01-02', 1_000) FROM long_sequence(80)");
                assertExecution(factory, join, ordinary(sql, sqlExecutionContext), j -> assertListedKeys(j, true, 13));
                // TRUNCATE drops the rows and the texts: the build holds no key, and lists none, and the LEFT join
                // returns f's March rows with NULL.
                execute("TRUNCATE TABLE b");
                final String empty = ordinary(sql, sqlExecutionContext);
                Assert.assertEquals(1_000, rowCount(empty));
                assertExecution(factory, join, empty, j -> assertListedKeys(j, false, 0));
                // Rows of a day that the table then drops: no row again, under a dictionary of their texts.
                execute("INSERT INTO b SELECT 'k' || x, 1, x, timestamp_sequence('2024-02-01', 1_000) FROM long_sequence(100)");
                execute("ALTER TABLE b DROP PARTITION LIST '2024-02-01'");
                assertProbeKeyCount("b", 100);
                final String dropped = ordinary(sql, sqlExecutionContext);
                Assert.assertEquals(1_000, rowCount(dropped));
                assertExecution(factory, join, dropped, j -> assertListedKeys(j, false, 0));
            }
        });
    }

    @Test
    public void testSwappedExecutionListsTheLeftInputsKeys() throws Exception {
        assertMemoryLeak(() -> {
            createTables();
            // l holds 50,000 rows under a dictionary that also holds the 300,000 texts of a day that l dropped: k1 on
            // 10 of them, and a1 to a9, which r lacks, on the rest. r holds 100,000 rows, k1 on one of them. The
            // INNER join of l and r swaps: the first stage builds l, of fewer rows than r, presized for
            // min(50,000, 300,010 + 1) keys, 131,072 slots, whose list of 8,192 keys holds l's 10. The build map
            // holds k1's text, and the join returns k1's 10 rows.
            execute("CREATE TABLE l (sym SYMBOL CAPACITY 524288, v LONG, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL");
            execute("INSERT INTO l (sym, ts) SELECT 'pad' || x, '2023-12-01'::TIMESTAMP + x FROM long_sequence(300_000)");
            execute("INSERT INTO l SELECT CASE WHEN x % 5_000 = 1 THEN 'k1' ELSE 'a' || (1 + x % 9) END, x, timestamp_sequence('2024-01-01', 1_000) FROM long_sequence(50_000)");
            execute("ALTER TABLE l DROP PARTITION LIST '2023-12-01'");
            assertProbeKeyCount("l", 300_010);
            execute("CREATE TABLE r AS (SELECT (CASE WHEN x = 50_000 THEN 'k1' ELSE 'r' || x END)::SYMBOL sym, x w FROM long_sequence(100_000))");
            Assert.assertEquals(10, rowCount(assertTranslation("SELECT l.v, r.w, r.sym FROM l JOIN r ON l.sym = r.sym", join -> {
                Assert.assertTrue(join.getAtom().isSwapped());
                final HashJoinBuildStage stage = join.getAtom().getStage(0);
                Assert.assertTrue(stage.isKeyCapacityPresized());
                Assert.assertEquals(10, stage.getFrozenBuild().getKeyCount());
                Assert.assertEquals(10, stage.getListedKeyCount());
                assertBuildMap(stage, 0, 8L * 32);
            })));
        });
    }

    @Test
    public void testProbeDictionaryShapes() throws Exception {
        // Without auto-scaling, a column keeps its declared capacity, and f_small's 300,000 texts at a
        // capacity of 65,536, more than two per unit, make its dictionary ineligible for a fill from the
        // build.
        setProperty(PropertyKey.CAIRO_AUTO_SCALE_SYMBOL_CAPACITY, "false");
        assertMemoryLeak(() -> {
            createTables();
            execute("CREATE TABLE f_nocache (sym SYMBOL CAPACITY 524288 NOCACHE, v LONG, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE f_small (sym SYMBOL CAPACITY 65536, v LONG, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE f_index (sym SYMBOL CAPACITY 524288 INDEX, v LONG, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            for (String table : new String[]{"f_nocache", "f_small", "f_index"}) {
                execute("INSERT INTO " + table + " SELECT sym, v, ts FROM f");
                assertProbeKeyCount(table, 0, PROBE_KEY_COUNT);
                for (String join : new String[]{" JOIN ", " LEFT JOIN "}) {
                    assertTranslation("SELECT p.ts, p.sym, d.w FROM " + table + " p" + join + "dp d ON p.sym = d.sym WHERE p.ts IN '2024-03-01'",
                            AsyncHashJoinSymbolKeyTranslationTest::assertSlotCached);
                }
            }
            // The full scan of the ineligible dictionary opens the shared cache unresolved, and those of
            // the eligible ones, uncached or indexed, the build map.
            assertTranslation("SELECT p.ts, p.sym, d.w FROM f_small p JOIN dp d ON p.sym = d.sym", join -> {
                assertSharedCache(join);
                Assert.assertFalse(join.getAtom().getStage(0).isSymbolKeyCacheFilledFromBuild(0));
            });
            for (String table : new String[]{"f_nocache", "f_index"}) {
                assertTranslation("SELECT p.ts, p.sym, d.w FROM " + table + " p LEFT JOIN dp d ON p.sym = d.sym",
                        AsyncHashJoinSymbolKeyTranslationTest::assertBuildMap);
            }
        });
    }

    @Test
    public void testReadPastTheFirstWindowWidensTheTranslation() throws Exception {
        assertMemoryLeak(() -> {
            createTables();
            // f's first 1,171 rows, k1 to k1171, yield the 996 rows of d's k1 to k900, k1 to k96 twice,
            // and f's later January rows miss d. A LIMIT of 1,171 rows translates its first window's
            // 1,171 probe rows through the slots, and once the reader has read their 996 rows, the
            // join reads the rest of the first frame, then every later frame, for the 175 rows that
            // the March rows hold. The translation widens to f's 300,947 rows before the first frame
            // past the first window goes out, and opens the build map, filled from d's texts.
            final String inner = "SELECT f.ts, f.sym, d.w FROM f JOIN dp d ON f.sym = d.sym";
            assertTranslationAcrossRead(inner + " LIMIT 1171", Long.MAX_VALUE, 996,
                    AsyncHashJoinSymbolKeyTranslationTest::assertSlotCached,
                    AsyncHashJoinSymbolKeyTranslationTest::assertBuildMap,
                    sqlExecutionContext
            );
            // The rows that a client reads first narrow the first window as the LIMIT does.
            assertTranslationAcrossRead(inner, 1_171, 996,
                    AsyncHashJoinSymbolKeyTranslationTest::assertSlotCached,
                    AsyncHashJoinSymbolKeyTranslationTest::assertBuildMap,
                    sqlExecutionContext
            );
            // dl's 40,000 texts, more than an eighth of f.sym's, open the shared cache unresolved, for a
            // probe of a row per probe text: f's first 40,001 rows yield dl's 40,000, and the join reads
            // every later row for one more.
            execute("CREATE TABLE dl AS (SELECT ('k' || x)::SYMBOL sym, x w FROM long_sequence(40_000))");
            assertTranslationAcrossRead("SELECT f.ts, f.sym, dl.w FROM f JOIN dl ON f.sym = dl.sym LIMIT 40_001", Long.MAX_VALUE, 40_000,
                    AsyncHashJoinSymbolKeyTranslationTest::assertSlotCached,
                    join -> {
                        assertSharedCache(join);
                        Assert.assertFalse(join.getAtom().getStage(0).isSymbolKeyCacheFilledFromBuild(0));
                    },
                    sqlExecutionContext
            );
            // Two SYMBOL pairs of one stage, whose texts never match together: the join reads every
            // probe row. f.sym's translation widens, and f.sym3's 50 texts, as many as d.sym3's, shared
            // their unresolved cache all along.
            assertTranslationAcrossRead(inner + " AND f.sym3 = d.sym3 LIMIT 1171", Long.MAX_VALUE, 0, null, join -> {
                final HashJoinBuildStage stage = join.getAtom().getStage(0);
                final int symKey = stage.isSymbolKeyBuildMapped(0) ? 0 : 1;
                assertBuildMap(stage, symKey, BUILD_MAP_SIZE);
                assertSharedCache(stage, 1 - symKey, 4L * 50);
                Assert.assertFalse(stage.isSymbolKeyCacheFilledFromBuild(1 - symKey));
            }, sqlExecutionContext);
            // A star of two SYMBOL stages: f.sym's translation widens, and f.sym3's 50 texts shared
            // their cache all along.
            execute("CREATE TABLE e AS (SELECT ('s3_' || x)::SYMBOL sym3, x u FROM long_sequence(25))");
            assertTranslationAcrossRead("SELECT f.ts, d.w, e.u FROM f JOIN dp d ON f.sym = d.sym JOIN e ON f.sym3 = e.sym3 LIMIT 1171",
                    Long.MAX_VALUE, 0, null, join -> {
                        assertBuildMap(join);
                        assertSharedCache(join.getAtom().getStage(1), 0, 4L * 50);
                    }, sqlExecutionContext
            );
            // The INNER join of d with f swaps, so that it builds d and probes f's keys.
            assertTranslationAcrossRead("SELECT f.ts, f.sym, d.w FROM d JOIN f ON d.sym = f.sym LIMIT 1171", Long.MAX_VALUE, 0, null, join -> {
                Assert.assertTrue(join.getAtom().isSwapped());
                assertBuildMap(join);
            }, sqlExecutionContext);
            // d2 holds the even keys k2 to k20000: f's first 1,000 rows yield 500 rows, and the LIMIT of
            // 1,000 rows needs 1,000 more probe rows, which the owner joins in a chunk of the rest of
            // the first window's frame. The reader stops there, before any frame past the first
            // window, and the translation stays with the slots, below the 2,500 rows that d2's 10,000
            // texts fill the build map from.
            execute("CREATE TABLE d2 AS (SELECT ('k' || (x * 2))::SYMBOL sym, x w FROM long_sequence(10_000))");
            assertTranslationAcrossRead("SELECT f.ts, f.sym, d2.w FROM f JOIN d2 ON f.sym = d2.sym LIMIT 1000", Long.MAX_VALUE, 500,
                    AsyncHashJoinSymbolKeyTranslationTest::assertSlotCached,
                    join -> {
                        assertSlotCached(join);
                        Assert.assertEquals(1, join.getAtom().getContinuationCount());
                        Assert.assertEquals(1, join.getDispatchedFrameCount());
                    }, sqlExecutionContext
            );
            // f's first 3,000 rows in frames of 1,000 rows: the join reads past the first window's
            // frame, and the widening to 3,000 rows, fewer than 5,000, leaves the translation with the
            // slots.
            sqlExecutionContext.changePageFrameSizes(1_000, 1_000);
            assertTranslationAcrossRead(inner + " WHERE f.ts < '2024-01-01T00:50:00' LIMIT 1171", Long.MAX_VALUE, 996,
                    AsyncHashJoinSymbolKeyTranslationTest::assertSlotCached,
                    join -> {
                        assertSlotCached(join);
                        Assert.assertEquals(3, join.getProbeFrameCount());
                        Assert.assertEquals(3, join.getDispatchedFrameCount());
                    }, sqlExecutionContext
            );
        });
    }

    @Test
    public void testSelectiveProbeTracksLessThanTheSharedCache() throws Exception {
        assertMemoryLeak(() -> {
            createTables();
            final String sql = "SELECT f.ts, f.sym, d.w FROM f JOIN dp d ON f.sym = d.sym" + SELECTIVE;
            try (RecordCursorFactory factory = select(sql)) {
                final AsyncHashJoinRecordCursorFactory join = find(factory);
                Assert.assertNotNull(join);
                for (int run = 0; run < 2; run++) {
                    final MemoryTracker tracker;
                    try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                        Assert.assertTrue(cursor.hasNext());
                        tracker = sqlExecutionContext.getMemoryTracker();
                        Assert.assertNotNull(tracker);
                        // Next to the build of dp's 20,097 rows, the ring, the payload copy and the owner's cache
                        // of the 954 keys it met, a quarter of the 1,200,000 bytes that a shared cache of f.sym
                        // alone takes, at most.
                        final long buildSize = join.getAtom().getStage(0).getFrozenBuild().getSizeInBytes();
                        Assert.assertTrue("tracked " + tracker.getUsed() + ", build " + buildSize, tracker.getUsed() - buildSize < SHARED_CACHE_SIZE / 4);
                        assertSlotCached(join);
                    }
                    Assert.assertEquals(0, tracker.getUsed());
                }
            }
        });
    }

    @Test
    public void testSelectiveProbeTranslatesThroughSlotCaches() throws Exception {
        assertMemoryLeak(() -> {
            createTables();
            // The March rows i = 0..953 hold k(i + 1) up to i = 899, then NULL, '', the 4-byte UTF-8 text,
            // the 1,000-character text and absent1 to absent50, and rows 954..999 hold k1 to k46 again. d
            // holds k1 to k900 once, k1 to k96 once more, '', the two long texts and a NULL key, so the
            // INNER join returns 96 * 2 + 804 + 4 rows for the first 954 rows and 46 * 2 for the rest, 1,092,
            // and the LEFT join adds the 50 absent rows.
            for (String join : new String[]{" JOIN ", " LEFT JOIN "}) {
                final String sql = "SELECT f.ts, f.sym, f.v, d.w, d.sym ds FROM f" + join + "dp d ON f.sym = d.sym" + SELECTIVE;
                final String rows = assertTranslation(sql, join1 -> {
                    assertSlotCached(join1);
                    // The stage has one SYMBOL key pair, and no second one to translate.
                    Assert.assertFalse(join1.getAtom().getStage(0).isSymbolKeySlotCached(1));
                    Assert.assertFalse(join1.getAtom().getStage(0).isSymbolKeyBuildMapped(1));
                });
                Assert.assertEquals(sql, join.contains("LEFT") ? 1_142 : 1_092, rowCount(rows));
            }
        });
    }

    @Test
    public void testSharedCacheOpensAtOneProbeRowPerSymbolWhenUnresolved() throws Exception {
        assertMemoryLeak(() -> {
            createTables();
            // dl's 40,000 texts are more than an eighth of f.sym's 300,000, so the cache opens unresolved,
            // once the probe reads a row per probe text: a LIMIT of 299,999 rows translates through the
            // slots, of 300,000 rows opens the shared cache. f's January rows hold k1 to k299947, of which
            // dl holds the first 40,000, so the LEFT join's rows are the probe's.
            execute("CREATE TABLE dl AS (SELECT ('k' || x)::SYMBOL sym, x w FROM long_sequence(40_000))");
            for (int rows : new int[]{299_999, 300_000}) {
                final TranslationCheck check = rows < 300_000 ? AsyncHashJoinSymbolKeyTranslationTest::assertSlotCached : join -> {
                    assertSharedCache(join);
                    Assert.assertFalse(join.getAtom().getStage(0).isSymbolKeyCacheFilledFromBuild(0));
                };
                Assert.assertEquals(rows, rowCount(assertTranslation("SELECT f.ts, f.sym, dl.w FROM f LEFT JOIN dl ON f.sym = dl.sym LIMIT " + rows, check)));
            }
        });
    }

    @Test
    public void testSlotCacheCapacityIsReadPerExecution() throws Exception {
        assertMemoryLeak(() -> {
            createTables();
            // f's January rows, 299,947 of its 300,000 texts, one per row, translate through the slots:
            // dl's 40,000 texts are too many to fill the build map from, and the cache that opens
            // unresolved needs a probe row per text. The owner runs every task, on its own slot, so the
            // executions differ in the owner's cache alone.
            execute("CREATE TABLE dl AS (SELECT ('k' || x)::SYMBOL sym, x w FROM long_sequence(40_000))");
            final String sql = "SELECT f.ts, f.sym, dl.w FROM f JOIN dl ON f.sym = dl.sym WHERE f.ts < '2024-03-01'";
            final String expected = ordinary(sql, sqlExecutionContext);
            try (RecordCursorFactory factory = select(sql)) {
                final AsyncHashJoinRecordCursorFactory join = find(factory);
                Assert.assertNotNull(join);
                final int[] capacities = {1_000_000, 1_000, 4, 0};
                final long[] used = new long[capacities.length];
                for (int i = 0; i < capacities.length; i++) {
                    setProperty(PropertyKey.CAIRO_SQL_JOIN_SYMBOL_TRANSLATION_CACHE_CAPACITY, capacities[i]);
                    final int index = i;
                    assertExecution(factory, join, expected, join1 -> {
                        assertSlotCached(join1);
                        used[index] = sqlExecutionContext.getMemoryTracker().getUsed();
                    });
                }
                // At the default, the owner's cache keeps every key it met, at four bytes each at least.
                Assert.assertTrue("default: " + (used[0] - used[3]), used[0] - used[3] >= 4L * 299_947);
                // At 1,000 entries it stops allocating: at most 64 bytes per entry and the initial 2 KiB,
                // per slot, of which the context's worker and the owner make two.
                Assert.assertTrue("1,000: " + (used[1] - used[3]), used[1] - used[3] > 0 && used[1] - used[3] <= 2 * (64L * 1_000 + 2_048));
                // At 4 entries, the page table and the page of the first keys, and at 0, nothing.
                Assert.assertEquals(256 + 1_024, used[2] - used[3]);
            }
        });
    }

    @Test
    public void testSqlContexts() throws Exception {
        assertMemoryLeak(() -> {
            createTables();
            final String join = "SELECT f.ts, f.sym, f.v, d.w FROM f JOIN dp d ON f.sym = d.sym" + SELECTIVE;
            // The outer filter on dp's column runs in the build, whose 804 keys, those of d's rows past its
            // 100th, fill the build map from 201 probe rows: their 803 texts, which f.sym holds.
            assertTranslation("SELECT * FROM (" + join + ") WHERE w > 100", AsyncHashJoinSymbolKeyTranslationTest::assertBuildMap);
            assertTranslation("WITH j AS (" + join + ") SELECT ts, sym, w FROM j", AsyncHashJoinSymbolKeyTranslationTest::assertSlotCached);
            assertTranslation("SELECT f.ts, f.sym, d.w FROM f LEFT JOIN dp d ON f.sym = d.sym" + SELECTIVE + " ORDER BY f.ts DESC LIMIT 5",
                    AsyncHashJoinSymbolKeyTranslationTest::assertSlotCached);
            assertTranslation(join + " LIMIT -5", AsyncHashJoinSymbolKeyTranslationTest::assertSlotCached);
            assertTranslation("SELECT f.ts, d.w, row_number() OVER (PARTITION BY d.w) rn FROM f JOIN dp d ON f.sym = d.sym" + SELECTIVE,
                    AsyncHashJoinSymbolKeyTranslationTest::assertSlotCached);
            // A GROUP BY over the join, with the fused GROUP BY off.
            sqlExecutionContext.setParallelHashJoinGroupByEnabled(false);
            try {
                assertTranslation("SELECT d.w % 10 g, count() c FROM f JOIN dp d ON f.sym = d.sym" + SELECTIVE + " ORDER BY g",
                        AsyncHashJoinSymbolKeyTranslationTest::assertSlotCached);
            } finally {
                sqlExecutionContext.setParallelHashJoinGroupByEnabled(configuration.isSqlParallelHashJoinGroupByEnabled());
            }
            // A LIMIT that reaches the join over every probe row: through a sub-query, a CTE, an ASOF
            // join of which the join is the master, and the first branch of a UNION ALL, of SYMBOL
            // columns. The join reads the LIMIT's five rows, fewer than 5,000, and translates through
            // the slots.
            final String full = "SELECT f.ts, f.sym, f.v, d.w FROM f JOIN dp d ON f.sym = d.sym";
            for (String sql : new String[]{
                    "SELECT * FROM (" + full + ") LIMIT 5",
                    "WITH j AS (" + full + ") SELECT ts, sym, w FROM j LIMIT 5",
                    "SELECT f.ts, f.sym, d.w, g.v gv FROM f JOIN dp d ON f.sym = d.sym ASOF JOIN f g LIMIT 5",
                    full + " UNION ALL " + full + " LIMIT 5",
            }) {
                Assert.assertEquals(sql, 5, rowCount(assertFirstJoinTranslation(sql, AsyncHashJoinSymbolKeyTranslationTest::assertSlotCached)));
            }
            // Set operations, whose sides run the operator.
            final String other = "SELECT f.ts, f.sym, f.v, d.w FROM f JOIN dp d ON f.sym = d.sym WHERE f.ts IN '2024-03-01T00:05'";
            for (String operation : new String[]{" UNION ", " UNION ALL ", " EXCEPT ", " INTERSECT "}) {
                assertParallelHashJoin("(" + join + ")" + operation + "(" + other + ")", sqlExecutionContext);
            }
            // EXPLAIN shows what it showed before.
            try (RecordCursorFactory factory = select(join)) {
                final String plan = plan(factory, sqlExecutionContext);
                TestUtils.assertContains(plan, "symbolKeyJoin: true");
                TestUtils.assertContains(plan, "Interval forward scan on: f");
            }
            // A star of two SYMBOL stages: f.sym's 300,000 texts translate through the slots, and f.sym3's
            // 50, fewer than eight per text of e.sym3's 25, through the shared cache that the slots fill.
            execute("CREATE TABLE e AS (SELECT ('s3_' || x)::SYMBOL sym3, x u FROM long_sequence(25))");
            assertTranslation("SELECT f.ts, d.w, e.u FROM f JOIN dp d ON f.sym = d.sym JOIN e ON f.sym3 = e.sym3" + SELECTIVE, join1 -> {
                assertSlotCached(join1);
                assertSharedCache(join1.getAtom().getStage(1), 0, 4L * 50);
            });
            // A WHERE on the indexed probe column: one that the index serves reads the probe through the
            // index, which the ordinary plan keeps, and one that it does not filters the frames.
            execute("ALTER TABLE f ALTER COLUMN sym ADD INDEX");
            assertOrdinaryPlan("SELECT f.ts, f.sym, d.w FROM f JOIN dp d ON f.sym = d.sym" + SELECTIVE + " AND f.sym IN ('k5', 'k6')", sqlExecutionContext);
            assertTranslation("SELECT f.ts, f.sym, d.w FROM f JOIN dp d ON f.sym = d.sym" + SELECTIVE + " AND f.sym != 'k5'",
                    AsyncHashJoinSymbolKeyTranslationTest::assertSlotCached);
        });
    }

    @Test
    public void testSwappedExecutionFillsTheBuildMapFromTheLeftInputsKeys() throws Exception {
        assertMemoryLeak(() -> {
            createTables();
            createManyTextTable();
            // r holds 1,000 rows over a dictionary of 300,000 texts, l3 10 rows, k1 to k10, over a dictionary
            // of 299,057 texts, the others of a day that it dropped: the INNER join of l3 and r swaps, so the
            // first stage builds l3, whose 10 keys fill the build map once r's probe reads 3 rows, where the
            // dictionary's texts, more than an eighth of r.sym's, left the probe to the slots: 10 entries,
            // which r.sym holds, in 32 slots.
            createPaddedTable("r", 1_000);
            createPaddedTable("l3", 10);
            assertTranslation("SELECT l3.v, r.v rv, r.sym FROM l3 JOIN r ON l3.sym = r.sym", join -> {
                Assert.assertTrue(join.getAtom().isSwapped());
                assertBuildMap(join.getAtom().getStage(0), 0, 8L * 32);
            });
            // A later stage reads l2's keys, which a swapped execution takes from the first stage's build
            // rows, and builds dk's first 100 rows, whose texts fill the map once r2's 1,000 probe rows read
            // 25: l2.sym holds k1 to k10 of them, 10 entries in 32 slots.
            createPaddedTable("l2", 10);
            execute("CREATE TABLE r2 AS (SELECT x::INT k, x w2 FROM long_sequence(1_000))");
            assertTranslation("SELECT l2.v, r2.w2, d.v FROM l2 JOIN r2 ON l2.k = r2.k JOIN (SELECT * FROM dk WHERE v <= 100) d ON l2.sym = d.sym", join -> {
                Assert.assertTrue(join.getAtom().isSwapped());
                assertBuildMap(join.getAtom().getStage(1), 0, 8L * 32);
            });
            // A star of two SYMBOL stages: dk's first 100 rows fill the first stage's map, and f.sym3's 50
            // texts, fewer than eight per text of e.sym3's 25, share the cache that the slots fill.
            execute("CREATE TABLE e AS (SELECT ('s3_' || x)::SYMBOL sym3, x u FROM long_sequence(25))");
            assertTranslation("SELECT f.ts, d.v, e.u FROM f JOIN dk d ON f.sym = d.sym JOIN e ON f.sym3 = e.sym3" + SELECTIVE + " AND d.v <= 100", join -> {
                assertBuildMap(join.getAtom().getStage(0), 0, 8L * 256);
                assertSharedCache(join.getAtom().getStage(1), 0, 4L * 50);
            });
        });
    }

    @Test
    public void testSwappedExecutionsTranslateTheLeftInputsKeys() throws Exception {
        assertMemoryLeak(() -> {
            createTables();
            // r holds 1,000 rows over a dictionary of 300,000 texts, l 10 rows of 10 texts: the INNER join
            // of l and r swaps, so the first stage builds l and probes r, and 1,000 >= 10 / 4 rows fill
            // the build map from l's texts, which r.sym holds: 10 entries in its first 32 slots.
            createPaddedTable("r", 1_000);
            execute("CREATE TABLE l AS (SELECT * FROM f WHERE ts IN '2024-03-01' LIMIT 10)");
            assertProbeKeyCount("l", 10);
            assertTranslation("SELECT l.v, r.v rv, r.sym FROM l JOIN r ON l.sym = r.sym", join -> {
                Assert.assertTrue(join.getAtom().isSwapped());
                assertBuildMap(join.getAtom().getStage(0), 0, 8L * 32);
            });
            // l2 holds 10 rows over a dictionary of 300,000 texts, and a later stage reads its keys, which a
            // swapped execution takes from the first stage's build rows: r2's 1,000 probe rows bound them,
            // below the 5,000 that dp's texts fill the build map from.
            createPaddedTable("l2", 10);
            execute("CREATE TABLE r2 AS (SELECT x::INT k, x w2 FROM long_sequence(1_000))");
            assertTranslation("SELECT l2.v, r2.w2, d.w FROM l2 JOIN r2 ON l2.k = r2.k JOIN dp d ON l2.sym = d.sym", join -> {
                Assert.assertTrue(join.getAtom().isSwapped());
                assertSlotCached(join.getAtom().getStage(1), 0);
            });
        });
    }

    @Test
    public void testTwoSymbolPairsOfAFilteredBuildFillABuildMapEach() throws Exception {
        assertMemoryLeak(() -> {
            createTables();
            createManyTextTable();
            // The filter keeps dk's rows 51 to 56: six staged keys, whose sym column holds dk.sym's keys 50 to
            // 55, the texts k51 to k56, and whose sym3 column holds dk.sym3's keys 0 to 5, the texts s3_1 to
            // s3_6. Each SYMBOL pair fills a build map of its own from the keys of its own column, which the
            // six staged keys bound: at most an eighth of f.sym's 300,000 texts and of f.sym3's 50, from two
            // probe rows, six entries in 32 slots each. A pair that read the other's column would find no
            // build row for the March rows 51 to 56, which hold those texts in those pairs.
            final String sql = "SELECT f.ts, f.sym, f.sym3, d.v FROM f JOIN dk d ON f.sym = d.sym AND f.sym3 = d.sym3"
                    + SELECTIVE + " AND d.v BETWEEN 51 AND 56";
            Assert.assertEquals(6, rowCount(assertTranslation(sql, join -> {
                final HashJoinBuildStage stage = join.getAtom().getStage(0);
                assertBuildMap(stage, 0, 8L * 32);
                assertBuildMap(stage, 1, 8L * 32);
            })));
        });
    }

    @Test
    public void testTypesAndLayouts() throws Exception {
        assertMemoryLeak(() -> {
            createTables();
            // A staged key with an INT column.
            assertTranslation("SELECT f.ts, f.sym, f.k, d.w FROM f JOIN dp d ON f.sym = d.sym AND f.k = d.k" + SELECTIVE,
                    AsyncHashJoinSymbolKeyTranslationTest::assertSlotCached);
            // Two SYMBOL pairs of one stage, which the planner may list in either order: f.sym's 300,000
            // texts translate through the slots, and f.sym3's 50 through the shared cache.
            assertTranslation("SELECT f.ts, f.sym, f.sym3, d.w FROM f LEFT JOIN dp d ON f.sym = d.sym AND f.sym3 = d.sym3" + SELECTIVE, join -> {
                final HashJoinBuildStage stage = join.getAtom().getStage(0);
                final int slotCachedKey = stage.isSymbolKeySlotCached(0) ? 0 : 1;
                assertSlotCached(stage, slotCachedKey);
                assertSharedCache(stage, 1 - slotCachedKey, 4L * 50);
            });
            // SYMBOL against VARCHAR and STRING translates nothing.
            for (String column : new String[]{"sv", "ss"}) {
                final String plan = assertParallelHashJoin("SELECT f.ts, f.sym, d.w FROM f JOIN dp d ON f.sym = d." + column + SELECTIVE, sqlExecutionContext);
                Assert.assertFalse(plan, plan.contains("symbolKeyJoin"));
            }
        });
    }

    @Test
    public void testTypesAndLayoutsOfAFilteredBuild() throws Exception {
        assertMemoryLeak(() -> {
            createTables();
            createManyTextTable();
            // A staged key of a SYMBOL and an INT column: the filter's 100 rows hold 100 staged keys, whose
            // SYMBOL column, k1 to k100, fewer than one key per 16 of dk's texts, fills the map in 256 slots.
            final TranslationCheck isMapOf100 = join -> assertBuildMap(join.getAtom().getStage(0), 0, 8L * 256);
            assertTranslation("SELECT f.ts, f.sym, f.k, d.v FROM f JOIN dk d ON f.sym = d.sym AND f.k = d.k" + SELECTIVE + " AND d.v <= 100", isMapOf100);
            // 10,000 staged keys over f's first hour, at least one per 16 texts, fill it in dk's order: 32,768
            // slots.
            assertTranslation("SELECT f.ts, f.sym, f.k, d.v FROM f JOIN dk d ON f.sym = d.sym AND f.k = d.k WHERE f.ts IN '2024-01-01T00' AND d.v <= 10_000",
                    join -> assertBuildMap(join.getAtom().getStage(0), 0, 8L * 32_768));
            // A var-size staged key: the SYMBOL column and a SYMBOL against a VARCHAR, which compare as text.
            assertTranslation("SELECT f.ts, f.sym, f.sym3, d.v FROM f JOIN dk d ON f.sym = d.sym AND f.sym3 = d.s3v" + SELECTIVE + " AND d.v <= 100", isMapOf100);
            // Two SYMBOL pairs of one stage, which the planner may list in either order: f.sym's map of the
            // 100 texts, and f.sym3's 50 texts, as many as dk.sym3's, which the 100 staged keys hold, and
            // whose cache the slots fill.
            assertTranslation("SELECT f.ts, f.sym, f.sym3, d.v FROM f JOIN dk d ON f.sym = d.sym AND f.sym3 = d.sym3" + SELECTIVE + " AND d.v <= 100", join -> {
                final HashJoinBuildStage stage = join.getAtom().getStage(0);
                final int symKey = stage.isSymbolKeyBuildMapped(0) ? 0 : 1;
                assertBuildMap(stage, symKey, 8L * 256);
                assertSharedCache(stage, 1 - symKey, 4L * 50);
                Assert.assertFalse(stage.isSymbolKeyCacheFilledFromBuild(1 - symKey));
            });
        });
    }

    @Test
    public void testBuildMapThresholdScalesWithWorkersAndFrames() throws Exception {
        // Multi-frame probe across 4 workers: dp holds 20,000 build keys over f's 300,000 texts.
        // With 1 worker (or 1 frame), threshold is ceil(20,000 / 4) = 5,000 rows; with 4 workers
        // and >= 4 frames, threshold scales to ceil(20,000 * 4 / 4) = 20,000 rows.
        assertMemoryLeak(() -> {
            executeOnWorkers(WorkerPoolMode.LEGACY, 4, bindVariableService, configuration, LOG, (db, context) -> {
                createTables(db, context);
                // 8,000 rows split into 8 frames of 1,000 rows: exceeds 5,000 (1-worker threshold)
                // but stays below 20,000 (4-worker threshold) -> stays slot-cached.
                db.execute("CREATE TABLE f_mid (sym SYMBOL CAPACITY 524_288, k INT, v LONG, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL", context);
                db.execute("INSERT INTO f_mid (sym, ts) SELECT sym, '2023-12-01'::TIMESTAMP + x FROM (SELECT sym, row_number() OVER () x FROM f)", context);
                db.execute("INSERT INTO f_mid SELECT sym, k, v, timestamp_sequence('2024-01-01', 1_000) FROM f LIMIT 8_000", context);
                db.execute("ALTER TABLE f_mid DROP PARTITION LIST '2023-12-01'", context);
                context.changePageFrameSizes(1_000, 1_000);
                final String sqlMid = "SELECT f_mid.v, dp.w FROM f_mid LEFT JOIN dp ON f_mid.sym = dp.sym";
                final String expectedMid = ordinary(sqlMid, context);
                try (RecordCursorFactory factory = db.select(sqlMid, context)) {
                    final AsyncHashJoinRecordCursorFactory join = find(factory);
                    Assert.assertNotNull(join);
                    assertExecution(factory, join, expectedMid, j -> {
                        final HashJoinBuildStage stage = j.getAtom().getStage(0);
                        Assert.assertTrue("expected slot-cached below 4-worker threshold", stage.isSymbolKeySlotCached(0));
                        Assert.assertFalse(stage.isSymbolKeyBuildMapped(0));
                    }, context);
                }

                // 24,000 rows across 8 frames of 3,000 rows: reaches 20,000 (4-worker threshold) ->
                // opens the build map.
                db.execute("CREATE TABLE f_hi (sym SYMBOL CAPACITY 524_288, k INT, v LONG, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL", context);
                db.execute("INSERT INTO f_hi (sym, ts) SELECT sym, '2023-12-01'::TIMESTAMP + x FROM (SELECT sym, row_number() OVER () x FROM f)", context);
                db.execute("INSERT INTO f_hi SELECT sym, k, v, timestamp_sequence('2024-01-01', 1_000) FROM f LIMIT 24_000", context);
                db.execute("ALTER TABLE f_hi DROP PARTITION LIST '2023-12-01'", context);
                context.changePageFrameSizes(3_000, 3_000);
                final String sqlHi = "SELECT f_hi.v, dp.w FROM f_hi LEFT JOIN dp ON f_hi.sym = dp.sym";
                final String expectedHi = ordinary(sqlHi, context);
                try (RecordCursorFactory factory = db.select(sqlHi, context)) {
                    final AsyncHashJoinRecordCursorFactory join = find(factory);
                    Assert.assertNotNull(join);
                    assertExecution(factory, join, expectedHi, j -> {
                        final HashJoinBuildStage stage = j.getAtom().getStage(0);
                        Assert.assertFalse(stage.isSymbolKeySlotCached(0));
                        Assert.assertTrue("expected build-mapped at 4-worker threshold", stage.isSymbolKeyBuildMapped(0));
                    }, context);
                }
            });
        });
    }

    @Test
    public void testCompositeSymbolKeyDeduplicatesPaddedDictionary() throws Exception {
        assertMemoryLeak(() -> {
            createTables();
            // Padded build dictionary (10,000 dropped pad texts + 50 live texts = 10,050 texts):
            // 1. Dense composite key (M6): 12,000 composite (sym, k) keys >= 10,050 dictionary texts,
            //    holding only 50 distinct live symbols -> buildMap holds only 50 entries (128 slots = 1,024B).
            execute("CREATE TABLE d_dense (sym SYMBOL CAPACITY 16_384, k INT, w LONG, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL");
            execute("INSERT INTO d_dense (sym, ts) SELECT 'pad' || x, '2023-12-01'::TIMESTAMP + x FROM long_sequence(10_000)");
            execute("INSERT INTO d_dense SELECT 'k' || (1 + x % 50), (x % 240)::INT, x, timestamp_sequence('2024-01-01', 1_000) FROM long_sequence(12_000)");
            execute("ALTER TABLE d_dense DROP PARTITION LIST '2023-12-01'");

            final String denseSql = "SELECT f.v, d.w FROM f JOIN d_dense d ON f.sym = d.sym AND f.k = d.k";
            assertTranslation(denseSql, join -> assertBuildMap(join.getAtom().getStage(0), 0, 8L * 128));

            // 2. Sparse composite key (M8): 500 composite (sym, k) keys (500 * 16 < 10,050),
            //    holding only 25 distinct live symbols repeated 20 times each -> buildMap holds 25 entries (64 slots = 512B).
            execute("CREATE TABLE d_sparse (sym SYMBOL CAPACITY 16_384, k INT, w LONG, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL");
            execute("INSERT INTO d_sparse (sym, ts) SELECT 'pad' || x, '2023-12-01'::TIMESTAMP + x FROM long_sequence(10_000)");
            execute("INSERT INTO d_sparse SELECT 'k' || (1 + x % 25), (x % 20)::INT, x, timestamp_sequence('2024-01-01', 1_000) FROM long_sequence(500)");
            execute("ALTER TABLE d_sparse DROP PARTITION LIST '2023-12-01'");

            final String sparseSql = "SELECT f.v, d.w FROM f JOIN d_sparse d ON f.sym = d.sym AND f.k = d.k";
            assertTranslation(sparseSql, join -> assertBuildMap(join.getAtom().getStage(0), 0, 8L * 64));
        });
    }

    @Test
    public void testConcurrentStageBuildsListTheirKeysOnFiberWorkers() throws Exception {
        assertConcurrentStageBuildsListTheirKeys(WorkerPoolMode.FIBER_HOST);
    }

    @Test
    public void testConcurrentStageBuildsListTheirKeysOnThreadWorkers() throws Exception {
        assertConcurrentStageBuildsListTheirKeys(WorkerPoolMode.LEGACY);
    }

    @Test
    public void testPresizedBuildOfFewKeysOnFiberWorkers() throws Exception {
        assertPresizedBuildOfFewKeysOnWorkers(WorkerPoolMode.FIBER_HOST);
    }

    @Test
    public void testPresizedBuildOfFewKeysOnThreadWorkers() throws Exception {
        assertPresizedBuildOfFewKeysOnWorkers(WorkerPoolMode.LEGACY);
    }

    @Test
    public void testWideningIntoAFilteredBuildOnFiberWorkers() throws Exception {
        assertWideningIntoAFilteredBuildOnWorkers(WorkerPoolMode.FIBER_HOST);
    }

    @Test
    public void testWideningIntoAFilteredBuildOnThreadWorkers() throws Exception {
        assertWideningIntoAFilteredBuildOnWorkers(WorkerPoolMode.LEGACY);
    }

    @Test
    public void testWideningOnFiberWorkers() throws Exception {
        assertWideningOnWorkers(WorkerPoolMode.FIBER_HOST);
    }

    @Test
    public void testWideningOnThreadWorkers() throws Exception {
        assertWideningOnWorkers(WorkerPoolMode.LEGACY);
    }

    @Test
    public void testWorkerPoolsAndAConcurrentWriterOnFiberWorkers() throws Exception {
        assertWorkerPoolsAndAConcurrentWriter(WorkerPoolMode.FIBER_HOST);
    }

    @Test
    public void testWorkerPoolsAndAConcurrentWriterOnThreadWorkers() throws Exception {
        assertWorkerPoolsAndAConcurrentWriter(WorkerPoolMode.LEGACY);
    }

    @Test
    public void testWorkerPoolsAndAConcurrentWriterOverAFilteredBuildOnFiberWorkers() throws Exception {
        assertWorkerPoolsAndAConcurrentWriterOverAFilteredBuild(WorkerPoolMode.FIBER_HOST);
    }

    @Test
    public void testWorkerPoolsAndAConcurrentWriterOverAFilteredBuildOnThreadWorkers() throws Exception {
        assertWorkerPoolsAndAConcurrentWriterOverAFilteredBuild(WorkerPoolMode.LEGACY);
    }

    // f.sym holds exactly 300,000 texts: k1 to k299947, one per January row, and the 53 texts of the
    // 1,000 March rows that the January rows lack. d holds 1,000 rows: k900 down to k1, '', the two long
    // texts, a NULL key and k1 to k96 once more, under keys of its own, and its texts as VARCHAR and
    // STRING too.
    static void createTables(CairoEngine db, SqlExecutionContext context) throws SqlException {
        db.execute("CREATE TABLE f (sym SYMBOL CAPACITY 524288, sym3 SYMBOL, k INT, v LONG, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL", context);
        db.execute("INSERT INTO f SELECT 'k' || x, 's3_' || (x % 50), (x % 100)::INT, x, timestamp_sequence('2024-01-01', 1_000_000) FROM long_sequence(299_947)", context);
        db.execute(marchRows("f", "2024-03-01"), context);
        db.execute("CREATE TABLE d (sym SYMBOL, sym3 SYMBOL, k INT, w LONG, sv VARCHAR, ss STRING)", context);
        db.execute("""
                INSERT INTO d SELECT s, 's3_' || (x %% 50), (x %% 100)::INT, x, s::VARCHAR, s::STRING FROM (
                    SELECT x, CASE WHEN x <= 900 THEN 'k' || (901 - x) WHEN x = 901 THEN '' WHEN x = 902 THEN '%s'
                        WHEN x = 903 THEN '%s' WHEN x = 904 THEN NULL ELSE 'k' || (x - 904) END s
                    FROM long_sequence(1_000)
                )
                """.formatted(EMOJI, LONG_TEXT), context);
        // dp: d's rows, in d's order, in a daily partition after one of 19,097 rows of the texts pad1 to
        // pad19097, which f.sym lacks, and NULL in every other column: 20,000 texts, which the build's
        // 20,001 keys, NULL's among them, hold, so they fill the build map from 5,000 probe rows, past
        // the 4,096 rows of a first frame's head and the 1,000 of the selective probe. Its joins with f
        // return the rows of d's, and its build map holds the 903 texts of d's.
        db.execute("CREATE TABLE dp (sym SYMBOL, sym3 SYMBOL, k INT, w LONG, sv VARCHAR, ss STRING, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL", context);
        db.execute("INSERT INTO dp (sym, ts) SELECT 'pad' || x, '2023-12-01'::TIMESTAMP + x FROM long_sequence(19_097)", context);
        db.execute("INSERT INTO dp SELECT sym, sym3, k, w, sv, ss, timestamp_sequence('2024-01-01', 1) FROM d", context);
        try (TableReader reader = db.getReader("f")) {
            Assert.assertEquals(PROBE_KEY_COUNT, reader.getSymbolMapReader(0).getSymbolCount());
            Assert.assertEquals(50, reader.getSymbolMapReader(1).getSymbolCount());
        }
        try (TableReader reader = db.getReader("dp")) {
            Assert.assertEquals(20_097, reader.size());
            Assert.assertEquals(20_000, reader.getSymbolMapReader(0).getSymbolCount());
        }
    }

    // b holds 299,999 rows, fewer than f's 300,947 and than the 300,000 from which a build runs in rounds, under a
    // dictionary that also holds the 300,000 texts of a day that b dropped: k1 on the 40 rows whose x % 7,500 is
    // 1, NULL on the 40 whose x % 7,500 is 2, and z1 to z9, which f.sym lacks, on the rest. Each of its 11 keys
    // holds at least 33 rows, so a build in rounds presizes each partition's table that holds one past its 64
    // initial slots. b.k holds 1 on k1's rows and 1,000 to 1,009 elsewhere; v numbers the rows.
    static void createFewKeyTable(CairoEngine db, SqlExecutionContext context) throws SqlException {
        db.execute("CREATE TABLE b (sym SYMBOL CAPACITY 1_048_576, k INT, v LONG, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL", context);
        db.execute("INSERT INTO b (sym, ts) SELECT 'pad' || x, '2023-12-01'::TIMESTAMP + x FROM long_sequence(300_000)", context);
        db.execute("""
                INSERT INTO b SELECT CASE WHEN x % 7_500 = 1 THEN 'k1' WHEN x % 7_500 = 2 THEN NULL ELSE 'z' || (1 + x % 9) END,
                    CASE WHEN x % 7_500 = 1 THEN 1 ELSE 1_000 + (x % 10)::INT END, x, timestamp_sequence('2024-01-01', 1_000)
                FROM long_sequence(299_999)
                """, context);
        db.execute("ALTER TABLE b DROP PARTITION LIST '2023-12-01'", context);
        try (TableReader reader = db.getReader("b")) {
            Assert.assertEquals(299_999, reader.size());
            Assert.assertEquals(300_010, reader.getSymbolMapReader(0).getSymbolCount());
        }
    }

    // 1,000 rows of the day: row i = (x - 1) % 954 holds k(i + 1) for i < 900, then NULL, '', the 4-byte
    // UTF-8 text, the 1,000-character text and absent1 to absent50.
    static String marchRows(String table, String day) {
        return """
                INSERT INTO %s SELECT CASE WHEN i < 900 THEN 'k' || (i + 1) WHEN i = 900 THEN NULL WHEN i = 901 THEN ''
                    WHEN i = 902 THEN '%s' WHEN i = 903 THEN '%s' ELSE 'absent' || (i - 903) END,
                    's3_' || (x %% 50), (x %% 100)::INT, x, timestamp_sequence('%s', 1_000_000)
                FROM (SELECT x, (x - 1) %% 954 i FROM long_sequence(1_000))
                """.formatted(table, EMOJI, LONG_TEXT, day);
    }

    private static void assertExecution(RecordCursorFactory factory, AsyncHashJoinRecordCursorFactory join, String expected, TranslationCheck check) throws SqlException {
        assertExecution(factory, join, expected, check, sqlExecutionContext);
    }

    // Checks the translation of an execution while its cursor is open, once it read every row, then
    // the rows of two more executions; every execution releases what it took.
    private static void assertExecution(
            RecordCursorFactory factory,
            AsyncHashJoinRecordCursorFactory join,
            String expected,
            TranslationCheck check,
            SqlExecutionContext context
    ) throws SqlException {
        final MemoryTracker tracker;
        try (RecordCursor cursor = factory.getCursor(context)) {
            //noinspection StatementWithEmptyBody
            while (cursor.hasNext()) {
            }
            tracker = context.getMemoryTracker();
            Assert.assertNotNull(tracker);
            check.check(join);
        }
        Assert.assertEquals(0, tracker.getUsed());
        Assert.assertEquals(0, join.getAtom().getPerWorkerLocks().getAcquiredSlotCount());
        Assert.assertEquals(expected, result(factory, context));
        Assert.assertEquals(expected, result(factory, context));
    }

    private static void assertProbeKeyCount(String table, int keyCount) {
        assertProbeKeyCount(table, 0, keyCount);
    }

    private static void assertProbeKeyCount(String table, int column, int keyCount) {
        try (TableReader reader = getReader(table)) {
            Assert.assertEquals(keyCount, reader.getSymbolMapReader(column).getSymbolCount());
        }
    }

    // The first stage's first SYMBOL key translates through the shared cache of f.sym's 300,000 texts.
    private static void assertSharedCache(AsyncHashJoinRecordCursorFactory join) {
        assertSharedCache(join.getAtom().getStage(0), 0, SHARED_CACHE_SIZE);
    }

    // The first stage's first SYMBOL key translates through the build map of the 903 texts of dp, or d,
    // that f.sym holds.
    private static void assertBuildMap(AsyncHashJoinRecordCursorFactory join) {
        assertBuildMap(join.getAtom().getStage(0), 0, BUILD_MAP_SIZE);
    }

    // The build map is open, filled from the build, at eight bytes per slot of its hash table.
    private static void assertBuildMap(HashJoinBuildStage stage, int key, long size) {
        Assert.assertFalse(stage.isSymbolKeySlotCached(key));
        Assert.assertTrue(stage.isSymbolKeyBuildMapped(key));
        Assert.assertTrue(stage.isSymbolKeyCacheFilledFromBuild(key));
        Assert.assertEquals(size, stage.getSymbolKeyCacheSizeInBytes(key));
    }

    // Executes the join over b's build of few keys: its rows equal the ordinary plan's, and while the cursor is
    // open, its first stage built on the owner or in rounds, presized, lists the given keys, and translates through
    // the build map of k1's text, in its first 32 slots, and the opening of the translation made the given checks,
    // the given ones in the walk of the build's keys. A positive size is the frozen build's bytes.
    private static void assertFewKeyBuild(String sql, boolean isInRounds, long listedKeyCount, long walkChecks, long openChecks, long buildBytes) throws SqlException {
        final String expected = ordinary(sql, sqlExecutionContext);
        try (RecordCursorFactory factory = select(sql)) {
            final AsyncHashJoinRecordCursorFactory join = find(factory);
            Assert.assertNotNull(sql, join);
            final SqlExecutionCircuitBreaker previous = sqlExecutionContext.getCircuitBreaker();
            final TrippingCircuitBreaker walk = new TrippingCircuitBreaker(previous, Long.MAX_VALUE, AsyncHashJoinSymbolKeyTranslationTest::isBuildKeyWalk);
            final TrippingCircuitBreaker open = new TrippingCircuitBreaker(walk, Long.MAX_VALUE, AsyncHashJoinSymbolKeyTranslationTest::isTranslationOpening);
            final MemoryTracker tracker;
            ((SqlExecutionContextImpl) sqlExecutionContext).with(open);
            try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                //noinspection StatementWithEmptyBody
                while (cursor.hasNext()) {
                }
                tracker = sqlExecutionContext.getMemoryTracker();
                Assert.assertNotNull(tracker);
                final HashJoinBuildStage stage = join.getAtom().getStage(0);
                Assert.assertEquals(sql, isInRounds, stage.isBuiltInRounds());
                Assert.assertTrue(sql, stage.isKeyCapacityPresized());
                Assert.assertEquals(sql, listedKeyCount, stage.getListedKeyCount());
                if (buildBytes > 0) {
                    Assert.assertEquals(sql, buildBytes, stage.getFrozenBuild().getSizeInBytes());
                }
                assertBuildMap(stage, 0, 8L * 32);
            } finally {
                ((SqlExecutionContextImpl) sqlExecutionContext).with(previous);
            }
            Assert.assertEquals(sql, 0, tracker.getUsed());
            Assert.assertEquals(sql, walkChecks, walk.checks.get());
            Assert.assertEquals(sql, openChecks, open.checks.get());
            Assert.assertEquals(sql, expected, result(factory, sqlExecutionContext));
        }
    }

    // The first stage built b's rows on the owner or in rounds, presized, and lists the given keys.
    private static void assertListedKeys(AsyncHashJoinRecordCursorFactory join, boolean isInRounds, long listedKeyCount) {
        final HashJoinBuildStage stage = join.getAtom().getStage(0);
        Assert.assertEquals(isInRounds, stage.isBuiltInRounds());
        Assert.assertEquals(listedKeyCount, stage.getListedKeyCount());
        Assert.assertEquals(listedKeyCount, stage.getFrozenBuild().getKeyCount());
    }

    // The shared cache is open, at four bytes per text of the probe dictionary.
    private static void assertSharedCache(HashJoinBuildStage stage, int key, long size) {
        Assert.assertFalse(stage.isSymbolKeySlotCached(key));
        Assert.assertFalse(stage.isSymbolKeyBuildMapped(key));
        Assert.assertEquals(size, stage.getSymbolKeyCacheSizeInBytes(key));
    }

    // The first stage's first SYMBOL key translates through the slots' caches.
    private static void assertSlotCached(AsyncHashJoinRecordCursorFactory join) {
        assertSlotCached(join.getAtom().getStage(0), 0);
    }

    // No shared translation: the slots translate through caches of their own.
    private static void assertSlotCached(HashJoinBuildStage stage, int key) {
        Assert.assertTrue(stage.isSymbolKeySlotCached(key));
        Assert.assertFalse(stage.isSymbolKeyBuildMapped(key));
        Assert.assertFalse(stage.isSymbolKeyCacheFilledFromBuild(key));
        Assert.assertEquals(0, stage.getSymbolKeyCacheSizeInBytes(key));
    }

    // Compiles the query with the operator on, checks one execution of the first join of its plan,
    // which getBaseFactory() may not reach, compares two more with the ordinary plan, and returns the
    // ordinary plan's result.
    private static String assertFirstJoinTranslation(String sql, TranslationCheck check) throws SqlException {
        final String expected = ordinary(sql, sqlExecutionContext);
        try (RecordCursorFactory factory = select(sql)) {
            final ObjList<AsyncHashJoinRecordCursorFactory> joins = findAll(factory, sqlExecutionContext);
            Assert.assertTrue(sql, joins.size() > 0);
            assertExecution(factory, joins.getQuick(0), expected, check);
        }
        return expected;
    }

    // Compiles the query with the operator on, checks one execution, compares two more with the
    // ordinary plan, and returns the ordinary plan's result.
    private static String assertTranslation(String sql, TranslationCheck check) throws SqlException {
        final String expected = ordinary(sql, sqlExecutionContext);
        try (RecordCursorFactory factory = select(sql)) {
            final AsyncHashJoinRecordCursorFactory join = find(factory);
            Assert.assertNotNull(sql, join);
            assertExecution(factory, join, expected, check);
        }
        return expected;
    }

    // Two small stages, which a round of one task per stage builds at once, on a pool of four workers of the
    // mode: b3's 1,000 rows of k1 to k10 under a dictionary that also holds the 10,000 texts of a day that b3
    // dropped, presized for min(1,000, 10,010 + 1) keys, 2,048 slots, whose list of 128 keys holds the 10, and
    // e's 100 rows of an INT key. f's 20 March rows of k1 to k10 each meet 100 rows of b3, and one of e.
    private static void assertConcurrentStageBuildsListTheirKeys(WorkerPoolMode mode) throws Exception {
        assertMemoryLeak(() -> executeOnWorkers(mode, WORKER_COUNT, bindVariableService, configuration, LOG, (db, context) -> {
            createTables(db, context);
            db.execute("CREATE TABLE b3 (sym SYMBOL, v LONG, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL", context);
            db.execute("INSERT INTO b3 (sym, ts) SELECT 'pad' || x, '2023-12-01'::TIMESTAMP + x FROM long_sequence(10_000)", context);
            db.execute("INSERT INTO b3 SELECT 'k' || (1 + x % 10), x, timestamp_sequence('2024-01-01', 1_000) FROM long_sequence(1_000)", context);
            db.execute("ALTER TABLE b3 DROP PARTITION LIST '2023-12-01'", context);
            db.execute("CREATE TABLE e AS (SELECT x::INT k, x w FROM long_sequence(100))", context);
            final String sql = "SELECT f.ts, f.sym, b3.v, e.w FROM f JOIN b3 ON f.sym = b3.sym LEFT JOIN e ON f.k = e.k WHERE f.ts IN '2024-03-01'";
            final String expected = ordinary(sql, context);
            Assert.assertEquals(2_000, rowCount(expected));
            context.setParallelHashJoinEnabled(true);
            try (RecordCursorFactory factory = db.select(sql, context)) {
                final AsyncHashJoinRecordCursorFactory join = find(factory);
                Assert.assertNotNull(join);
                TestUtils.assertContains(plan(factory, context), "stages: 2");
                for (int run = 0; run < 5; run++) {
                    final long rounds = join.getBuildRoundAtom().getConcurrentBuildRoundCount();
                    assertExecution(factory, join, expected, join1 -> {
                        int symbolStages = 0;
                        for (int k = 0; k < 2; k++) {
                            final HashJoinBuildStage stage = join1.getAtom().getStage(k);
                            Assert.assertFalse(stage.isBuiltInRounds());
                            if (stage.isSymbolKey()) {
                                symbolStages++;
                                Assert.assertEquals(10, stage.getFrozenBuild().getKeyCount());
                                Assert.assertEquals(10, stage.getListedKeyCount());
                            } else {
                                Assert.assertEquals(0, stage.getListedKeyCount());
                            }
                        }
                        Assert.assertEquals(1, symbolStages);
                    }, context);
                    // The execution of the check, and the two that compare its rows, built both stages in one round each.
                    Assert.assertEquals(rounds + 3, join.getBuildRoundAtom().getConcurrentBuildRoundCount());
                }
            }
        }));
    }

    // Five executions of the LEFT join of f's March rows with b, built in rounds, on a pool of four workers of
    // the mode: the partition tasks fill the tables' lists of keys, which the owner reads as the translation
    // opens. Each of b's 11 keys holds at least 33 rows, so every table that holds one lists its keys.
    private static void assertPresizedBuildOfFewKeysOnWorkers(WorkerPoolMode mode) throws Exception {
        setProperty(PropertyKey.CAIRO_SQL_PARALLEL_HASH_JOIN_GROUPBY_BUILD_PARALLEL_MIN_ROWS, 0);
        assertMemoryLeak(() -> executeOnWorkers(mode, WORKER_COUNT, bindVariableService, configuration, LOG, (db, context) -> {
            createTables(db, context);
            createFewKeyTable(db, context);
            final String sql = "SELECT f.ts, f.sym, b.v FROM f LEFT JOIN b ON f.sym = b.sym" + SELECTIVE;
            final String expected = ordinary(sql, context);
            context.setParallelHashJoinEnabled(true);
            try (RecordCursorFactory factory = db.select(sql, context)) {
                final AsyncHashJoinRecordCursorFactory join = find(factory);
                Assert.assertNotNull(join);
                for (int run = 0; run < 5; run++) {
                    assertExecution(factory, join, expected, join1 -> {
                        final HashJoinBuildStage stage = join1.getAtom().getStage(0);
                        Assert.assertTrue(stage.isBuiltInRounds());
                        Assert.assertEquals(16, stage.getPartitionCount());
                        Assert.assertEquals(11, stage.getListedKeyCount());
                        assertBuildMap(stage, 0, 8L * 32);
                    }, context);
                }
            }
        }));
    }

    // Twenty executions of a LEFT join of f's March rows in frames of 64 rows, on a pool of four workers
    // of the mode, whose slots each translate through a cache of their own, then an execution during
    // which a writer commits new texts, and the executions after it.
    private static void assertWorkerPoolsAndAConcurrentWriter(WorkerPoolMode mode) throws Exception {
        assertMemoryLeak(() -> executeOnWorkers(mode, WORKER_COUNT, bindVariableService, configuration, LOG, (db, context) -> {
            createTables(db, context);
            // Frames of 64 rows spread the March rows over the workers' slots, each of which
            // translates through a cache of its own; the slots move between threads and carriers.
            context.changePageFrameSizes(64, 64);
            final String sql = "SELECT f.ts, f.sym, d.w FROM f LEFT JOIN dp d ON f.sym = d.sym WHERE f.ts IN '2024-03'";
            final String expected = ordinary(sql, context);
            context.setParallelHashJoinEnabled(true);
            try (RecordCursorFactory factory = db.select(sql, context)) {
                final AsyncHashJoinRecordCursorFactory join = find(factory);
                Assert.assertNotNull(join);
                for (int execution = 0; execution < 20; execution++) {
                    assertExecution(factory, join, expected, AsyncHashJoinSymbolKeyTranslationTest::assertSlotCached, context);
                }
                // A writer commits 20,000 new texts, and rows of them, to a later March day while a
                // cursor is open: the cursor reads the rows of its snapshot.
                final String snapshot = ordinaryRows(sql, context);
                final StringSink rows = new StringSink();
                try (RecordCursor cursor = factory.getCursor(context)) {
                    final Record record = cursor.getRecord();
                    Assert.assertTrue(cursor.hasNext());
                    CursorPrinter.println(record, factory.getMetadata(), rows, true);
                    assertSlotCached(join);
                    db.execute("INSERT INTO f SELECT 'n' || x, 's3_' || (x % 50), (x % 100)::INT, x, timestamp_sequence('2024-03-05', 1_000_000) FROM long_sequence(20_000)", context);
                    while (cursor.hasNext()) {
                        CursorPrinter.println(record, factory.getMetadata(), rows, true);
                    }
                }
                TestUtils.assertEquals(snapshot, rows);
                Assert.assertEquals(0, join.getAtom().getPerWorkerLocks().getAcquiredSlotCount());
                try (TableReader reader = db.getReader("f")) {
                    Assert.assertEquals(PROBE_KEY_COUNT + 20_000, reader.getSymbolMapReader(0).getSymbolCount());
                }
                // The next execution reads 21,000 rows, which open the build map of dp's texts over a
                // dictionary of 320,000 texts: 21,000 >= 5,000.
                final String grown = ordinary(sql, context);
                Assert.assertEquals(rowCount(expected) + 20_000, rowCount(grown));
                assertExecution(factory, join, grown, AsyncHashJoinSymbolKeyTranslationTest::assertBuildMap, context);
            }
            // The March partition alone still translates through the slots: 1,000 < 5,000.
            final String march = "SELECT f.ts, f.sym, d.w FROM f LEFT JOIN dp d ON f.sym = d.sym WHERE f.ts IN '2024-03-01'";
            final String marchExpected = ordinary(march, context);
            context.setParallelHashJoinEnabled(true);
            try (RecordCursorFactory factory = db.select(march, context)) {
                final AsyncHashJoinRecordCursorFactory join = find(factory);
                Assert.assertNotNull(join);
                assertExecution(factory, join, marchExpected, AsyncHashJoinSymbolKeyTranslationTest::assertSlotCached, context);
            }
        }));
    }

    // Twenty executions of a LEFT join of f's March rows in frames of 64 rows with dk's first 100 rows,
    // whose texts fill the build map that every slot reads, on a pool of four workers of the mode, then an
    // execution during which a writer commits new texts to f and rows of them to dk, which the filter
    // keeps, and an execution after it, which builds them.
    private static void assertWorkerPoolsAndAConcurrentWriterOverAFilteredBuild(WorkerPoolMode mode) throws Exception {
        assertMemoryLeak(() -> executeOnWorkers(mode, WORKER_COUNT, bindVariableService, configuration, LOG, (db, context) -> {
            createTables(db, context);
            createManyTextTable(db, context);
            context.changePageFrameSizes(64, 64);
            final String sql = "SELECT f.ts, f.sym, d.v FROM f LEFT JOIN (SELECT * FROM dk WHERE v <= 100) d ON f.sym = d.sym WHERE f.ts IN '2024-03'";
            final String expected = ordinary(sql, context);
            context.setParallelHashJoinEnabled(true);
            try (RecordCursorFactory factory = db.select(sql, context)) {
                final AsyncHashJoinRecordCursorFactory join = find(factory);
                Assert.assertNotNull(join);
                // 100 entries in 256 slots.
                final TranslationCheck isMapOf100 = join1 -> assertBuildMap(join1.getAtom().getStage(0), 0, 8L * 256);
                for (int execution = 0; execution < 20; execution++) {
                    assertExecution(factory, join, expected, isMapOf100, context);
                }
                // While a cursor is open, a writer commits the 20,000 new texts n1 to n20000, and rows of them,
                // to a later March day, and rows of n1 to n50 to dk: the cursor reads the rows of its snapshot.
                final String snapshot = ordinaryRows(sql, context);
                final StringSink rows = new StringSink();
                try (RecordCursor cursor = factory.getCursor(context)) {
                    final Record record = cursor.getRecord();
                    Assert.assertTrue(cursor.hasNext());
                    CursorPrinter.println(record, factory.getMetadata(), rows, true);
                    isMapOf100.check(join);
                    db.execute("INSERT INTO f SELECT 'n' || x, 's3_' || (x % 50), (x % 100)::INT, x, timestamp_sequence('2024-03-05', 1_000_000) FROM long_sequence(20_000)", context);
                    db.execute("INSERT INTO dk SELECT 'n' || x, x, 0, 's3_0', 's3_0' FROM long_sequence(50)", context);
                    while (cursor.hasNext()) {
                        CursorPrinter.println(record, factory.getMetadata(), rows, true);
                    }
                }
                TestUtils.assertEquals(snapshot, rows);
                Assert.assertEquals(0, join.getAtom().getPerWorkerLocks().getAcquiredSlotCount());
                // The next execution reads 21,000 probe rows, and builds k1 to k100 and n1 to n50, whose
                // texts fill the map in 512 slots.
                final String grown = ordinary(sql, context);
                Assert.assertEquals(rowCount(expected) + 20_000, rowCount(grown));
                assertExecution(factory, join, grown, join1 -> assertBuildMap(join1.getAtom().getStage(0), 0, 8L * 512), context);
            }
        }));
    }

    // A table of f's columns that holds the first rows of f's March partition, and whose sym dictionary
    // also holds the 299,047 texts of a day that the table then dropped, which leaves its texts behind:
    // 300,000 texts for 1,000 rows, and 299,057 for 10.
    private static void createPaddedTable(String table, int rows) throws SqlException {
        execute("CREATE TABLE " + table + " (sym SYMBOL CAPACITY 524288, sym3 SYMBOL, k INT, v LONG, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL");
        execute("INSERT INTO " + table + " SELECT 'pad' || x, 's3_0', 0, x, timestamp_sequence('2023-12-01', 1_000_000) FROM long_sequence(299_047)");
        execute(marchRows(table, "2024-03-01").replace("long_sequence(1_000)", "long_sequence(" + rows + ")"));
        execute("ALTER TABLE " + table + " DROP PARTITION WHERE ts < '2024-01-01'");
        assertProbeKeyCount(table, rows == 1_000 ? PROBE_KEY_COUNT : 299_047 + rows);
        try (TableReader reader = getReader(table)) {
            Assert.assertEquals(rows, reader.size());
        }
    }

    // dk holds the 100,000 texts k1 to k100000, all of which f.sym holds, a third of its 300,000: more
    // than an eighth, so a build of every row translates through the slots' caches below 300,000 probe
    // rows, and a filter that keeps few of them fills the build map from their texts. v numbers the
    // rows, k and sym3 hold f's values for the same text, and s3v is sym3 as VARCHAR.
    private static void createManyTextTable(CairoEngine db, SqlExecutionContext context) throws SqlException {
        // The capacity keeps a writer's new texts from rescaling the dictionary, which would change the
        // table's structure under a compiled query.
        db.execute("CREATE TABLE dk (sym SYMBOL CAPACITY 262144, v LONG, k INT, sym3 SYMBOL, s3v VARCHAR)", context);
        db.execute("""
                INSERT INTO dk
                SELECT 'k' || x, x, (x % 100)::INT, 's3_' || (x % 50), 's3_' || (x % 50)
                FROM long_sequence(100_000)
                """, context);
        try (TableReader reader = db.getReader("dk")) {
            Assert.assertEquals(100_000, reader.getSymbolMapReader(0).getSymbolCount());
        }
    }

    private static void createManyTextTable() throws SqlException {
        createManyTextTable(engine, sqlExecutionContext);
    }

    private static void createTables() throws SqlException {
        createTables(engine, sqlExecutionContext);
    }

    // Whether the factory that the last refresh of the view cached runs the operator.
    private static boolean isOperatorCached(String view) {
        final TableToken token = engine.verifyTableName(view);
        final MatViewState state = engine.getMatViewStateStore().getViewState(token);
        Assert.assertNotNull(state);
        Assert.assertTrue(state.tryLock());
        try (RecordCursorFactory factory = state.acquireRecordFactory()) {
            Assert.assertNotNull(factory);
            return find(factory) != null;
        } finally {
            state.unlock();
        }
    }

    // Executes the query twice, under the rows that the client reads first, Long.MAX_VALUE for none:
    // reads the first rows, checks the translation, unless the check is null, reads the rest and checks
    // it again, then compares every row, in order, with the ordinary plan's. Each execution releases
    // what it took.
    private static void assertTranslationAcrossRead(
            String sql,
            long firstReadRows,
            long firstRows,
            @Nullable TranslationCheck firstCheck,
            TranslationCheck lastCheck,
            SqlExecutionContext context
    ) throws SqlException {
        final String expected = ordinaryRows(sql, context);
        final boolean isEnabledBefore = context.isParallelHashJoinEnabled();
        context.setParallelHashJoinEnabled(true);
        try (RecordCursorFactory factory = context.getCairoEngine().select(sql, context)) {
            final AsyncHashJoinRecordCursorFactory join = find(factory);
            Assert.assertNotNull(sql, join);
            for (int execution = 0; execution < 2; execution++) {
                final MemoryTracker tracker;
                try (RecordCursor cursor = openCursor(factory, firstReadRows, context)) {
                    final StringSink rows = new StringSink();
                    Assert.assertEquals(sql, firstRows, printRows(cursor, factory, firstRows, rows));
                    if (firstCheck != null) {
                        firstCheck.check(join);
                    }
                    printRows(cursor, factory, Long.MAX_VALUE, rows);
                    TestUtils.assertEquals(sql, expected, rows);
                    lastCheck.check(join);
                    tracker = context.getMemoryTracker();
                    Assert.assertNotNull(tracker);
                }
                Assert.assertEquals(sql, 0, tracker.getUsed());
                Assert.assertEquals(sql, 0, join.getAtom().getPerWorkerLocks().getAcquiredSlotCount());
            }
        } finally {
            context.setParallelHashJoinEnabled(isEnabledBefore);
        }
    }

    // Reads the rows that widen the translation into the build map of a filtered build, as
    // assertWideningOnWorkers() reads them on a pool of four workers of the mode: dk's 1,000 even texts
    // up to k2000 fill the map from 250 probe rows, in 2,048 slots, and the first 249 probe rows hold
    // 124 of them.
    private static void assertWideningIntoAFilteredBuildOnWorkers(WorkerPoolMode mode) throws Exception {
        assertMemoryLeak(() -> executeOnWorkers(mode, WORKER_COUNT, bindVariableService, configuration, LOG, (db, context) -> {
            createTables(db, context);
            createManyTextTable(db, context);
            final String inner = "SELECT f.ts, f.sym, d.v FROM f JOIN (SELECT * FROM dk WHERE v % 2 = 0 AND v <= 2_000) d ON f.sym = d.sym";
            final String left = "SELECT f.ts, f.sym, d.v FROM f LEFT JOIN (SELECT * FROM dk WHERE v % 2 = 0 AND v <= 2_000) d ON f.sym = d.sym";
            final TranslationCheck isEvenMap = join -> assertBuildMap(join.getAtom().getStage(0), 0, 8L * 2_048);
            // Frames of 64 rows: the first window of a LIMIT of 249 rows, and of the 200 rows that a client
            // reads first, spans four frames, which go out at once and run on the workers, and the join
            // reads past them once the consumer has collected them.
            context.changePageFrameSizes(64, 64);
            final TranslationCheck isNarrowedOverFourFrames = join -> {
                Assert.assertTrue(join.getAtom().getRing().getDispatchLimit() >= 4);
                assertSlotCached(join);
            };
            for (int i = 0; i < 5; i++) {
                assertTranslationAcrossRead(inner + " LIMIT 249", Long.MAX_VALUE, 124, isNarrowedOverFourFrames, isEvenMap, context);
                assertTranslationAcrossRead(left, 200, 200, isNarrowedOverFourFrames, isEvenMap, context);
            }
            // A count after the first row collects the first window's frames that the workers join, then
            // widens the translation and dispatches the rest.
            final long rowCount = ordinaryRowCount(left, context);
            context.setParallelHashJoinEnabled(true);
            try (RecordCursorFactory factory = db.select(left, context)) {
                final AsyncHashJoinRecordCursorFactory join = find(factory);
                Assert.assertNotNull(join);
                for (int i = 0; i < 5; i++) {
                    final MemoryTracker tracker;
                    try (RecordCursor cursor = openCursor(factory, 200, context)) {
                        Assert.assertTrue(cursor.hasNext());
                        isNarrowedOverFourFrames.check(join);
                        final RecordCursor.Counter counter = new RecordCursor.Counter();
                        cursor.calculateSize(context.getCircuitBreaker(), counter);
                        Assert.assertEquals(rowCount - 1, counter.get());
                        isEvenMap.check(join);
                        tracker = context.getMemoryTracker();
                    }
                    Assert.assertEquals(0, tracker.getUsed());
                    Assert.assertEquals(0, join.getAtom().getPerWorkerLocks().getAcquiredSlotCount());
                }
            }
        }));
    }

    // Reads the rows that widen the translation on a pool of four workers of the mode, in frames that
    // spread the first windows over them: the frames of the first window go out at once, and their
    // tasks run on the workers.
    private static void assertWideningOnWorkers(WorkerPoolMode mode) throws Exception {
        assertMemoryLeak(() -> executeOnWorkers(mode, WORKER_COUNT, bindVariableService, configuration, LOG, (db, context) -> {
            createTables(db, context);
            final String inner = "SELECT f.ts, f.sym, d.w FROM f JOIN dp d ON f.sym = d.sym";
            final String left = "SELECT f.ts, f.sym, d.w FROM f LEFT JOIN dp d ON f.sym = d.sym";
            final TranslationCheck isNarrowed = join -> {
                Assert.assertTrue(join.getAtom().getRing().getDispatchLimit() >= 2);
                assertSlotCached(join);
            };
            // Frames of 1,000 rows: the LIMIT's first window spans two frames, and the join reads past
            // it once the consumer has collected them.
            context.changePageFrameSizes(1_000, 1_000);
            for (int i = 0; i < 5; i++) {
                assertTranslationAcrossRead(inner + " LIMIT 1171", Long.MAX_VALUE, 996, isNarrowed,
                        AsyncHashJoinSymbolKeyTranslationTest::assertBuildMap, context);
            }
            // Frames of 64 rows: the 200 rows that a client reads first span four frames, and the
            // client reads on past them, through the rest of the last one, whose owner joins it once
            // the translation widened, while the workers join the frames after it.
            context.changePageFrameSizes(64, 64);
            final TranslationCheck isNarrowedOverFourFrames = join -> {
                Assert.assertTrue(join.getAtom().getRing().getDispatchLimit() >= 4);
                assertSlotCached(join);
            };
            for (int i = 0; i < 5; i++) {
                assertTranslationAcrossRead(left, 200, 200, isNarrowedOverFourFrames,
                        AsyncHashJoinSymbolKeyTranslationTest::assertBuildMap, context);
            }
            // A count after the first row collects the first window's frames that the workers join,
            // then widens the translation and dispatches the rest.
            final long rowCount = ordinaryRowCount(left, context);
            context.setParallelHashJoinEnabled(true);
            try (RecordCursorFactory factory = db.select(left, context)) {
                final AsyncHashJoinRecordCursorFactory join = find(factory);
                Assert.assertNotNull(join);
                for (int i = 0; i < 5; i++) {
                    final MemoryTracker tracker;
                    try (RecordCursor cursor = openCursor(factory, 200, context)) {
                        Assert.assertTrue(cursor.hasNext());
                        isNarrowedOverFourFrames.check(join);
                        final RecordCursor.Counter counter = new RecordCursor.Counter();
                        cursor.calculateSize(context.getCircuitBreaker(), counter);
                        Assert.assertEquals(rowCount - 1, counter.get());
                        assertBuildMap(join);
                        Assert.assertEquals(4, join.getCountedTupleFrameCount());
                        tracker = context.getMemoryTracker();
                    }
                    Assert.assertEquals(0, tracker.getUsed());
                    Assert.assertEquals(0, join.getAtom().getPerWorkerLocks().getAcquiredSlotCount());
                }
            }
        }));
    }

    // The fused GROUP BY inside a compiled query, or null when the query does not run it.
    @Nullable
    private static AsyncHashJoinGroupByRecordCursorFactory findFused(RecordCursorFactory factory) {
        for (RecordCursorFactory current = factory; current != null; current = current.getBaseFactory()) {
            if (current instanceof AsyncHashJoinGroupByRecordCursorFactory fused) {
                return fused;
            }
        }
        return null;
    }

    // True for a check that the walk of a frozen build's keys makes, on the checking thread.
    private static boolean isBuildKeyWalk() {
        return isOnStack("io.questdb.griffin.engine.join.IntHashJoinBuild$KeyCursor", "hasNext");
    }

    private static boolean isOnStack(String className, String methodName) {
        return StackWalker.getInstance().walk(frames -> frames.anyMatch(
                frame -> frame.getClassName().equals(className) && frame.getMethodName().equals(methodName)
        ));
    }

    // True when the failure came from the widening of a SYMBOL key translation.
    private static boolean isThrownInWidening(Throwable e) {
        for (StackTraceElement element : e.getStackTrace()) {
            if (element.getClassName().equals(SymbolKeyTranslator.class.getName()) && element.getMethodName().equals("widen")) {
                return true;
            }
        }
        return false;
    }

    // True for a check that the opening of a SYMBOL key translation makes, its widening's included, on the
    // checking thread.
    private static boolean isTranslationOpening() {
        return isOnStack(SymbolKeyTranslator.class.getName(), "of");
    }

    // Opens the factory's cursor under the rows that the client reads first, as the HTTP and
    // PostgreSQL servers do; Long.MAX_VALUE opens it under none.
    private static RecordCursor openCursor(RecordCursorFactory factory, long firstReadRows, SqlExecutionContext context) throws SqlException {
        context.setFirstReadRows(firstReadRows);
        try {
            return factory.getCursor(context);
        } finally {
            context.setFirstReadRows(Long.MAX_VALUE);
        }
    }

    // Prints up to maxRows more rows of the cursor to the sink and returns how many it printed.
    private static long printRows(RecordCursor cursor, RecordCursorFactory factory, long maxRows, StringSink sink) {
        long rows = 0;
        while (rows < maxRows && cursor.hasNext()) {
            CursorPrinter.println(cursor.getRecord(), factory.getMetadata(), sink, true);
            rows++;
        }
        return rows;
    }

    private static String printRows(RecordCursor cursor, RecordCursorFactory factory) {
        final StringSink sink = new StringSink();
        while (cursor.hasNext()) {
            CursorPrinter.println(cursor.getRecord(), factory.getMetadata(), sink, true);
        }
        return sink.toString();
    }

    // The rows of a result: after its two lines of metadata, two lines per row, its values and the
    // values that its SYMBOL, STRING and VARCHAR columns read through other paths.
    private static long rowCount(CharSequence result) {
        long lines = 0;
        for (int i = 0, n = result.length(); i < n; i++) {
            if (result.charAt(i) == '\n') {
                lines++;
            }
        }
        return (lines - 2) / 2;
    }

    // Counts the stateful checks of the breaker, which throw on a trip, and cancels at the given one.
    static final class TrippingCircuitBreaker extends CountingSqlExecutionCircuitBreaker {
        final AtomicLong checks = new AtomicLong();
        // Tells the checks that count from those that do not.
        private final BooleanSupplier isCounted;
        private final long tripAt;

        TrippingCircuitBreaker(SqlExecutionCircuitBreaker delegate, long tripAt) {
            this(delegate, tripAt, () -> true);
        }

        TrippingCircuitBreaker(SqlExecutionCircuitBreaker delegate, long tripAt, BooleanSupplier isCounted) {
            super(delegate);
            this.tripAt = tripAt;
            this.isCounted = isCounted;
        }

        // True for a check that a SYMBOL key translation's widening makes, on the checking thread.
        static boolean isWidening() {
            return StackWalker.getInstance().walk(frames -> frames.anyMatch(
                    frame -> frame.getClassName().equals(SymbolKeyTranslator.class.getName()) && frame.getMethodName().equals("widen")
            ));
        }

        @Override
        public void statefulThrowExceptionIfTripped() {
            super.statefulThrowExceptionIfTripped();
            onCheck();
        }

        @Override
        public void statefulThrowExceptionIfTrippedNoThrottle() {
            super.statefulThrowExceptionIfTrippedNoThrottle();
            onCheck();
        }

        @Override
        public void statefulThrowExceptionIfTrippedTimeThrottled() {
            super.statefulThrowExceptionIfTrippedTimeThrottled();
            onCheck();
        }

        private void onCheck() {
            if (isCounted.getAsBoolean() && checks.incrementAndGet() == tripAt) {
                throw CairoException.queryCancelled(1);
            }
        }
    }

    @FunctionalInterface
    private interface TranslationCheck {
        void check(AsyncHashJoinRecordCursorFactory join);
    }
}
