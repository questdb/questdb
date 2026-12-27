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
import io.questdb.cairo.sql.Record;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.engine.functions.test.TestLatchedCounterFunctionFactory;
import io.questdb.griffin.engine.table.AsyncHashJoinRecordCursorFactory;
import io.questdb.griffin.engine.table.HashJoinBuildStage;
import io.questdb.griffin.engine.table.HashJoinStageSpec;
import io.questdb.log.Log;
import io.questdb.log.LogFactory;
import io.questdb.mp.WorkerPoolMode;
import io.questdb.test.AbstractCairoTest;
import io.questdb.test.cairo.sql.async.SlotGatedWorkStealingStrategy;
import io.questdb.test.tools.TestUtils;
import org.junit.Assert;
import org.junit.Before;
import org.junit.Test;

import java.util.concurrent.CountDownLatch;

import static io.questdb.test.griffin.ParallelHashJoinTestUtils.*;

/**
 * The runtime input swap of the parallel hash join on shared query workers that run on threads and
 * on fibers: the left input, the smaller, builds on the owner and in rounds of the join's build
 * sequence, and the right input's frames join on the workers. Every query compares with the ordinary
 * plan, in order. {@link SlotGatedWorkStealingStrategy} holds the owner off until a worker took a
 * slot of the build rounds' atom and of the probe's, so that the checks that every slot is back after
 * a query, a failed one included, count slots that workers really took. A WHERE conjunct of the right
 * input and the left input's key runs on the workers once per row of the right input that a swapped
 * execution streams, as the ordinary plan's Hash Join Light runs it.
 */
public class AsyncHashJoinSwapWorkersTest extends AbstractCairoTest {
    private static final Log LOG = LogFactory.getLog(AsyncHashJoinSwapWorkersTest.class);
    private static final int WORKER_COUNT = 4;

    @Override
    @Before
    public void setUp() {
        // A negative LIMIT that can read the tail of the first table alone keeps the serial join. These
        // tests run negative LIMITs over the parallel join, as a bind variable's does, so rule that out.
        setProperty(PropertyKey.CAIRO_SQL_MAX_NEGATIVE_LIMIT, 0);
        factoryProvider = SlotGatedWorkStealingStrategy.newFactoryProvider();
        super.setUp();
    }

    @Test
    public void testMemoryLimitsReleaseSlotsOnFiberWorkers() throws Exception {
        assertMemoryLimitsReleaseSlots(WorkerPoolMode.FIBER_HOST);
    }

    @Test
    public void testMemoryLimitsReleaseSlotsOnThreadWorkers() throws Exception {
        assertMemoryLimitsReleaseSlots(WorkerPoolMode.LEGACY);
    }

    @Test
    public void testRightRowFilterOnFiberWorkers() throws Exception {
        assertRightRowFilter(WorkerPoolMode.FIBER_HOST);
    }

    @Test
    public void testRightRowFilterOnThreadWorkers() throws Exception {
        assertRightRowFilter(WorkerPoolMode.LEGACY);
    }

    @Test
    public void testRightRowFilterWorkerCopiesOnFiberWorkers() throws Exception {
        assertRightRowFilterWorkerCopies(WorkerPoolMode.FIBER_HOST);
    }

    @Test
    public void testRightRowFilterWorkerCopiesOnThreadWorkers() throws Exception {
        assertRightRowFilterWorkerCopies(WorkerPoolMode.LEGACY);
    }

    @Test
    public void testSwappedRoundsAndProbesOnFiberWorkers() throws Exception {
        assertSwappedRoundsAndProbes(WorkerPoolMode.FIBER_HOST);
    }

    @Test
    public void testSwappedRoundsAndProbesOnThreadWorkers() throws Exception {
        assertSwappedRoundsAndProbes(WorkerPoolMode.LEGACY);
    }

    private static void assertMemoryLimitsReleaseSlots(WorkerPoolMode mode) throws Exception {
        execute(mode, (db, context) -> {
            setProperty(PropertyKey.CAIRO_SQL_PARALLEL_HASH_JOIN_GROUPBY_BUILD_PARALLEL_MIN_ROWS, 0);
            setProperty(PropertyKey.CAIRO_SQL_PARALLEL_HASH_JOIN_GROUPBY_BUILD_ROWS_PER_PARTITION, 256);
            final String sql = "SELECT d.k, d.w, t.v FROM d JOIN t ON d.k = t.k";
            final String expected = ordinary(sql, context);
            context.setParallelHashJoinEnabled(true);
            try (RecordCursorFactory factory = db.select(sql, context)) {
                final AsyncHashJoinRecordCursorFactory join = find(factory);
                Assert.assertNotNull(join);
                // Limits from a few bytes up fail the swapped query at every allocation in turn: the
                // build of the left input on the owner and in its round tasks, the payload copy and
                // the probe tasks over the right input. Each failure leaves every slot back, and the
                // first limit that admits the query reads the rows.
                final int failures = assertMemoryLimitSweep(
                        expected,
                        limit -> setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, limit),
                        () -> result(factory, context),
                        null,
                        () -> {
                            Assert.assertTrue(join.getAtom().isSwapped());
                            Assert.assertEquals(0, join.getBuildRoundAtom().getPerWorkerLocks().getAcquiredSlotCount());
                            Assert.assertEquals(0, join.getAtom().getPerWorkerLocks().getAcquiredSlotCount());
                        }
                );
                Assert.assertTrue(failures > 0);
            }
        });
    }

    // o, the left input, holds 1,000 rows over the keys 0 to 99, ten of each, and a, the right input,
    // 100,000 rows whose key x % 150 o holds when it is below 100. The WHERE conjunct reads a and o's
    // key, so the serial plan moves it into Hash Join Light, which hashes o and checks it once per row
    // of a whose key o holds. So does the parallel join's first stage, on the workers, whether a
    // conjunct that stays runs over the pairs after it or not: test_latched_counter() counts as many
    // calls as the rows of a with a match, which plain arithmetic gives. Once o grows past a, the same
    // factory streams o and runs the conjunct as written per pair, ten per row of a with a match, and
    // once a grows past o again, it swaps again. The rows and counts compare with the ordinary plan's,
    // in order.
    private static void assertRightRowFilter(WorkerPoolMode mode) throws Exception {
        assertMemoryLeak(() -> executeOnWorkers(mode, WORKER_COUNT, null, configuration, LOG, (db, context) -> {
            context.setParallelHashJoinEnabled(true);
            // The count(*) runs over the operator, which the fused hash join GROUP BY would replace.
            context.setParallelHashJoinGroupByEnabled(false);
            long matched = 0;
            for (long x = 1; x <= 100_000; x++) {
                if (x % 150 < 100) {
                    matched++;
                }
            }
            final String where = "(test_latched_counter() OR a.v < o.k::DOUBLE)";
            for (String rest : new String[]{"", " AND a.v + o.v > 0"}) {
                db.execute("CREATE TABLE o AS (SELECT ((x - 1) % 100)::INT k, x v FROM long_sequence(1_000))", context);
                db.execute("CREATE TABLE a AS (SELECT (x % 150)::INT k, x v FROM long_sequence(100_000))", context);
                final String sql = "SELECT o.v, a.v FROM o JOIN a ON o.k = a.k WHERE " + where + rest;
                final String countSql = "SELECT count(*) FROM o JOIN a ON o.k = a.k WHERE " + where + rest;
                try (
                        RecordCursorFactory factory = db.select(sql, context);
                        RecordCursorFactory countFactory = db.select(countSql, context)
                ) {
                    TestUtils.assertContains(plan(factory, context), "rightRowFilter: ");
                    Assert.assertEquals(!rest.isEmpty(), plan(factory, context).contains("postJoinFilter: "));
                    assertRightRowFilterExecution(factory, sql, context, true, matched);
                    assertRightRowFilterExecution(countFactory, countSql, context, true, matched);
                    // 100,000 more rows of o, whose keys a lacks.
                    db.execute("INSERT INTO o SELECT (1_000 + x)::INT, x FROM long_sequence(100_000)", context);
                    assertRightRowFilterExecution(factory, sql, context, false, 10 * matched);
                    assertRightRowFilterExecution(countFactory, countSql, context, false, 10 * matched);
                    // 10,000 more rows of a, whose keys o lacks.
                    db.execute("INSERT INTO a SELECT (500 + x % 7)::INT, x FROM long_sequence(10_000)", context);
                    assertRightRowFilterExecution(factory, sql, context, true, matched);
                    assertRightRowFilterExecution(countFactory, countSql, context, true, matched);
                }
                db.execute("DROP TABLE o", context);
                db.execute("DROP TABLE a", context);
            }
        }));
    }

    // Executes the factory once, through a factory of count(*) over the join when it is one, compares
    // its rows, or its count, with the ordinary plan's, and asserts the orientation and the calls to
    // test_latched_counter() that the execution made.
    private static void assertRightRowFilterExecution(
            RecordCursorFactory factory,
            String sql,
            SqlExecutionContext context,
            boolean isSwapped,
            long evaluations
    ) throws SqlException {
        final boolean isCount = sql.startsWith("SELECT count(*)");
        final long[] expected;
        context.setParallelHashJoinEnabled(false);
        try (RecordCursorFactory ordinary = context.getCairoEngine().select(sql, context)) {
            Assert.assertNull(sql, find(ordinary));
            expected = isCount ? new long[]{count(ordinary, context)} : readAll(ordinary, context);
        } finally {
            context.setParallelHashJoinEnabled(true);
        }
        final AsyncHashJoinRecordCursorFactory join = find(factory);
        Assert.assertNotNull(sql, join);
        TestLatchedCounterFunctionFactory.reset(null);
        final long[] actual = isCount ? new long[]{count(factory, context)} : readAll(factory, context);
        Assert.assertEquals(sql, evaluations, TestLatchedCounterFunctionFactory.getCount());
        Assert.assertArrayEquals(sql, expected, actual);
        Assert.assertEquals(sql, isSwapped, join.getAtom().isSwapped());
        Assert.assertEquals(sql, 0, join.getAtom().getPerWorkerLocks().getAcquiredSlotCount());
    }

    // Executes the factory as assertRightRowFilterExecution() does, with the owner held off until a
    // worker took a slot of the join, so that workers join frames with their own copies of the form
    // of the right row filter that the execution runs.
    private static void assertRightRowFilterExecutionOnWorkers(
            RecordCursorFactory factory,
            String sql,
            SqlExecutionContext context,
            boolean isSwapped,
            long evaluations
    ) throws SqlException {
        final AsyncHashJoinRecordCursorFactory join = find(factory);
        Assert.assertNotNull(sql, join);
        final CountDownLatch workerSlot = new CountDownLatch(1);
        join.getAtom().getPerWorkerLocks().setTestAcquireLatch(workerSlot);
        try {
            assertRightRowFilterExecution(factory, sql, context, isSwapped, evaluations);
        } finally {
            join.getAtom().getPerWorkerLocks().setTestAcquireLatch(null);
        }
        Assert.assertEquals(sql, 0, workerSlot.getCount());
    }

    // o and a as in assertRightRowFilter(), a with a VARCHAR column s of the values s0 to s4. Both WHERE
    // conjuncts read a and o's key, so both move into the first stage, which then hands its chains on
    // when swapped. The first holds a regex over a bind variable, which is not thread safe, so each
    // worker compiles a copy of its own of each form, the copy on a's key and the conjuncts as
    // written, and the regex of each copy takes the pattern when an execution initializes it.
    // test_latched_counter() leads the first conjunct, and a.v < o.k holds for no pair, so it counts
    // one call per run of either form: as many as the rows of a with a match when swapped, and ten
    // times as many, the pairs, otherwise. One cached factory, and one of count(*) over the join, swap,
    // keep the inputs' roles once o grows past a, and swap again once a grows past o, each time with
    // another pattern; the rows and counts compare with the ordinary plan's, in order.
    private static void assertRightRowFilterWorkerCopies(WorkerPoolMode mode) throws Exception {
        assertMemoryLeak(() -> executeOnWorkers(mode, WORKER_COUNT, bindVariableService, configuration, LOG, (db, context) -> {
            context.setParallelHashJoinEnabled(true);
            // The count(*) runs over the operator, which the fused hash join GROUP BY would replace.
            context.setParallelHashJoinGroupByEnabled(false);
            // Frames of 1,000 rows, which the workers join at the same time.
            context.changePageFrameSizes(1_000, 1_000);
            long matched = 0;
            for (long x = 1; x <= 100_000; x++) {
                if (x % 150 < 100) {
                    matched++;
                }
            }
            db.execute("CREATE TABLE o AS (SELECT ((x - 1) % 100)::INT k, x v FROM long_sequence(1_000))", context);
            db.execute("CREATE TABLE a AS (SELECT (x % 150)::INT k, x v, ('s' || (x % 5))::VARCHAR s FROM long_sequence(100_000))", context);
            TestLatchedCounterFunctionFactory.reset(null);
            bindVariableService.clear();
            bindVariableService.setStr(0, "s[03]");
            final String where = "((test_latched_counter() AND a.s ~ $1) OR a.v < o.k::DOUBLE) AND a.v % 7 >= (o.k % 3)::DOUBLE";
            final String sql = "SELECT o.v, a.v FROM o JOIN a ON o.k = a.k WHERE " + where;
            final String countSql = "SELECT count(*) FROM o JOIN a ON o.k = a.k WHERE " + where;
            try (
                    RecordCursorFactory factory = db.select(sql, context);
                    RecordCursorFactory countFactory = db.select(countSql, context)
            ) {
                for (RecordCursorFactory compiled : new RecordCursorFactory[]{factory, countFactory}) {
                    final String plan = plan(compiled, context);
                    TestUtils.assertContains(plan, "rightRowFilter: ");
                    Assert.assertFalse(plan, plan.contains("postJoinFilter"));
                    // The owner and each worker hold a copy of their own of either form.
                    final AsyncHashJoinRecordCursorFactory join = find(compiled);
                    Assert.assertNotNull(plan, join);
                    final HashJoinStageSpec stage = join.getSpec().getStage(0);
                    for (boolean isSwapped : new boolean[]{true, false}) {
                        for (int i = -1; i < WORKER_COUNT; i++) {
                            Assert.assertNotNull(stage.getRightRowFilter(i, isSwapped));
                            for (int j = i + 1; j < WORKER_COUNT; j++) {
                                Assert.assertNotSame(stage.getRightRowFilter(i, isSwapped), stage.getRightRowFilter(j, isSwapped));
                            }
                        }
                    }
                }
                assertRightRowFilterExecutionOnWorkers(factory, sql, context, true, matched);
                assertRightRowFilterExecutionOnWorkers(countFactory, countSql, context, true, matched);
                // 100,000 more rows of o, whose keys a lacks.
                db.execute("INSERT INTO o SELECT (1_000 + x)::INT, x FROM long_sequence(100_000)", context);
                bindVariableService.setStr(0, "s[12]");
                assertRightRowFilterExecutionOnWorkers(factory, sql, context, false, 10 * matched);
                assertRightRowFilterExecutionOnWorkers(countFactory, countSql, context, false, 10 * matched);
                // 10,000 more rows of a, whose keys o lacks.
                db.execute("INSERT INTO a SELECT (500 + x % 7)::INT, x, 's0' FROM long_sequence(10_000)", context);
                bindVariableService.setStr(0, "s[04]");
                assertRightRowFilterExecutionOnWorkers(factory, sql, context, true, matched);
                assertRightRowFilterExecutionOnWorkers(countFactory, countSql, context, true, matched);
            }
        }));
    }

    private static void assertSwappedRoundsAndProbes(WorkerPoolMode mode) throws Exception {
        execute(mode, (db, context) -> {
            setProperty(PropertyKey.CAIRO_SQL_PARALLEL_HASH_JOIN_GROUPBY_BUILD_ROWS_PER_PARTITION, 256);
            for (long minRows : new long[]{0, Long.MAX_VALUE}) {
                setProperty(PropertyKey.CAIRO_SQL_PARALLEL_HASH_JOIN_GROUPBY_BUILD_PARALLEL_MIN_ROWS, minRows);
                for (String sql : new String[]{
                        // d, the left input, is the smaller, so every execution hashes d and streams t.
                        "SELECT d.k, d.w, d.s, t.v FROM d JOIN t ON d.k = t.k",
                        "SELECT d.k, d.w, d.s, t.v, t.s FROM d JOIN t ON d.s = t.s",
                        "SELECT d.k, d.w, t.v FROM d JOIN t ON d.l = t.l AND d.s = t.s",
                        // A post-join filter over both inputs' columns, which the workers run per pair
                        // with copies of their own.
                        "SELECT d.k, d.w, t.v FROM d JOIN t ON d.k = t.k WHERE d.s <> t.s AND d.w % 3 <> t.v % 3",
                        // The cursor closes with frames in flight, and a negative LIMIT counts the rows
                        // first, then reads them again.
                        "SELECT d.k, d.w, t.v FROM d JOIN t ON d.k = t.k LIMIT 7",
                        "SELECT d.k, d.w, t.v FROM d JOIN t ON d.k = t.k LIMIT -7",
                }) {
                    final String expected = ordinary(sql, context);
                    context.setParallelHashJoinEnabled(true);
                    try (RecordCursorFactory factory = db.select(sql, context)) {
                        final AsyncHashJoinRecordCursorFactory join = find(factory);
                        Assert.assertNotNull(join);
                        TestUtils.assertContains(plan(factory, context), "inputSwap: when the left input is smaller");
                        // The owner waits until a worker took a slot of each atom: one that builds in
                        // rounds runs round tasks on the workers, and every query runs probe tasks there.
                        final CountDownLatch roundSlot = minRows == 0 ? new CountDownLatch(1) : null;
                        final CountDownLatch probeSlot = new CountDownLatch(1);
                        join.getBuildRoundAtom().getPerWorkerLocks().setTestAcquireLatch(roundSlot);
                        join.getAtom().getPerWorkerLocks().setTestAcquireLatch(probeSlot);
                        try (RecordCursor cursor = factory.getCursor(context)) {
                            Assert.assertTrue(cursor.hasNext());
                            Assert.assertTrue(join.getAtom().isSwapped());
                            final HashJoinBuildStage stage = join.getAtom().getStage(0);
                            Assert.assertEquals(minRows == 0, stage.isBuiltInRounds());
                            Assert.assertEquals(3_000, stage.getFrozenBuild().getRowCount());
                        }
                        Assert.assertEquals(expected, result(factory, context));
                        if (roundSlot != null) {
                            Assert.assertEquals(0, roundSlot.getCount());
                        }
                        Assert.assertEquals(0, probeSlot.getCount());
                        Assert.assertEquals(0, join.getBuildRoundAtom().getPerWorkerLocks().getAcquiredSlotCount());
                        Assert.assertEquals(0, join.getAtom().getPerWorkerLocks().getAcquiredSlotCount());
                        join.getBuildRoundAtom().getPerWorkerLocks().setTestAcquireLatch(null);
                        join.getAtom().getPerWorkerLocks().setTestAcquireLatch(null);
                    }
                }
            }
        });
    }

    private static long count(RecordCursorFactory factory, SqlExecutionContext context) throws SqlException {
        try (RecordCursor cursor = factory.getCursor(context)) {
            Assert.assertTrue(cursor.hasNext());
            return cursor.getRecord().getLong(0);
        }
    }

    private static void execute(WorkerPoolMode mode, WorkersCode code) throws Exception {
        assertMemoryLeak(() -> executeOnWorkers(mode, WORKER_COUNT, null, configuration, LOG, (db, context) -> {
            db.execute("""
                    CREATE TABLE t AS (
                        SELECT
                            (x % 500)::INT k,
                            x v,
                            (x % 300)::LONG l,
                            ('s' || (x % 400))::SYMBOL s,
                            timestamp_sequence('2024-01-01', 10_000_000) ts
                        FROM long_sequence(20_000)
                    ) TIMESTAMP(ts) PARTITION BY DAY
                    """, context);
            db.execute("""
                    CREATE TABLE d AS (
                        SELECT
                            x w,
                            ('s' || (x % 350))::SYMBOL s,
                            (x % 300)::LONG l,
                            (x % 450)::INT k,
                            timestamp_sequence('2023-12-01', 60_000_000) dts
                        FROM long_sequence(3_000)
                    ) TIMESTAMP(dts) PARTITION BY HOUR
                    """, context);
            // The key columns sit at other positions in the two tables.
            context.changePageFrameSizes(256, 256);
            code.run(db, context);
        }));
    }

    // The rows of the cursor, in order, folded into a hash of their two LONG values, and their count.
    private static long[] readAll(RecordCursorFactory factory, SqlExecutionContext context) throws SqlException {
        long hash = 0;
        long rows = 0;
        try (RecordCursor cursor = factory.getCursor(context)) {
            final Record record = cursor.getRecord();
            while (cursor.hasNext()) {
                hash = hash * 31 + record.getLong(0);
                hash = hash * 31 + record.getLong(1);
                rows++;
            }
        }
        return new long[]{hash, rows};
    }
}
