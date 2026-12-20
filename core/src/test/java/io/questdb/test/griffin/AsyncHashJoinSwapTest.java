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
import io.questdb.cairo.TableReader;
import io.questdb.cairo.lv.LiveViewRefreshJob;
import io.questdb.cairo.sql.AtomicBooleanCircuitBreaker;
import io.questdb.cairo.sql.Function;
import io.questdb.cairo.sql.PageFrameCursor;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.cairo.sql.RecordMetadata;
import io.questdb.cairo.sql.SqlExecutionCircuitBreaker;
import io.questdb.cairo.sql.async.PageFrameReduceTask;
import io.questdb.griffin.HashJoinGroupByKeys;
import io.questdb.griffin.HashJoinKeyLayout;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContextImpl;
import io.questdb.griffin.engine.functions.constants.BooleanConstant;
import io.questdb.griffin.engine.functions.test.TestLatchedCounterFunctionFactory;
import io.questdb.griffin.engine.functions.test.TestThrowingFilterFunctionFactory;
import io.questdb.griffin.engine.functions.test.TestTimestampCounterFactory;
import io.questdb.griffin.engine.join.HashJoinLightRecordCursorFactory;
import io.questdb.griffin.engine.join.JoinRecordMetadata;
import io.questdb.griffin.engine.table.AsyncFilterContext;
import io.questdb.griffin.engine.table.AsyncFilterResources;
import io.questdb.griffin.engine.table.AsyncHashJoinAtom;
import io.questdb.griffin.engine.table.AsyncHashJoinRecordCursorFactory;
import io.questdb.griffin.engine.table.AsyncHashJoinSpec;
import io.questdb.griffin.engine.table.HashJoinBuildStage;
import io.questdb.griffin.engine.table.HashJoinInput;
import io.questdb.griffin.engine.table.HashJoinStageSpec;
import io.questdb.griffin.engine.table.parquet.PartitionDescriptor;
import io.questdb.griffin.engine.table.parquet.PartitionEncoder;
import io.questdb.griffin.plan.logical.BuildSide;
import io.questdb.std.BytecodeAssembler;
import io.questdb.std.IntHashSet;
import io.questdb.std.IntList;
import io.questdb.std.MemoryTag;
import io.questdb.std.Numbers;
import io.questdb.std.ObjList;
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

import java.util.concurrent.atomic.AtomicInteger;

import static io.questdb.cairo.sql.PartitionFrameCursorFactory.ORDER_ASC;
import static io.questdb.cairo.sql.PartitionFrameCursorFactory.ORDER_DESC;
import static io.questdb.test.griffin.ParallelHashJoinTestUtils.*;

/**
 * The runtime input swap of the parallel hash join's first join. The serial hash join hashes its
 * left input and streams its right one when no parent fixed its order and both inputs report a
 * size, the left one the smaller; the rows then come in the right input's order, each with its left
 * matches newest first. The parallel join swaps by the same rule, in every execution, from the sizes
 * that the inputs' record cursors would report, so every query here compares with the ordinary
 * plan, in order, and checks which orientation the execution took. The tables hold duplicate keys
 * on both sides and NULL keys, so that the two orientations order their rows differently.
 */
public class AsyncHashJoinSwapTest extends AbstractCairoTest {
    private static final String INPUT_SWAP = "inputSwap: when the left input is smaller";
    // A WHERE conjunct over o and a, see createRightRowFilterTables(), that reads a and o's join key
    // alone of o, which the serial plan moves into Hash Join Light, rewritten onto a's key, and the
    // parallel join's first stage runs as its right row filter. test_timestamp_counter() counts its
    // calls.
    private static final String RIGHT_ROW_CONDITION = "test_timestamp_counter(a.ts) > o.x::TIMESTAMP";

    @Override
    @Before
    public void setUp() {
        // A negative LIMIT that can read the tail of the first table alone keeps the serial join. These
        // tests run negative LIMITs over the parallel join, as a bind variable's does, so rule that out.
        setProperty(PropertyKey.CAIRO_SQL_MAX_NEGATIVE_LIMIT, 0);
        super.setUp();
        // read_parquet() reads files under the input root.
        inputRoot = root;
        sqlExecutionContext.setParallelHashJoinEnabled(true);
        // The tests aggregate over the operator, which a GROUP BY that the fused hash join GROUP BY takes
        // would replace.
        sqlExecutionContext.setParallelHashJoinGroupByEnabled(false);
    }

    @After
    public void restorePageFrameSizes() {
        sqlExecutionContext.restoreToDefaultPageFrameSizes();
    }

    @Test
    public void testBackwardLeftScanWithUndeterminedOrder() throws Exception {
        assertMemoryLeak(() -> {
            // l's keys alternate, so a frame of three rows holds a key twice, in an order that the
            // build's row direction decides.
            createTables(9, 30, 2);
            // ORDER BY the left input's timestamp descending runs it backward and fixes the input the
            // join hashes, so no SQL streams a backward left input whose order is still open. The test
            // plans the join itself, over a left input that scans l backward. Swapped, it hashes l in
            // that order, which chains each key's rows from the oldest, as the ordinary join that
            // hashes the sorted sub-query does; l's timestamps are unique, so the sort yields the
            // backward scan's order.
            final String expectedSwapped = rows(ordinary(
                    "SELECT l.k, l.v, l.s, l.str, l.vc, l.ts, r.w, r.rvc, r.k, r.s, r.rts FROM r JOIN (SELECT * FROM l ORDER BY ts DESC) l ON r.k = l.k",
                    sqlExecutionContext
            ));
            // A join that never swaps streams l backward, as the ordinary join under an ORDER BY of
            // l's timestamp does.
            final String expectedStreamed = rows(ordinary(
                    "SELECT * FROM (SELECT * FROM l ORDER BY ts DESC) l JOIN r ON l.k = r.k ORDER BY l.ts DESC",
                    sqlExecutionContext
            ));
            Assert.assertNotEquals(expectedSwapped, expectedStreamed);
            sqlExecutionContext.changePageFrameSizes(3, 3);
            setProperty(PropertyKey.CAIRO_SQL_PARALLEL_HASH_JOIN_GROUPBY_BUILD_ROWS_PER_PARTITION, 1);
            for (long minRows : new long[]{Long.MAX_VALUE, 0}) {
                setProperty(PropertyKey.CAIRO_SQL_PARALLEL_HASH_JOIN_GROUPBY_BUILD_PARALLEL_MIN_ROWS, minRows);
                for (boolean hasPostFilter : new boolean[]{false, true}) {
                    try (
                            RecordCursorFactory left = select("SELECT * FROM l ORDER BY ts DESC");
                            RecordCursorFactory right = select("SELECT * FROM r");
                            AsyncHashJoinRecordCursorFactory factory = newSwapCandidate(left, right, hasPostFilter ? BooleanConstant.TRUE : null)
                    ) {
                        final String plan = plan(factory, sqlExecutionContext);
                        TestUtils.assertContains(plan, "Frame backward scan on: l");
                        TestUtils.assertContains(plan, INPUT_SWAP);
                        Assert.assertEquals(expectedSwapped, rows(result(factory, sqlExecutionContext)));
                        final HashJoinBuildStage stage = factory.getAtom().getStage(0);
                        try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                            Assert.assertTrue(cursor.hasNext());
                            Assert.assertTrue(factory.getAtom().isSwapped());
                            Assert.assertSame(stage, factory.getAtom().getStage(0));
                            Assert.assertEquals(minRows == 0, stage.isBuiltInRounds());
                            Assert.assertEquals(minRows == 0, stage.getPartitionCount() > 1);
                        }
                        // A parent's questions about the join's order have the answers its planner
                        // gave it, and leave the input it hashes to the planner: the next execution
                        // swaps again.
                        Assert.assertEquals(left.getBaseFactory().followedOrderByAdvice(), factory.followedOrderByAdvice());
                        Assert.assertEquals(RecordCursorFactory.SCAN_DIRECTION_BACKWARD, factory.getScanDirection());
                        TestUtils.assertContains(plan(factory, sqlExecutionContext), INPUT_SWAP);
                        Assert.assertEquals(expectedSwapped, rows(result(factory, sqlExecutionContext)));
                    }
                    try (
                            RecordCursorFactory left = select("SELECT * FROM l ORDER BY ts DESC");
                            RecordCursorFactory right = select("SELECT * FROM r");
                            AsyncHashJoinRecordCursorFactory factory = newInnerJoin(left, right, hasPostFilter ? BooleanConstant.TRUE : null,
                                    false, left.getBaseFactory().getScanDirection())
                    ) {
                        Assert.assertFalse(plan(factory, sqlExecutionContext).contains(INPUT_SWAP));
                        Assert.assertEquals(expectedStreamed, rows(result(factory, sqlExecutionContext)));
                        Assert.assertFalse(factory.getAtom().isSwapped());
                    }
                }
            }
        });
    }

    @Test
    public void testCachedFactoryFlipsOrientation() throws Exception {
        assertMemoryLeak(() -> {
            createTables(5, 12, 3);
            final String sql = "SELECT * FROM l JOIN r ON l.k = r.k";
            try (RecordCursorFactory factory = select(sql)) {
                final AsyncHashJoinRecordCursorFactory join = find(factory);
                Assert.assertNotNull(join);
                // Each execution compares the sizes of the scans it opens.
                assertExecution(factory, join, sql, true);
                execute("INSERT INTO l SELECT (x % 3)::INT, 100 + x, ('s' || (x % 3))::SYMBOL, 'str' || x, 'vc' || x, timestamp_sequence('2024-01-01T01', 60_000_000) FROM long_sequence(10)");
                assertExecution(factory, join, sql, false);
                execute("INSERT INTO r SELECT 200 + x, 'rv' || x, (x % 4)::INT, ('s' || (x % 4))::SYMBOL, timestamp_sequence('2024-01-01T02', 60_000_000) FROM long_sequence(10)");
                assertExecution(factory, join, sql, true);
                // An empty left table holds no more rows than the right one, so the rule over the
                // tables' row counts hashes the left input, as the serial join does.
                execute("TRUNCATE TABLE l");
                assertExecution(factory, join, sql, true);
                assertFactory(factory).withContext(sqlExecutionContext).noRandomAccess().returns("k\tv\ts\tstr\tvc\tts\tw\trvc\tk1\ts1\trts\n");
            }
        });
    }

    @Test
    public void testCachedFactoryRebindsRightRowFilter() throws Exception {
        setProperty(PropertyKey.DEV_MODE_ENABLED, "true");
        assertMemoryLeak(() -> {
            createRightRowFilterTables();
            final String sql = "SELECT o.id, a.id FROM o JOIN a ON o.x = a.x WHERE " + RIGHT_ROW_CONDITION;
            final String countSql = "SELECT count(*) FROM o JOIN a ON o.x = a.x WHERE " + RIGHT_ROW_CONDITION;
            try (
                    RecordCursorFactory factory = select(sql);
                    RecordCursorFactory countFactory = select(countSql)
            ) {
                // Each execution runs the form of the WHERE conjunct that its orientation needs: the
                // copy on a's key once per row of a that it streams, and the conjunct as written per
                // pair once it streams o.
                assertCachedExecution(factory, sql, true, 3);
                assertCount(countFactory, countSql, 6, true, 3, 1);
                // o grows past a, so the join streams o, in o's order, and runs the conjunct per pair:
                // o rows 1 to 3 meet a10 and a11, o row 4 meets a12, and the new rows meet none.
                execute("INSERT INTO o VALUES (5, 9), (6, 9), (7, 9)");
                assertCachedExecution(factory, sql, false, 7);
                assertCount(countFactory, countSql, 6, false, 7, 0);
                execute("TRUNCATE TABLE o");
                execute("INSERT INTO o VALUES (1, 1), (2, 1), (3, 1), (4, 2)");
                assertCachedExecution(factory, sql, true, 3);
                // The swapped stage indexes its chain lengths once per count.
                assertCount(countFactory, countSql, 6, true, 3, 2);
                // An empty a reports no size to swap by, and an INNER join over an empty build
                // returns no row and runs no condition.
                execute("TRUNCATE TABLE a");
                assertCachedExecution(factory, sql, false, 0);
                assertFactory(factory).withContext(sqlExecutionContext).noRandomAccess().returns("id\tid1\n");
                assertCount(countFactory, countSql, 0, false, 0, 0);
                execute("DROP TABLE a");
                for (RecordCursorFactory dropped : new RecordCursorFactory[]{factory, countFactory}) {
                    try (RecordCursor ignore = dropped.getCursor(sqlExecutionContext)) {
                        Assert.fail("expected the scan of a to fail");
                    } catch (CairoException | SqlException e) {
                        TestUtils.assertContains(e.getMessage(), "table does not exist [table=a]");
                    }
                    Assert.assertEquals(0, engine.getBusyReaderCount());
                }
            }
        });
    }

    @Test
    public void testCancellationAndMemoryLimitInSwappedBuild() throws Exception {
        assertMemoryLeak(() -> {
            createTables(5, 12, 3);
            final String sql = "SELECT * FROM l JOIN r ON l.k = r.k";
            final String expected = ordinary(sql, sqlExecutionContext);
            final SqlExecutionCircuitBreaker previous = sqlExecutionContext.getCircuitBreaker();
            final AtomicBooleanCircuitBreaker breaker = new AtomicBooleanCircuitBreaker(engine, 0);
            try (RecordCursorFactory factory = select(sql)) {
                final AsyncHashJoinRecordCursorFactory join = find(factory);
                Assert.assertNotNull(join);
                // A limit of four bytes admits the open cursor and fails the build of the left input.
                setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 4L);
                try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                    Assert.assertTrue(join.getAtom().isSwapped());
                    cursor.hasNext();
                    Assert.fail("expected the build to breach the memory limit");
                } catch (CairoException e) {
                    Assert.assertTrue(e.isOutOfMemory());
                    TestUtils.assertContains(e.getFlyweightMessage(), "query memory limit exceeded");
                }
                setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 0L);
                Assert.assertEquals(expected, result(factory, sqlExecutionContext));
                // Cancelled before the build of the left input.
                ((SqlExecutionContextImpl) sqlExecutionContext).with(breaker);
                try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                    Assert.assertTrue(join.getAtom().isSwapped());
                    breaker.cancel();
                    cursor.hasNext();
                    Assert.fail("expected cancellation");
                } catch (CairoException e) {
                    Assert.assertTrue(e.isCancellation());
                }
                breaker.reset();
                Assert.assertEquals(expected, result(factory, sqlExecutionContext));
            } finally {
                ((SqlExecutionContextImpl) sqlExecutionContext).with(previous);
            }
            // Either input of a swapped join fails to open once its table is gone, and the scan that
            // opened first closes with the cursor.
            for (String table : new String[]{"r", "l"}) {
                try (RecordCursorFactory factory = select(sql)) {
                    execute("DROP TABLE " + table);
                    try (RecordCursor ignore = factory.getCursor(sqlExecutionContext)) {
                        Assert.fail("expected the scan of " + table + " to fail");
                    } catch (CairoException | SqlException e) {
                        TestUtils.assertContains(e.getMessage(), table);
                    }
                    Assert.assertEquals(0, engine.getBusyReaderCount());
                }
                execute("DROP TABLE IF EXISTS l");
                execute("DROP TABLE IF EXISTS r");
                createTables(5, 12, 3);
                assertExecution(sql, true);
            }
        });
    }

    @Test
    public void testFilteredIntervalAndPushdownInputsSwapByTableRowCounts() throws Exception {
        assertMemoryLeak(() -> {
            // l spans three hourly partitions, and r too.
            createTables(13, 30, 3);
            sqlExecutionContext.changePageFrameSizes(2, 3);
            // A filter's cursor and an interval scan's report no size, but the table of a filtered or
            // interval input bounds its rows: l's 13 rows never exceed r's 30, so the join hashes l
            // under a filter or an interval of l, as the ordinary plan does. Under one of r, neither
            // table proves its input the smaller, and the join hashes r, whose size its cursor does
            // not report.
            final Object[][] cases = {
                    {"SELECT * FROM l JOIN r ON l.k = r.k WHERE l.v > 0", true},
                    {"SELECT * FROM l JOIN (SELECT * FROM r WHERE w > 0) r ON l.k = r.k", false},
                    {"SELECT * FROM l JOIN r ON l.k = r.k WHERE l.ts IN '2024-01-01'", true},
                    {"SELECT * FROM l JOIN (SELECT * FROM r WHERE rts IN '2023-12-31') r ON l.k = r.k", false},
            };
            for (Object[] c : cases) {
                assertExecution((String) c[0], (boolean) c[1]);
            }
            // A scan of Parquet partitions that prunes row groups by the filter's conditions reports no
            // size either, and the filter's cursor none in any case.
            execute("ALTER TABLE l CONVERT PARTITION TO PARQUET WHERE ts < '2024-01-01T02'");
            execute("ALTER TABLE r CONVERT PARTITION TO PARQUET WHERE rts < '2023-12-31T02'");
            for (int i = 0; i < 2; i++) {
                assertExecution((String) cases[i][0], (boolean) cases[i][1]);
            }
            // Over unfiltered Parquet partitions, the join swaps as over native ones.
            TestUtils.assertContains(assertExecution("SELECT * FROM l JOIN r ON l.k = r.k", true), INPUT_SWAP);
        });
    }

    @Test
    public void testInputSizes() throws Exception {
        assertMemoryLeak(() -> {
            // The left input smaller, larger, as large, empty, and the right input empty; with
            // duplicate left keys, which chain in the swapped build, and unique ones, whose build
            // positions the payload on the lookup itself.
            final int[][] shapes = {
                    // left rows, right rows, left key modulus, swapped
                    {5, 30, 3, 1},
                    {6, 30, 1_000, 1},
                    {30, 5, 3, 0},
                    {12, 12, 3, 0},
                    // An empty left table holds no more rows than the right one, as the rule over the
                    // tables' row counts finds.
                    {0, 12, 3, 1},
                    {12, 0, 3, 0},
            };
            for (int[] shape : shapes) {
                createTables(shape[0], shape[1], shape[2]);
                for (int frameRows : new int[]{2, 1_000_000}) {
                    sqlExecutionContext.changePageFrameSizes(frameRows, frameRows);
                    for (String sql : new String[]{
                            "SELECT * FROM l JOIN r ON l.k = r.k",
                            // Projections that reorder, drop and repeat the inputs' columns.
                            "SELECT l.vc, r.rvc, l.v, r.w, l.s, r.s, l.k FROM (SELECT ts, vc, k, s, v, v v2 FROM l) l JOIN (SELECT rvc, s, k, w FROM r) r ON l.k = r.k",
                            // The keys stage through key sinks, as composite keys do.
                            "SELECT * FROM l JOIN r ON l.k = r.k AND l.s = r.s",
                            "SELECT * FROM l JOIN r ON l.v = r.w",
                            // A LIMIT closes the cursor with frames in flight, and a negative LIMIT
                            // counts the rows, then reads them again from the top.
                            "SELECT * FROM l JOIN r ON l.k = r.k LIMIT 4",
                            "SELECT * FROM l JOIN r ON l.k = r.k LIMIT -4",
                    }) {
                        TestUtils.assertContains(assertExecution(sql, shape[3] == 1), INPUT_SWAP);
                    }
                }
                sqlExecutionContext.restoreToDefaultPageFrameSizes();
                if (shape[3] == 1 && shape[0] > 0) {
                    // The rows come in another order than when the left input streams, which the left
                    // input does when it offers no random access.
                    Assert.assertNotEquals(
                            ordinary("SELECT * FROM l JOIN r ON l.k = r.k", sqlExecutionContext),
                            ordinary("SELECT * FROM '*!*l' l JOIN r ON l.k = r.k", sqlExecutionContext)
                    );
                    Assert.assertFalse(assertExecution("SELECT * FROM '*!*l' l JOIN r ON l.k = r.k", false).contains(INPUT_SWAP));
                }
                execute("DROP TABLE l");
                execute("DROP TABLE r");
            }
        });
    }

    @Test
    public void testHandPlannedJoins() throws Exception {
        assertMemoryLeak(() -> {
            createTables(5, 30, 3);
            final String swapped = rows(ordinary("SELECT * FROM l JOIN r ON l.k = r.k", sqlExecutionContext));
            final String streamed = rows(ordinary("SELECT * FROM '*!*l' l JOIN r ON l.k = r.k", sqlExecutionContext));
            Assert.assertNotEquals(swapped, streamed);
            try (
                    RecordCursorFactory left = select("SELECT * FROM l");
                    RecordCursorFactory right = select("SELECT * FROM r");
                    AsyncHashJoinRecordCursorFactory factory = newInnerJoin(left, right, null, false, RecordCursorFactory.SCAN_DIRECTION_FORWARD)
            ) {
                // A join without the keys of the swapped orientation never swaps, although l is the
                // smaller.
                Assert.assertFalse(plan(factory, sqlExecutionContext).contains(INPUT_SWAP));
                Assert.assertEquals(streamed, rows(result(factory, sqlExecutionContext)));
                Assert.assertFalse(factory.getAtom().isSwapped());
            }
            try (
                    RecordCursorFactory left = select("SELECT * FROM l");
                    RecordCursorFactory right = select("SELECT * FROM r");
                    AsyncHashJoinRecordCursorFactory factory = newInnerJoin(left, right, null, true, RecordCursorFactory.SCAN_DIRECTION_OTHER)
            ) {
                // A left input that reports no scan direction leaves the order open when a parent
                // asks, as it leaves the serial join's.
                Assert.assertEquals(RecordCursorFactory.SCAN_DIRECTION_OTHER, factory.getScanDirection());
                TestUtils.assertContains(plan(factory, sqlExecutionContext), INPUT_SWAP);
                Assert.assertEquals(swapped, rows(result(factory, sqlExecutionContext)));
                Assert.assertTrue(factory.getAtom().isSwapped());
            }
        });
    }

    @Test
    public void testKeysThatDoNotCompileKeepOrdinaryPlan() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE lb AS (SELECT x::INT k, rnd_bin(1, 4, 1) b, ARRAY[x::DOUBLE] a, timestamp_sequence('2024-01-01', 600_000_000) ts FROM long_sequence(5)) TIMESTAMP(ts) PARTITION BY HOUR");
            execute("CREATE TABLE rb AS (SELECT rnd_bin(1, 4, 1) b, ARRAY[x::DOUBLE] a, (x % 4)::INT k FROM long_sequence(12))");
            // An INNER join that may swap its inputs, over keys that the operator does not stage.
            assertOrdinaryPlan("SELECT lb.k, rb.k FROM lb JOIN rb ON lb.b = rb.b", sqlExecutionContext);
            assertOrdinaryPlan("SELECT lb.k, rb.k FROM lb JOIN rb ON lb.k = rb.k AND lb.a = rb.a", sqlExecutionContext);
            TestUtils.assertContains(assertExecution("SELECT lb.k, rb.k FROM lb JOIN rb ON lb.k = rb.k", true), INPUT_SWAP);
        });
    }

    @Test
    public void testMovedWhereKeepsBackwardLeftOrder() throws Exception {
        assertMemoryLeak(() -> {
            createTables(9, 30, 2);
            // The serial plan moves l.k <= r.w, which reads l's join key alone of l, into Hash Join
            // Light, and so does the parallel join, whose first stage runs the conjunct, over a left
            // input that scans l backward. No consumer reads the join's order, so both plans may swap.
            final String moved = "SELECT * FROM (SELECT * FROM l ORDER BY ts DESC) l JOIN r ON r.k = l.k WHERE l.k::DOUBLE <= r.w";
            final String movedPlan = assertParallelHashJoin(moved, sqlExecutionContext);
            TestUtils.assertContains(movedPlan, "rightRowFilter: r.w>=r.k::double");
            TestUtils.assertContains(movedPlan, "Frame backward scan on: l");
            Assert.assertFalse(movedPlan, movedPlan.contains("postJoinFilter"));
            TestUtils.assertContains(movedPlan, INPUT_SWAP);
            // An ORDER BY of l's timestamp reads the join's order, so both plans stream l backward,
            // never swap, and sort nothing; the serial join still runs the conjunct per row of r.
            final String ordered = moved + " ORDER BY l.ts DESC";
            final String orderedPlan = assertParallelHashJoin(ordered, sqlExecutionContext);
            // A join that never swaps runs the conjunct over each pair.
            TestUtils.assertContains(orderedPlan, "postJoinFilter: r.w>=r.k::double");
            TestUtils.assertContains(orderedPlan, "Frame backward scan on: l");
            Assert.assertFalse(orderedPlan, orderedPlan.contains(INPUT_SWAP));
            Assert.assertFalse(orderedPlan, orderedPlan.contains("Sort"));
            // A conjunct that stays runs in a filter over the serial join and in the parallel join's
            // post-join filter.
            final String kept = moved + " AND l.v + r.w > 0";
            final String keptPlan = assertParallelHashJoin(kept, sqlExecutionContext);
            TestUtils.assertContains(keptPlan, "rightRowFilter: r.w>=r.k::double");
            TestUtils.assertContains(keptPlan, "postJoinFilter: 0<l.v+r.w");
            TestUtils.assertContains(keptPlan, INPUT_SWAP);
        });
    }

    @Test
    public void testOrderDeterminedByAsOfJoin() throws Exception {
        assertMemoryLeak(() -> {
            createTables(5, 30, 3);
            execute("CREATE TABLE q AS (SELECT ('s' || (x % 3))::SYMBOL s, x qv, timestamp_sequence('2024-01-01', 450_000_000) qts FROM long_sequence(20)) TIMESTAMP(qts) PARTITION BY DAY");
            TestUtils.assertContains(assertExecution("SELECT l.ts, l.s, l.v, r.w FROM l JOIN r ON l.k = r.k", true), INPUT_SWAP);
            // The ASOF join asks its master for its scan direction, which fixes the INNER join's
            // order, so no execution swaps the INNER join's inputs, although l is the smaller: the
            // plan, which prints once every parent asked, names no swap, and the rows come in l's
            // order, as the ordinary plan's.
            for (String sql : new String[]{
                    "SELECT l.ts, l.v, r.w, q.qv FROM l JOIN r ON l.k = r.k ASOF JOIN q ON (s)",
                    "SELECT j.ts, j.v, j.w, q.qv FROM (SELECT l.ts, l.s, l.v, r.w FROM l JOIN r ON l.k = r.k) j ASOF JOIN q ON (s)",
            }) {
                final String plan = assertParallelHashJoin(sql, sqlExecutionContext);
                TestUtils.assertContains(plan, "AsOf Join");
                Assert.assertFalse(plan, plan.contains(INPUT_SWAP));
            }
        });
    }

    @Test
    public void testOrderDeterminedByOrderBy() throws Exception {
        assertMemoryLeak(() -> {
            createTables(5, 30, 3);
            // ORDER BY the left input's timestamp alone reads the join's order, ascending or
            // descending, so the plan fixes the input the join hashes: the join streams l and sorts
            // nothing.
            for (String sql : new String[]{
                    "SELECT * FROM l JOIN r ON l.k = r.k ORDER BY l.ts",
                    "SELECT * FROM l JOIN r ON l.k = r.k ORDER BY l.ts DESC",
            }) {
                final String plan = assertExecution(sql, false);
                Assert.assertFalse(plan, plan.contains(INPUT_SWAP));
                Assert.assertFalse(plan, plan.contains("Sort"));
            }
            // ORDER BY another column, or by more columns, sorts the join's rows, whose order the join
            // keeps open, so the join swaps.
            TestUtils.assertContains(assertExecution("SELECT * FROM l JOIN r ON l.k = r.k ORDER BY l.ts, r.w", true), INPUT_SWAP);
            TestUtils.assertContains(assertExecution("SELECT * FROM l JOIN r ON l.k = r.k ORDER BY r.w, l.v", true), INPUT_SWAP);
            // A parent's questions, asked of the join itself, have the answers the plan derived for a
            // join that may swap, and leave the swap to the plan.
            try (RecordCursorFactory factory = select("SELECT * FROM l JOIN r ON l.k = r.k")) {
                final AsyncHashJoinRecordCursorFactory join = find(factory);
                Assert.assertNotNull(join);
                Assert.assertFalse(join.followedOrderByAdvice());
                Assert.assertEquals(RecordCursorFactory.SCAN_DIRECTION_OTHER, join.getScanDirection());
                TestUtils.assertContains(plan(factory, sqlExecutionContext), INPUT_SWAP);
                assertExecution(factory, join, "SELECT * FROM l JOIN r ON l.k = r.k", true);
            }
        });
    }

    @Test
    public void testOtherFramedInputs() throws Exception {
        assertMemoryLeak(() -> {
            createTables(5, 30, 3);
            // Page frame inputs other than table scans, read_parquet(), a live view and a scan under
            // a gate, take the operator, which picks the input it hashes as the ordinary plan does,
            // and returns its rows in its order.
            sqlExecutionContext.setParallelReadParquetEnabled(true);
            writeParquet("r", "r.parquet");
            writeParquet("l", "l.parquet");
            execute("CREATE TABLE flag AS (SELECT true b FROM long_sequence(1))");
            execute("CREATE TABLE ix (s SYMBOL INDEX, k INT, w LONG, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY HOUR");
            execute("INSERT INTO ix SELECT ('s' || (x % 3))::SYMBOL, (x % 4)::INT, x, timestamp_sequence('2024-01-01', 60_000_000) FROM long_sequence(30)");
            execute("CREATE TABLE base (ts TIMESTAMP, sym SYMBOL, k INT, y DOUBLE) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("CREATE LIVE VIEW lv FLUSH EVERY 100ms START FROM BEGINNING AS SELECT ts, sym, k, y, sum(y) OVER (PARTITION BY sym ORDER BY ts ROWS BETWEEN 10 PRECEDING AND CURRENT ROW) sy FROM base");
            try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                execute("INSERT INTO base SELECT timestamp_sequence('2024-01-01', 30_000_000), ('s' || (x % 2))::SYMBOL, (x % 4)::INT, x::DOUBLE FROM long_sequence(40)");
                drainWalQueue();
                //noinspection StatementWithEmptyBody
                for (int i = 0; i < 64 && job.run(); i++) {
                }
                drainWalQueue();
            }
            for (String sql : new String[]{
                    // read_parquet()
                    "SELECT * FROM l JOIN read_parquet('r.parquet') p ON l.k = p.k",
                    "SELECT * FROM read_parquet('l.parquet') p JOIN r ON p.k = r.k",
                    // a live view
                    "SELECT * FROM l JOIN lv ON l.k = lv.k",
                    "SELECT * FROM lv JOIN r ON lv.k = r.k",
                    // a filter whose value is a runtime constant, which gates its scan
                    "SELECT * FROM l JOIN (SELECT * FROM r WHERE (SELECT b FROM flag LIMIT 1)) r ON l.k = r.k",
                    "SELECT * FROM (SELECT * FROM l WHERE (SELECT b FROM flag LIMIT 1)) l JOIN r ON l.k = r.k",
            }) {
                TestUtils.assertContains(assertParallelHashJoin(sql, sqlExecutionContext), INPUT_SWAP);
            }
            // A live view's dictionary may hold a text under two keys, so no SYMBOL key translates
            // into it, and a single-symbol lookup on an indexed column reads no page frames: both
            // keep the ordinary plan.
            assertOrdinaryPlan("SELECT * FROM l LEFT JOIN lv ON l.s = lv.sym", sqlExecutionContext);
            assertOrdinaryPlan("SELECT * FROM l JOIN (SELECT * FROM ix WHERE s = 's1') i ON l.k = i.k", sqlExecutionContext);
            withOrdinaryPlan(sqlExecutionContext, () -> assertQuery("SELECT * FROM l JOIN (SELECT * FROM r WHERE (SELECT b FROM flag LIMIT 1)) r ON l.k = r.k").noLeakCheck().assertsPlanContaining("Filter filter: "));
            withOrdinaryPlan(sqlExecutionContext, () -> assertQuery("SELECT * FROM l JOIN (SELECT * FROM ix WHERE s = 's1') i ON l.k = i.k").noLeakCheck().assertsPlanContaining("DeferredSingleSymbolFilterPageFrame"));
            // Over such an input, a LEFT join, which never swaps, takes the operator too, and so does an
            // INNER one whose other input scans an interval.
            for (String sql : new String[]{
                    "SELECT * FROM l LEFT JOIN read_parquet('r.parquet') p ON l.k = p.k",
                    "SELECT * FROM lv LEFT JOIN r ON lv.k = r.k",
                    "SELECT * FROM l LEFT JOIN (SELECT * FROM r WHERE (SELECT b FROM flag LIMIT 1)) r ON l.k = r.k",
            }) {
                Assert.assertFalse(assertParallelHashJoin(sql, sqlExecutionContext).contains(INPUT_SWAP));
            }
            assertParallelHashJoin("SELECT * FROM l JOIN read_parquet('r.parquet') p ON l.k = p.k WHERE l.ts IN '2024-01-01'", sqlExecutionContext);
            assertParallelHashJoin("SELECT * FROM l JOIN (SELECT * FROM r WHERE (SELECT b FROM flag LIMIT 1)) r ON l.k = r.k WHERE l.ts IN '2024-01-01'", sqlExecutionContext);
        });
    }

    @Test
    public void testPartitionedBuildOfLeftInput() throws Exception {
        assertMemoryLeak(() -> {
            createTables(40, 120, 7);
            sqlExecutionContext.changePageFrameSizes(4, 5);
            setProperty(PropertyKey.CAIRO_SQL_PARALLEL_HASH_JOIN_GROUPBY_BUILD_ROWS_PER_PARTITION, 2);
            // The payload copy reads the swapped build's payload, the left input's columns, from a
            // copy, whenever its columns allow one.
            setProperty(PropertyKey.CAIRO_SQL_PARALLEL_HASH_JOIN_GROUPBY_PAYLOAD_COPY_MIN_PROBE_RATIO, "0");
            setProperty(PropertyKey.CAIRO_SQL_PARALLEL_HASH_JOIN_GROUPBY_PAYLOAD_COPY_PARALLEL_MIN_PROBE_RATIO, "0");
            for (long minRows : new long[]{0, Long.MAX_VALUE}) {
                setProperty(PropertyKey.CAIRO_SQL_PARALLEL_HASH_JOIN_GROUPBY_BUILD_PARALLEL_MIN_ROWS, minRows);
                for (String sql : new String[]{
                        "SELECT * FROM l JOIN r ON l.k = r.k",
                        "SELECT l.k, l.v, l.s, r.w, r.s FROM l JOIN r ON l.s = r.s",
                        "SELECT l.k, l.v, l.ts, r.w FROM l JOIN r ON l.k = r.k AND l.s = r.s",
                }) {
                    assertExecution(sql, true);
                    try (RecordCursorFactory factory = select(sql)) {
                        final AsyncHashJoinRecordCursorFactory join = find(factory);
                        Assert.assertNotNull(join);
                        try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                            Assert.assertTrue(cursor.hasNext());
                            final HashJoinBuildStage stage = join.getAtom().getStage(0);
                            Assert.assertTrue(join.getAtom().isSwapped());
                            Assert.assertEquals(minRows == 0, stage.isBuiltInRounds());
                            Assert.assertEquals(minRows == 0, stage.getPartitionCount() > 1);
                            // The left input's 40 rows are the build's.
                            Assert.assertEquals(40, stage.getFrozenBuild().getRowCount());
                            // A payload of fixed-size columns copies; one with a STRING or VARCHAR
                            // column does not.
                            Assert.assertEquals(!sql.startsWith("SELECT *"), stage.isPayloadCopied());
                        }
                    }
                }
            }
        });
    }

    @Test
    public void testPlan() throws Exception {
        assertMemoryLeak(() -> {
            createTables(5, 30, 3);
            // The plan shows the inputs in the query's roles, and the first join the rule it swaps by.
            assertQuery("SELECT l.k, l.v, r.w FROM l JOIN r ON l.k = r.k")
                    .assertsPlan("""
                            SelectedRecord
                                Async Hash Join workers: 1
                                  stages: 1
                                    Probe
                                        PageFrame
                                            Row forward scan
                                            Frame forward scan on: l
                                    Build
                                      joinType: inner
                                      condition: r.k=l.k
                                      inputSwap: when the left input is smaller
                                      buildPayload: copied when the probe is large enough
                                        PageFrame
                                            Row forward scan
                                            Frame forward scan on: r
                            """);
            // A LEFT join, and a left input without random access, never swap.
            Assert.assertFalse(assertExecution("SELECT * FROM l LEFT JOIN r ON l.k = r.k", false).contains("inputSwap"));
            Assert.assertFalse(assertExecution("SELECT * FROM '*!*l' l JOIN r ON l.k = r.k", false).contains("inputSwap"));
        });
    }

    @Test
    public void testPostJoinFilterKeepsSwapPossible() throws Exception {
        assertMemoryLeak(() -> {
            // A post-join filter runs on the workers in either orientation, over the joined rows'
            // SYMBOL columns of both inputs too. A parent that asks whether the order followed its
            // advice gets the serial filter's answer, no, which leaves the order open: the join swaps
            // under ORDER BY a column that is not the timestamp, and under window functions.
            for (int[] shape : new int[][]{{5, 30, 1}, {30, 5, 0}}) {
                createTables(shape[0], shape[1], 3);
                sqlExecutionContext.changePageFrameSizes(2, 3);
                for (String sql : new String[]{
                        "SELECT * FROM l JOIN r ON l.k = r.k WHERE l.v <> r.w ORDER BY r.w, l.v",
                        "SELECT * FROM l JOIN r ON l.k = r.k WHERE l.s <> r.s OR r.s = 's1' ORDER BY r.rvc",
                        "SELECT l.k, l.v, r.w, row_number() OVER (PARTITION BY l.k ORDER BY r.w) rn FROM l JOIN r ON l.k = r.k WHERE l.v <> r.w",
                        "SELECT l.k, l.s, r.s, sum(r.w) OVER (PARTITION BY l.s) sw FROM l JOIN r ON l.k = r.k WHERE l.s <> r.s",
                }) {
                    final String plan = assertExecution(sql, shape[2] == 1);
                    TestUtils.assertContains(plan, "postJoinFilter: ");
                    TestUtils.assertContains(plan, INPUT_SWAP);
                }
                // ORDER BY the left input's timestamp still asks for the scan direction, which fixes
                // the order, as it does in the serial plan.
                Assert.assertFalse(assertExecution("SELECT * FROM l JOIN r ON l.k = r.k WHERE l.v <> r.w ORDER BY l.ts DESC", false).contains(INPUT_SWAP));
                sqlExecutionContext.restoreToDefaultPageFrameSizes();
                execute("DROP TABLE l");
                execute("DROP TABLE r");
            }
        });
    }

    @Test
    public void testRightRowFilterBindVariables() throws Exception {
        setProperty(PropertyKey.DEV_MODE_ENABLED, "true");
        assertMemoryLeak(() -> {
            createRightRowFilterTables();
            final String where = "test_timestamp_counter(a.ts) > (o.x + $1)::TIMESTAMP";
            final String sql = "SELECT o.id, a.id FROM o JOIN a ON o.x = a.x WHERE " + where;
            final String countSql = "SELECT count(*) FROM o JOIN a ON o.x = a.x WHERE " + where;
            bindVariableService.clear();
            bindVariableService.setInt(0, 0);
            // One compiled query serves each value. a.ts > o.x + $1, in microseconds, holds for a10
            // and a11 at 0; for a11 alone at 9, 10 not being above 1 + 9; for a10, a11 and a12 at
            // -20; and for no row at NULL. Each execution checks it once per row of a whose key o
            // holds, a10, a11 and a12.
            final int[] values = {0, 9, -20, Numbers.INT_NULL};
            final String[] expectedRows = {
                    "id\tid1\n1\t10\n1\t11\n2\t10\n2\t11\n3\t10\n3\t11\n",
                    "id\tid1\n1\t11\n2\t11\n3\t11\n",
                    "id\tid1\n1\t10\n1\t11\n2\t10\n2\t11\n3\t10\n3\t11\n4\t12\n",
                    "id\tid1\n",
            };
            final long[] counts = {6, 3, 7, 0};
            try (
                    RecordCursorFactory factory = select(sql);
                    RecordCursorFactory countFactory = select(countSql)
            ) {
                TestUtils.assertContains(plan(factory, sqlExecutionContext), "rightRowFilter: a.x+$0::int::timestamp<test_timestamp_counter");
                for (int i = 0; i < values.length; i++) {
                    bindVariableService.setInt(0, values[i]);
                    final String label = sql + ", $1 = " + values[i];
                    Assert.assertEquals(label, ordinary(sql, sqlExecutionContext), result(factory, sqlExecutionContext));
                    assertSortedRows(sql, expectedRows[i]);
                    assertEvaluations(factory, label, true, 3);
                    assertCount(countFactory, countSql + ", $1 = " + values[i], counts[i], true, 3, i + 1);
                }
            }
        });
    }

    @Test
    public void testRightRowFilterBindVariablesWithoutSwap() throws Exception {
        setProperty(PropertyKey.DEV_MODE_ENABLED, "true");
        assertMemoryLeak(() -> {
            createRightRowFilterTables();
            // Three rows of a key that a lacks make o the larger input, so every execution streams o
            // and runs the conjunct as written over each pair, the form whose bind variable only such
            // an execution initializes: o rows 1 to 3 meet a10 and a11, and o row 4 meets a12, 7 pairs.
            execute("INSERT INTO o VALUES (5, 9), (6, 9), (7, 9)");
            final String where = "test_timestamp_counter(a.ts) > (o.x + $1)::TIMESTAMP";
            final String sql = "SELECT o.id, a.id FROM o JOIN a ON o.x = a.x WHERE " + where;
            final String countSql = "SELECT count(*) FROM o JOIN a ON o.x = a.x WHERE " + where;
            bindVariableService.clear();
            bindVariableService.setInt(0, 0);
            // The new rows of o meet no row of a, so each value keeps the pairs that
            // testRightRowFilterBindVariables() expects: a.ts > o.x + $1, in microseconds, holds for a10
            // and a11 at 0, for a11 alone at 9, for a10, a11 and a12 at -20, and for no pair at NULL.
            final int[] values = {0, 9, -20, Numbers.INT_NULL};
            final String[] expectedRows = {
                    "id\tid1\n1\t10\n1\t11\n2\t10\n2\t11\n3\t10\n3\t11\n",
                    "id\tid1\n1\t11\n2\t11\n3\t11\n",
                    "id\tid1\n1\t10\n1\t11\n2\t10\n2\t11\n3\t10\n3\t11\n4\t12\n",
                    "id\tid1\n",
            };
            final long[] counts = {6, 3, 7, 0};
            try (
                    RecordCursorFactory factory = select(sql);
                    RecordCursorFactory countFactory = select(countSql)
            ) {
                TestUtils.assertContains(plan(factory, sqlExecutionContext), "rightRowFilter: a.x+$0::int::timestamp<test_timestamp_counter");
                for (int i = 0; i < values.length; i++) {
                    bindVariableService.setInt(0, values[i]);
                    final String label = sql + ", $1 = " + values[i];
                    Assert.assertEquals(label, ordinary(sql, sqlExecutionContext), result(factory, sqlExecutionContext));
                    assertSortedRows(sql, expectedRows[i]);
                    // One evaluation per pair, whatever the value.
                    assertEvaluations(factory, label, false, 7);
                    // The count walks the pairs, so the stage never indexes its chain lengths.
                    assertCount(countFactory, countSql + ", $1 = " + values[i], counts[i], false, 7, 0);
                }
            }
        });
    }

    @Test
    public void testRightRowFilterCompileFailures() throws Exception {
        // test_throwing_filter() throws only in dev mode.
        setProperty(PropertyKey.DEV_MODE_ENABLED, "true");
        assertMemoryLeak(() -> {
            createRightRowFilterTables();
            // The moved conjuncts compile in both forms, each with a worker's copy: each construction of
            // test_throwing_filter() in turn fails the compile and releases what the compile
            // constructed before it.
            final String sql = "SELECT o.id, a.id FROM o JOIN a ON o.x = a.x WHERE (test_throwing_filter() OR a.p < o.x::DOUBLE) AND " + RIGHT_ROW_CONDITION;
            final String expected = ordinary(sql, sqlExecutionContext);
            int failures = 0;
            for (int call = 1; ; call++) {
                TestThrowingFilterFunctionFactory.reset(call);
                try (RecordCursorFactory factory = select(sql)) {
                    TestUtils.assertContains(plan(factory, sqlExecutionContext), "rightRowFilter: ");
                    Assert.assertEquals(expected, result(factory, sqlExecutionContext));
                    break;
                } catch (SqlException e) {
                    TestUtils.assertContains(e.getFlyweightMessage(), "test_throwing_filter: configured to throw on call " + call);
                    Assert.assertEquals(call, TestThrowingFilterFunctionFactory.CONSTRUCT_COUNT.get());
                    Assert.assertEquals(call - 1, TestThrowingFilterFunctionFactory.CLOSE_COUNT.get());
                    failures++;
                } finally {
                    TestThrowingFilterFunctionFactory.reset(-1);
                }
            }
            // The rewritten form and its worker's copy, the form as written and its worker's copy.
            Assert.assertEquals(2 + 2 * sqlExecutionContext.getSharedQueryWorkerCount(), failures);
            // A native memory limit just above what the process holds fails the compile at each of its
            // allocations in turn, those of the inputs that the join takes once it compiled its right
            // row filter included; every failure releases what the compile took, as assertMemoryLeak
            // checks, and the first limit that admits the compile plans the join.
            final String plain = "SELECT o.id, a.id FROM o JOIN a ON o.x = a.x WHERE a.p >= o.x::DOUBLE";
            final String expectedPlain = ordinary(plain, sqlExecutionContext);
            int oomFailures = 0;
            for (long extra = 0; ; extra += 64) {
                RecordCursorFactory factory = null;
                try {
                    Unsafe.setRssMemLimit(Unsafe.getRssMemUsed() + extra);
                    factory = select(plain);
                } catch (CairoException e) {
                    Assert.assertTrue(e.getMessage(), e.isOutOfMemory());
                    oomFailures++;
                    continue;
                } finally {
                    Unsafe.setRssMemLimit(0);
                }
                try {
                    TestUtils.assertContains(plan(factory, sqlExecutionContext), "rightRowFilter: a.p>=a.x::double");
                    Assert.assertEquals(expectedPlain, result(factory, sqlExecutionContext));
                } finally {
                    factory.close();
                }
                break;
            }
            Assert.assertTrue(oomFailures > 0);
            // A conjunct that fails to compile fails the query once the conjunct before it moved, at
            // its own position, as the ordinary plan does.
            final String invalid = "SELECT o.id, a.id FROM o JOIN a ON o.x = a.x WHERE a.p >= o.x::DOUBLE AND abs(a.p, o.x) > 0";
            final int position = invalid.indexOf("abs(");
            sqlExecutionContext.setParallelHashJoinEnabled(false);
            assertExceptionNoLeakCheck(invalid, position, "there is no matching function `abs` with the argument types: (INT, INT)");
            sqlExecutionContext.setParallelHashJoinEnabled(true);
            assertExceptionNoLeakCheck(invalid, position, "there is no matching function `abs` with the argument types: (INT, INT)");
            // The tables still serve the join.
            try (RecordCursorFactory factory = select(plain)) {
                Assert.assertEquals(expectedPlain, result(factory, sqlExecutionContext));
            }
        });
    }

    @Test
    public void testRightRowFilterErrors() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE o (id INT, x INT)");
            execute("CREATE TABLE a (id INT, x INT, p INT)");
            execute("INSERT INTO o VALUES (1, 1), (2, 2)");
            execute("INSERT INTO a VALUES (10, 1, 1), (11, 2, 2), (13, 3, 10)");
            // a13's p * 1000 does not fit DECIMAL(4,0), but o lacks its key, 3, so neither plan runs
            // the condition on it: the query returns a10 and a11, each with its one match.
            final String where = "(a.p * 1000)::DECIMAL(4,0) > o.x::DECIMAL(4,0)";
            final String sql = "SELECT o.id, a.id FROM o JOIN a ON o.x = a.x WHERE " + where;
            final String countSql = "SELECT count(*) FROM o JOIN a ON o.x = a.x WHERE " + where;
            TestUtils.assertContains(assertParallelHashJoin(sql, sqlExecutionContext), "rightRowFilter: a.x::DECIMAL(4,0)<a.p*1000::DECIMAL(4,0)");
            assertSortedRows(sql, "id\tid1\n1\t10\n2\t11\n");
            assertSwapped(sql);
            assertParallelHashJoin(countSql, sqlExecutionContext);
            assertQuery(countSql).noLeakCheck().noRandomAccess().expectSize().returns("count\n2\n");
            assertSwapped(countSql);
            // a14 meets o row 1, so both plans run the condition on it, and fail with the cast's error,
            // the rows and the count alike.
            execute("INSERT INTO a VALUES (14, 1, 10)");
            for (String failing : new String[]{sql, countSql}) {
                final String error = error(failing, true, sqlExecutionContext);
                Assert.assertEquals(failing, error(failing, false, sqlExecutionContext), error);
                TestUtils.assertContains(error, "inconvertible value: 10000 [INT -> DECIMAL(4,0)]");
                Assert.assertEquals(0, engine.getBusyReaderCount());
            }
            // The tables still serve the join.
            final String fitting = "SELECT o.id, a.id FROM o JOIN a ON o.x = a.x WHERE (a.p * 100)::DECIMAL(4,0) > o.x::DECIMAL(4,0)";
            TestUtils.assertContains(assertParallelHashJoin(fitting, sqlExecutionContext), "rightRowFilter: ");
            assertSortedRows(fitting, "id\tid1\n1\t10\n1\t14\n2\t11\n");
        });
    }

    @Test
    public void testRightRowFilterFreedOnCompileFailureAndFallback() throws Exception {
        // test_throwing_filter() allocates native memory only in dev mode.
        setProperty(PropertyKey.DEV_MODE_ENABLED, "true");
        assertMemoryLeak(() -> {
            createRightRowFilterTables();
            // test_throwing_filter(), which never throws here, holds 64 native bytes per instance, and the
            // moved conjuncts hold one in each form and in each worker's copy of each form.
            final String sql = "SELECT o.id, a.id FROM o JOIN a ON o.x = a.x WHERE (test_throwing_filter() OR a.p < o.x::DOUBLE) AND a.p >= o.x::DOUBLE";
            final String expected = ordinary(sql, sqlExecutionContext);
            final int instances = 2 + 2 * sqlExecutionContext.getSharedQueryWorkerCount();
            // A native memory limit just above what the process holds fails the compile at each of its
            // allocations in turn, those of the moved conjuncts' instances included. Every failure
            // releases each instance that the compile constructed, and the first limit that admits the
            // compile plans the join.
            int failuresWithInstances = 0;
            try {
                for (long extra = 0; ; extra += 64) {
                    TestThrowingFilterFunctionFactory.reset(-1);
                    RecordCursorFactory factory = null;
                    try {
                        Unsafe.setRssMemLimit(Unsafe.getRssMemUsed() + extra);
                        factory = select(sql);
                    } catch (CairoException e) {
                        Assert.assertTrue(e.getMessage(), e.isOutOfMemory());
                        // The allocation of an instance may fail in its constructor, which leaves nothing
                        // to release: the instances constructed before it are released.
                        final int failedConstructions = isThrownByFilterConstructor(e) ? 1 : 0;
                        Assert.assertEquals(TestThrowingFilterFunctionFactory.CONSTRUCT_COUNT.get() - failedConstructions, TestThrowingFilterFunctionFactory.CLOSE_COUNT.get());
                        if (TestThrowingFilterFunctionFactory.CLOSE_COUNT.get() > 0) {
                            failuresWithInstances++;
                        }
                        continue;
                    } finally {
                        Unsafe.setRssMemLimit(0);
                    }
                    try {
                        Assert.assertEquals(instances, TestThrowingFilterFunctionFactory.CONSTRUCT_COUNT.get());
                        TestUtils.assertContains(plan(factory, sqlExecutionContext), "rightRowFilter: ");
                        Assert.assertEquals(expected, result(factory, sqlExecutionContext));
                    } finally {
                        factory.close();
                    }
                    Assert.assertEquals(instances, TestThrowingFilterFunctionFactory.CLOSE_COUNT.get());
                    break;
                }
                Assert.assertTrue(failuresWithInstances > 0);
                // A moved conjunct that the workers cannot run, a cast to SYMBOL, keeps the ordinary
                // plan, which the generator decides before it compiles any form of the moved
                // conjuncts. Every pair passes both conjuncts.
                final String symbol = "SELECT o.id, a.id FROM o JOIN a ON o.x = a.x"
                        + " WHERE (test_throwing_filter() OR a.p < o.x::DOUBLE) AND a.p::SYMBOL = (a.p + o.x - o.x)::SYMBOL";
                assertOrdinaryPlan(symbol, sqlExecutionContext);
                withOrdinaryPlan(sqlExecutionContext, () -> assertQuery(symbol).noLeakCheck().assertsPlanContaining("Hash Join Light"));
                assertSortedRows(symbol, "id\tid1\n1\t10\n1\t11\n2\t10\n2\t11\n3\t10\n3\t11\n4\t12\n");
                final int ordinaryInstances;
                final int ordinaryClosed;
                TestThrowingFilterFunctionFactory.reset(-1);
                sqlExecutionContext.setParallelHashJoinEnabled(false);
                try (RecordCursorFactory ignore = select(symbol)) {
                    ordinaryInstances = TestThrowingFilterFunctionFactory.CONSTRUCT_COUNT.get();
                    ordinaryClosed = TestThrowingFilterFunctionFactory.CLOSE_COUNT.get();
                } finally {
                    sqlExecutionContext.setParallelHashJoinEnabled(true);
                }
                TestThrowingFilterFunctionFactory.reset(-1);
                try (RecordCursorFactory ignore = select(symbol)) {
                    Assert.assertEquals(ordinaryInstances, TestThrowingFilterFunctionFactory.CONSTRUCT_COUNT.get());
                    Assert.assertEquals(ordinaryClosed, TestThrowingFilterFunctionFactory.CLOSE_COUNT.get());
                }
                Assert.assertEquals(TestThrowingFilterFunctionFactory.CONSTRUCT_COUNT.get(), TestThrowingFilterFunctionFactory.CLOSE_COUNT.get());
            } finally {
                TestThrowingFilterFunctionFactory.reset(-1);
            }
        });
    }

    @Test
    public void testRightRowFilterInMaterializedView() throws Exception {
        setProperty(PropertyKey.CAIRO_SQL_PARALLEL_HASH_JOIN_ENABLED, "true");
        setProperty(PropertyKey.CAIRO_MAT_VIEW_PARALLEL_SQL_ENABLED, "true");
        assertMemoryLeak(() -> {
            createTables(9, 30, 2);
            execute("CREATE TABLE lw (k INT, v LONG, s SYMBOL, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY HOUR WAL");
            execute("CREATE TABLE rw (w LONG, k INT, rts TIMESTAMP) TIMESTAMP(rts) PARTITION BY HOUR WAL");
            execute("INSERT INTO lw SELECT k, v, s, ts FROM l");
            execute("INSERT INTO rw SELECT w, k, rts FROM r");
            drainWalQueue();
            final String view = "SELECT lw.ts, sum(rw.w) sw, count() c FROM lw JOIN rw ON lw.k = rw.k WHERE rw.w > lw.k::DOUBLE SAMPLE BY 1h";
            TestUtils.assertContains(assertParallelHashJoin(view, sqlExecutionContext), "rightRowFilter: rw.k::double<rw.w");
            execute("CREATE MATERIALIZED VIEW mv WITH BASE lw AS (" + view + ") PARTITION BY DAY");
            drainWalAndMatViewQueues();
            // lw holds keys 1, 0, 1, 0, 1, 0 in hour 00 and NULL, 0, 1 in hour 01; rw holds w 1, 9, 13,
            // 17, 21 and 29 for key 1, w 4, 8, 12, 16, 24 and 28 for key 0, and the multiples of 5 for
            // NULL. rw.w > lw.k keeps five rows of key 1, sum 89, all six of key 0, sum 92, and none of
            // the NULL key, so hour 00 sums three of each key and hour 01 one of each.
            assertQuery("SELECT * FROM mv").noLeakCheck().timestamp("ts").expectSize().returns("""
                    ts\tsw\tc
                    2024-01-01T00:00:00.000000Z\t543\t33
                    2024-01-01T01:00:00.000000Z\t181\t11
                    """);
            sqlExecutionContext.setParallelHashJoinEnabled(false);
            try {
                assertSqlCursors("SELECT * FROM (" + view + ") ORDER BY ts", "SELECT * FROM mv ORDER BY ts");
            } finally {
                sqlExecutionContext.setParallelHashJoinEnabled(true);
            }
        });
    }

    @Test
    public void testRightRowFilterInSqlContexts() throws Exception {
        setProperty(PropertyKey.DEV_MODE_ENABLED, "true");
        assertMemoryLeak(() -> {
            createRightRowFilterTables();
            execute("CREATE TABLE b (id INT, x INT)");
            execute("INSERT INTO b VALUES (100, 1), (101, 2), (102, 1)");
            final String join = "o JOIN a ON o.x = a.x WHERE " + RIGHT_ROW_CONDITION;
            final String q1 = "SELECT o.id, a.id FROM " + join;
            final String q4 = "SELECT o.id, a.id FROM o JOIN a ON o.x = a.x WHERE test_timestamp_counter(a.ts) > (o.x + 9)::TIMESTAMP";
            // Each query compares with the ordinary plan, in order.
            for (String sql : new String[]{
                    "SELECT * FROM (" + q1 + ")",
                    "WITH j AS (" + q1 + ") SELECT * FROM j",
                    q1 + " ORDER BY o.id",
                    q1 + " LIMIT 3",
                    q1 + " LIMIT -2",
                    q1 + " UNION ALL SELECT id, x FROM b",
                    q1 + " UNION SELECT id, x FROM b",
                    // The join as the slave of an INNER join, and as the master of a CROSS join.
                    "SELECT b.id, j.oid, j.aid FROM b JOIN (SELECT o.id oid, o.x ox, a.id aid FROM " + join + ") j ON b.x = j.ox",
                    "SELECT * FROM (" + q1 + ") j CROSS JOIN b",
            }) {
                TestUtils.assertContains(assertParallelHashJoin(sql, sqlExecutionContext), "rightRowFilter: a.x::timestamp<test_timestamp_counter");
            }
            // Two joins under EXCEPT and INTERSECT, as DuckDB returns them.
            final String except = "SELECT * FROM (" + q1 + " EXCEPT " + q4 + ") ORDER BY 1, 2";
            assertParallelHashJoin(except, sqlExecutionContext);
            assertSortedRows(except, "id\tid1\n1\t10\n2\t10\n3\t10\n");
            final String intersect = "SELECT * FROM (" + q1 + " INTERSECT " + q4 + ") ORDER BY 1, 2";
            assertParallelHashJoin(intersect, sqlExecutionContext);
            assertSortedRows(intersect, "id\tid1\n1\t11\n2\t11\n3\t11\n");
            // A lateral join's condition reads o's key, which the lateral join keys a's key on, so it
            // reads a's columns alone and filters a's scan, which the join hashes: the condition runs
            // once per row of a.
            final String lateral = "SELECT o.id, l.aid FROM o JOIN LATERAL (SELECT a.id aid FROM a WHERE a.x = o.x AND " + RIGHT_ROW_CONDITION + ") l";
            TestUtils.assertContains(assertParallelHashJoin(lateral, sqlExecutionContext), "buildFilter: x::timestamp<test_timestamp_counter");
            assertEvaluations(lateral, false, 6);
            // Contexts whose join swaps, and runs the condition once per row of a with a match.
            for (String sql : new String[]{
                    "SELECT o.id, a.id, row_number() OVER () rn FROM " + join,
                    "SELECT o.id, a.id, row_number() OVER (PARTITION BY o.x ORDER BY a.id) rn FROM " + join,
                    // Stacks, whose first stage walks its matches for the later stage's keys, and
                    // checks the condition once per row of a before the walk.
                    "SELECT o.id, a.id, b.id FROM o JOIN a ON o.x = a.x JOIN b ON o.x = b.x WHERE " + RIGHT_ROW_CONDITION,
                    "SELECT o.id, a.id, b.id FROM o JOIN a ON o.x = a.x LEFT JOIN b ON o.x = b.x WHERE " + RIGHT_ROW_CONDITION,
            }) {
                final String plan = assertParallelHashJoin(sql, sqlExecutionContext);
                TestUtils.assertContains(plan, "rightRowFilter: ");
                TestUtils.assertContains(plan, INPUT_SWAP);
                assertEvaluations(sql, true, 3);
            }
            // The lateral join's rows and the stack's, as DuckDB returns them: Q1's rows, and each of
            // them with b rows 100 and 102.
            assertSortedRows("SELECT o.id, l.aid FROM o JOIN LATERAL (SELECT a.id aid FROM a WHERE a.x = o.x AND " + RIGHT_ROW_CONDITION + ") l",
                    "id\taid\n1\t10\n1\t11\n2\t10\n2\t11\n3\t10\n3\t11\n");
            assertQuery("SELECT * FROM (SELECT o.id, a.id, b.id FROM o JOIN a ON o.x = a.x JOIN b ON o.x = b.x WHERE " + RIGHT_ROW_CONDITION + ") ORDER BY 1, 2, 3").noLeakCheck().returns("""
                    id\tid1\tid2
                    1\t10\t100
                    1\t10\t102
                    1\t11\t100
                    1\t11\t102
                    2\t10\t100
                    2\t10\t102
                    2\t11\t100
                    2\t11\t102
                    3\t10\t100
                    3\t10\t102
                    3\t11\t100
                    3\t11\t102
                    """);
            // A conjunct that stays and that the workers cannot run, a random one, runs in a filter
            // over the join, and a runtime constant in a gate over it: the first stage still runs the
            // moved conjunct.
            final String random = q1 + " AND rnd_int(0, 9, 0) >= 0";
            final String randomPlan = assertParallelHashJoin(random, sqlExecutionContext);
            TestUtils.assertContains(randomPlan, "Filter filter: rnd_int(0,9,0)>=0");
            TestUtils.assertContains(randomPlan, "rightRowFilter: a.x::timestamp<test_timestamp_counter");
            Assert.assertFalse(randomPlan, randomPlan.contains("postJoinFilter"));
            assertEvaluations(random, true, 3);
            final String constant = q1 + " AND now() > '2000-01-01'";
            TestUtils.assertContains(assertParallelHashJoin(constant, sqlExecutionContext), "rightRowFilter: a.x::timestamp<test_timestamp_counter");
            assertEvaluations(constant, true, 3);
            // A keyed GROUP BY reads no order of the join, so both plans swap and run the condition
            // once per row of a with a match.
            final String groupBy = "SELECT a.x, count(*) FROM " + join + " GROUP BY a.x ORDER BY 1";
            assertParallelHashJoin(groupBy, sqlExecutionContext);
            assertQuery(groupBy).noLeakCheck().expectSize().returns("x\tcount\n1\t6\n");
            assertEvaluations(groupBy, true, 3);
            sqlExecutionContext.setParallelHashJoinEnabled(false);
            try {
                Assert.assertEquals(3, evaluationsOf(groupBy));
            } finally {
                sqlExecutionContext.setParallelHashJoinEnabled(true);
            }
            // A moved conjunct that the workers cannot run, a cast to SYMBOL, keeps the ordinary
            // plan, whose Hash Join Light runs it once per row of a with a match.
            final String symbol = "SELECT o.id, a.id FROM o JOIN a ON o.x = a.x"
                    + " WHERE a.p::SYMBOL = (test_timestamp_counter(a.ts)::LONG + o.x - a.ts::LONG + a.p - o.x)::SYMBOL";
            assertOrdinaryPlan(symbol, sqlExecutionContext);
            withOrdinaryPlan(sqlExecutionContext, () -> assertQuery(symbol).noLeakCheck().assertsPlanContaining("Hash Join Light"));
            assertSortedRows(symbol, "id\tid1\n1\t10\n1\t11\n2\t10\n2\t11\n3\t10\n3\t11\n4\t12\n");
            Assert.assertEquals(3, evaluationsOf(symbol));
            // Frames of two or three rows, and a task cap of one tuple per probe row.
            setProperty(PropertyKey.CAIRO_SQL_PARALLEL_HASH_JOIN_TASK_OUTPUT_MAX_ROWS, 1);
            sqlExecutionContext.changePageFrameSizes(2, 3);
            assertParallelHashJoin(q1, sqlExecutionContext);
            assertEvaluations(q1, true, 3);
            assertCount("SELECT count(*) FROM " + join, 6, true, 3, 1);
        });
    }

    @Test
    public void testRightRowFilterInitializesBoundFormAlone() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE o (k INT, v LONG)");
            execute("CREATE TABLE a (k INT, v LONG, s VARCHAR)");
            execute("INSERT INTO o VALUES (1, 1), (1, 2), (2, 3), (3, 4)");
            execute("INSERT INTO a VALUES (1, 0, 'x1'), (1, 5, 'y'), (2, 1, 'x'), (2, 9, 'z'), (4, 1, 'x'), (4, 2, 'x'), (5, 0, 'z')");
            final AtomicInteger inits = new AtomicInteger();
            final AtomicInteger toTops = new AtomicInteger();
            final AtomicInteger closes = new AtomicInteger();
            // The functions take the callback when they compile.
            TestLatchedCounterFunctionFactory.reset(new TestLatchedCounterFunctionFactory.Callback() {
                @Override
                public void onCursorClosed() {
                    closes.incrementAndGet();
                }

                @Override
                public void onInit() {
                    inits.incrementAndGet();
                }

                @Override
                public void onToTop() {
                    toTops.incrementAndGet();
                }
            });
            // The regex is not thread safe, so each worker compiles a copy of each form of the moved
            // conjunct, the copy on a's key and the conjunct as written, and each holds one
            // test_latched_counter(): an execution that initializes, rewinds and closes the form that
            // its orientation runs, and that form alone, counts as many as there are copies of one.
            final String sql = "SELECT o.v, a.v FROM o JOIN a ON o.k = a.k WHERE (test_latched_counter() AND a.s ~ 'x') OR a.v < o.k::DOUBLE";
            final int copies = 1 + sqlExecutionContext.getSharedQueryWorkerCount();
            try (RecordCursorFactory factory = select(sql)) {
                TestUtils.assertContains(plan(factory, sqlExecutionContext), "rightRowFilter: ");
                assertBoundFormCounts(factory, sql, true, copies, inits, toTops, closes);
                execute("INSERT INTO o VALUES (7, 5), (7, 6), (7, 7), (7, 8)");
                assertBoundFormCounts(factory, sql, false, copies, inits, toTops, closes);
                execute("INSERT INTO a VALUES (8, 1, 'x'), (8, 2, 'x')");
                assertBoundFormCounts(factory, sql, true, copies, inits, toTops, closes);
            } finally {
                TestLatchedCounterFunctionFactory.reset(null);
            }
        });
    }

    @Test
    public void testRightRowFilterKeyTypes() throws Exception {
        assertMemoryLeak(() -> {
            final ObjList<String[]> types = new ObjList<>();
            for (String[] type : AsyncHashJoinTest.KEY_TYPES) {
                types.add(new String[]{type[0], type[1], type[2]});
            }
            types.add(new String[]{"DECIMAL(2,0)", "'1'", "'2'"});
            types.add(new String[]{"DECIMAL(4,0)", "'1'", "'2'"});
            types.add(new String[]{"DECIMAL(38,2)", "'1.1'", "'2.2'"});
            types.add(new String[]{"DECIMAL(76,2)", "'1.1'", "'2.2'"});
            types.add(new String[]{"GEOHASH(2c)", "'u3'", "'u4'"});
            types.add(new String[]{"GEOHASH(12c)", "'u33dc0cpu0zz'", "'u33dc0cpu0zy'"});
            for (int i = 0, n = types.size(); i < n; i++) {
                final String[] type = types.getQuick(i);
                // A key of one type whose equal values are the same, NULL included, moves the
                // condition onto a's key; FLOAT and DOUBLE, whose keys match by their bits, do not.
                final boolean isMoved = !type[0].equals("FLOAT") && !type[0].equals("DOUBLE");
                // These types hold no NULL, which the rows of NULL keys then leave out.
                final boolean hasNull = !type[0].equals("BOOLEAN") && !type[0].equals("BYTE") && !type[0].equals("SHORT") && !type[0].equals("CHAR");
                assertKeyTypeRows(type[0], type[0], type[1], type[2], isMoved, hasNull);
            }
            // Keys of two types never move the condition: a TIMESTAMP key against a TIMESTAMP_NS one,
            // where + 1 adds a microsecond to the first and a nanosecond to the second, and a SYMBOL key
            // against a VARCHAR one.
            assertKeyTypeRows("TIMESTAMP", "TIMESTAMP_NS", "'2024-01-01T00:00:00.000001'", "'1969-12-31T23:59:59.999999'", false, true);
            assertKeyTypeRows("SYMBOL", "VARCHAR", "'a'", "'b'", false, true);
        });
    }

    @Test
    public void testRightRowFilterOverParquet() throws Exception {
        assertMemoryLeak(() -> {
            // o, the left input, holds keys 0 to 4; pa, the right input, 30 rows over three hourly
            // partitions, the first two of them Parquet.
            execute("CREATE TABLE o AS (SELECT (x - 1)::INT k, x id, ('v' || (x - 1))::VARCHAR vk FROM long_sequence(5))");
            execute("CREATE TABLE big AS (SELECT x id, ('v' || (x % 7))::VARCHAR vk FROM long_sequence(40))");
            execute("""
                    CREATE TABLE pa AS (
                        SELECT x w, (x % 7)::INT k, x % 4 v, ('v' || (x % 7))::VARCHAR vk,
                            timestamp_sequence('2024-01-01', 360_000_000) ts
                        FROM long_sequence(30)
                    ) TIMESTAMP(ts) PARTITION BY HOUR
                    """);
            execute("ALTER TABLE pa CONVERT PARTITION TO PARQUET WHERE ts < '2024-01-01T02'");
            for (boolean isCopy : new boolean[]{true, false}) {
                useSteppers(isCopy);
                try {
                    // The moved conjunct reads a column of pa and its key, which a swapped probe task
                    // decodes first in a Parquet frame of pa, with the key's.
                    final String sql = "SELECT o.id, pa.w FROM o JOIN pa ON o.k = pa.k WHERE pa.v >= o.k::DOUBLE";
                    final String countSql = "SELECT count(*) FROM o JOIN pa ON o.k = pa.k WHERE pa.v >= o.k::DOUBLE";
                    TestUtils.assertContains(assertParallelHashJoin(sql, sqlExecutionContext), "rightRowFilter: pa.v>=pa.k::double");
                    assertSwapped(sql);
                    assertParallelHashJoin(countSql, sqlExecutionContext);
                    final long rowCount = ordinaryRowCount(sql, sqlExecutionContext);
                    try (RecordCursorFactory factory = select(sql)) {
                        final AsyncHashJoinRecordCursorFactory join = find(factory);
                        Assert.assertNotNull(sql, join);
                        try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                            // A count before any row reads no probe row.
                            final RecordCursor.Counter counter = new RecordCursor.Counter();
                            cursor.calculateSize(sqlExecutionContext.getCircuitBreaker(), counter);
                            Assert.assertEquals(rowCount, counter.get());
                            final AsyncHashJoinAtom atom = join.getAtom();
                            Assert.assertTrue(atom.isSwapped());
                            final IntHashSet taskColumns = atom.getProbeTaskColumns();
                            Assert.assertNotNull(taskColumns);
                            // pa's key and v.
                            Assert.assertEquals(2, taskColumns.size());
                            final long parquetFrames = atom.getParquetProbeFrameCount();
                            Assert.assertTrue(parquetFrames > 0);
                            // A count's Parquet frames decode the columns that its tasks read alone.
                            Assert.assertEquals(parquetFrames, atom.getLateMaterializedParquetFrameCount());
                            Assert.assertEquals(parquetFrames * taskColumns.size(), atom.getDecodedProbeColumnCount());
                        }
                    }
                    Assert.assertEquals(isCopy, findStepperClass(sql).isHidden());
                    // A larger left input streams; the condition as written reads the left input's
                    // VARCHAR key, which its native frames hold, and a fixed-size column of pa's payload.
                    final String varcharKey = "SELECT big.id, pa.w FROM big JOIN pa ON big.vk = pa.vk WHERE pa.w > length(big.vk)::DOUBLE * 4";
                    final String varcharPlan = assertParallelHashJoin(varcharKey, sqlExecutionContext);
                    TestUtils.assertContains(varcharPlan, "Async Hash Join");
                    TestUtils.assertContains(varcharPlan, "rightRowFilter: length(pa.vk)::double*4<pa.w");
                    try (RecordCursorFactory factory = select(varcharKey)) {
                        final AsyncHashJoinRecordCursorFactory join = find(factory);
                        Assert.assertNotNull(varcharKey, join);
                        try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                            Assert.assertTrue(cursor.hasNext());
                            Assert.assertFalse(join.getAtom().isSwapped());
                        }
                    }
                } finally {
                    restoreSteppers();
                }
            }
            // A column that pa adds once it holds rows reads NULL in the rows before, which the moved
            // conjunct reads too.
            execute("ALTER TABLE pa ADD COLUMN nv LONG");
            execute("INSERT INTO pa SELECT 100 + x, (x % 7)::INT, x % 4, ('v' || (x % 7))::VARCHAR, timestamp_sequence('2024-01-01T03', 360_000_000), x % 5 FROM long_sequence(20)");
            for (String sql : new String[]{
                    "SELECT o.id, pa.w, pa.nv FROM o JOIN pa ON o.k = pa.k WHERE pa.nv >= o.k::DOUBLE",
                    "SELECT count(*) FROM o JOIN pa ON o.k = pa.k WHERE pa.nv >= o.k::DOUBLE",
                    "SELECT o.id, pa.w, pa.nv FROM o JOIN pa ON o.k = pa.k WHERE coalesce(pa.nv, -1) < o.k::DOUBLE",
            }) {
                TestUtils.assertContains(assertParallelHashJoin(sql, sqlExecutionContext), "rightRowFilter: ");
                assertSwapped(sql);
            }
        });
    }

    @Test
    public void testRightRowFilterRunsOncePerStreamedRow() throws Exception {
        setProperty(PropertyKey.DEV_MODE_ENABLED, "true");
        assertMemoryLeak(() -> {
            createRightRowFilterTables();
            // The serial plan moves the condition, which reads a and o's key, into Hash Join Light,
            // rewritten onto a's key, which hashes o, the smaller input, and checks it once per row of
            // a whose key o holds, a10, a11 and a12, rather than once per pair, seven. So does the
            // first stage of the parallel join, which hands the chains of the rows that pass it on as
            // a stage without a WHERE does: a count reads their lengths.
            final String q1 = "SELECT o.id, a.id FROM o JOIN a ON o.x = a.x WHERE " + RIGHT_ROW_CONDITION;
            final String q1Plan = assertParallelHashJoin(q1, sqlExecutionContext);
            TestUtils.assertContains(q1Plan, "rightRowFilter: a.x::timestamp<test_timestamp_counter");
            Assert.assertFalse(q1Plan, q1Plan.contains("postJoinFilter"));
            assertSortedRows(q1, "id\tid1\n1\t10\n1\t11\n2\t10\n2\t11\n3\t10\n3\t11\n");
            assertEvaluations(q1, true, 3);
            assertCount("SELECT count(*) FROM o JOIN a ON o.x = a.x WHERE " + RIGHT_ROW_CONDITION, 6, true, 3, 1);
            // A conjunct that stays runs over each pair of a row that passes the moved one, after it:
            // the stage walks its matches.
            final String q3 = q1 + " AND a.id + o.id > 0";
            final String q3Plan = assertParallelHashJoin(q3, sqlExecutionContext);
            TestUtils.assertContains(q3Plan, "rightRowFilter: a.x::timestamp<test_timestamp_counter");
            TestUtils.assertContains(q3Plan, "postJoinFilter: 0<a.id+o.id");
            assertSortedRows(q3, "id\tid1\n1\t10\n1\t11\n2\t10\n2\t11\n3\t10\n3\t11\n");
            assertEvaluations(q3, true, 3);
            assertCount("SELECT count(*) FROM o JOIN a ON o.x = a.x WHERE " + RIGHT_ROW_CONDITION + " AND a.id + o.id > 0", 6, true, 3, 0);
            // Only the conjuncts before the first that stays move, so that one that stays may guard
            // the later ones: nothing moves here, and both plans run the condition per pair.
            final String second = "SELECT o.id, a.id FROM o JOIN a ON o.x = a.x WHERE a.id + o.id > 0 AND " + RIGHT_ROW_CONDITION;
            final String secondPlan = assertParallelHashJoin(second, sqlExecutionContext);
            Assert.assertFalse(secondPlan, secondPlan.contains("rightRowFilter"));
            assertEvaluations(second, true, 7);
            // Two leading conjuncts move, and run in their order: a.p >= o.x holds for a10 and a11,
            // which pass the first one, and the first fails a12 before the second runs.
            final String both = q1 + " AND a.p >= o.x::DOUBLE";
            final String bothPlan = assertParallelHashJoin(both, sqlExecutionContext);
            TestUtils.assertContains(bothPlan, "rightRowFilter: (a.x::timestamp<test_timestamp_counter and a.p>=a.x::double)");
            Assert.assertFalse(bothPlan, bothPlan.contains("postJoinFilter"));
            assertSortedRows(both, "id\tid1\n1\t10\n1\t11\n2\t10\n2\t11\n3\t10\n3\t11\n");
            assertEvaluations(both, true, 3);
            // A conjunct of a and o's key whose value changes however often it runs for a row, a
            // random one, stays in both plans, and with it every conjunct after it.
            final String random = "SELECT o.id, a.id FROM o JOIN a ON o.x = a.x WHERE rnd_int(0, 9, 0) * 0 + a.p >= o.x AND " + RIGHT_ROW_CONDITION;
            final String randomPlan = assertParallelHashJoin(random, sqlExecutionContext);
            Assert.assertFalse(randomPlan, randomPlan.contains("rightRowFilter"));
            withOrdinaryPlan(sqlExecutionContext, () -> assertQuery(random).noLeakCheck().assertsPlanNotContaining("filter: a."));
            assertSortedRows(random, "id\tid1\n1\t10\n1\t11\n2\t10\n2\t11\n3\t10\n3\t11\n");
            assertEvaluations(random, true, 7);
            // A build of one row per key, which positions its payload on the lookup: a12 fails the
            // condition, so o2 row 4 joins nothing.
            execute("CREATE TABLE o2 (id INT, x INT)");
            execute("INSERT INTO o2 VALUES (1, 1), (4, 2)");
            final String unique = "SELECT o2.id, a.id FROM o2 JOIN a ON o2.x = a.x WHERE test_timestamp_counter(a.ts) > o2.x::TIMESTAMP";
            assertParallelHashJoin(unique, sqlExecutionContext);
            assertSortedRows(unique, "id\tid1\n1\t10\n1\t11\n");
            assertEvaluations(unique, true, 3);
            // The same build under a conjunct that stays, whose stage walks its match.
            final String uniqueKept = unique + " AND a.id + o2.id > 0";
            TestUtils.assertContains(assertParallelHashJoin(uniqueKept, sqlExecutionContext), "postJoinFilter: 0<a.id+o2.id");
            assertSortedRows(uniqueKept, "id\tid1\n1\t10\n1\t11\n");
            assertEvaluations(uniqueKept, true, 3);
            // A NULL key matches a NULL key: a16 meets o row 5 and fails the condition, which runs on
            // it once.
            execute("INSERT INTO o VALUES (5, NULL)");
            execute("INSERT INTO a VALUES (16, NULL, 20::TIMESTAMP, 6)");
            assertParallelHashJoin(q1, sqlExecutionContext);
            assertSortedRows(q1, "id\tid1\n1\t10\n1\t11\n2\t10\n2\t11\n3\t10\n3\t11\n");
            assertEvaluations(q1, true, 4);
        });
    }

    @Test
    public void testRightRowFilterUnderMemoryLimit() throws Exception {
        setProperty(PropertyKey.DEV_MODE_ENABLED, "true");
        assertMemoryLeak(() -> {
            createRightRowFilterTables();
            for (String sql : new String[]{
                    "SELECT o.id, a.id FROM o JOIN a ON o.x = a.x WHERE " + RIGHT_ROW_CONDITION,
                    "SELECT count(*) FROM o JOIN a ON o.x = a.x WHERE " + RIGHT_ROW_CONDITION,
            }) {
                final String expected = ordinary(sql, sqlExecutionContext);
                try (RecordCursorFactory factory = select(sql)) {
                    final AsyncHashJoinRecordCursorFactory join = find(factory);
                    Assert.assertNotNull(sql, join);
                    TestUtils.assertContains(plan(factory, sqlExecutionContext), "rightRowFilter: ");
                    // Limits from a few bytes up fail the swapped query at every allocation in turn,
                    // each failure leaving no slot and no reader behind, and the first limit that
                    // admits the query reads its rows.
                    final int failures = assertMemoryLimitSweep(
                            expected,
                            limit -> setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, limit),
                            () -> result(factory, sqlExecutionContext),
                            null,
                            () -> {
                                Assert.assertEquals(0, join.getAtom().getPerWorkerLocks().getAcquiredSlotCount());
                                Assert.assertEquals(0, engine.getBusyReaderCount());
                            }
                    );
                    Assert.assertTrue(failures > 0);
                    try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                        Assert.assertTrue(cursor.hasNext());
                        Assert.assertTrue(join.getAtom().isSwapped());
                    }
                }
            }
        });
    }

    @Test
    public void testRightRowFilterUnderTimeSeriesOperators() throws Exception {
        assertMemoryLeak(() -> {
            createTables(9, 30, 2);
            execute("CREATE TABLE q AS (SELECT ('s' || (x % 3))::SYMBOL s, x qv, timestamp_sequence('2024-01-01', 450_000_000) qts FROM long_sequence(20)) TIMESTAMP(qts) PARTITION BY DAY");
            // An ASOF join reads the join in l's timestamp order, so the plan fixes the input the join
            // hashes: neither plan swaps, and the parallel join runs the moved conjunct as written, per
            // pair. SAMPLE BY, which sorts its groups, and LATEST ON over the join read no order of it,
            // and both plans swap: the first stage runs the conjunct once per row of r.
            final Object[][] cases = {
                    {"SELECT l.ts, sum(r.w) sw FROM l JOIN r ON l.k = r.k WHERE r.w > l.k::DOUBLE SAMPLE BY 1h", true},
                    {"SELECT l.ts, l.v, r.w, q.qv FROM l JOIN r ON l.k = r.k ASOF JOIN q ON (s) WHERE r.w > l.k::DOUBLE", false},
                    {"SELECT j.ts, j.v, j.w, q.qv FROM (SELECT l.ts, l.s, l.v, r.w FROM l JOIN r ON l.k = r.k WHERE r.w > l.k::DOUBLE) j ASOF JOIN q ON (s)", false},
                    {"SELECT * FROM (SELECT l.ts, l.s, r.w FROM l JOIN r ON l.k = r.k WHERE r.w > l.k::DOUBLE) LATEST ON ts PARTITION BY s", true},
            };
            for (Object[] c : cases) {
                final String sql = (String) c[0];
                final boolean isSwapped = (boolean) c[1];
                final String plan = assertParallelHashJoin(sql, sqlExecutionContext);
                TestUtils.assertContains(plan, (isSwapped ? "rightRowFilter: " : "postJoinFilter: ") + "r.k::double<r.w");
                Assert.assertEquals(plan, isSwapped, plan.contains(INPUT_SWAP));
                try (RecordCursorFactory factory = select(sql)) {
                    final ObjList<AsyncHashJoinRecordCursorFactory> joins = findAll(factory, sqlExecutionContext);
                    Assert.assertEquals(sql, 1, joins.size());
                    try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                        Assert.assertTrue(sql, cursor.hasNext());
                        Assert.assertEquals(sql, isSwapped, joins.getQuick(0).getAtom().isSwapped());
                    }
                }
            }
        });
    }

    @Test
    public void testSerialSizeMatchesRecordCursorSize() throws Exception {
        assertMemoryLeak(() -> {
            createTables(5, 30, 3);
            execute("CREATE TABLE e (k INT, v LONG, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY HOUR");
            execute("CREATE TABLE n AS (SELECT (x % 3)::INT k, x v FROM long_sequence(7))");
            execute("CREATE TABLE pq AS (SELECT (x % 3)::INT k, x v, timestamp_sequence('2024-01-01', 3_600_000_000) ts FROM long_sequence(48)) TIMESTAMP(ts) PARTITION BY DAY");
            execute("ALTER TABLE pq CONVERT PARTITION TO PARQUET WHERE ts < '2024-01-02'");
            // Every input kind the parallel join takes, in both roles: the size it computes from the
            // input's page frame cursor is the size the input's record cursor reports.
            for (String input : new String[]{
                    "l",
                    "(SELECT v, k, ts, v v2 FROM l)",
                    "e",
                    "n",
                    "pq",
                    "(SELECT * FROM l WHERE ts IN '2024-01-01T00')",
                    "(SELECT * FROM l WHERE v > 2)",
                    "(SELECT k, v FROM l WHERE v > 2)",
                    "(SELECT * FROM pq WHERE v > 2)",
            }) {
                final long expected;
                try (RecordCursorFactory factory = select("SELECT * FROM " + input); RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                    expected = cursor.sizeEstimate();
                }
                assertSerialSize(input, expected, "SELECT * FROM " + input + " a LEFT JOIN n ON a.k = n.k", true);
                assertSerialSize(input, expected, "SELECT * FROM n LEFT JOIN " + input + " b ON n.k = b.k", false);
            }
            // Scans of their own: a backward scan, and the scan under a filter whose Parquet row group
            // pruning skips rows that its frame cursor counts, which its record cursor does not report.
            for (String sql : new String[]{"SELECT * FROM l ORDER BY ts DESC", "SELECT * FROM pq ORDER BY ts DESC", "SELECT * FROM pq WHERE v > 2"}) {
                try (RecordCursorFactory query = select(sql)) {
                    RecordCursorFactory scan = query.getBaseFactory();
                    if (!scan.supportsPageFrameCursor()) {
                        scan = scan.getBaseFactory();
                    }
                    final int order = scan.getScanDirection() == RecordCursorFactory.SCAN_DIRECTION_BACKWARD ? ORDER_DESC : ORDER_ASC;
                    final long expected;
                    try (RecordCursor cursor = scan.getCursor(sqlExecutionContext)) {
                        expected = cursor.sizeEstimate();
                    }
                    try (PageFrameCursor frameCursor = scan.getPageFrameCursor(sqlExecutionContext, order)) {
                        Assert.assertEquals(sql.contains("WHERE"), frameCursor.hasActivePushdownFilter());
                        Assert.assertEquals(sql, expected, HashJoinInput.getSerialSize(frameCursor, false));
                    }
                    Assert.assertEquals(sql, sql.contains("WHERE") ? -1 : sql.contains("pq") ? 48 : 5, expected);
                }
            }
        });
    }

    @Test
    public void testSymbolKeysTranslatedBothDirections() throws Exception {
        assertMemoryLeak(() -> {
            // The inputs' dictionaries differ, so a probe's SYMBOL key translates into the build's
            // dictionary: r's into l's when the join swaps, l's into r's when it does not.
            for (int[] shape : new int[][]{{5, 30, 1}, {30, 5, 0}}) {
                createTables(shape[0], shape[1], 3);
                execute("ALTER TABLE l ADD COLUMN s2 SYMBOL");
                execute("UPDATE l SET s2 = 's' || (v % 2)");
                for (String sql : new String[]{
                        "SELECT * FROM l JOIN r ON l.s = r.s",
                        "SELECT l.k, l.s, r.s, r.w FROM l JOIN r ON l.s = r.s AND l.k = r.k",
                        // A SYMBOL key that compares with a VARCHAR as text.
                        "SELECT l.s, l.v, r.rvc FROM l JOIN r ON l.s = r.rvc",
                        // Two SYMBOL keys of l with two columns of r's projection that read one
                        // column of r: l's keys translate into r's dictionary, and swapped, each of
                        // r's columns into the dictionary of its l column.
                        "SELECT l.s, l.s2, r.s, r.w FROM l JOIN (SELECT s, s s3, w, k FROM r) r ON l.s = r.s AND l.s2 = r.s3",
                }) {
                    final String plan = assertExecution(sql, shape[2] == 1);
                    TestUtils.assertContains(plan, INPUT_SWAP);
                    Assert.assertEquals(!sql.contains("rvc"), plan.contains("symbolKeyJoin: true"));
                }
                // Two keys on one column become one key and a filter on the other side's columns, l's,
                // whose table still bounds its rows.
                final String filtered = assertExecution("SELECT l.s, l.s2, r.s, r.w FROM l JOIN r ON l.s = r.s AND l.s2 = r.s", shape[2] == 1);
                TestUtils.assertContains(filtered, "filter: s=s2");
                // The optimiser matches column names in any case, so two keys on one column of r that
                // name it in another case become one key and a filter on l's columns too.
                for (String sql : new String[]{
                        "SELECT l.s, l.s2, r.s, r.w FROM l JOIN r ON l.s = r.s AND l.s2 = r.S",
                        "SELECT l.s, l.s2, r.s, r.w FROM l JOIN r ON l.s = r.\"S\" AND l.s2 = r.s",
                }) {
                    TestUtils.assertContains(assertExecution(sql, shape[2] == 1), "filter: s=s2");
                }
                try (RecordCursorFactory factory = select("SELECT * FROM l JOIN r ON l.s = r.s")) {
                    final AsyncHashJoinRecordCursorFactory join = find(factory);
                    Assert.assertNotNull(join);
                    try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                        Assert.assertTrue(cursor.hasNext());
                        final HashJoinBuildStage stage = join.getAtom().getStage(0);
                        Assert.assertEquals(shape[2] == 1, join.getAtom().isSwapped());
                        Assert.assertTrue(stage.isSymbolKey());
                        // The build holds every row of the input it hashes, the left one when swapped.
                        Assert.assertEquals(shape[2] == 1 ? shape[0] : shape[1], stage.getFrozenBuild().getRowCount());
                    }
                }
                execute("DROP TABLE l");
                execute("DROP TABLE r");
            }
        });
    }

    @Test
    public void testToTopMidStreamInBothOrientations() throws Exception {
        assertMemoryLeak(() -> {
            for (int[] shape : new int[][]{{5, 30, 1}, {30, 5, 0}}) {
                createTables(shape[0], shape[1], 3);
                sqlExecutionContext.changePageFrameSizes(2, 3);
                final String sql = "SELECT * FROM l JOIN r ON l.k = r.k";
                final String expected;
                sqlExecutionContext.setParallelHashJoinEnabled(false);
                try (RecordCursorFactory factory = select(sql)) {
                    Assert.assertNull(find(factory));
                    expected = printRows(factory);
                }
                sqlExecutionContext.setParallelHashJoinEnabled(true);
                try (RecordCursorFactory factory = select(sql)) {
                    final AsyncHashJoinRecordCursorFactory join = find(factory);
                    Assert.assertNotNull(join);
                    final RecordMetadata metadata = factory.getMetadata();
                    try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                        Assert.assertEquals(shape[2] == 1, join.getAtom().isSwapped());
                        // toTop() before the first read, after a few rows, inside a chain of matches
                        // and after the last row each read the whole result again, in the same
                        // orientation.
                        for (int stop : new int[]{0, 1, 4, 7, Integer.MAX_VALUE}) {
                            final StringSink sink = new StringSink();
                            int rows = 0;
                            while (rows++ < stop && cursor.hasNext()) {
                                CursorPrinter.println(cursor.getRecord(), metadata, sink, true);
                            }
                            Assert.assertTrue(expected.startsWith(sink.toString()));
                            cursor.toTop();
                            Assert.assertEquals(shape[2] == 1, join.getAtom().isSwapped());
                        }
                        final StringSink sink = new StringSink();
                        while (cursor.hasNext()) {
                            CursorPrinter.println(cursor.getRecord(), metadata, sink, true);
                        }
                        Assert.assertEquals(expected, sink.toString());
                    }
                }
                sqlExecutionContext.restoreToDefaultPageFrameSizes();
                execute("DROP TABLE l");
                execute("DROP TABLE r");
            }
        });
    }

    // An execution of the factory and the conjunct that a WHERE moved into its first stage, which
    // binds the form of the conjunct that the execution's orientation runs: the execution initializes,
    // rewinds and closes the copies of that form alone, the owner's and each worker's, and each holds
    // one test_latched_counter(); a rewind rewinds the owner's alone. Compares the rows with the
    // ordinary plan's.
    private static void assertBoundFormCounts(
            RecordCursorFactory factory,
            String sql,
            boolean isSwapped,
            int copies,
            AtomicInteger inits,
            AtomicInteger toTops,
            AtomicInteger closes
    ) throws SqlException {
        final AsyncHashJoinRecordCursorFactory join = find(factory);
        Assert.assertNotNull(sql, join);
        inits.set(0);
        toTops.set(0);
        closes.set(0);
        try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
            Assert.assertEquals(sql, isSwapped, join.getAtom().isSwapped());
            Assert.assertEquals(sql, copies, inits.get());
            cursor.toTop();
            Assert.assertEquals(sql, 1, toTops.get());
            //noinspection StatementWithEmptyBody
            while (cursor.hasNext()) {
            }
            cursor.toTop();
            Assert.assertEquals(sql, 2, toTops.get());
            //noinspection StatementWithEmptyBody
            while (cursor.hasNext()) {
            }
            Assert.assertEquals(sql, copies, inits.get());
            Assert.assertEquals(sql, 0, closes.get());
        }
        Assert.assertEquals(sql, copies, closes.get());
        Assert.assertEquals(sql, ordinary(sql, sqlExecutionContext), result(factory, sqlExecutionContext));
    }

    // Compares an execution of the cached factory with the ordinary plan, then asserts the orientation
    // that another one took and the calls to test_timestamp_counter() that it made.
    private static void assertCachedExecution(RecordCursorFactory factory, String sql, boolean isSwapped, long evaluations) throws SqlException {
        Assert.assertEquals(sql, ordinary(sql, sqlExecutionContext), result(factory, sqlExecutionContext));
        assertEvaluations(factory, sql, isSwapped, evaluations);
    }

    // Counts the join's rows through a fresh factory of the SELECT count(*), see
    // assertCount(RecordCursorFactory, String, long, boolean, long, long).
    private static void assertCount(String countSql, long count, boolean isSwapped, long evaluations, long chainLengthIndexPasses) throws SqlException {
        try (RecordCursorFactory factory = select(countSql)) {
            assertCount(factory, countSql, count, isSwapped, evaluations, chainLengthIndexPasses);
        }
    }

    // Counts the join's rows through the factory of a SELECT count(*) over the join, whose cursor
    // counts them without reading them, and asserts the count, the orientation, the calls to
    // test_timestamp_counter() and the passes over all of the first stage's executions that indexed
    // its build's chain lengths: a stage that hands its chains on indexes them once per count, and
    // one that walks its matches never.
    private static void assertCount(
            RecordCursorFactory factory,
            String countSql,
            long count,
            boolean isSwapped,
            long evaluations,
            long chainLengthIndexPasses
    ) throws SqlException {
        final AsyncHashJoinRecordCursorFactory join = find(factory);
        Assert.assertNotNull(countSql, join);
        TestTimestampCounterFactory.COUNTER.set(0);
        try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
            Assert.assertTrue(countSql, cursor.hasNext());
            Assert.assertEquals(countSql, count, cursor.getRecord().getLong(0));
            Assert.assertEquals(countSql, isSwapped, join.getAtom().isSwapped());
            Assert.assertEquals(countSql, chainLengthIndexPasses, join.getAtom().getStage(0).getChainLengthIndexCount());
        }
        Assert.assertEquals(countSql, evaluations, TestTimestampCounterFactory.COUNTER.get());
    }

    // Executes a fresh factory of the query once, see assertEvaluations(RecordCursorFactory, ...).
    private static void assertEvaluations(String sql, boolean isSwapped, long evaluations) throws SqlException {
        try (RecordCursorFactory factory = select(sql)) {
            assertEvaluations(factory, sql, isSwapped, evaluations);
        }
    }

    // Executes the factory, which runs one parallel hash join, once, reads every row, and asserts the
    // orientation that the execution took and the calls to test_timestamp_counter() that it made.
    private static void assertEvaluations(RecordCursorFactory factory, String sql, boolean isSwapped, long evaluations) throws SqlException {
        final ObjList<AsyncHashJoinRecordCursorFactory> joins = findAll(factory, sqlExecutionContext);
        Assert.assertEquals(sql, 1, joins.size());
        TestTimestampCounterFactory.COUNTER.set(0);
        try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
            //noinspection StatementWithEmptyBody
            while (cursor.hasNext()) {
            }
            Assert.assertEquals(sql, isSwapped, joins.getQuick(0).getAtom().isSwapped());
        }
        Assert.assertEquals(sql, evaluations, TestTimestampCounterFactory.COUNTER.get());
    }

    // Compares an execution of the factory with the ordinary plan and checks its orientation, which is
    // the one the serial light hash join of the ordinary plan takes.
    private static void assertExecution(RecordCursorFactory factory, AsyncHashJoinRecordCursorFactory join, String sql, boolean isSwapped) throws SqlException {
        Assert.assertEquals(sql, ordinary(sql, sqlExecutionContext), result(factory, sqlExecutionContext));
        Assert.assertEquals(sql + ", the serial join", isSwapped, isMasterHashedSerially(sql));
        try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
            Assert.assertEquals(sql, isSwapped, join.getAtom().isSwapped());
            //noinspection StatementWithEmptyBody
            while (cursor.hasNext()) {
            }
        }
    }

    // Whether the exception comes from the constructor of a test_throwing_filter() instance.
    private static boolean isThrownByFilterConstructor(Throwable e) {
        for (StackTraceElement frame : e.getStackTrace()) {
            if (frame.getClassName().startsWith(TestThrowingFilterFunctionFactory.class.getName()) && frame.getMethodName().equals("<init>")) {
                return true;
            }
        }
        return false;
    }

    // Whether an execution of the ordinary plan of the query, whose one serial light hash join stands
    // for the parallel one, hashes the join's master, the left input.
    private static boolean isMasterHashedSerially(String sql) throws SqlException {
        final boolean isEnabledBefore = sqlExecutionContext.isParallelHashJoinEnabled();
        sqlExecutionContext.setParallelHashJoinEnabled(false);
        try (RecordCursorFactory factory = select(sql)) {
            // A LEFT join hashes its slave, through another factory.
            final ObjList<HashJoinLightRecordCursorFactory> joins = findAll(factory, sqlExecutionContext, HashJoinLightRecordCursorFactory.class);
            Assert.assertTrue(sql, joins.size() < 2);
            try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                //noinspection StatementWithEmptyBody
                while (cursor.hasNext()) {
                }
            }
            return joins.size() > 0 && joins.getQuick(0).isMasterHashed();
        } finally {
            sqlExecutionContext.setParallelHashJoinEnabled(isEnabledBefore);
        }
    }

    // Asserts that the query runs the operator, with the ordinary plan's result, and that an
    // execution took the given orientation; returns the operator's plan.
    private static String assertExecution(String sql, boolean isSwapped) throws SqlException {
        final String plan = assertParallelHashJoin(sql, sqlExecutionContext);
        try (RecordCursorFactory factory = select(sql)) {
            final AsyncHashJoinRecordCursorFactory join = find(factory);
            Assert.assertNotNull(sql, join);
            assertExecution(factory, join, sql, isSwapped);
        }
        return plan;
    }

    private static void assertSerialSize(String input, long expected, String sql, boolean isLeft) throws SqlException {
        try (RecordCursorFactory factory = select(sql)) {
            final AsyncHashJoinRecordCursorFactory join = find(factory);
            Assert.assertNotNull(sql, join);
            final AsyncHashJoinSpec spec = join.getSpec();
            final HashJoinInput hashJoinInput = isLeft ? spec.getLeftInput() : spec.getStage(0).getBuildInput();
            try (PageFrameCursor cursor = hashJoinInput.getFactory().getPageFrameCursor(sqlExecutionContext, hashJoinInput.getOrder())) {
                Assert.assertEquals(input, expected, hashJoinInput.getSerialSize(cursor));
            }
        }
    }

    // Asserts that an execution of the query, which runs one parallel hash join, swaps its inputs.
    private static void assertSwapped(String sql) throws SqlException {
        try (RecordCursorFactory factory = select(sql)) {
            final AsyncHashJoinRecordCursorFactory join = find(factory);
            Assert.assertNotNull(sql, join);
            try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                //noinspection StatementWithEmptyBody
                while (cursor.hasNext()) {
                }
                Assert.assertTrue(sql, join.getAtom().isSwapped());
            }
        }
    }

    // Asserts that an execution of the query, which runs one parallel hash join, swaps its inputs, and
    // that the readers through which the first stage's probes read its build's payload, the owner's
    // and each worker's, decode the named columns of the left input, which the swapped stage hashes,
    // and no other.
    private static void assertSwappedProbeProjection(String sql, String... columns) throws SqlException {
        try (RecordCursorFactory factory = select(sql)) {
            final AsyncHashJoinRecordCursorFactory join = find(factory);
            Assert.assertNotNull(sql, join);
            try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                //noinspection StatementWithEmptyBody
                while (cursor.hasNext()) {
                }
                Assert.assertTrue(sql, join.getAtom().isSwapped());
                assertProbeReaderProjection(sql, join, 0, sqlExecutionContext.getSharedQueryWorkerCount(), columns);
            }
        }
    }

    // o, the left input, holds 4 rows, three of key 1 and one of key 2; a, the right input, 6 rows, two
    // of key 1, one of key 2 and three of key 3, which o lacks. o is the smaller, so an INNER join of
    // the two hashes o and streams a. a.ts holds 10, 11, 1, 13, 14 and 15 microseconds, so
    // RIGHT_ROW_CONDITION holds for a10 and a11 and fails for a12, the rows of a whose key o holds.
    private static void createRightRowFilterTables() throws Exception {
        execute("CREATE TABLE o (id INT, x INT)");
        execute("CREATE TABLE a (id INT, x INT, ts TIMESTAMP, p INT)");
        execute("INSERT INTO o VALUES (1, 1), (2, 1), (3, 1), (4, 2)");
        execute("""
                INSERT INTO a VALUES
                (10, 1, 10::TIMESTAMP, 1), (11, 1, 11::TIMESTAMP, 2), (12, 2, 1::TIMESTAMP, 3),
                (13, 3, 13::TIMESTAMP, 10), (14, 3, 14::TIMESTAMP, 4), (15, 3, 15::TIMESTAMP, 5)
                """);
    }

    // Compiles the query, executes it once, reads every row and returns the calls to
    // test_timestamp_counter() that the execution made.
    private static long evaluationsOf(String sql) throws SqlException {
        try (RecordCursorFactory factory = select(sql)) {
            TestTimestampCounterFactory.COUNTER.set(0);
            try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                //noinspection StatementWithEmptyBody
                while (cursor.hasNext()) {
                }
            }
            return TestTimestampCounterFactory.COUNTER.get();
        }
    }

    // The class of the stepper that the query's join runs for its first stage.
    private static Class<?> findStepperClass(String sql) throws SqlException {
        try (RecordCursorFactory factory = select(sql)) {
            final AsyncHashJoinRecordCursorFactory join = find(factory);
            Assert.assertNotNull(sql, join);
            return join.getStepperClass(0);
        }
    }

    // l, the left input, and r, the right one, with duplicate and NULL keys on both sides, SYMBOL
    // columns over dictionaries that differ, and var-size columns. The key columns sit at other
    // positions in the two tables, so that a key read from the wrong input's column misreads.
    private static void createTables(int leftRows, int rightRows, int leftKeyModulus) throws Exception {
        execute("CREATE TABLE l AS (" +
                "SELECT CASE WHEN x % 7 = 0 THEN NULL ELSE (x % " + leftKeyModulus + ")::INT END k, x v, ('s' || (x % 3))::SYMBOL s," +
                " 'str' || x str, ('vc' || x)::VARCHAR vc, timestamp_sequence('2024-01-01', 600_000_000) ts" +
                " FROM long_sequence(" + leftRows + ")) TIMESTAMP(ts) PARTITION BY HOUR");
        execute("CREATE TABLE r AS (" +
                "SELECT x w, ('s' || (x % 5))::VARCHAR rvc, CASE WHEN x % 5 = 0 THEN NULL ELSE (x % 4)::INT END k," +
                " ('s' || (x % 4))::SYMBOL s, timestamp_sequence('2023-12-31', 300_000_000) rts" +
                " FROM long_sequence(" + rightRows + ")) TIMESTAMP(rts) PARTITION BY HOUR");
    }

    // An INNER join of two compiled scans on their columns k that may swap its inputs, planned by
    // hand, with the given post-join filter, if any.
    private static AsyncHashJoinRecordCursorFactory newSwapCandidate(
            RecordCursorFactory leftQuery,
            RecordCursorFactory rightQuery,
            @Nullable Function postFilter
    ) throws SqlException {
        return newInnerJoin(leftQuery, rightQuery, postFilter, true, leftQuery.getBaseFactory().getScanDirection());
    }

    // An INNER join of two compiled scans on their columns k, planned by hand: one that may swap its
    // inputs, with the keys of the swapped orientation, or one that never swaps, without them; with
    // the given post-join filter, if any, and the scan direction that the left input reported when
    // the join was planned. The factory takes the scans the two QueryProgress factories wrap, and the
    // wrappers close them again, which is a no-op.
    private static AsyncHashJoinRecordCursorFactory newInnerJoin(
            RecordCursorFactory leftQuery,
            RecordCursorFactory rightQuery,
            @Nullable Function postFilter,
            boolean isSwapCandidate,
            int leftScanDirection
    ) throws SqlException {
        final RecordCursorFactory left = leftQuery.getBaseFactory();
        final RecordCursorFactory right = rightQuery.getBaseFactory();
        final RecordMetadata leftMetadata = left.getMetadata();
        final RecordMetadata rightMetadata = right.getMetadata();
        final int leftKey = leftMetadata.getColumnIndex("k");
        final int rightKey = rightMetadata.getColumnIndex("k");
        final HashJoinGroupByKeys keys = new HashJoinGroupByKeys();
        Assert.assertTrue(keys.add(leftKey, leftMetadata.getColumnType(leftKey), rightKey, rightMetadata.getColumnType(rightKey)));
        final HashJoinGroupByKeys swapKeys = new HashJoinGroupByKeys();
        Assert.assertTrue(swapKeys.add(rightKey, rightMetadata.getColumnType(rightKey), leftKey, leftMetadata.getColumnType(leftKey)));
        final IntList leftColumns = identity(leftMetadata.getColumnCount());
        final IntList rightColumns = identity(rightMetadata.getColumnCount());
        final BytecodeAssembler asm = new BytecodeAssembler();
        final HashJoinKeyLayout keyLayout = new HashJoinKeyLayout(configuration, asm, keys, "l", leftMetadata, leftColumns, "r", rightMetadata, rightColumns);
        final HashJoinKeyLayout swapKeyLayout = new HashJoinKeyLayout(configuration, asm, swapKeys, "r", rightMetadata, rightColumns, "l", leftMetadata, leftColumns);
        final JoinRecordMetadata metadata = new JoinRecordMetadata(configuration, leftColumns.size() + rightColumns.size());
        metadata.copyColumnMetadataFrom("l", leftMetadata);
        metadata.copyColumnMetadataFrom("r", rightMetadata);
        metadata.setTimestampIndex(leftMetadata.getTimestampIndex());
        final HashJoinInput rightInput = new HashJoinInput(right, rightColumns, new AsyncFilterContext(configuration, new AsyncFilterResources(null, null, null, null, null, null, null), 1, 0, 0, 0));
        final HashJoinStageSpec stage = isSwapCandidate
                ? new HashJoinStageSpec(rightInput, keyLayout, swapKeyLayout, false, "r.k=l.k", metadata, null, null)
                : new HashJoinStageSpec(rightInput, keyLayout, false, "r.k=l.k", metadata, null, null);
        if (postFilter != null) {
            stage.ofPostFilter(postFilter, null);
        }
        final AsyncHashJoinSpec spec = new AsyncHashJoinSpec(
                new HashJoinInput(left, leftColumns, new AsyncFilterContext(configuration, new AsyncFilterResources(null, null, null, null, null, null, null), 1, 0, 0, 0)),
                stage,
                metadata,
                left.followedOrderByAdvice(),
                leftScanDirection
        );
        Assert.assertEquals(isSwapCandidate, spec.isSwapCandidate());
        if (isSwapCandidate) {
            // The join hashes the input whose scan reports fewer rows, as the serial join does.
            spec.setBuildSide(BuildSide.SMALLER, null);
        }
        return new AsyncHashJoinRecordCursorFactory(
                engine,
                configuration,
                engine.getMessageBus(),
                spec,
                () -> new PageFrameReduceTask(configuration, MemoryTag.NATIVE_OFFLOAD),
                1
        );
    }

    private static String printRows(RecordCursorFactory factory) throws SqlException {
        final StringSink sink = new StringSink();
        try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
            while (cursor.hasNext()) {
                CursorPrinter.println(cursor.getRecord(), factory.getMetadata(), sink, true);
            }
        }
        return sink.toString();
    }

    // Writes the table's first partition to a Parquet file under the input root, for read_parquet().
    private static void writeParquet(String table, String file) {
        try (
                Path path = new Path();
                PartitionDescriptor descriptor = new PartitionDescriptor();
                TableReader reader = engine.getReader(table)
        ) {
            path.of(root).concat(file);
            engine.getConfiguration().getFilesFacade().remove(path.$());
            PartitionEncoder.populateFromTableReader(reader, descriptor, 0);
            PartitionEncoder.encode(descriptor, path);
        }
    }

    // o and a, with a join key of oType and aType, the given values of each and NULL, and a's second
    // column k2 of aType, which WHERE a.k2 != o.k compares with o's key, with = and != treating NULL
    // as a value. Per row of o, the rows of a whose key matches and whose k2 differs from it: a5 and
    // a6 for v1, a1 for v2 and a2 for NULL, as DuckDB returns them with IS [NOT] DISTINCT FROM, or a5
    // and a1 for a type that holds no NULL. The join hashes o, the smaller input, and moves the
    // condition onto a's key when the two keys have one type whose equal values are the same. A
    // conjunct after it, o.id + a.id > 0, holds for every pair, since o's ids are 1 and up and a's 0
    // and up, and stays with the pairs, which the first stage then walks, reading o.id off o's
    // payload: the swapped execution checks the moved condition against a's key alone, so the
    // payload's readers decode o.id and never o.k.
    private void assertKeyTypeRows(String oType, String aType, String v1, String v2, boolean isMoved, boolean hasNull) throws Exception {
        final String label = oType + " = " + aType;
        execute("CREATE TABLE o (id INT, k " + oType + ")");
        execute("CREATE TABLE a (id INT, k " + aType + ", k2 " + aType + ")");
        final String o1 = "CAST(" + v1 + " AS " + oType + ")";
        final String o2 = "CAST(" + v2 + " AS " + oType + ")";
        final String a1 = "CAST(" + v1 + " AS " + aType + ")";
        final String a2 = "CAST(" + v2 + " AS " + aType + ")";
        final String aNull = "CAST(NULL AS " + aType + ")";
        if (hasNull) {
            execute("INSERT INTO o VALUES (1, " + o1 + "), (2, " + o2 + "), (3, CAST(NULL AS " + oType + "))");
            execute("INSERT INTO a VALUES (0, " + a1 + ", " + a1 + "), (5, " + a1 + ", " + a2 + "), (6, " + a1 + ", " + aNull + "), "
                    + "(1, " + a2 + ", " + a1 + "), (7, " + a2 + ", " + a2 + "), (2, " + aNull + ", " + a1 + "), (8, " + aNull + ", " + aNull + ")");
        } else {
            execute("INSERT INTO o VALUES (1, " + o1 + "), (2, " + o2 + ")");
            execute("INSERT INTO a VALUES (0, " + a1 + ", " + a1 + "), (5, " + a1 + ", " + a2 + "), (1, " + a2 + ", " + a1 + "), (7, " + a2 + ", " + a2 + ")");
        }
        // The cast to DOUBLE may fail on a value, as the optimiser judges a cast, so the condition
        // stays on the join rather than move into a's scan; it holds for every row, whose ids are
        // positive.
        final String sql = "SELECT o.id, a.id FROM o JOIN a ON o.k = a.k WHERE CASE WHEN a.id::DOUBLE >= 0 THEN a.k2 != o.k ELSE false END";
        final String plan = assertParallelHashJoin(sql, sqlExecutionContext);
        Assert.assertEquals(label + '\n' + plan, isMoved, plan.contains("rightRowFilter: "));
        Assert.assertEquals(label + '\n' + plan, !isMoved, plan.contains("postJoinFilter: "));
        assertSwapped(sql);
        if (isMoved) {
            final String expected = hasNull ? "id\tid1\n1\t5\n1\t6\n2\t1\n3\t2\n" : "id\tid1\n1\t5\n2\t1\n";
            assertSortedRows(sql, expected);
            final String walked = sql + " AND o.id + a.id > 0";
            final String walkedPlan = assertParallelHashJoin(walked, sqlExecutionContext);
            TestUtils.assertContains(walkedPlan, "rightRowFilter: ");
            TestUtils.assertContains(walkedPlan, "postJoinFilter: 0<o.id+a.id");
            assertSortedRows(walked, expected);
            assertSwappedProbeProjection(walked, "id");
        }
        execute("DROP TABLE o");
        execute("DROP TABLE a");
    }

    // Asserts the query's rows ordered by their first two columns, as DuckDB returns them.
    private void assertSortedRows(String sql, String expected) throws Exception {
        assertQuery("SELECT * FROM (" + sql + ") ORDER BY 1, 2").noLeakCheck().returns(expected);
    }
}
