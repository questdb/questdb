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

package io.questdb.test.griffin.engine.groupby;

import io.questdb.cairo.CairoConfiguration;
import io.questdb.cairo.CairoEngine;
import io.questdb.cairo.CursorPrinter;
import io.questdb.cairo.sql.Function;
import io.questdb.cairo.sql.Record;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.cairo.sql.RecordMetadata;
import io.questdb.griffin.SqlCompiler;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.SqlExecutionContextImpl;
import io.questdb.griffin.engine.functions.columns.LongColumn;
import io.questdb.griffin.engine.functions.columns.VarcharColumn;
import io.questdb.griffin.engine.functions.constants.DoubleConstant;
import io.questdb.griffin.engine.functions.groupby.ApproxCountDistinctLongGroupByFunction;
import io.questdb.griffin.engine.functions.groupby.ArgMaxLongDoubleGroupByFunction;
import io.questdb.griffin.engine.functions.groupby.ArgMaxLongTimestampGroupByFunction;
import io.questdb.griffin.engine.functions.groupby.ArgMaxTimestampDoubleGroupByFunction;
import io.questdb.griffin.engine.functions.groupby.ArgMaxTimestampLongGroupByFunction;
import io.questdb.griffin.engine.functions.groupby.ArgMaxTimestampUuidGroupByFunction;
import io.questdb.griffin.engine.functions.groupby.ArgMinLongDoubleGroupByFunction;
import io.questdb.griffin.engine.functions.groupby.ArgMinLongTimestampGroupByFunction;
import io.questdb.griffin.engine.functions.groupby.ArgMinTimestampDoubleGroupByFunction;
import io.questdb.griffin.engine.functions.groupby.ArgMinTimestampLongGroupByFunction;
import io.questdb.griffin.engine.functions.groupby.ArgMinTimestampUuidGroupByFunction;
import io.questdb.griffin.engine.functions.groupby.BitAndLongGroupByFunction;
import io.questdb.griffin.engine.functions.groupby.BitOrLongGroupByFunction;
import io.questdb.griffin.engine.functions.groupby.BitXorLongGroupByFunction;
import io.questdb.griffin.engine.functions.groupby.CountDistinctIntGroupByFunction;
import io.questdb.griffin.engine.functions.groupby.CountDistinctLong256GroupByFunction;
import io.questdb.griffin.engine.functions.groupby.CountDistinctLongGroupByFunction;
import io.questdb.griffin.engine.functions.groupby.CountDistinctStringGroupByFunction;
import io.questdb.griffin.engine.functions.groupby.CountDistinctUuidGroupByFunction;
import io.questdb.griffin.engine.functions.groupby.CountDistinctVarcharGroupByFunction;
import io.questdb.griffin.engine.functions.groupby.CountVarcharGroupByFunction;
import io.questdb.griffin.engine.functions.groupby.FirstDateGroupByFunction;
import io.questdb.griffin.engine.functions.groupby.FirstLongGroupByFunction;
import io.questdb.griffin.engine.functions.groupby.FirstTimestampGroupByFunction;
import io.questdb.griffin.engine.functions.groupby.MaxDateGroupByFunction;
import io.questdb.griffin.engine.functions.groupby.MaxLongGroupByFunction;
import io.questdb.griffin.engine.functions.groupby.MaxTimestampGroupByFunction;
import io.questdb.griffin.engine.functions.groupby.MinDateGroupByFunction;
import io.questdb.griffin.engine.functions.groupby.MinLongGroupByFunction;
import io.questdb.griffin.engine.functions.groupby.MinTimestampGroupByFunction;
import io.questdb.griffin.engine.functions.groupby.MinVarcharGroupByFunction;
import io.questdb.griffin.engine.functions.groupby.ModeLongGroupByFunction;
import io.questdb.griffin.engine.functions.groupby.PercentileDiscLongGroupByFunction;
import io.questdb.griffin.engine.functions.groupby.SumIntGroupByFunction;
import io.questdb.griffin.engine.functions.groupby.SumLongGroupByFunction;
import io.questdb.griffin.engine.functions.groupby.SumShortGroupByFunction;
import io.questdb.griffin.engine.functions.memoization.LongFunctionMemoizer;
import io.questdb.griffin.engine.table.AsyncGroupByAtom;
import io.questdb.griffin.engine.table.AsyncGroupByRecordCursorFactory;
import io.questdb.mp.WorkerPool;
import io.questdb.std.DirectLongLongAscList;
import io.questdb.std.DirectLongLongDescList;
import io.questdb.std.DirectLongLongSortedList;
import io.questdb.std.MemoryTag;
import io.questdb.std.str.StringSink;
import io.questdb.test.AbstractCairoTest;
import io.questdb.test.cairo.DefaultTestCairoConfiguration;
import io.questdb.test.tools.TestUtils;
import org.junit.Assert;
import org.junit.Test;

public class ParallelGroupByTopKAndHysteresisTest extends AbstractCairoTest {

    @Test
    public void testAtomGetLongTopKListResizesOnLimitAndOrderChange() throws Exception {
        assertMemoryLeak(() -> {
            final WorkerPool pool = new WorkerPool(() -> 2);
            final CairoConfiguration cfg = new DefaultTestCairoConfiguration(root) {
                @Override
                public int getGroupByShardingThreshold() {
                    return 5;
                }

                @Override
                public int getSqlPageFrameMaxRows() {
                    return 64;
                }
            };
            TestUtils.execute(
                    pool,
                    (engine, compiler, ctx) -> {
                        engine.execute("CREATE TABLE t AS (SELECT x % 50 k, x v FROM long_sequence(500))", ctx);
                        final String sql = "SELECT k, count(*) c FROM t GROUP BY k";
                        try (RecordCursorFactory factory = compiler.compile(sql, ctx).getRecordCursorFactory()) {
                            TestUtils.assertFactoryInTree(factory, AsyncGroupByRecordCursorFactory.class);
                            final RecordCursorFactory groupByFactory = unwrapToGroupByFactory(factory);
                            final AsyncGroupByAtom atom = (AsyncGroupByAtom) TestUtils.findAtom(factory, sql);
                            try (
                                    RecordCursor cursor = groupByFactory.getCursor(ctx);
                                    DirectLongLongSortedList desc5 = new DirectLongLongDescList(5, MemoryTag.NATIVE_DEFAULT);
                                    DirectLongLongSortedList desc12 = new DirectLongLongDescList(12, MemoryTag.NATIVE_DEFAULT);
                                    DirectLongLongSortedList asc7 = new DirectLongLongAscList(7, MemoryTag.NATIVE_DEFAULT)
                            ) {
                                // First longTopK fuses into mergeShards with limit=5, DESC.
                                cursor.longTopK(desc5, 1);
                                Assert.assertEquals(5, desc5.size());
                                Assert.assertTrue(atom.isSharded());

                                // Calling longTopK again on the already-built cursor with a larger limit
                                // and then a different order must resize/recreate the atom's per-slot lists.
                                cursor.longTopK(desc12, 1);
                                Assert.assertEquals(12, desc12.size());

                                cursor.longTopK(asc7, 1);
                                Assert.assertEquals(7, asc7.size());
                            }
                        }
                    },
                    cfg,
                    LOG
            );
        });
    }

    @Test
    public void testFusedTopKWithMultipleAggregatesAndMapTypes() throws Exception {
        assertMemoryLeak(() -> {
            final WorkerPool pool = new WorkerPool(() -> 4);
            final CairoConfiguration cfg = new DefaultTestCairoConfiguration(root) {
                @Override
                public int getGroupByShardingThreshold() {
                    return 10;
                }

                @Override
                public int getSqlPageFrameMaxRows() {
                    return 128;
                }
            };
            TestUtils.execute(
                    pool,
                    (engine, compiler, ctx) -> {
                        engine.execute(
                                "CREATE TABLE t AS (" +
                                        "SELECT " +
                                        "  (x % 200)::LONG lk, " +
                                        "  (x % 200)::INT ik, " +
                                        "  ('key_' || (x % 200))::VARCHAR vk, " +
                                        "  (x % 50)::LONG u, " +
                                        "  CASE WHEN x % 7 = 0 THEN NULL ELSE ('s_' || (x % 13))::VARCHAR END vs, " +
                                        "  x::DOUBLE d, " +
                                        "  timestamp_sequence(0, 1_000_000) ts " +
                                        "FROM long_sequence(2000)" +
                                        ") TIMESTAMP(ts) PARTITION BY DAY",
                                ctx
                        );

                        final String[] queries = {
                                // Unordered8Map + count(*) DESC & ASC
                                "SELECT lk, count(*) c FROM t GROUP BY lk ORDER BY c DESC LIMIT 10",
                                "SELECT lk, count(*) c FROM t GROUP BY lk ORDER BY c ASC LIMIT 10",
                                // Unordered4Map + sum(u)
                                "SELECT ik, sum(u) s FROM t GROUP BY ik ORDER BY s DESC LIMIT 5, 15",
                                // UnorderedVarcharMap + count_distinct(u) & count_distinct(byte)
                                "SELECT vk, count_distinct(u) cd FROM t GROUP BY vk ORDER BY cd DESC LIMIT 10",
                                "SELECT vk, count_distinct(u) cd FROM t GROUP BY vk ORDER BY cd DESC LIMIT 10, 20",
                                "SELECT vk, count_distinct((u % 5)::BYTE) cdb FROM t GROUP BY vk ORDER BY cdb DESC LIMIT 10",
                                // OrderedMap (multi-column key) + count(varchar) + sum + min/max/first/last ts
                                "SELECT lk, vk, count(vs) c FROM t GROUP BY lk, vk ORDER BY c DESC LIMIT 5, 12",
                                "SELECT lk, ik, max(ts) m FROM t GROUP BY lk, ik ORDER BY m DESC LIMIT 8",
                                "SELECT lk, ik, min(ts) m FROM t GROUP BY lk, ik ORDER BY m ASC LIMIT 3, 9",
                                "SELECT lk, ik, first(u) f FROM t GROUP BY lk, ik ORDER BY f DESC LIMIT 7",
                                "SELECT lk, ik, last(u) l FROM t GROUP BY lk, ik ORDER BY l ASC LIMIT 4, 10",
                                "SELECT lk, ik, bit_or(u) b FROM t GROUP BY lk, ik ORDER BY b DESC LIMIT 6",
                                "SELECT lk, ik, arg_max(u, d) am FROM t GROUP BY lk, ik ORDER BY am DESC LIMIT 6",
                                // Non-read-thread-safe GroupByFunction (mode) uses per-worker clones in fused mergeShard
                                "SELECT lk, mode(u) m FROM t GROUP BY lk ORDER BY m DESC LIMIT 10",
                                // Empty result (all rows filtered out -> empty shards skipped)
                                "SELECT lk, count(*) c FROM t WHERE u < 0 GROUP BY lk ORDER BY c DESC LIMIT 10",
                                // Offset beyond total group count -> 0 rows
                                "SELECT lk, count(*) c FROM t GROUP BY lk ORDER BY c DESC LIMIT 500, 510",
                        };

                        for (String sql : queries) {
                            final StringSink plan = new StringSink();
                            TestUtils.printSql(engine, ctx, "EXPLAIN " + sql, plan);
                            TestUtils.assertContains(plan.toString(), "Long Top K");

                            final StringSink parallelOut = new StringSink();
                            // Run twice on same query to verify cached factory + toTop() consistency.
                            try (RecordCursorFactory factory = compiler.compile(sql, ctx).getRecordCursorFactory()) {
                                final RecordMetadata metadata = factory.getMetadata();
                                try (RecordCursor c = factory.getCursor(ctx)) {
                                    printCursor(c, metadata, parallelOut);
                                    // Verify second pass via toTop() matches first pass.
                                    final StringSink secondPass = new StringSink();
                                    c.toTop();
                                    printCursor(c, metadata, secondPass);
                                    TestUtils.assertEquals(sql, parallelOut.toString(), secondPass.toString());
                                }
                            }

                            // Compare top-K sort key values against single-threaded reference (ties may order differently).
                            ctx.setParallelGroupByEnabled(false);
                            final StringSink serialOut = new StringSink();
                            try {
                                TestUtils.printSql(engine, ctx, sql, serialOut);
                            } finally {
                                ctx.setParallelGroupByEnabled(true);
                            }
                            assertSameRowCountAndSortColumn(sql, serialOut.toString(), parallelOut.toString());
                        }
                    },
                    cfg,
                    LOG
            );
        });
    }

    @Test
    public void testIsReadThreadSafeContract() {
        final LongColumn longCol = LongColumn.newInstance(0);
        final VarcharColumn varcharCol = new VarcharColumn(1);

        // Read-thread-safe GroupByFunctions (including ones with isThreadSafe() == false)
        final Function[] readSafe = {
                new CountVarcharGroupByFunction(varcharCol),
                new CountDistinctIntGroupByFunction(longCol, 16, 0.7),
                new CountDistinctLongGroupByFunction(longCol, 16, 0.7),
                new CountDistinctLong256GroupByFunction(longCol, 16, 0.7),
                new CountDistinctStringGroupByFunction(varcharCol, 16, 0.7),
                new CountDistinctUuidGroupByFunction(longCol, 16, 0.7),
                new CountDistinctVarcharGroupByFunction(varcharCol, 16, 0.7),
                new SumShortGroupByFunction(longCol),
                new SumIntGroupByFunction(longCol),
                new SumLongGroupByFunction(longCol),
                new MinLongGroupByFunction(longCol),
                new MaxLongGroupByFunction(longCol),
                new MinTimestampGroupByFunction(longCol, io.questdb.cairo.ColumnType.TIMESTAMP_MICRO),
                new MaxTimestampGroupByFunction(longCol, io.questdb.cairo.ColumnType.TIMESTAMP_MICRO),
                new MinDateGroupByFunction(longCol),
                new MaxDateGroupByFunction(longCol),
                new FirstLongGroupByFunction(longCol),
                new FirstTimestampGroupByFunction(longCol, io.questdb.cairo.ColumnType.TIMESTAMP_MICRO),
                new FirstDateGroupByFunction(longCol),
                new BitAndLongGroupByFunction(longCol),
                new BitOrLongGroupByFunction(longCol),
                new BitXorLongGroupByFunction(longCol),
                new ArgMinLongDoubleGroupByFunction(longCol, longCol),
                new ArgMinLongTimestampGroupByFunction(longCol, longCol),
                new ArgMaxLongDoubleGroupByFunction(longCol, longCol),
                new ArgMaxLongTimestampGroupByFunction(longCol, longCol),
                new ArgMinTimestampDoubleGroupByFunction(longCol, longCol, io.questdb.cairo.ColumnType.TIMESTAMP_MICRO),
                new ArgMinTimestampLongGroupByFunction(longCol, longCol, io.questdb.cairo.ColumnType.TIMESTAMP_MICRO),
                new ArgMinTimestampUuidGroupByFunction(longCol, longCol, io.questdb.cairo.ColumnType.TIMESTAMP_MICRO),
                new ArgMaxTimestampDoubleGroupByFunction(longCol, longCol, io.questdb.cairo.ColumnType.TIMESTAMP_MICRO),
                new ArgMaxTimestampLongGroupByFunction(longCol, longCol, io.questdb.cairo.ColumnType.TIMESTAMP_MICRO),
                new ArgMaxTimestampUuidGroupByFunction(longCol, longCol, io.questdb.cairo.ColumnType.TIMESTAMP_MICRO),
        };
        for (Function fn : readSafe) {
            Assert.assertTrue(fn.getClass().getSimpleName() + " should be read-thread-safe", fn.isReadThreadSafe());
            fn.close();
        }

        // Stateful-on-read functions must remain isReadThreadSafe() == false
        final Function[] notReadSafe = {
                new ApproxCountDistinctLongGroupByFunction(longCol, 10),
                new ModeLongGroupByFunction(configuration, longCol),
                new PercentileDiscLongGroupByFunction(configuration, longCol, DoubleConstant.newInstance(0.5), 0),
                new MinVarcharGroupByFunction(varcharCol),
                new LongFunctionMemoizer(longCol),
        };
        for (Function fn : notReadSafe) {
            Assert.assertFalse(fn.getClass().getSimpleName() + " must not be read-thread-safe", fn.isReadThreadSafe());
            fn.close();
        }
    }

    @Test
    public void testLimitLoHiLongTopKPlanAndBoundaries() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t AS (SELECT x k, (1000 - x) v, timestamp_sequence(0, 1_000_000) ts FROM long_sequence(100)) TIMESTAMP(ts) PARTITION BY DAY");

            // Valid bounded LIMIT lo, hi -> Long Top K lo: ... hi: ...
            assertQuery("SELECT k, sum(v) s FROM t GROUP BY k ORDER BY s DESC LIMIT 0, 5")
                    .noLeakCheck()
                    .expectSize()
                    .withPlanContaining("Long Top K lo: 0 hi: 5")
                    .returns("""
                            k\ts
                            1\t999
                            2\t998
                            3\t997
                            4\t996
                            5\t995
                            """);

            assertQuery("SELECT k, sum(v) s FROM t GROUP BY k ORDER BY s DESC LIMIT 5, 10")
                    .noLeakCheck()
                    .expectSize()
                    .withPlanContaining("Long Top K lo: 5 hi: 10")
                    .returns("""
                            k\ts
                            6\t994
                            7\t993
                            8\t992
                            9\t991
                            10\t990
                            """);

            assertQuery("SELECT k, sum(v) s FROM t GROUP BY k ORDER BY s ASC LIMIT 97, 105")
                    .noLeakCheck()
                    .expectSize()
                    .withPlanContaining("Long Top K lo: 97 hi: 105")
                    .returns("""
                            k\ts
                            3\t997
                            2\t998
                            1\t999
                            """);

            // Offset at or beyond total rows -> empty result, size() == 0
            assertQuery("SELECT k, sum(v) s FROM t GROUP BY k ORDER BY s DESC LIMIT 100, 110")
                    .noLeakCheck()
                    .expectSize()
                    .withPlanContaining("Long Top K lo: 100 hi: 110")
                    .returns("k\ts\n");

            // Stream GROUP BY is disabled for bounded LIMIT lo, hi on LONG sort key (Q40 shape),
            // and kept when hi > 65_536 or bind vars are used.
            assertQuery("SELECT k, ts, count(*) c FROM t GROUP BY k, ts ORDER BY c DESC LIMIT 2, 5")
                    .noLeakCheck()
                    .withPlanContaining("Long Top K lo: 2 hi: 5")
                    .withPlanNotContaining("Stream Group By")
                    .expectSize()
                    .returns("""
                            k\tts\tc
                            3\t1970-01-01T00:00:02.000000Z\t1
                            4\t1970-01-01T00:00:03.000000Z\t1
                            5\t1970-01-01T00:00:04.000000Z\t1
                            """);
            assertQuery("SELECT k, ts, count(*) c FROM t GROUP BY k, ts ORDER BY c DESC LIMIT 0, 65537")
                    .noLeakCheck()
                    .assertsPlanNotContaining("Long Top K");
            assertQuery("SELECT k, ts, count(*) c FROM t GROUP BY k, ts ORDER BY c DESC, k ASC LIMIT 2, 5")
                    .noLeakCheck()
                    .assertsPlanNotContaining("Long Top K");
            bindVariableService.setLong(0, 5);
            assertQuery("SELECT k, ts, count(*) c FROM t GROUP BY k, ts ORDER BY c DESC LIMIT 2, $1")
                    .noLeakCheck()
                    .assertsPlanNotContaining("Long Top K");
            bindVariableService.clear();

            // Boundary at cap (65_536 uses Long Top K; 65_537 falls back to Encode sort light)
            assertQuery("SELECT k, sum(v) s FROM t GROUP BY k ORDER BY s DESC LIMIT 0, 65536")
                    .noLeakCheck()
                    .assertsPlanContaining("Long Top K lo: 0 hi: 65536");
            assertQuery("SELECT k, sum(v) s FROM t GROUP BY k ORDER BY s DESC LIMIT 0, 65537")
                    .noLeakCheck()
                    .assertsPlanNotContaining("Long Top K");

            // Empty range (lo == hi), reversed range (lo > hi -> rows [hi, lo)), negative limits, and bind variables do NOT use Long Top K
            assertQuery("SELECT k, sum(v) s FROM t GROUP BY k ORDER BY s DESC LIMIT 5, 5")
                    .noLeakCheck()
                    .withPlanNotContaining("Long Top K")
                    .returns("k\ts\n");
            assertQuery("SELECT k, sum(v) s FROM t GROUP BY k ORDER BY s DESC LIMIT 10, 5")
                    .noLeakCheck()
                    .expectSize()
                    .withPlanNotContaining("Long Top K")
                    .returns("""
                            k\ts
                            6\t994
                            7\t993
                            8\t992
                            9\t991
                            10\t990
                            """);
            assertQuery("SELECT k, sum(v) s FROM t GROUP BY k ORDER BY s DESC LIMIT 5, -2")
                    .noLeakCheck()
                    .assertsPlanNotContaining("Long Top K");
            assertQuery("SELECT k, sum(v) s FROM t GROUP BY k ORDER BY s DESC LIMIT -10, -5")
                    .noLeakCheck()
                    .assertsPlanNotContaining("Long Top K");

            bindVariableService.setLong(0, 2);
            bindVariableService.setLong(1, 5);
            assertQuery("SELECT k, sum(v) s FROM t GROUP BY k ORDER BY s DESC LIMIT $1, $2")
                    .noLeakCheck()
                    .expectSize()
                    .withPlanNotContaining("Long Top K")
                    .returns("""
                            k\ts
                            3\t997
                            4\t996
                            5\t995
                            """);

            // NULL value in sort column with LIMIT lo, hi (ASC and DESC)
            execute("CREATE TABLE tn (k LONG, v LONG)");
            execute("INSERT INTO tn VALUES (1, NULL), (2, 10), (4, -5), (5, 20), (6, 0)");
            assertQuery("SELECT k, sum(v) s FROM tn GROUP BY k ORDER BY s DESC LIMIT 1, 5")
                    .noLeakCheck()
                    .expectSize()
                    .withPlanContaining("Long Top K lo: 1 hi: 5")
                    .returns("""
                            k\ts
                            2\t10
                            6\t0
                            4\t-5
                            1\tnull
                            """);
            assertQuery("SELECT k, sum(v) s FROM tn GROUP BY k ORDER BY s ASC LIMIT 1, 4")
                    .noLeakCheck()
                    .expectSize()
                    .withPlanContaining("Long Top K lo: 1 hi: 4")
                    .returns("""
                            k\ts
                            4\t-5
                            6\t0
                            2\t10
                            """);
        });
    }

    @Test
    public void testShardingSymmetricHysteresisDeterministic() throws Exception {
        // Runs AsyncGroupBy with sharedQueryWorkerCount=2 and no background worker pool so the
        // owner thread reduces all frames deterministically, exercising every branch of
        // maybeEnableSharding() and updateShardedHint():
        // - Run 1 (80 keys <= 100): stays unsharded -> hasExecuted = true, shardedHint = false.
        // - Run 2 (150 keys, 100 < 150 <= 200): 2x hysteresis absorbs it -> stays unsharded,
        //   and updateShardedHint() keeps shardedHint = false even though merged size (150) > 100.
        // - Run 3 (repeat 150): stays unsharded.
        // - Run 4 (250 keys > 200): crosses 2x threshold -> shards mid-run, sets shardedHint = true.
        // - Run 5 (250 keys): starts sharded via shardedHint.
        // - Run 6 (20 keys <= 100): starts sharded from prior hint, clears shardedHint = false.
        // - Run 7 (20 keys): returns to unsharded.
        assertMemoryLeak(() -> {
            final CairoConfiguration cfg = new DefaultTestCairoConfiguration(root) {
                @Override
                public int getGroupByShardingThreshold() {
                    return 100;
                }

                @Override
                public int getSqlPageFrameMaxRows() {
                    return 50;
                }

                @Override
                public int getSqlPageFrameMinRows() {
                    return 1;
                }
            };
            try (
                    CairoEngine engine = new CairoEngine(cfg);
                    SqlCompiler compiler = engine.getSqlCompiler();
                    SqlExecutionContextImpl ctx = TestUtils.createSqlExecutionCtx(engine, 2)
            ) {
                engine.execute("CREATE TABLE hd (k LONG, v LONG)", ctx);
                engine.execute("INSERT INTO hd SELECT x, x FROM long_sequence(80)", ctx);

                final String sql = "SELECT k, count(*) c FROM hd GROUP BY k";
                try (RecordCursorFactory factory = compiler.compile(sql, ctx).getRecordCursorFactory()) {
                    TestUtils.assertFactoryInTree(factory, AsyncGroupByRecordCursorFactory.class);
                    final AsyncGroupByAtom atom = (AsyncGroupByAtom) TestUtils.findAtom(factory, sql);

                    // Run 1: 80 <= 100 -> unsharded
                    Assert.assertFalse(drainAndCheckSharded(factory, ctx, atom, 80));

                    // Run 2: 150 > 100 but <= 200 (2x hysteresis) -> stays unsharded
                    engine.execute("INSERT INTO hd SELECT x + 80, x FROM long_sequence(70)", ctx);
                    Assert.assertFalse("2x hysteresis must keep run 2 unsharded", drainAndCheckSharded(factory, ctx, atom, 150));

                    // Run 3: repeat at 150 -> still unsharded (shardedHint stayed false)
                    Assert.assertFalse("run 3 must stay unsharded", drainAndCheckSharded(factory, ctx, atom, 150));

                    // Run 4: 250 > 200 -> shards mid-run and sets shardedHint = true
                    engine.execute("INSERT INTO hd SELECT x + 150, x FROM long_sequence(100)", ctx);
                    Assert.assertTrue("run 4 must shard once per-fragment keys exceed 2x threshold", drainAndCheckSharded(factory, ctx, atom, 250));

                    // Run 5: starts sharded via shardedHint
                    Assert.assertTrue(drainAndCheckSharded(factory, ctx, atom, 250));

                    // Run 6: shrink to 20 <= 100 -> starts sharded, then clears shardedHint
                    engine.execute("TRUNCATE TABLE hd", ctx);
                    engine.execute("INSERT INTO hd SELECT x, x FROM long_sequence(20)", ctx);
                    Assert.assertTrue("run 6 starts sharded from prior hint", drainAndCheckSharded(factory, ctx, atom, 20));

                    // Run 7: hint was cleared -> unsharded again
                    Assert.assertFalse("run 7 must return to unsharded", drainAndCheckSharded(factory, ctx, atom, 20));
                }

                // Also verify functionCardinality hysteresis (10x threshold = 1000, 2x hysteresis = 2000)
                // with few groups (2 groups <= 100) so only functionCardinality triggers sharding.
                engine.execute("CREATE TABLE hcd (k LONG, v LONG)", ctx);
                engine.execute("INSERT INTO hcd SELECT x % 2, x FROM long_sequence(800)", ctx);
                final String cdSql = "SELECT k, count_distinct(v) cd FROM hcd GROUP BY k";
                try (RecordCursorFactory factory = compiler.compile(cdSql, ctx).getRecordCursorFactory()) {
                    TestUtils.assertFactoryInTree(factory, AsyncGroupByRecordCursorFactory.class);
                    final AsyncGroupByAtom atom = (AsyncGroupByAtom) TestUtils.findAtom(factory, cdSql);

                    // Run 1: cardinality 800 <= 1000 -> unsharded
                    Assert.assertFalse(drainAndCheckSharded(factory, ctx, atom, 2));

                    // Run 2: cardinality 1500 (1000 < 1500 <= 2000) -> 2x hysteresis keeps it unsharded
                    engine.execute("INSERT INTO hcd SELECT x % 2, x + 800 FROM long_sequence(700)", ctx);
                    Assert.assertFalse("2x hysteresis must keep count_distinct run 2 unsharded", drainAndCheckSharded(factory, ctx, atom, 2));

                    // Run 3: cardinality 2500 > 2000 -> shards mid-run and sets shardedHint = true
                    engine.execute("INSERT INTO hcd SELECT x % 2, x + 1500 FROM long_sequence(1000)", ctx);
                    Assert.assertTrue("run 3 must shard once functionCardinality exceeds 20x threshold", drainAndCheckSharded(factory, ctx, atom, 2));

                    // Run 4: starts sharded via shardedHint even though mapSize (2) <= 100
                    Assert.assertTrue("shardedHint must stay true while functionCardinality > 10x threshold", drainAndCheckSharded(factory, ctx, atom, 2));

                    // Run 5: shrink cardinality to 50 <= 1000 -> clears shardedHint
                    engine.execute("TRUNCATE TABLE hcd", ctx);
                    engine.execute("INSERT INTO hcd SELECT x % 2, x FROM long_sequence(50)", ctx);
                    Assert.assertTrue(drainAndCheckSharded(factory, ctx, atom, 2));

                    // Run 6: returns to unsharded
                    Assert.assertFalse(drainAndCheckSharded(factory, ctx, atom, 2));
                }
            }
        });
    }

    @Test
    public void testShardingSymmetricHysteresisAcrossRuns() throws Exception {
        assertMemoryLeak(() -> {
            final WorkerPool pool = new WorkerPool(() -> 4);
            final CairoConfiguration cfg = new DefaultTestCairoConfiguration(root) {
                @Override
                public int getGroupByShardingThreshold() {
                    return 100;
                }

                @Override
                public int getSqlPageFrameMaxRows() {
                    return 20;
                }

                @Override
                public int getSqlPageFrameMinRows() {
                    return 1;
                }
            };
            TestUtils.execute(
                    pool,
                    (engine, compiler, ctx) -> {
                        engine.execute("CREATE TABLE h (k LONG, v LONG)", ctx);
                        engine.execute("INSERT INTO h SELECT x, x FROM long_sequence(180)", ctx);

                        final String sql = "SELECT k, count(*) c FROM h GROUP BY k";
                        try (RecordCursorFactory factory = compiler.compile(sql, ctx).getRecordCursorFactory()) {
                            TestUtils.assertFactoryInTree(factory, AsyncGroupByRecordCursorFactory.class);
                            final AsyncGroupByAtom atom = (AsyncGroupByAtom) TestUtils.findAtom(factory, sql);

                            // Run 1: check sharding state before cursor.close() clears it.
                            final boolean run1Sharded = drainAndCheckSharded(factory, ctx, atom, 180);
                            if (!run1Sharded) {
                                // Run 2: stays unsharded despite merged mapSize (180) > threshold (100)
                                Assert.assertFalse("run 2 must stay unsharded when run 1 was unsharded", drainAndCheckSharded(factory, ctx, atom, 180));
                            }

                            // Grow table well past 2 * threshold per worker (4000 distinct keys across 4 workers -> ~1000/worker)
                            engine.execute("INSERT INTO h SELECT x + 180, x FROM long_sequence(3820)", ctx);

                            // Run 3: crosses 2x hysteresis threshold and shards
                            Assert.assertTrue("run 3 must shard once per-worker keys exceed 2x threshold", drainAndCheckSharded(factory, ctx, atom, 4000));

                            // Run 4: starts sharded via shardedHint
                            Assert.assertTrue("run 4 must remain sharded via shardedHint", drainAndCheckSharded(factory, ctx, atom, 4000));

                            // Shrink table below shardingThreshold (20 distinct keys <= 100)
                            engine.execute("TRUNCATE TABLE h", ctx);
                            engine.execute("INSERT INTO h SELECT x, x FROM long_sequence(20)", ctx);

                            // Run 5: starts sharded (from previous hint), then clears hint because merged size (20) <= 100
                            Assert.assertTrue("run 5 starts sharded from prior hint", drainAndCheckSharded(factory, ctx, atom, 20));

                            // Run 6: hint was cleared, so runs unsharded again
                            Assert.assertFalse("run 6 must return to unsharded after merged size dropped below threshold", drainAndCheckSharded(factory, ctx, atom, 20));
                        }
                    },
                    cfg,
                    LOG
            );
        });
    }

    private static void assertSameRowCountAndSortColumn(String sql, String expected, String actual) {
        final String[] expLines = expected.split("\n");
        final String[] actLines = actual.split("\n");
        Assert.assertEquals("row count mismatch for: " + sql + "\nexpected:\n" + expected + "\nactual:\n" + actual, expLines.length, actLines.length);
        Assert.assertEquals("header mismatch for: " + sql, expLines[0], actLines[0]);
        for (int i = 1; i < expLines.length; i++) {
            final String[] expCols = expLines[i].split("\t");
            final String[] actCols = actLines[i].split("\t");
            // Sort column is always the last column in these test queries.
            Assert.assertEquals(
                    "sort value mismatch at row " + i + " for: " + sql + "\nexpected:\n" + expected + "\nactual:\n" + actual,
                    expCols[expCols.length - 1],
                    actCols[actCols.length - 1]
            );
        }
    }

    private static void printCursor(RecordCursor cursor, RecordMetadata metadata, StringSink sink) {
        sink.clear();
        CursorPrinter.println(metadata, sink);
        final Record record = cursor.getRecord();
        while (cursor.hasNext()) {
            TestUtils.println(record, metadata, sink);
        }
    }

    private static boolean drainAndCheckSharded(
            RecordCursorFactory factory,
            SqlExecutionContext ctx,
            AsyncGroupByAtom atom,
            long expectedRows
    ) throws SqlException {
        long count = 0;
        final boolean sharded;
        try (RecordCursor cursor = factory.getCursor(ctx)) {
            while (cursor.hasNext()) {
                count++;
            }
            // Read sharded state before cursor.close() invokes shardingCtx.clear().
            sharded = atom.isSharded();
        }
        Assert.assertEquals(expectedRows, count);
        return sharded;
    }

    private static RecordCursorFactory unwrapToGroupByFactory(RecordCursorFactory factory) {
        RecordCursorFactory cur = factory;
        while (cur != null && !(cur instanceof AsyncGroupByRecordCursorFactory)) {
            cur = cur.getBaseFactory();
        }
        Assert.assertNotNull("AsyncGroupByRecordCursorFactory not found in tree", cur);
        return cur;
    }
}
