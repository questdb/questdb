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

package io.questdb.test.cairo.lv;

import io.questdb.PropertyKey;
import io.questdb.cairo.lv.LiveViewFunctionSnapshot;
import io.questdb.cairo.sql.Record;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.cairo.vm.MemoryCARWImpl;
import io.questdb.griffin.SqlCompiler;
import io.questdb.griffin.engine.window.WindowFunction;
import io.questdb.std.MemoryTag;
import io.questdb.std.Unsafe;
import io.questdb.test.AbstractCairoTest;
import org.junit.Assert;
import org.junit.Test;

/**
 * {@link WindowFunction#onCheckpointRestoreBegin()} must rewind a function's ring
 * arena: neither release it nor leave it as it is.
 * <p>
 * The live-view O3 replay path calls the hook once per function per restore and then
 * refills the arena to roughly the size it just held. Releasing it - which
 * {@code MemoryARW.truncate()} does, by reallocating the region down to a single page -
 * makes every replay re-grow the arena through a chain of doubling reallocations and
 * fault each page back in. On a view whose frame holds millions of rows that costs a
 * large share of the refresh thread, so the hook rewinds with {@code jumpTo(0)} instead.
 * Without the rewind the restored rings land behind the ones they replace, so every
 * late row a view repairs from a checkpoint adds a whole ring state to its refresh memory.
 * The rows stay right and closing the view frees the arena, so nothing else notices.
 * <p>
 * Each function class rewinds an arena of its own, so a test of one class says nothing
 * about another, and only the classes named below are covered. The window arena is the
 * sole user of {@link MemoryTag#NATIVE_CIRCULAR_BUFFER}, so the tag's byte count is a
 * direct read of its size.
 */
public class LiveViewWindowArenaRewindTest extends AbstractCairoTest {

    private static final String RANGE_FRAME = "RANGE '1' MINUTE PRECEDING";
    private static final int RESTORES = 4;
    private static final String ROWS_FRAME = "ROWS 999 PRECEDING";
    // Small enough that a modest fixture spans many pages, so a release would be
    // unmissable against the assertions below.
    private static final int WINDOW_STORE_PAGE_SIZE = 4096;

    @Test
    public void testAvgRange() throws Exception {
        assertRestoreRewindsArena("avg(x)", RANGE_FRAME, "AvgOverPartitionRangeFrameFunction");
    }

    @Test
    public void testBivariateRange() throws Exception {
        assertRestoreRewindsArena("covar_samp(x, y)", RANGE_FRAME, "BivarStatOverPartitionRangeFrameFunction");
    }

    @Test
    public void testBivariateRows() throws Exception {
        assertRestoreRewindsArena("corr(x, y)", ROWS_FRAME, "BivarStatOverPartitionRowsFrameFunction");
    }

    @Test
    public void testKSumRange() throws Exception {
        assertRestoreRewindsArena("ksum(x)", RANGE_FRAME, "KSumOverPartitionRangeFrameFunction");
    }

    @Test
    public void testStdDevRange() throws Exception {
        assertRestoreRewindsArena("stddev_samp(x)", RANGE_FRAME, "StdDevOverPartitionRangeFrameFunction");
    }

    @Test
    public void testStdDevRows() throws Exception {
        assertRestoreRewindsArena("var_pop(x)", ROWS_FRAME, "StdDevOverPartitionRowsFrameFunction");
    }

    private static long arenaBytes() {
        return Unsafe.getMemUsedByTag(MemoryTag.NATIVE_CIRCULAR_BUFFER);
    }

    private void assertRestoreRewindsArena(String call, String frame, String className) throws Exception {
        setProperty(PropertyKey.CAIRO_SQL_WINDOW_STORE_PAGE_SIZE, WINDOW_STORE_PAGE_SIZE);
        assertMemoryLeak(() -> {
            execute(
                    """
                            CREATE TABLE base (
                              ts TIMESTAMP, sym SYMBOL, x DOUBLE, y DOUBLE
                            ) TIMESTAMP(ts) PARTITION BY DAY WAL"""
            );
            // 1 ms apart across 40 keys, so the whole 40 s span sits inside one
            // 1-minute frame and every key's ring holds all 1000 of its rows. A
            // sparser fixture leaves the rings at their initial size and the arena
            // too small to tell a rewind from a release.
            execute(
                    """
                            INSERT INTO base
                            SELECT (x * 1000)::timestamp,
                                   'k' || (x % 40),
                                   x::double,
                                   (x % 17)::double
                            FROM long_sequence(40_000)"""
            );
            drainWalQueue();

            final String sql = "SELECT ts, sym, " + call + " OVER (PARTITION BY sym ORDER BY ts " + frame + ") AS v FROM base";
            sqlExecutionContext.setLiveViewCompile(true);
            try (
                    SqlCompiler compiler = engine.getSqlCompiler();
                    RecordCursorFactory factory = select(compiler, sql, sqlExecutionContext);
                    MemoryCARWImpl image = new MemoryCARWImpl(1024 * 1024, Integer.MAX_VALUE, MemoryTag.NATIVE_DEFAULT)
            ) {
                final WindowFunction function = LiveViewCheckpointCompiledFunction.soleWindowFunction(factory, sql);
                Assert.assertEquals(className, function.getClass().getSimpleName());

                try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                    final Record record = cursor.getRecord();
                    while (cursor.hasNext()) {
                        record.getDouble(2);
                    }

                    final long grown = arenaBytes();
                    // Guards the guard: a one-page arena could not tell a rewind from a
                    // release, so fail loudly rather than pass vacuously.
                    Assert.assertTrue(
                            "fixture must grow the arena well past one page, was " + grown,
                            grown > 32L * WINDOW_STORE_PAGE_SIZE
                    );
                    LiveViewFunctionSnapshot.write(image, function);
                    // The same for a lost rewind: the arena has spare room behind the rings,
                    // so the restores below must bring more rows than all of it can hold.
                    Assert.assertTrue(
                            "fixture must restore more than the arena holds, was " + image.getAppendOffset() + " of " + grown,
                            RESTORES * image.getAppendOffset() > grown
                    );

                    function.onCheckpointRestoreBegin();

                    Assert.assertEquals(
                            "onCheckpointRestoreBegin() must not hand the ring arena back to the allocator",
                            grown,
                            arenaBytes()
                    );

                    for (int i = 1; i <= RESTORES; i++) {
                        LiveViewFunctionSnapshot.restore(image, 0, image.getAppendOffset(), function);
                        Assert.assertEquals(
                                "restore " + i + " must write the rings over the ones it replaces, not behind them",
                                grown,
                                arenaBytes()
                        );
                    }

                    // toTop() is the from-scratch reset and still releases; the two
                    // must not converge on the same behaviour.
                    function.toTop();
                    Assert.assertTrue("toTop() must still release the arena", arenaBytes() < grown);
                }
            } finally {
                sqlExecutionContext.setLiveViewCompile(false);
            }
        });
    }
}
