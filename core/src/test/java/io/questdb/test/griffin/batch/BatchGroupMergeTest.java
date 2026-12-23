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
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.griffin.QueryEngine;
import io.questdb.griffin.SqlCompiler;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.mp.WorkerPoolMode;
import io.questdb.mp.continuation.FiberRuntime;
import io.questdb.std.MemoryTracker;
import io.questdb.std.str.StringSink;
import io.questdb.test.AbstractCairoTest;
import io.questdb.test.mp.TestWorkerPool;
import io.questdb.test.tools.TestUtils;
import org.junit.Assert;
import org.junit.Test;

import java.util.BitSet;

public class BatchGroupMergeTest extends AbstractCairoTest {
    @Test
    public void testMergeAfterRuntimeCapacityChanges() throws Exception {
        setProperty(PropertyKey.CAIRO_SQL_PAGE_FRAME_MAX_ROWS, 32);
        setProperty(PropertyKey.CAIRO_SQL_PARALLEL_GROUPBY_SHARDING_THRESHOLD, 1);
        final TestWorkerPool pool = new TestWorkerPool(4, WorkerPoolMode.FIBER_HOST);
        assertMemoryLeak(() -> TestUtils.execute(pool, (engine, compiler, context) -> {
            engine.execute("create table a as (select (129-x)::int k, 1::int v from long_sequence(128))", context);
            engine.execute("create table b as (select k, 2::int v from a)", context);
            engine.execute("create table g as (select k, v, k::string s from (select * from a union all select * from b))", context);
            context.setQueryEngine(QueryEngine.BATCH);
            assertAcrossLimits(compiler, context, pool.getFiberRuntime(),
                    "select k,count_distinct(v) from (select k,v from a union select k,v from b) group by k order by k",
                    "merges partial aggregates", true);
            assertAcrossLimits(compiler, context, pool.getFiberRuntime(),
                    "select k,count_distinct(v),s from g group by k,s", "Partial Group By", false);
        }, configuration, LOG));
    }

    private static void assertAcrossLimits(
            SqlCompiler compiler,
            SqlExecutionContext context,
            FiberRuntime runtime,
            String sql,
            String planNode,
            boolean isOrdered
    ) throws SqlException {
        final StringSink plan = new StringSink();
        TestUtils.printSql(compiler, context, "explain " + sql, plan);
        TestUtils.assertContains(plan, planNode);
        final int maxLive = runtime.getMaxLiveFiberCount();
        final int retained = runtime.getMaxRetainedFiberCount();
        final int budget = runtime.getMountBudget();
        try (RecordCursorFactory factory = compiler.compile(sql, context).getRecordCursorFactory()) {
            for (int capacity : new int[]{4, 1, 2, 4}) {
                runtime.updateConfiguration(capacity, Math.min(capacity, retained), budget);
                for (int rows : new int[]{1, 128}) {
                    final MemoryTracker tracker;
                    try (RecordCursor cursor = factory.getCursor(context)) {
                        tracker = context.getMemoryTracker();
                        final BitSet keys = new BitSet();
                        for (int i = 0; i < rows; i++) {
                            Assert.assertTrue(cursor.hasNext());
                            final int k = cursor.getRecord().getInt(0);
                            Assert.assertTrue(isOrdered ? k == i + 1 : k > 0 && k <= 128 && !keys.get(k));
                            keys.set(k);
                            Assert.assertEquals(2, cursor.getRecord().getLong(1));
                        }
                        if (rows == 128) {
                            Assert.assertFalse(cursor.hasNext());
                        }
                    }
                    Assert.assertEquals(0, tracker.getUsed());
                }
            }
        } finally {
            runtime.updateConfiguration(maxLive, retained, budget);
        }
    }
}
