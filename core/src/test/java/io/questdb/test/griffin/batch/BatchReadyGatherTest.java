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

import io.questdb.cairo.sql.Record;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.griffin.QueryEngine;
import io.questdb.mp.WorkerPoolMode;
import io.questdb.std.str.StringSink;
import io.questdb.test.AbstractCairoTest;
import io.questdb.test.mp.TestWorkerPool;
import io.questdb.test.tools.TestUtils;
import org.junit.Assert;
import org.junit.Test;

public class BatchReadyGatherTest extends AbstractCairoTest {
    @Test
    public void testIndexedAggregateAcrossNativeAndParquetFrames() throws Exception {
        assertMemoryLeak(() -> TestUtils.execute(new TestWorkerPool(4, WorkerPoolMode.FIBER_HOST), (db, compiler, context) -> {
            db.execute("CREATE TABLE rg (s SYMBOL INDEX, v LONG, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY HOUR BYPASS WAL", context);
            db.execute("INSERT INTO rg SELECT CASE WHEN x % 7 = 0 THEN 'a' ELSE 'b' END, x, "
                    + "timestamp_sequence('2024-01-01', 1000000) FROM long_sequence(60000)", context);
            context.changePageFrameSizes(32, 128);
            context.setQueryEngine(QueryEngine.BATCH);
            final String sql = "SELECT min(v), max(v), count(v), sum(v) FROM rg WHERE s = 'a'";
            final StringSink plan = new StringSink();
            TestUtils.printSql(compiler, context, "EXPLAIN " + sql, plan);
            TestUtils.assertContains(plan, "Index Scan");
            TestUtils.assertContains(plan, "└─Gather");
            TestUtils.assertNotContains(plan, "Ordered Gather");
            // the owner evaluates the rest of the filter, which draws random values, over the rows in the order they reach
            // it, which can fail for a cast of a LONG to a DECIMAL(3, 0)
            for (String[] filtered : new String[][]{
                    {"v + rnd_long() > 9", "delivers ready batches to Group By, which reads no order"},
                    {"(v + rnd_long())::DECIMAL(3, 0) > 9", "restores scan order for Group By, which raises errors in serial order"}
            }) {
                plan.clear();
                TestUtils.printSql(compiler, context, "EXPLAIN SELECT min(v), max(v), count(v), sum(v) FROM rg WHERE s = 'a' AND " + filtered[0], plan);
                TestUtils.assertContains(plan, "Index Scan");
                TestUtils.assertContains(plan, filtered[1]);
            }
            plan.clear();
            final String ordered = "SELECT first(v), last(v) FROM rg WHERE s = 'a'";
            TestUtils.printSql(compiler, context, "EXPLAIN " + ordered, plan);
            TestUtils.assertContains(plan, "Ordered Gather");
            plan.clear();
            TestUtils.printSql(compiler, context, ordered, plan);
            TestUtils.assertEquals("first\tlast\n7\t59997\n", plan);
            for (boolean parquet : new boolean[]{false, true}) {
                if (parquet) {
                    db.execute("ALTER TABLE rg CONVERT PARTITION TO PARQUET WHERE ts < '2024-01-01T08:00:00'", context);
                }
                try (RecordCursorFactory factory = select(compiler, sql, context)) {
                    for (int i = 0; i < 2; i++) {
                        try (RecordCursor cursor = factory.getCursor(context)) {
                            Assert.assertTrue(cursor.hasNext());
                            final Record record = cursor.getRecord();
                            final long count = 60_000 / 7;
                            Assert.assertEquals(7L, record.getLong(0));
                            Assert.assertEquals(7 * count, record.getLong(1));
                            Assert.assertEquals(count, record.getLong(2));
                            Assert.assertEquals(7 * count * (count + 1) / 2, record.getLong(3));
                            Assert.assertFalse(cursor.hasNext());
                        }
                    }
                }
            }
        }, configuration, LOG));
    }
}
