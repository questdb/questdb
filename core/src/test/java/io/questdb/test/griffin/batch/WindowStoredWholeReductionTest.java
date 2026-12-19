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
import io.questdb.cairo.sql.Record;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.griffin.QueryEngine;
import io.questdb.griffin.batch.BatchTestHooks;
import io.questdb.griffin.engine.functions.catalogue.TxIDCurrentFunctionFactory;
import io.questdb.test.AbstractCairoTest;
import org.junit.Assert;
import org.junit.Test;

import java.util.concurrent.atomic.AtomicInteger;

public class WindowStoredWholeReductionTest extends AbstractCairoTest {
    @Test
    public void testChangingSharedKeyFeedsEveryStoredDecimalAndCountExactlyOnce() throws Exception {
        setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_WORKER_COUNT, 0);
        assertMemoryLeak(() -> {
            final QueryEngine original = sqlExecutionContext.getQueryEngine();
            final int rows = 513;
            try {
                execute("CREATE TABLE t AS (SELECT x,x::TIMESTAMP ts,(x%13)::DECIMAL(20,0) amount FROM long_sequence(" + rows + ")) TIMESTAMP(ts)");
                final AtomicInteger bindings = new AtomicInteger();
                engine.getBatchTestHooks().setCompileObserver(new BatchTestHooks.CompileObserver() {
                    @Override public void onGenerate() { }
                    @Override public void onJitCompile() { }
                    @Override public void onJitSerialize() { }
                    @Override public void onLegacyWindow() { bindings.incrementAndGet(); }
                });
                sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
                for (int buckets : new int[]{7, 256}) {
                    final int[] sums = new int[buckets];
                    final int[] counts = new int[buckets];
                    for (int x = 1; x <= rows; x++) {
                        sums[(x - 1) % buckets] += x % 13;
                        counts[(x - 1) % buckets]++;
                    }
                    final String sql = "SELECT x,s::DOUBLE,n FROM (SELECT x,sum(amount) OVER w s,count(*) OVER w n "
                            + "FROM t WINDOW w AS (PARTITION BY txid_current()%" + buckets
                            + " ORDER BY ts ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING))";
                    try (RecordCursorFactory factory = select(sql)) {
                        for (int open = 0; open < 2; open++) {
                            final long before = TxIDCurrentFunctionFactory.getTxID();
                            int seen = 0;
                            try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                                final Record record = cursor.getRecord();
                                while (cursor.hasNext()) {
                                    final int x = (int) record.getLong(0);
                                    Assert.assertEquals(++seen, x);
                                    Assert.assertEquals(sql, sums[(x - 1) % buckets], record.getDouble(1), 0.0);
                                    Assert.assertEquals(sql, counts[(x - 1) % buckets], record.getLong(2));
                                }
                            }
                            Assert.assertEquals(rows, seen);
                            Assert.assertEquals(sql, rows, TxIDCurrentFunctionFactory.getTxID() - before);
                        }
                    }
                }
                Assert.assertEquals(0, bindings.get());
            } finally {
                engine.getBatchTestHooks().setCompileObserver(null);
                sqlExecutionContext.setQueryEngine(original);
            }
        });
    }
}
