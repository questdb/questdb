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

import io.questdb.cairo.CairoException;
import io.questdb.cairo.GenericRecordMetadata;
import io.questdb.cairo.sql.AtomicBooleanCircuitBreaker;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.griffin.QueryEngine;
import io.questdb.griffin.SqlExecutionContextImpl;
import io.questdb.griffin.batch.BatchCopier;
import io.questdb.griffin.batch.BatchRecord;
import io.questdb.griffin.batch.BatchView;
import io.questdb.griffin.batch.ResultBatch;
import io.questdb.mp.WorkerPoolMode;
import io.questdb.std.Rnd;
import io.questdb.std.str.StringSink;
import io.questdb.test.AbstractCairoTest;
import io.questdb.test.cairo.DefaultTestCairoConfiguration;
import io.questdb.test.mp.TestWorkerPool;
import io.questdb.test.tools.TestUtils;
import org.junit.Assert;
import org.junit.Test;

public class BatchFanOutTest extends AbstractCairoTest {
    @Test
    public void testCopyLeavesUnrequestedRandomColumnUnevaluated() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table input as (select x from long_sequence(3))");
            final Rnd previous = sqlExecutionContext.getRandom();
            final Rnd random = new Rnd(31, 37);
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            sqlExecutionContext.setRandom(random);
            try (RecordCursorFactory factory = select("select x, rnd_long() from input");
                 RecordCursor cursor = factory.getCursor(sqlExecutionContext);
                 BatchView output = new BatchView(1);
                 BatchRecord record = new BatchRecord()) {
                final ResultBatch batch = ResultBatch.of(cursor);
                Assert.assertNotNull(batch);
                Assert.assertTrue(batch.ensureRows());
                final GenericRecordMetadata selected = new GenericRecordMetadata();
                selected.add(factory.getMetadata().getColumnMetadata(0));
                final BatchCopier copier = new BatchCopier(selected);
                copier.clear(output);
                final Rnd expected = new Rnd(random.getSeed0(), random.getSeed1());
                batch.copyTo(copier, 0, 3, output);
                Assert.assertEquals(expected.getSeed0(), random.getSeed0());
                Assert.assertEquals(expected.getSeed1(), random.getSeed1());
                Assert.assertEquals(3, output.getRowCount());
                record.of(output);
                for (int i = 0; i < 3; i++) {
                    record.setRow(i);
                    Assert.assertEquals(i + 1, record.getLong(0));
                    Assert.assertEquals(expected.nextLong(), batch.nextRow().getLong(1));
                }
            } finally {
                sqlExecutionContext.setRandom(previous);
                sqlExecutionContext.setQueryEngine(QueryEngine.LEGACY);
            }
        });
    }

    @Test
    public void testCopyOnlyReadsRequestedColumns() throws Exception {
        assertMemoryLeak(() -> {
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            execute("create table documents(j varchar)");
            execute("insert into documents values ('[{\"x\":1,\"s\":\"first\"},{\"x\":2,\"s\":\"" + "x".repeat(5000)
                    + "\"},{\"x\":3,\"s\":\"last\"}]')");
            try (RecordCursorFactory factory = select("select u.x, u.s from documents d, unnest(d.j columns(x int, s varchar)) u");
                 RecordCursor cursor = factory.getCursor(sqlExecutionContext);
                 BatchView output = new BatchView(2);
                 BatchRecord record = new BatchRecord()) {
                final ResultBatch batch = ResultBatch.of(cursor);
                Assert.assertNotNull(batch);
                Assert.assertTrue(batch.ensureRows());
                final GenericRecordMetadata selectedMetadata = new GenericRecordMetadata();
                selectedMetadata.add(factory.getMetadata().getColumnMetadata(0));
                final BatchCopier selected = new BatchCopier(selectedMetadata);
                selected.clear(output);
                batch.copyTo(selected, 0, 3, output);
                Assert.assertEquals(3, output.getRowCount());
                record.of(output);
                for (int i = 0; i < 3; i++) {
                    record.setRow(i);
                    Assert.assertEquals(i + 1, record.getInt(0));
                }
                // a copy of every column keeps the error of the value too large to extract, which a read of it raises
                final BatchCopier all = new BatchCopier(factory.getMetadata());
                all.clear(output);
                batch.copyTo(all, 0, 3, output);
                Assert.assertEquals(3, output.getRowCount());
                record.of(output);
                record.setRow(1);
                Assert.assertEquals(2, record.getInt(0));
                final CairoException error = Assert.assertThrows(CairoException.class, () -> record.getVarcharA(1));
                TestUtils.assertContains(error.getFlyweightMessage(), "JSON UNNEST: value exceeds maximum size of 4096 bytes for column 's'");
                record.setRow(2);
                TestUtils.assertEquals("last", record.getVarcharA(1));
            } finally {
                sqlExecutionContext.setQueryEngine(QueryEngine.LEGACY);
            }
        });
    }

    @Test(timeout = 30_000)
    public void testOrderedProjectionAfterAsofSweep() throws Exception {
        final TestWorkerPool pool = new TestWorkerPool(4, WorkerPoolMode.FIBER_HOST);
        assertMemoryLeak(() -> TestUtils.execute(pool, (db, compiler, context) -> {
            context.setQueryEngine(QueryEngine.BATCH);
            db.execute("create table l as (select x id, (x%31)::int k, x::timestamp ts from long_sequence(26000)) timestamp(ts)", context);
            db.execute("create table r as (select x v, (x%31)::int k, x::timestamp ts from long_sequence(1000)) timestamp(ts)", context);
            final AtomicBooleanCircuitBreaker breaker = new AtomicBooleanCircuitBreaker(db);
            ((SqlExecutionContextImpl) context).with(breaker);
            final String sql = "select l.id, lpad(r.v::varchar,12,'0')::varchar v"
                    + " from l asof join ((select * from (r union all r) order by ts) timestamp(ts)) r on(k)";
            final StringSink plan = new StringSink();
            TestUtils.printSql(compiler, context, "explain " + sql, plan);
            Assert.assertTrue(plan.toString(), plan.toString().lines().anyMatch(line -> line.contains("Round Robin") && line.endsWith("4 |")));
            try (RecordCursorFactory factory = compiler.compile(sql, context).getRecordCursorFactory()) {
                for (int take : new int[]{5000, 26000, 1}) {
                    try (RecordCursor cursor = factory.getCursor(context)) {
                        for (int id = 1; id <= take; id++) {
                            Assert.assertTrue(cursor.hasNext());
                            Assert.assertEquals(id, cursor.getRecord().getLong(0));
                            final String text = cursor.getRecord().getVarcharA(1).toString();
                            Assert.assertEquals(12, text.length());
                            final int latest = Math.min(id, 1000);
                            Assert.assertEquals(latest - Math.floorMod(latest - id, 31), Long.parseLong(text));
                            if (id % 1023 == 0) {
                                cursor.setDeliveryPaused(true);
                                cursor.setDeliveryPaused(false);
                            }
                        }
                        if (take == 26000) {
                            Assert.assertFalse(cursor.hasNext());
                        } else if (take == 1) {
                            breaker.cancel();
                            final CairoException error = Assert.assertThrows(CairoException.class, () -> {
                                while (cursor.hasNext()) {
                                    cursor.getRecord().getLong(0);
                                }
                            });
                            Assert.assertTrue(error.isInterruption());
                        }
                    } finally {
                        breaker.reset();
                    }
                    TestUtils.assertEventually(() -> {
                        Assert.assertEquals(0, db.getBusyReaderCount());
                        Assert.assertEquals(0, pool.getFiberRuntime().getOutstandingTaskCount());
                    }, 5);
                }
            }
        }, new DefaultTestCairoConfiguration(temp.newFolder().getAbsolutePath()), LOG));
    }
}
