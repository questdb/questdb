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
import io.questdb.griffin.batch.ResultBatch;
import io.questdb.std.Unsafe;
import io.questdb.test.AbstractCairoTest;
import org.junit.Assert;
import org.junit.Test;

public class ResultBatchTest extends AbstractCairoTest {
    @Test
    public void testColumnReadThenRowReadShareCursorPosition() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table input as (select x from long_sequence(5000))");
            final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            try (RecordCursorFactory factory = select("select x from input");
                 RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                final ResultBatch.Output output = ((ResultBatch.Source) cursor).getResultOutput();
                Assert.assertNotNull(output);
                final ResultBatch batch = ResultBatch.of(cursor);
                Assert.assertNotNull(batch);
                Assert.assertTrue(batch.ensureRows());
                Assert.assertTrue(batch.canReadByColumn());
                Assert.assertNotNull(batch.denseColumn(0));
                final long address = batch.contiguousAddress(0, 3);
                Assert.assertNotEquals(0L, address);
                Assert.assertEquals(1L, Unsafe.getLong(address));
                final int firstBatchRows = batch.remaining();
                batch.skip(firstBatchRows);
                Assert.assertTrue(batch.ensureRows());
                Assert.assertFalse(output.hasRowFacade());

                final Record row = batch.peekRow(1);
                Assert.assertEquals(firstBatchRows + 2L, row.getLong(0));
                Assert.assertSame(row, cursor.getRecord());
                Assert.assertSame(row, batch.nextRow());
                Assert.assertEquals(firstBatchRows + 1L, row.getLong(0));
                Assert.assertTrue(batch.advanceRow());
                Assert.assertEquals(firstBatchRows + 2L, row.getLong(0));
            } finally {
                sqlExecutionContext.setQueryEngine(previousEngine);
            }
        });
    }

    @Test
    public void testCursorCanRequestRecordBeforeOrAfterFirstRow() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table input as (select x from long_sequence(3))");
            final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            try (RecordCursorFactory factory = select("select x, rnd_long() from input")) {
                try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                    final ResultBatch.Output output = ((ResultBatch.Source) cursor).getResultOutput();
                    Assert.assertNotNull(output);
                    Assert.assertTrue(cursor.hasNext());
                    Assert.assertTrue(cursor.hasNext());
                    Assert.assertFalse(output.hasRowFacade());
                    final Record row = cursor.getRecord();
                    Assert.assertEquals(2L, row.getLong(0));
                    Assert.assertTrue(cursor.hasNext());
                    Assert.assertEquals(3L, row.getLong(0));
                }
                try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                    final Record row = cursor.getRecord();
                    Assert.assertTrue(cursor.hasNext());
                    Assert.assertEquals(1L, row.getLong(0));
                }
            } finally {
                sqlExecutionContext.setQueryEngine(previousEngine);
            }
        });
    }

    @Test
    public void testDeferredColumnsCanBeStagedBeforeRequestingCursorRecord() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table input as (select x from long_sequence(3))");
            final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            try (RecordCursorFactory factory = select("select x, rnd_long() from input");
                 RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                final ResultBatch batch = ResultBatch.of(cursor);
                Assert.assertNotNull(batch);
                Assert.assertTrue(batch.ensureRows());
                Assert.assertFalse(batch.canReadByColumn());
                final ResultBatch.Output output = ((ResultBatch.Source) cursor).getResultOutput();
                Assert.assertNotNull(output);
                try (ResultBatch.StagedRows staged = batch.new StagedRows(factory.getMetadata(), sqlExecutionContext.getMemoryTracker())) {
                    staged.prepare(2);
                    Assert.assertNotNull(staged.denseColumn(0));
                    Assert.assertFalse(output.hasRowFacade());
                    Assert.assertEquals(2L, staged.rowAt(1).getLong(0));
                    Assert.assertFalse(output.hasRowFacade());
                    batch.skip(2);
                    staged.committed();
                    final Record row = cursor.getRecord();
                    Assert.assertSame(row, batch.nextRow());
                    Assert.assertEquals(3L, row.getLong(0));
                }
            } finally {
                sqlExecutionContext.setQueryEngine(previousEngine);
            }
        });
    }
}
