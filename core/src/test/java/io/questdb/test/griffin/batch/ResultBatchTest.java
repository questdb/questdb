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

import io.questdb.cairo.ImplicitCastException;
import io.questdb.cairo.sql.Record;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.griffin.QueryEngine;
import io.questdb.griffin.batch.ColumnView;
import io.questdb.griffin.batch.ResultBatch;
import io.questdb.std.Numbers;
import io.questdb.std.Unsafe;
import io.questdb.test.AbstractCairoTest;
import io.questdb.test.tools.TestUtils;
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

    @Test
    public void testRowsRaiseTheErrorOfTheirOwnCell() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE input AS (SELECT CASE WHEN x = 3 THEN 100 ELSE x END a FROM long_sequence(4))");
            final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            try (RecordCursorFactory factory = select("SELECT a, a::DECIMAL(2, 0) d FROM input");
                 RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                final Record row = cursor.getRecord();
                for (int i = 1; i <= 4; i++) {
                    Assert.assertTrue(cursor.hasNext());
                    Assert.assertEquals(i == 3 ? 100 : i, row.getLong(0));
                    if (i == 3) {
                        final ImplicitCastException error = Assert.assertThrows(ImplicitCastException.class, () -> row.getDecimal8(1));
                        TestUtils.assertContains(error.getFlyweightMessage(), "inconvertible value: 100 [LONG -> DECIMAL(2,0)]");
                    } else {
                        Assert.assertEquals(i, row.getDecimal8(1));
                    }
                }
                Assert.assertFalse(cursor.hasNext());
            } finally {
                sqlExecutionContext.setQueryEngine(previousEngine);
            }
        });
    }

    @Test
    public void testRowsReadTheColumnsOfTheirOwnBatch() throws Exception {
        assertMemoryLeak(() -> {
            // rows 1 to 6,000 lie in partitions without the columns i, s and g, rows 6,001 to 12,000 in later ones with them
            execute("CREATE TABLE input AS (SELECT x a, (x * 60_000_000)::TIMESTAMP ts FROM long_sequence(6_000)) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL");
            execute("ALTER TABLE input ADD COLUMN i INT, s SYMBOL, g SHORT");
            execute("INSERT INTO input SELECT x + 6_000, ((x + 6_000) * 60_000_000)::TIMESTAMP, x::INT, 's' || x % 3, (x % 1_000)::SHORT FROM long_sequence(6_000)");
            final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            try {
                // the rows lie one after another, one before another, in the order of a mapping, or all in one
                assertInputRows("SELECT a, i, s, g, 7::LONG c FROM input", 1, 12_000, 1);
                assertInputRows("SELECT a, i, s, g, 7::LONG c FROM input ORDER BY ts DESC", 12_000, 1, -1);
                assertInputRows("SELECT a, i, s, g, 7::LONG c FROM input WHERE a % 5 = 3", 3, 11_998, 5);
                assertInputRows("SELECT a, i, s, g, 7::LONG c FROM input WHERE a % 5 = 3 ORDER BY ts DESC", 11_998, 3, -5);
                assertInputRows("SELECT a, i, s, g, 7::LONG c FROM input ORDER BY a DESC", 12_000, 1, -1);
            } finally {
                sqlExecutionContext.setQueryEngine(previousEngine);
            }
        });
    }

    @Test
    public void testRowsReadTheirValuesWithoutTheColumns() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE input AS (SELECT x a, 10 * x b FROM long_sequence(4))");
            final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            try (RecordCursorFactory factory = select("SELECT a, b FROM input");
                 RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                final ResultBatch batch = ResultBatch.of(cursor);
                Assert.assertNotNull(batch);
                Assert.assertTrue(batch.ensureRows());
                Assert.assertEquals(4, batch.remaining());
                Assert.assertEquals(1L, batch.nextRow().getLong(0));
                // a read that looked at a column would find it absent, and read NULL
                for (int i = 0; i < 2; i++) {
                    final ColumnView column = batch.denseColumn(i);
                    Assert.assertNotNull(column);
                    column.ofAbsent();
                }
                for (long i = 2; i <= 4; i++) {
                    final Record row = batch.nextRow();
                    Assert.assertEquals(i, row.getLong(0));
                    Assert.assertEquals(10 * i, row.getLong(1));
                }
            } finally {
                sqlExecutionContext.setQueryEngine(previousEngine);
            }
        });
    }

    @Test
    public void testStagedRowsReadColumnsThatGrew() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE input AS (SELECT x FROM long_sequence(3_000))");
            final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            try (RecordCursorFactory factory = select("SELECT x, rnd_long() FROM input");
                 RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                final ResultBatch batch = ResultBatch.of(cursor);
                Assert.assertNotNull(batch);
                Assert.assertTrue(batch.ensureRows());
                Assert.assertFalse(batch.canReadByColumn());
                try (ResultBatch.StagedRows staged = batch.new StagedRows(factory.getMetadata(), sqlExecutionContext.getMemoryTracker())) {
                    for (int count = 1, n = batch.remaining(); ; count = Math.min(4 * count, n)) {
                        staged.prepare(count);
                        for (int row = 0; row < count; row++) {
                            Assert.assertEquals(row + 1L, staged.rowAt(row).getLong(0));
                        }
                        if (count == n) {
                            break;
                        }
                    }
                }
            } finally {
                sqlExecutionContext.setQueryEngine(previousEngine);
            }
        });
    }

    /**
     * Reads rows of {@code testRowsReadTheColumnsOfTheirOwnBatch}'s table whose column a runs from {@code first} to
     * {@code last} by {@code step}.
     */
    private void assertInputRows(String sql, long first, long last, long step) throws Exception {
        try (RecordCursorFactory factory = select(sql); RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
            final Record row = cursor.getRecord();
            for (long a = first; step > 0 ? a <= last : a >= last; a += step) {
                Assert.assertTrue(cursor.hasNext());
                Assert.assertEquals(a, row.getLong(0));
                final long x = a - 6_000;
                Assert.assertEquals(x > 0 ? (int) x : Numbers.INT_NULL, row.getInt(1));
                TestUtils.assertEquals(x > 0 ? "s" + x % 3 : null, row.getSymA(2));
                Assert.assertEquals(x > 0 ? (short) (x % 1_000) : 0, row.getShort(3));
                Assert.assertEquals(7L, row.getLong(4));
            }
            Assert.assertFalse(cursor.hasNext());
        }
    }
}
