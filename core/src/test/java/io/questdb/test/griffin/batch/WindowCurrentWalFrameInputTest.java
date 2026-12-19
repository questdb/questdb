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
import io.questdb.cairo.CursorPrinter;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.griffin.QueryEngine;
import io.questdb.griffin.batch.BatchTestHooks;
import io.questdb.griffin.batch.ResultBatch;
import io.questdb.griffin.engine.functions.test.TestLatchedCounterFunctionFactory;
import io.questdb.mp.continuation.TaskWait;
import io.questdb.std.str.StringSink;
import io.questdb.test.AbstractCairoTest;
import org.junit.Assert;
import org.junit.Test;

import java.util.Objects;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

public class WindowCurrentWalFrameInputTest extends AbstractCairoTest {
    private static final String CURRENT = "ROWS BETWEEN CURRENT ROW AND CURRENT ROW";

    @Test
    public void testComputedPartitionsAndCurrentFramesReadOnlyReachedRows() throws Exception {
        setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_WORKER_COUNT, 0);
        assertMemoryLeak(() -> {
            createInput();
            final QueryEngine previous = sqlExecutionContext.getQueryEngine();
            final AtomicInteger bindings = observeBindings();
            try {
                for (String frame : new String[]{CURRENT, "RANGE BETWEEN CURRENT ROW AND CURRENT ROW",
                        "RANGE BETWEEN 3 PRECEDING AND 1 PRECEDING"}) {
                    for (String call : new String[]{"sum($)", "avg($)", "avg($,2)", "count($)",
                            "last_value($)", "last_value($) IGNORE NULLS"}) {
                        for (int at : new int[]{2, 5}) {
                            final String value = "CASE WHEN x<>" + at + " OR wait_wal_table('observed') THEN v END";
                            final String sql = "SELECT x," + call.replace("$", value)
                                    + " OVER (PARTITION BY x/3 ORDER BY ts " + frame + ") FROM d LIMIT 3";
                            compareAfterWait(sql, at == 2 ? 1 : 0);
                        }
                    }
                }
                Assert.assertEquals(0, bindings.get());
            } finally {
                engine.getBatchTestHooks().setCompileObserver(null);
                sqlExecutionContext.setQueryEngine(previous);
            }
        });
    }

    @Test
    public void testEarlierCurrentValueErrorKeepsItsOrderAgainstAWaitingSibling() throws Exception {
        setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_WORKER_COUNT, 0);
        assertMemoryLeak(() -> {
            createInput();
            final QueryEngine previous = sqlExecutionContext.getQueryEngine();
            try {
                for (boolean waitingFirst : new boolean[]{false, true}) {
                    for (int row : new int[]{2, 3, 4}) {
                        final String invalid = "sum((CASE WHEN x=3 THEN 'current_value_error' ELSE '1' END)::STRING::DECIMAL(30,0)) OVER w bad";
                        final String waiting = "count(CASE WHEN x<>" + row + " OR wait_wal_table('observed') THEN v END) OVER w n";
                        final String sql = "SELECT x," + (waitingFirst ? waiting + "," + invalid : invalid + "," + waiting)
                                + " FROM d WINDOW w AS (PARTITION BY x/3 ORDER BY ts " + CURRENT + ")";
                        TestLatchedCounterFunctionFactory.reset(null);
                        sqlExecutionContext.setQueryEngine(QueryEngine.LEGACY);
                        final String reference = sql.replace("wait_wal_table('observed')", "test_latched_counter()");
                        final int[] prefix = {0};
                        final RuntimeException old = Assert.assertThrows(RuntimeException.class, () -> {
                            try (RecordCursorFactory factory = select(reference); RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                                final StringSink sink = new StringSink();
                                while (cursor.hasNext()) {
                                    CursorPrinter.println(cursor.getRecord(), factory.getMetadata(), sink);
                                    prefix[0]++;
                                }
                            }
                        });
                        Assert.assertTrue(old.getMessage(), old.getMessage().contains("current_value_error"));
                        final int visits = TestLatchedCounterFunctionFactory.getCount();
                        sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
                        try (RecordCursorFactory factory = select(sql)) {
                            makeWalPending();
                            final int[] events = {0, 0};
                            try {
                                final RuntimeException actual = Assert.assertThrows(RuntimeException.class, () -> readBatch(factory, null, events));
                                Assert.assertTrue(actual.getMessage(), actual.getMessage().contains("current_value_error"));
                            } finally {
                                drainWalQueue();
                            }
                            Assert.assertEquals(sql, visits, events[0]);
                            Assert.assertEquals(sql, prefix[0], events[1]);
                        }
                    }
                }
            } finally {
                TestLatchedCounterFunctionFactory.reset(null);
                sqlExecutionContext.setQueryEngine(previous);
            }
        });
    }

    private static void compareAfterWait(String sql, int waits) throws Exception {
        final String expected = referenceRows(sql);
        sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
        try (RecordCursorFactory factory = select(sql)) {
            makeWalPending();
            final StringSink actual = new StringSink();
            final int[] events = {0, 0};
            try {
                readBatch(factory, actual, events);
            } finally {
                drainWalQueue();
            }
            Assert.assertEquals(sql, waits, events[0]);
            Assert.assertEquals(sql, expected, actual.toString());
        }
    }

    private static void createInput() throws Exception {
        execute("CREATE TABLE observed(ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
        execute("CREATE TABLE d AS (SELECT x, ((x-1)/2)::TIMESTAMP ts, "
                + "(CASE WHEN x%4<>0 AND x<=10 THEN x END)::DECIMAL(30,0) v FROM long_sequence(13)) TIMESTAMP(ts)");
    }

    private static void makeWalPending() throws Exception {
        sqlExecutionContext.setQueryEngine(QueryEngine.LEGACY);
        execute("INSERT INTO observed VALUES (1)");
        sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
    }

    private static AtomicInteger observeBindings() {
        final AtomicInteger bindings = new AtomicInteger();
        engine.getBatchTestHooks().setCompileObserver(new BatchTestHooks.CompileObserver() {
            @Override
            public void onGenerate() { }
            @Override
            public void onJitCompile() { }
            @Override
            public void onJitSerialize() { }
            @Override
            public void onLegacyWindow() {
                bindings.incrementAndGet();
            }
        });
        return bindings;
    }

    private static void readBatch(RecordCursorFactory factory, StringSink rows, int[] events) throws Exception {
        final AtomicReference<TaskWait> registration = new AtomicReference<>();
        final TaskWait.Sink prior = TaskWait.enter(registration::set);
        try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
            final ResultBatch batch = Objects.requireNonNull(ResultBatch.of(cursor));
            if (rows != null) {
                CursorPrinter.println(factory.getMetadata(), rows);
            }
            for (ResultBatch.Status status; (status = batch.poll()) != ResultBatch.Status.END; ) {
                if (status == ResultBatch.Status.PENDING) {
                    Assert.assertNotNull(registration.getAndSet(null));
                    events[0]++;
                    drainWalQueue();
                } else {
                    if (status == ResultBatch.Status.FAILED) {
                        throw batch.getFailure();
                    }
                    Assert.assertEquals(ResultBatch.Status.READY, status);
                    while (batch.remaining() > 0) {
                        if (rows == null) {
                            batch.nextRow();
                        } else {
                            CursorPrinter.println(batch.nextRow(), factory.getMetadata(), rows);
                        }
                        events[1]++;
                    }
                }
            }
        } finally {
            TaskWait.enter(prior);
        }
    }

    private static String referenceRows(String sql) throws Exception {
        sqlExecutionContext.setQueryEngine(QueryEngine.LEGACY);
        final StringSink expected = new StringSink();
        try (RecordCursorFactory factory = select(sql)) {
            try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                CursorPrinter.println(cursor, factory.getMetadata(), expected, true, false);
            }
        }
        return expected.toString();
    }
}
