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
import io.questdb.griffin.batch.ResultBatch;
import io.questdb.griffin.engine.functions.test.TestLatchedCounterFunctionFactory;
import io.questdb.mp.continuation.TaskWait;
import io.questdb.std.Numbers;
import io.questdb.std.Rnd;
import io.questdb.std.str.StringSink;
import io.questdb.test.AbstractCairoTest;
import org.junit.Assert;
import org.junit.Test;

import java.util.Objects;
import java.util.concurrent.atomic.AtomicReference;

public class WindowPartitionKeyDemandTest extends AbstractCairoTest {

    @Test
    public void testCurrentPartitionKeysKeepTheirRandomAndFallibleGetterDemand() throws Exception {
        setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_WORKER_COUNT, 0);
        assertMemoryLeak(() -> {
            createInput();
            final QueryEngine previous = sqlExecutionContext.getQueryEngine();
            try {
                for (String frame : new String[]{"ROWS CURRENT ROW", "RANGE CURRENT ROW"}) {
                    for (String call : new String[]{
                            "sum(v)", "sum(v::DOUBLE)", "avg(v)", "avg(v,2)", "count(v)", "count(*)",
                            "min(v)", "max(v)", "ksum(v::DOUBLE)", "last_value(v)", "last_value(v) IGNORE NULLS"
                    }) {
                        final boolean readsKey = frame.startsWith("RANGE") && !"last_value(v)".equals(call);
                        final String randomSql = query(call, "rnd_int(1,4,0)", frame);
                        final Rnd reference = new Rnd(31, 902);
                        final String expected = rows(randomSql, QueryEngine.LEGACY, reference);
                        final long next = reference.nextLong();
                        sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
                        try (RecordCursorFactory factory = select(randomSql)) {
                            for (int open = 0; open < 2; open++) {
                                final Rnd random = new Rnd(31, 902);
                                sqlExecutionContext.setRandom(random);
                                final StringSink actual = new StringSink();
                                try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                                    CursorPrinter.println(cursor, factory.getMetadata(), actual, true, false);
                                }
                                Assert.assertEquals(randomSql, expected, actual.toString());
                                Assert.assertEquals(randomSql, next, random.nextLong());
                            }
                        }
                        final String fallible = query(call, "(CASE WHEN x=4 THEN 'bad_window_key' ELSE '1' END)::STRING::DECIMAL(30,0)", frame);
                        for (QueryEngine mode : new QueryEngine[]{QueryEngine.LEGACY, QueryEngine.BATCH}) {
                            if (readsKey) {
                                final RuntimeException failure = Assert.assertThrows(RuntimeException.class, () -> rows(fallible, mode, null));
                                Assert.assertTrue(failure.getMessage(), failure.getMessage().contains("bad_window_key"));
                            } else {
                                Assert.assertEquals(fallible, 14, rows(fallible, mode, null).lines().count());
                            }
                        }
                    }
                }
            } finally {
                sqlExecutionContext.setRandom(null);
                sqlExecutionContext.setQueryEngine(previous);
            }
        });
    }

    @Test
    public void testCurrentKeysAndNeighbouringWindowsParkAtTheObservedRow() throws Exception {
        setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_WORKER_COUNT, 0);
        assertMemoryLeak(() -> {
            createInput();
            execute("CREATE TABLE observed(ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
            final QueryEngine previous = sqlExecutionContext.getQueryEngine();
            try {
                for (String call : new String[]{"count(*)", "last_value(v)", "last_value(v) IGNORE NULLS", "rank()", "dense_rank()", "row_number()"}) {
                    final boolean ranks = call.equals("rank()") || call.equals("dense_rank()") || call.equals("row_number()");
                    for (String frame : ranks ? new String[]{""} : new String[]{"ROWS CURRENT ROW", "RANGE CURRENT ROW", "ROWS BETWEEN 3 PRECEDING AND CURRENT ROW"}) {
                        final String key = "CASE WHEN x<>4 OR (test_latched_counter() AND wait_wal_table('observed')) THEN x/3 END";
                        final String sql = query(call, key, frame);
                        TestLatchedCounterFunctionFactory.reset(null);
                        final String expected = rows(sql, QueryEngine.LEGACY, null);
                        final int visits = TestLatchedCounterFunctionFactory.getCount();
                        execute("INSERT INTO observed VALUES(1)");
                        TestLatchedCounterFunctionFactory.reset(null);
                        final AtomicReference<TaskWait> wake = new AtomicReference<>();
                        final TaskWait.Sink prior = TaskWait.enter(wake::set);
                        final StringSink actual = new StringSink();
                        int waits = 0;
                        sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
                        try (RecordCursorFactory factory = select(sql); RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                            final ResultBatch batch = Objects.requireNonNull(ResultBatch.of(cursor));
                            CursorPrinter.println(factory.getMetadata(), actual);
                            for (ResultBatch.Status status; (status = batch.poll()) != ResultBatch.Status.END; ) {
                                if (status == ResultBatch.Status.PENDING) {
                                    Assert.assertNotNull(wake.getAndSet(null));
                                    waits++;
                                    drainWalQueue();
                                } else if (status == ResultBatch.Status.FAILED) {
                                    throw batch.getFailure();
                                } else {
                                    while (batch.remaining() > 0) {
                                        CursorPrinter.println(batch.nextRow(), factory.getMetadata(), actual);
                                    }
                                }
                            }
                        } finally {
                            TaskWait.enter(prior);
                            drainWalQueue();
                        }
                        Assert.assertEquals(sql, expected, actual.toString());
                        Assert.assertEquals(sql, visits, TestLatchedCounterFunctionFactory.getCount());
                        Assert.assertEquals(sql, visits > 0 ? 1 : 0, waits);
                    }
                }
            } finally {
                TestLatchedCounterFunctionFactory.reset(null);
                sqlExecutionContext.setQueryEngine(previous);
            }
        });
    }

    @Test
    public void testPartitionedSiblingsKeepTheirKeyAndValueErrorOrder() throws Exception {
        setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_WORKER_COUNT, 0);
        assertMemoryLeak(() -> {
            createInput();
            final QueryEngine previous = sqlExecutionContext.getQueryEngine();
            try {
                for (boolean countFirst : new boolean[]{false, true}) {
                    final String counted = "CASE WHEN test_latched_counter() THEN x/3 END";
                    final String aggregate = "sum(v) OVER (PARTITION BY " + counted + " ORDER BY ts ROWS CURRENT ROW) s";
                    final String count = "count(*) OVER (PARTITION BY " + counted + " ORDER BY ts RANGE CURRENT ROW) n";
                    final String mixed = "SELECT x," + (countFirst ? count + "," + aggregate : aggregate + "," + count) + " FROM d";
                    TestLatchedCounterFunctionFactory.reset(null);
                    final String expected = rows(mixed, QueryEngine.LEGACY, null);
                    Assert.assertEquals(mixed, 13, TestLatchedCounterFunctionFactory.getCount());
                    TestLatchedCounterFunctionFactory.reset(null);
                    Assert.assertEquals(mixed, expected, rows(mixed, QueryEngine.BATCH, null));
                    Assert.assertEquals(mixed, 13, TestLatchedCounterFunctionFactory.getCount());

                    for (int keyRow : new int[]{3, 4, 5}) {
                        final String badKey = "(CASE WHEN x=" + keyRow + " THEN 'range_key_failed' ELSE '1' END)::STRING::DECIMAL(30,0)";
                        final String badValue = "(CASE WHEN x=4 THEN 'sum_value_failed' ELSE '1' END)::STRING::DECIMAL(30,0)";
                        final String sum = "sum(" + badValue + ") OVER (PARTITION BY " + badKey + " ORDER BY ts ROWS CURRENT ROW) s";
                        final String n = "count(*) OVER (PARTITION BY " + badKey + " ORDER BY ts RANGE CURRENT ROW) n";
                        final String sql = "SELECT x," + (countFirst ? n + "," + sum : sum + "," + n) + " FROM d";
                        final RuntimeException reference = Assert.assertThrows(RuntimeException.class, () -> rows(sql, QueryEngine.LEGACY, null));
                        final String expectedError = reference.getMessage().contains("range_key_failed") ? "range_key_failed" : "sum_value_failed";
                        Assert.assertTrue(reference.getMessage(), reference.getMessage().contains(expectedError));
                        final RuntimeException actual = Assert.assertThrows(RuntimeException.class, () -> rows(sql, QueryEngine.BATCH, null));
                        Assert.assertTrue(sql + " " + actual.getMessage(), actual.getMessage().contains(expectedError));
                    }
                }
            } finally {
                TestLatchedCounterFunctionFactory.reset(null);
                sqlExecutionContext.setQueryEngine(previous);
            }
        });
    }

    @Test
    public void testDeliveredWholeLastValueWithAnOppositelyOrderedTimeAverage() throws Exception {
        assertWholeLastWithTimeAverage(false);
    }

    @Test
    public void testSortedWholeLastValueWithAnOppositelyOrderedTimeAverage() throws Exception {
        assertWholeLastWithTimeAverage(true);
    }

    private static void assertWholeLastRows(String sql, boolean partitioned, int[] expected) throws Exception {
        for (QueryEngine mode : new QueryEngine[]{QueryEngine.LEGACY, QueryEngine.BATCH}) {
            sqlExecutionContext.setQueryEngine(mode);
            try (RecordCursorFactory factory = select(sql)) {
                for (int open = 0; open < 2; open++) {
                    int rows = 0;
                    try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                        while (cursor.hasNext()) {
                            final int id = (int) cursor.getRecord().getLong(0);
                            Assert.assertEquals(++rows, id);
                            Assert.assertEquals(mode + " " + sql, expected[partitioned ? id % 2 : 0], cursor.getRecord().getInt(1));
                        }
                    }
                    Assert.assertEquals(sql, 7, rows);
                }
            }
        }
    }

    private static void assertWholeLastWithTimeAverage(boolean sorted) throws Exception {
        assertMemoryLeak(() -> {
            execute("""
                    CREATE TABLE mixed_windows AS (
                        SELECT x id, (x % 2)::INT k, (3 * x % 8)::INT g,
                               (CASE WHEN x IN (1, 7) THEN NULL ELSE x END)::INT v,
                               (CASE x WHEN 1 THEN NULL WHEN 7 THEN 'seven' ELSE 'ab' END)::SYMBOL sym,
                               timestamp_sequence(0, 1_000_000) ts
                        FROM long_sequence(7)
                    ) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL
                    """);
            final QueryEngine saved = sqlExecutionContext.getQueryEngine();
            try {
                final String average = "avg(id::DOUBLE, 'second', 12, k + 1) OVER (PARTITION BY k ORDER BY ts DESC) w";
                for (String argument : new String[]{"v", "v::STRING::INT", "length(sym)"}) {
                    for (boolean partitioned : new boolean[]{false, true}) {
                        for (boolean ignoreNulls : new boolean[]{false, true}) {
                            final String last = "last_value(" + argument + ")" + (ignoreNulls ? " IGNORE NULLS" : "")
                                    + " OVER (" + (partitioned ? "PARTITION BY k " : "") + "ORDER BY " + (sorted ? "g DESC" : "ts")
                                    + " ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING) value";
                            final int[] expected = terminalValues(argument, sorted, partitioned, ignoreNulls);
                            for (String calls : new String[]{last + ", " + average, average + ", " + last}) {
                                assertWholeLastRows("SELECT id, value::INT, w FROM (SELECT id, " + calls + " FROM mixed_windows) ORDER BY id",
                                        partitioned, expected);
                            }
                        }
                    }
                }
            } finally {
                sqlExecutionContext.setQueryEngine(saved);
            }
        });
    }

    private static int[] terminalValues(String argument, boolean sorted, boolean partitioned, boolean ignoreNulls) {
        final int[] expected = {Numbers.INT_NULL, Numbers.INT_NULL};
        final int[] terminal = {-1, -1};
        for (int id = 1; id <= 7; id++) {
            final int key = partitioned ? id % 2 : 0;
            final int position = sorted ? 8 - (3 * id % 8) : id;
            final int value = argument.equals("length(sym)") ? (id == 1 ? -1 : id == 7 ? 5 : 2)
                    : id == 1 || id == 7 ? Numbers.INT_NULL : id;
            if (position > terminal[key] && (!ignoreNulls || value != Numbers.INT_NULL)) {
                terminal[key] = position;
                expected[key] = value;
            }
        }
        return expected;
    }

    private static void createInput() throws Exception {
        execute("CREATE TABLE d AS (SELECT x, ((x-1)/2)::TIMESTAMP ts, "
                + "(CASE WHEN x%4<>0 THEN x END)::DECIMAL(30,0) v FROM long_sequence(13)) TIMESTAMP(ts)");
    }

    private static String query(String call, String key, String frame) {
        return "SELECT x," + call + " OVER (PARTITION BY " + key + " ORDER BY ts " + frame + ") FROM d";
    }

    private static String rows(String sql, QueryEngine mode, Rnd random) throws Exception {
        sqlExecutionContext.setQueryEngine(mode);
        try (RecordCursorFactory factory = select(sql)) {
            if (random != null) {
                sqlExecutionContext.setRandom(random);
            }
            final StringSink result = new StringSink();
            try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                CursorPrinter.println(cursor, factory.getMetadata(), result, true, false);
            }
            return result.toString();
        }
    }
}
