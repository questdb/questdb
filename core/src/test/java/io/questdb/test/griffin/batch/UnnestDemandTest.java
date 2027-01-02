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
import io.questdb.cairo.arr.ArrayView;
import io.questdb.cairo.sql.Record;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.griffin.QueryEngine;
import io.questdb.griffin.batch.PlanAnalysis.Metric;
import io.questdb.griffin.engine.functions.test.TestLatchedCounterFunctionFactory;
import io.questdb.std.str.StringSink;
import io.questdb.test.AbstractCairoTest;
import io.questdb.test.tools.TestUtils;
import org.junit.Assert;
import org.junit.Test;

/**
 * An UNNEST computes its lists for no more rows than its consumer needs, and no more of them at once than fit a batch.
 */
public class UnnestDemandTest extends AbstractCairoTest {
    private static final int ELEMENTS = 5;
    // the rows of t whose lists are empty, which come first
    private static final int EMPTY_ROWS = 100;

    @Test
    public void testListsBelowLimit() throws Exception {
        assertMemoryLeak(() -> {
            createTable();
            final String[] lists = {
                    "UNNEST(CASE WHEN test_latched_counter() THEN t.a ELSE t.b END) u(v)",
                    "UNNEST((CASE WHEN test_latched_counter() THEN t.j ELSE 'x' END) COLUMNS(v INT)) u(v)"
            };
            for (int kind = 0; kind < lists.length; kind++) {
                final String list = lists[kind];
                final boolean isDouble = kind == 0;
                final String sql = "SELECT t.id, u.v FROM t, " + list + " WHERE t.id > " + EMPTY_ROWS;
                // one row at first, and then those that its elements promise: 2 rows for the other 7 elements
                assertListsRead(sql + " LIMIT 12", 3, expectedRange(0, 12, isDouble));
                assertListsRead(sql + " LIMIT " + ELEMENTS, 1, expectedRange(0, ELEMENTS, isDouble));
                assertListsRead(sql + " LIMIT 10, 11", 3, expectedRange(10, 11, isDouble));
                // one element of a row passes the filter
                assertListsRead(sql + " AND u.v % " + ELEMENTS + " = 0 LIMIT 3", 3, expectedMultiples(3, isDouble));
                // every element of a row leads to all elements of another list
                assertListsRead("SELECT u.v, w.v FROM t, UNNEST(t.a) w(v), " + list + " WHERE t.id > " + EMPTY_ROWS + " LIMIT 11", 3, expectedCross(11, isDouble));
                // without elements each read takes as many rows as all before it: 1, 1, 2, 4, ..., 64
                assertListsRead("SELECT t.id, u.v FROM t, " + list + " LIMIT 3", 128, expectedRange(0, 3, isDouble));
            }
        });
    }

    @Test
    public void testRowsOfListsBelowLimit() throws Exception {
        assertMemoryLeak(() -> {
            createTable();
            for (String list : new String[]{"UNNEST(t.a) u(v)", "UNNEST(t.j COLUMNS(v INT)) u(v)"}) {
                final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
                sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
                try (RecordCursorFactory factory = select("EXPLAIN ANALYZE SELECT t.id, u.v FROM t, " + list + " LIMIT 7")) {
                    final StringSink plan = new StringSink();
                    print(factory, plan);
                    // the rows that the UNNEST put out
                    Assert.assertTrue(plan.toString(), plan.toString().lines().anyMatch(line -> line.contains("Unnest") && line.matches(".*\\| +7 \\|.*")));
                } finally {
                    sqlExecutionContext.setQueryEngine(previousEngine);
                }
            }
        });
    }

    @Test
    public void testSizeOfComputedLists() throws Exception {
        assertMemoryLeak(() -> {
            // a list takes 16_000 bytes, and those of a batch of 2_048 rows would take 32 MB
            execute("CREATE TABLE wide AS (SELECT x id, rnd_double_array(1, 0, 0, 2_000) a FROM long_sequence(4_000))");
            final String sql = "SELECT sum(u.v) v, count() c FROM wide, UNNEST(wide.a + wide.id) u(v)";
            final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            try {
                // Compute the independent reference sum and count directly from the stored arrays.
                double expectedSum = 0;
                long expectedCount = 0;
                try (RecordCursorFactory scanFactory = select("SELECT id, a FROM wide");
                     RecordCursor scanCursor = scanFactory.getCursor(sqlExecutionContext)) {
                    final Record record = scanCursor.getRecord();
                    final int arrayType = scanFactory.getMetadata().getColumnType(1);
                    while (scanCursor.hasNext()) {
                        final long id = record.getLong(0);
                        final ArrayView arr = record.getArray(1, arrayType);
                        final int len = arr.getFlatViewLength();
                        for (int i = 0; i < len; i++) {
                            expectedSum += arr.getDouble(i) + id;
                        }
                        expectedCount += len;
                    }
                }
                Assert.assertEquals(8_000_000L, expectedCount);

                try (RecordCursorFactory factory = select(sql)) {
                    final StringSink actual = new StringSink();
                    try (BatchMetrics metrics = BatchMetrics.open(); RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                        Assert.assertTrue(cursor.hasNext());
                        actual.put(Math.round(cursor.getRecord().getDouble(0))).put('\t').put(cursor.getRecord().getLong(1));
                        Assert.assertFalse(cursor.hasNext());
                        Assert.assertTrue("bytes=" + metrics.get(Metric.SIZED_BATCH_BYTES), metrics.get(Metric.SIZED_BATCH_BYTES) <= 16 << 20);
                        final long readRows = metrics.get(Metric.SIZED_READ_ROWS);
                        if (configuration.getBatchReadMode().isExplicit()) {
                            // Explicit IO splits its 16 MiB window budget in half across current + ahead windows (~524 rows).
                            Assert.assertTrue("rows=" + readRows, readRows > 500 && readRows < 525);
                        } else {
                            Assert.assertTrue("rows=" + readRows, readRows > 1_000 && readRows < 1_049);
                        }
                    }
                    TestUtils.assertEquals(Math.round(expectedSum) + "\t" + expectedCount, actual);
                }
            } finally {
                sqlExecutionContext.setQueryEngine(previousEngine);
            }
        });
    }

    @Test
    public void testJsonUnnestTimestampNanoPrecision() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE jts (id INT, j VARCHAR)");
            execute("""
                    INSERT INTO jts VALUES (1,
                        '[{"us":"2024-01-01T00:00:00.123456789Z","ns":"2024-01-01T00:00:00.123456789Z"},
                          {"us":1704067200123456,"ns":1704067200123456789},
                          {"us":"bad-ts","ns":"bad-ts"},
                          {"us":null,"ns":null}]')
                    """);
            final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            try {
                assertQuery("SELECT u.us, u.ns FROM jts, UNNEST(jts.j COLUMNS(us TIMESTAMP, ns TIMESTAMP_NS)) u")
                        .noLeakCheck()
                        .noRandomAccess()
                        .returns("""
                                us\tns
                                2024-01-01T00:00:00.123456Z\t2024-01-01T00:00:00.123456789Z
                                2024-01-01T00:00:00.123456Z\t2024-01-01T00:00:00.123456789Z
                                \t
                                \t
                                """);
            } finally {
                sqlExecutionContext.setQueryEngine(previousEngine);
            }
        });
    }

    @Test
    public void testOrderByLimitZeroBoundedMemory() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE big_sort AS (SELECT x id, rpad('p-' || x, 1024, 'x')::VARCHAR payload FROM long_sequence(20_000))");
            setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 1L << 20);
            final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            try {
                assertQuery("SELECT id, payload FROM big_sort ORDER BY payload, id LIMIT 0")
                        .noLeakCheck()
                        .noRandomAccess()
                        .returns("id\tpayload\n");
            } finally {
                sqlExecutionContext.setQueryEngine(previousEngine);
                setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 0L);
            }
        });
    }

    private static String expectedCross(int limit, boolean isDouble) {
        final StringSink sink = new StringSink();
        int count = 0;
        final int base = (EMPTY_ROWS + 1) * ELEMENTS;
        for (int w = 0; w < ELEMENTS && count < limit; w++) {
            final double wv = base - (ELEMENTS - 1 - w);
            for (int u = 0; u < ELEMENTS && count < limit; u++) {
                final int uv = base - (ELEMENTS - 1 - u);
                if (isDouble) {
                    sink.put((double) uv);
                } else {
                    sink.put(uv);
                }
                sink.put('\t').put(wv).put('\n');
                count++;
            }
        }
        return sink.toString();
    }

    private static String expectedMultiples(int limit, boolean isDouble) {
        final StringSink sink = new StringSink();
        for (int i = 0; i < limit; i++) {
            final int id = EMPTY_ROWS + 1 + i;
            final int v = id * ELEMENTS;
            sink.put(id).put('\t');
            if (isDouble) {
                sink.put((double) v);
            } else {
                sink.put(v);
            }
            sink.put('\n');
        }
        return sink.toString();
    }

    private static String expectedRange(int lo, int hi, boolean isDouble) {
        final StringSink sink = new StringSink();
        for (int idx = lo; idx < hi; idx++) {
            final int id = EMPTY_ROWS + 1 + idx / ELEMENTS;
            final int v = id * ELEMENTS - (ELEMENTS - 1 - idx % ELEMENTS);
            sink.put(id).put('\t');
            if (isDouble) {
                sink.put((double) v);
            } else {
                sink.put(v);
            }
            sink.put('\n');
        }
        return sink.toString();
    }

    private void assertListsRead(String sql, int expectedRows, String expected) throws Exception {
        final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
        sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
        try (RecordCursorFactory factory = select(sql)) {
            for (int run = 0; run < 2; run++) {
                TestLatchedCounterFunctionFactory.reset(null);
                final StringSink actual = new StringSink();
                print(factory, actual);
                TestUtils.assertEquals(sql, expected, actual);
                Assert.assertEquals(sql, expectedRows, TestLatchedCounterFunctionFactory.getCount());
            }
        } finally {
            sqlExecutionContext.setQueryEngine(previousEngine);
        }
    }

    private void createTable() throws Exception {
        // the lists of a row are the ELEMENTS numbers up to id * ELEMENTS
        final StringBuilder array = new StringBuilder("ARRAY[");
        final StringBuilder json = new StringBuilder("'['");
        for (int i = ELEMENTS - 1; i >= 0; i--) {
            array.append("(x * ").append(ELEMENTS).append(" - ").append(i).append(")::DOUBLE").append(i > 0 ? ", " : "]");
            json.append(" || '{\"v\":' || (x * ").append(ELEMENTS).append(" - ").append(i).append(") || '}").append(i > 0 ? ",'" : "]'");
        }
        execute("CREATE TABLE t AS (SELECT x id, CASE WHEN x > " + EMPTY_ROWS + " THEN " + array + " ELSE NULL::DOUBLE[] END a, ARRAY[0.0] b," +
                " (CASE WHEN x > " + EMPTY_ROWS + " THEN " + json + " ELSE '[]' END)::VARCHAR j FROM long_sequence(5_000))");
    }

    private void print(RecordCursorFactory factory, StringSink sink) throws Exception {
        try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
            while (cursor.hasNext()) {
                CursorPrinter.println(cursor.getRecord(), factory.getMetadata(), sink);
            }
        }
    }
}
