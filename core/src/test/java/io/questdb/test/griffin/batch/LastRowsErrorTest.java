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

import io.questdb.Metrics;
import io.questdb.PropertyKey;
import io.questdb.cairo.CairoEngine;
import io.questdb.cairo.CairoException;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.griffin.QueryEngine;
import io.questdb.griffin.SqlCompiler;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.mp.WorkerPoolMode;
import io.questdb.std.Rnd;
import io.questdb.std.str.StringSink;
import io.questdb.test.AbstractCairoTest;
import io.questdb.test.mp.TestWorkerPool;
import io.questdb.test.tools.TestUtils;
import org.junit.Assert;
import org.junit.Test;

import java.util.TreeSet;

/**
 * A LIMIT from the end over rows that fail: the query returns the last rows when enough of them follow the last row that
 * fails, and has its error otherwise, wherever the row lies in a batch, a morsel or a partition. A model of the table in
 * Java tells which.
 */
public class LastRowsErrorTest extends AbstractCairoTest {
    private static final String SHAPES = "arrays have incompatible shapes [leftShape=[3], rightShape=[2]]";

    @Test
    public void testFilter() throws Exception {
        testRows("SELECT id FROM t WHERE ((a * b)[1]::LONG % 3) = 0", 3, 1);
    }

    @Test
    public void testFilterAndSymbol() throws Exception {
        // the dictionary of a Parquet partition decides the first condition ahead of the rows
        testRows("SELECT id FROM t WHERE s = 'a' AND ((a * b)[1]::LONG % 2) = 0", 2, 1);
    }

    @Test
    public void testFilterAtMemoryLimits() throws Exception {
        // memory that runs out is no error of a row, wherever the filter needs it
        assertMemoryLeak(() -> {
            for (int workers : new int[]{1, 4}) {
                TestUtils.execute(new TestWorkerPool("last-rows", workers, Metrics.DISABLED, WorkerPoolMode.FIBER_HOST), (engine, compiler, context) -> {
                    engine.execute("CREATE TABLE t AS (SELECT x id, CASE WHEN x = 100 THEN ARRAY[1.0, 2, 3] ELSE ARRAY[x::DOUBLE, 1] END a, ARRAY[1.0, 1] b," +
                            " timestamp_sequence('2024-01-01', 1_000_000) ts FROM long_sequence(20_000)) TIMESTAMP(ts) PARTITION BY HOUR", context);
                    context.setQueryEngine(QueryEngine.BATCH);
                    final StringSink expected = new StringSink();
                    for (int id = 19_991; id <= 20_000; id++) {
                        expected.put(id).put('\n');
                    }
                    int failed = 0;
                    int completed = 0;
                    for (long limit = 256; completed < 50; limit += Math.max(256, limit / 64)) {
                        setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, limit);
                        try (RecordCursorFactory factory = compiler.compile("SELECT id FROM t WHERE (a * b)[1] > 0 LIMIT -10", context).getRecordCursorFactory()) {
                            for (int execution = 0; execution < 2; execution++) {
                                try (RecordCursor cursor = factory.getCursor(context)) {
                                    final StringSink actual = new StringSink();
                                    while (cursor.hasNext()) {
                                        actual.put(cursor.getRecord().getLong(0)).put('\n');
                                    }
                                    TestUtils.assertEquals("limit " + limit, expected, actual);
                                    completed++;
                                } catch (CairoException e) {
                                    Assert.assertTrue("limit " + limit + ": " + e.getFlyweightMessage(), e.isOutOfMemory());
                                    failed++;
                                }
                            }
                        } finally {
                            setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 0);
                        }
                    }
                    Assert.assertTrue("no limit was too small", failed > 0);
                    engine.execute("DROP TABLE t", context);
                }, configuration, LOG);
            }
        });
    }

    @Test
    public void testFilterOverUnnest() throws Exception {
        testRows("SELECT t.id FROM t, UNNEST(t.a * t.b) u(v) WHERE u.v <> 0 AND ((t.a * t.b)[1]::LONG % 5) = 0", 5, 2);
    }

    @Test
    public void testUnnest() throws Exception {
        testRows("SELECT t.id FROM t, UNNEST(t.a * t.b) u(v)", 1, 2);
    }

    @Test
    public void testUnnestOverFilter() throws Exception {
        testRows("SELECT t.id FROM t, UNNEST(t.a * t.b, t.b) u(v, w) WHERE t.id % 3 = 0", 3, 2);
    }

    private static void assertLastRows(CairoEngine engine, SqlCompiler compiler, SqlExecutionContext context, String sql, int rowCount, TreeSet<Integer> failing,
                                       int divisor, int copies, int limit) throws SqlException {
        // a row that the query does not evaluate fails nothing
        final int lastFailing = failing.isEmpty() ? 0 : failing.last();
        final StringSink expected = new StringSink();
        int count = 0;
        for (int id = rowCount; id > lastFailing && count < limit; id--) {
            for (int i = 0; id % divisor == 0 && i < copies && count < limit; i++, count++) {
                expected.put(id).put('\n');
            }
        }
        final StringSink actual = new StringSink();
        context.setQueryEngine(QueryEngine.BATCH);
        final String limited = sql + " LIMIT -" + limit;
        try (RecordCursorFactory factory = compiler.compile(limited, context).getRecordCursorFactory()) {
            for (int execution = 0; execution < 2; execution++) {
                final int[] ids = new int[limit];
                int rows = 0;
                try (RecordCursor cursor = factory.getCursor(context)) {
                    while (cursor.hasNext()) {
                        ids[rows++] = (int) cursor.getRecord().getLong(0);
                    }
                    Assert.assertTrue(limited + ", rows=" + rowCount + ", failing=" + failing, count == limit || failing.isEmpty());
                } catch (CairoException e) {
                    TestUtils.assertContains(e.getFlyweightMessage(), SHAPES);
                    Assert.assertTrue(limited + ", rows=" + rowCount + ", failing=" + failing, count < limit && !failing.isEmpty());
                    continue;
                }
                actual.clear();
                for (int i = rows - 1; i >= 0; i--) {
                    actual.put(ids[i]).put('\n');
                }
                TestUtils.assertEquals(limited, expected, actual);
            }
        }
    }

    /**
     * Compares the last rows of {@code sql} with those of the model. {@code sql} returns the id of each row that its
     * {@code divisor} divides {@code copies} times, and fails on the rows with arrays that do not fit, whose ids it divides.
     */
    private void testRows(String sql, int divisor, int copies) throws Exception {
        final Rnd rnd = TestUtils.generateRandom(LOG);
        assertMemoryLeak(() -> {
            for (int workers : new int[]{1, 4}) {
                TestUtils.execute(new TestWorkerPool("last-rows", workers, Metrics.DISABLED, WorkerPoolMode.FIBER_HOST), (engine, compiler, context) -> {
                    for (int rowCount : new int[]{1, 10, 1_500, 20_000}) {
                        for (int run = 0; run < 6; run++) {
                            final TreeSet<Integer> failing = new TreeSet<>();
                            final StringSink ids = new StringSink();
                            final int most = switch (run) {
                                case 0 -> 0;
                                case 1 -> 1;
                                default -> rnd.nextInt(40);
                            };
                            for (int i = 0; i < most; i++) {
                                final int id = (rnd.nextInt(rowCount) + 1) / divisor * divisor;
                                if (id > 0 && failing.add(id)) {
                                    ids.put(',').put(id);
                                }
                            }
                            engine.execute("DROP TABLE IF EXISTS t", context);
                            engine.execute("CREATE TABLE t AS (SELECT x id, CASE WHEN x IN (0" + ids + ") THEN ARRAY[1.0, 2, 3] ELSE ARRAY[x::DOUBLE, 1] END a," +
                                    " ARRAY[1.0, 1] b, CASE WHEN x % 2 = 0 THEN 'a' ELSE 'b' END::SYMBOL s, timestamp_sequence('2024-01-01', 1_000_000) ts" +
                                    " FROM long_sequence(" + rowCount + ")) TIMESTAMP(ts) PARTITION BY HOUR", context);
                            // a frame is less than a batch, or takes many
                            setProperty(PropertyKey.CAIRO_SQL_PAGE_FRAME_MAX_ROWS, rnd.nextBoolean() ? 1_000 : 100_000);
                            setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_MODE, rnd.nextBoolean() ? "io" : "mmap");
                            if (rnd.nextBoolean()) {
                                engine.execute("ALTER TABLE t CONVERT PARTITION TO PARQUET WHERE ts >= '2024-01-01'", context);
                            }
                            for (int limit : new int[]{1, 10, 1 + rnd.nextInt(rowCount), rowCount}) {
                                assertLastRows(engine, compiler, context, sql, rowCount, failing, divisor, copies, limit);
                            }
                            if (!failing.isEmpty()) {
                                // as many rows as follow the last one that fails, and one more
                                final int following = (rowCount / divisor - failing.last() / divisor) * copies;
                                if (following > 0) {
                                    assertLastRows(engine, compiler, context, sql, rowCount, failing, divisor, copies, following);
                                }
                                assertLastRows(engine, compiler, context, sql, rowCount, failing, divisor, copies, following + 1);
                            }
                        }
                    }
                }, configuration, LOG);
            }
        });
    }
}
