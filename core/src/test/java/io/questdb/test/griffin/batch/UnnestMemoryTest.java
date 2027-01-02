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
import io.questdb.cairo.CairoException;
import io.questdb.cairo.CursorPrinter;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.griffin.QueryEngine;
import io.questdb.griffin.SqlCompiler;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.mp.WorkerPoolMode;
import io.questdb.std.str.StringSink;
import io.questdb.test.AbstractCairoTest;
import io.questdb.test.mp.TestWorkerPool;
import io.questdb.test.tools.TestUtils;
import org.junit.Assert;
import org.junit.Test;

/**
 * An UNNEST of large JSON documents under a memory limit: the drivers of a query need no more memory at once than one of
 * them alone, whatever reads their rows.
 */
public class UnnestMemoryTest extends AbstractCairoTest {
    // a parser takes six times the document of ~528 KiB; explicit IO also holds one ReadMemory buffer (~536 KiB with
    // alignment slack) on the active driver, while still leaving too little room for two concurrent ReadMemory buffers
    private static final long ONE_DOCUMENT_READ_BYTES = 640L << 10;
    private static final long ONE_DRIVER_BYTES = 4 << 20;
    private static final int ROWS = 24;

    @Test
    public void testDriversTakeTurns() throws Exception {
        assertMemoryLeak(() -> TestUtils.execute(new TestWorkerPool("unnest-memory", 4, Metrics.DISABLED, WorkerPoolMode.FIBER_HOST), (engine, compiler, context) -> {
            // each document has two elements, and the text of the first one takes almost all of it
            engine.execute("CREATE TABLE t AS (SELECT x id, ('[{\"v\":' || x || ',\"s\":\"' || rpad('', 524_000, 'a') || '\"},{\"v\":-1}]')::VARCHAR j," +
                    " timestamp_sequence('2024-01-01', 86_400_000_000) ts FROM long_sequence(" + ROWS + ")) TIMESTAMP(ts) PARTITION BY DAY", context);
            final StringSink rows = new StringSink();
            final StringSink groups = new StringSink();
            for (int id = 1; id <= ROWS; id++) {
                rows.put(id).put('\t').put(id).put('\n').put(id).put("\t-1\n");
                groups.put(id).put("\t2\t").put(id - 1).put('\n');
            }
            for (int run = 0; run < 3; run++) {
                assertRows(compiler, context, "SELECT t.id, u.v FROM t, UNNEST(t.j COLUMNS(v INT)) u", rows);
                assertRows(compiler, context, "SELECT t.id, count(*) c, sum(u.v) s FROM t, UNNEST(t.j COLUMNS(v INT)) u GROUP BY t.id ORDER BY t.id", groups);
                assertRows(compiler, context, "SELECT t.id, u.v FROM t, UNNEST(t.j COLUMNS(v INT)) u LIMIT -3",
                        ROWS - 1 + "\t-1\n" + ROWS + '\t' + ROWS + '\n' + ROWS + "\t-1\n");
            }
            final String sql = "SELECT sum(u.v) s FROM t, UNNEST(t.j COLUMNS(v INT)) u";
            assertRows(compiler, context, sql, (ROWS * (ROWS + 1) / 2 - ROWS) + "\n");
            // one driver has not enough either
            try {
                assertRows(compiler, context, sql, "", ONE_DRIVER_BYTES / 2);
                Assert.fail("a parser of a large document fits any limit");
            } catch (CairoException e) {
                Assert.assertTrue(e.getFlyweightMessage().toString(), e.isOutOfMemory());
            }
            assertRows(compiler, context, sql, (ROWS * (ROWS + 1) / 2 - ROWS) + "\n");
        }, configuration, LOG));
    }

    @Test
    public void testDriversWithDocumentsForManyBatches() throws Exception {
        // a driver keeps its document until all elements are out, and none that is ahead of the consumer holds up the others
        assertMemoryLeak(() -> TestUtils.execute(new TestWorkerPool("unnest-memory", 4, Metrics.DISABLED, WorkerPoolMode.FIBER_HOST), (engine, compiler, context) -> {
            final int elements = 8_000;
            final String element = "{\"v\":1,\"s\":\"" + "a".repeat(50) + "\"},";
            engine.execute("CREATE TABLE t AS (SELECT x id, ('[' || rpad('', " + elements * element.length() + ", '" + element + "') || '{\"v\":' || x || '}]')::VARCHAR j," +
                    " timestamp_sequence('2024-01-01', 86_400_000_000) ts FROM long_sequence(" + ROWS + ")) TIMESTAMP(ts) PARTITION BY DAY", context);
            final StringSink rows = new StringSink();
            final StringSink groups = new StringSink();
            for (int id = 1; id <= ROWS; id++) {
                for (int i = 0; i < elements; i++) {
                    rows.put(id).put("\t1\n");
                }
                rows.put(id).put('\t').put(id).put('\n');
                groups.put(id).put('\t').put(elements + 1).put('\t').put(elements + id).put('\n');
            }
            for (int run = 0; run < 3; run++) {
                assertRows(compiler, context, "SELECT t.id, u.v FROM t, UNNEST(t.j COLUMNS(v INT)) u", rows);
                assertRows(compiler, context, "SELECT t.id, count(*) c, sum(u.v) s FROM t, UNNEST(t.j COLUMNS(v INT)) u GROUP BY t.id ORDER BY t.id", groups);
                assertRows(compiler, context, "SELECT t.id, u.v FROM t, UNNEST(t.j COLUMNS(v INT)) u LIMIT -2", ROWS + "\t1\n" + ROWS + '\t' + ROWS + '\n');
                // the drivers drop documents that are not all out
                assertRows(compiler, context, "SELECT t.id, u.v FROM t, UNNEST(t.j COLUMNS(v INT)) u WHERE t.id > 5 LIMIT 2", "6\t1\n6\t1\n");
                assertRows(compiler, context, "SELECT count(*) c FROM (SELECT DISTINCT t.id, u.v FROM t, UNNEST(t.j COLUMNS(v INT)) u LIMIT 3)", "3\n");
            }
        }, configuration, LOG));
    }

    @Test
    public void testDriversTakeTurnsInAllSteps() throws Exception {
        // the arrays of a document are documents of the next UNNEST, which has more elements than a batch in each: a driver
        // keeps both, and the memory that it is short of is with any step of the others
        setProperty(PropertyKey.CAIRO_JSON_UNNEST_MAX_VALUE_SIZE, 1 << 20);
        assertMemoryLeak(() -> TestUtils.execute(new TestWorkerPool("unnest-memory", 4, Metrics.DISABLED, WorkerPoolMode.FIBER_HOST), (engine, compiler, context) -> {
            final int elements = 6_000;
            final String element = "{\\\"v\\\":1,\\\"s\\\":\\\"aaaaaaaaaaaaaaaa\\\"},";
            final String array = "'{\"a\":\"[' || rpad('', " + elements * element.length() + ", '" + element + "') || '{\\\"v\\\":' || x || '}]\"}'";
            engine.execute("CREATE TABLE t AS (SELECT x id, ('[' || " + array + " || ',' || " + array + " || ']')::VARCHAR j," +
                    " timestamp_sequence('2024-01-01', 86_400_000_000) ts FROM long_sequence(" + ROWS + ")) TIMESTAMP(ts) PARTITION BY DAY", context);
            final StringSink counts = new StringSink();
            for (int id = 1; id <= ROWS; id++) {
                counts.put(id).put('\t').put(2 * (elements + 1)).put('\t').put(2 * (elements + id)).put('\n');
            }
            for (int run = 0; run < 3; run++) {
                assertRows(compiler, context, "SELECT t.id, count(*) c, sum(u.v) s FROM t, UNNEST(t.j COLUMNS(a VARCHAR)) x, UNNEST(x.a COLUMNS(v INT)) u" +
                        " GROUP BY t.id ORDER BY t.id", counts, 2 * ONE_DRIVER_BYTES);
                assertRows(compiler, context, "SELECT t.id, u.v FROM t, UNNEST(t.j COLUMNS(a VARCHAR)) x, UNNEST(x.a COLUMNS(v INT)) u WHERE u.v > 1 LIMIT 3",
                        "2\t2\n2\t2\n3\t3\n", 2 * ONE_DRIVER_BYTES);
            }
        }, configuration, LOG));
    }

    @Test
    public void testRowsKeepTheTextsOfDocuments() throws Exception {
        // the short text of each row lies in the memory that its document took
        assertMemoryLeak(() -> TestUtils.execute(new TestWorkerPool("unnest-memory", 4, Metrics.DISABLED, WorkerPoolMode.FIBER_HOST), (engine, compiler, context) -> {
            engine.execute("CREATE TABLE t AS (SELECT x id, ('[{\"k\":\"a text of ' || x || '\",\"s\":\"' || rpad('', 524_000, 'a') || '\"},{\"k\":\"another text\"}]')::VARCHAR j," +
                    " timestamp_sequence('2024-01-01', 86_400_000_000) ts FROM long_sequence(" + ROWS + ")) TIMESTAMP(ts) PARTITION BY DAY", context);
            final StringSink rows = new StringSink();
            for (int id = 1; id <= ROWS; id++) {
                rows.put(id).put("\ta text of ").put(id).put('\n').put(id).put("\tanother text\n");
            }
            for (int run = 0; run < 3; run++) {
                assertRows(compiler, context, "SELECT t.id, u.k FROM t, UNNEST(t.j COLUMNS(k VARCHAR)) u", rows);
                assertRows(compiler, context, "SELECT t.id, u.k FROM t, UNNEST(t.j COLUMNS(k VARCHAR)) u ORDER BY t.id, u.k", rows);
            }
        }, configuration, LOG));
    }

    @Test
    public void testSmallRowsFollowedByOversizedRowUnderMemoryLimit() throws Exception {
        // Explicit-IO regression: when Window 0 holds small rows so current stays non-null while ahead starts,
        // Window 1 hitting an oversized row (> 64 KiB and > limit/16) must admit once current is drained
        // instead of deadlocking on 1 or multiple drivers, forward or backward, or under late filtering.
        setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_MODE, "io");
        for (int workers : new int[]{1, 4}) {
            final String table = "t_mixed_" + workers;
            assertMemoryLeak(() -> TestUtils.execute(new TestWorkerPool("oversized-io-" + workers, workers, Metrics.DISABLED, WorkerPoolMode.FIBER_HOST), (engine, compiler, context) -> {
                engine.execute(
                        "CREATE TABLE " + table + " AS (" +
                                "SELECT x id, " +
                                "CASE WHEN x = 1025 OR x = 2050 THEN rpad('', 600_000, 'x')::VARCHAR ELSE 'a'::VARCHAR END s, " +
                                "timestamp_sequence('2024-01-01', 60_000_000L) ts " +
                                "FROM long_sequence(2050)" +
                                ") TIMESTAMP(ts) PARTITION BY DAY",
                        context
                );
                // Forward full scan across small -> oversized -> small -> oversized transitions
                assertRows(
                        compiler,
                        context,
                        "SELECT count(*) c, sum(length(s)) tot FROM " + table,
                        "2050\t" + (2048L + 2L * 600_000L) + "\n",
                        ONE_DRIVER_BYTES
                );
                // Backward scan (LIMIT -3) ending on an oversized row
                assertRows(
                        compiler,
                        context,
                        "SELECT id, length(s) len FROM " + table + " LIMIT -3",
                        "2048\t1\n2049\t1\n2050\t600000\n",
                        ONE_DRIVER_BYTES
                );
                // Late-filter payload path selecting small + oversized rows
                assertRows(
                        compiler,
                        context,
                        "SELECT id, length(s) len FROM " + table + " WHERE id >= 1023 AND id <= 1026 ORDER BY id",
                        "1023\t1\n1024\t1\n1025\t600000\n1026\t1\n",
                        ONE_DRIVER_BYTES
                );
            }, configuration, LOG));
        }
    }

    private static void assertRows(SqlCompiler compiler, SqlExecutionContext context, String sql, CharSequence expected) throws SqlException {
        assertRows(compiler, context, sql, expected, ONE_DRIVER_BYTES);
    }

    private static void assertRows(SqlCompiler compiler, SqlExecutionContext context, String sql, CharSequence expected, long limit) throws SqlException {
        final long effectiveLimit = configuration.getBatchReadMode().isExplicit() && limit >= ONE_DRIVER_BYTES
                ? limit + ONE_DOCUMENT_READ_BYTES
                : limit;
        context.setQueryEngine(QueryEngine.BATCH);
        setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, effectiveLimit);
        try (
                RecordCursorFactory factory = compiler.compile(sql, context).getRecordCursorFactory();
                RecordCursor cursor = factory.getCursor(context)
        ) {
            final StringSink actual = new StringSink();
            while (cursor.hasNext()) {
                CursorPrinter.println(cursor.getRecord(), factory.getMetadata(), actual);
            }
            TestUtils.assertEquals(sql, expected, actual);
        } finally {
            setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 0);
        }
    }
}
