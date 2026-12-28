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
import io.questdb.griffin.batch.BatchTestHooks;
import io.questdb.mp.WorkerPoolMode;
import io.questdb.std.MemoryTag;
import io.questdb.std.Unsafe;
import io.questdb.std.str.StringSink;
import io.questdb.test.AbstractCairoTest;
import io.questdb.test.mp.TestWorkerPool;
import io.questdb.test.tools.TestUtils;
import org.junit.Assert;
import org.junit.Test;

import java.util.concurrent.atomic.AtomicLong;

/**
 * An ORDER BY over the groups of a GROUP BY keeps where the groups are, and reads their other columns for the rows that it
 * emits, unless GROUPING SETS spread the groups over several tables. The LEGACY engine is the reference of the rows, and the
 * bytes of the texts that the sort copies tell whether it kept the groups or their columns.
 */
public class SortedGroupsTest extends AbstractCairoTest {
    private static final String[] ORDERS = {
            " ORDER BY n DESC, k LIMIT 10",
            " ORDER BY n, k DESC LIMIT -10",
            " ORDER BY k LIMIT 5, 4_000",
            " ORDER BY k DESC",
            " ORDER BY n, k",
    };

    @Test
    public void testAggregatesWithMemoryForEachGroup() throws Exception {
        assertOnWorkers((workers, compiler, context) -> {
            for (String order : ORDERS) {
                assertCopies(0, "SELECT j k, count() n, string_agg(s, ',') t, count_distinct(v) d, approx_percentile(w, 0.5) p, array_agg(w) a FROM t GROUP BY j" + order, compiler, context);
            }
        });
    }

    @Test
    public void testCostlySortKeys() throws Exception {
        // a sort of all groups keeps the results that it orders them by, as the kernel computes one from all values of the group
        assertOnWorkers((workers, compiler, context) -> {
            final String groups = "SELECT j k, count() n, string_agg(u, ',') t, string_agg(s, ',') r FROM t GROUP BY j";
            context.setQueryEngine(QueryEngine.LEGACY);
            final long textBytes;
            try (RecordCursorFactory factory = compiler.compile("SELECT sum(16 + length(t)) FROM (" + groups + ")", context).getRecordCursorFactory()) {
                textBytes = Long.parseLong(rows(factory, context).trim());
            }
            assertCopies(2 * textBytes, groups + " ORDER BY t, k", compiler, context);
            assertCopies(2 * textBytes, groups + " ORDER BY n, t DESC, k", compiler, context);
            assertCopies(0, groups + " ORDER BY t DESC, k LIMIT 20", compiler, context);
            // the texts may be too much for a query with a limit
            setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 1L << 30);
            try {
                assertCopies(0, groups + " ORDER BY t, k", compiler, context);
            } finally {
                setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 0);
            }
            for (String order : new String[]{" ORDER BY p, k", " ORDER BY m DESC, k", " ORDER BY d, a, k", " ORDER BY p, m, d, a, k", " ORDER BY p DESC, k LIMIT 30"}) {
                assertCopies(0, "SELECT j k, percentile_cont(w, 0.3) p, mode(z) m, approx_count_distinct(v) d, approx_percentile(w, 0.5) a, min(u) t FROM t GROUP BY j" + order, compiler, context);
                // the sort keys alone
                assertCopies(0, "SELECT percentile_disc(w, 0.7) p, mode(w) m, approx_count_distinct(v) d, approx_median(w) a, j k FROM t GROUP BY j" + order, compiler, context);
            }
            // fixed-size costly sort keys (three DOUBLEs = 24 bytes/group) are copied into OrderBy rather than located,
            // and dropping the non-costly column j empties the located set so SortedRows omits the locator column and RowFetch
            final String cheapSql = "SELECT j k, min(v::DOUBLE) p, max(v::DOUBLE) m, avg(v::DOUBLE) a FROM t GROUP BY j ORDER BY p, m, a";
            final String withLocatedSql = "SELECT j k, percentile_cont(v::DOUBLE, 0.3) p, mode(v::DOUBLE) m, approx_percentile(v::DOUBLE, 0.5) a FROM t GROUP BY j ORDER BY p, m, a";
            final String withoutLocatedSql = "SELECT percentile_cont(v::DOUBLE, 0.3) p, mode(v::DOUBLE) m, approx_percentile(v::DOUBLE, 0.5) a FROM t GROUP BY j ORDER BY p, m, a";
            final String medianOnlySql = "SELECT percentile_disc(v::DOUBLE, 0.7) p, mode(v::DOUBLE) m, approx_median(v::DOUBLE) a FROM t GROUP BY j ORDER BY p, m, a";
            final String longWithLocatedSql = "SELECT min(v % 1) k, approx_count_distinct(v) d FROM t GROUP BY j ORDER BY d";
            final String longWithoutLocatedSql = "SELECT approx_count_distinct(v) d FROM t GROUP BY j ORDER BY d";
            for (String sql : new String[]{cheapSql, withLocatedSql, withoutLocatedSql, medianOnlySql, longWithLocatedSql, longWithoutLocatedSql}) {
                Assert.assertTrue(sql, assertRows(sql, compiler, context) > 0);
            }
        });
        // Isolated 1-worker FIBER_HOST measurement on 32_768 groups: the 8-byte locator column alone is 262_144 bytes
        // and four copied DOUBLE sort keys are 1_048_576 bytes. No time passes, so that one driver reads all rows alone and the
        // chunks of a second one do not blur the difference.
        setCurrentMicros(0);
        assertMemoryLeak(() -> TestUtils.execute(
                new TestWorkerPool("sorted-groups-costly", 1, Metrics.DISABLED, WorkerPoolMode.FIBER_HOST),
                (engine, compiler, context) -> {
                    engine.execute("""
                            CREATE TABLE t32 AS (
                                SELECT x v, x j
                                FROM long_sequence(32_768)
                            )""", context);
                    final long groupsCount = 32_768;
                    // Four DOUBLE sort keys (32 bytes/row) keep stride=32 when located is empty vs stride=40 with the 8-byte locator.
                    final String cheapSql = "SELECT j k, min(v::DOUBLE) p, max(v::DOUBLE) m, avg(v::DOUBLE) a, sum(v::DOUBLE) b FROM t32 GROUP BY j ORDER BY p, m, a, b";
                    final String withLocatedSql = "SELECT j k, percentile_cont(v::DOUBLE, 0.3) p, mode(v::DOUBLE) m, approx_percentile(v::DOUBLE, 0.5) a, approx_median(v::DOUBLE) b FROM t32 GROUP BY j ORDER BY p, m, a, b";
                    final String withoutLocatedSql = "SELECT percentile_cont(v::DOUBLE, 0.3) p, mode(v::DOUBLE) m, approx_percentile(v::DOUBLE, 0.5) a, approx_median(v::DOUBLE) b FROM t32 GROUP BY j ORDER BY p, m, a, b";
                    final String discOnlySql = "SELECT percentile_disc(v::DOUBLE, 0.7) p, mode(v::DOUBLE) m, approx_median(v::DOUBLE) a, approx_percentile(v::DOUBLE, 0.5) b FROM t32 GROUP BY j ORDER BY p, m, a, b";
                    final String longWithLocatedSql = "SELECT min(v % 1) k, approx_count_distinct(v) d FROM t32 GROUP BY j ORDER BY d";
                    final String longWithoutLocatedSql = "SELECT approx_count_distinct(v) d FROM t32 GROUP BY j ORDER BY d";
                    final long cheapBytes = assertSortedBytes(cheapSql, MemoryTag.NATIVE_TREE_CHAIN, compiler, context);
                    final long withLocatedBytes = assertSortedBytes(withLocatedSql, MemoryTag.NATIVE_TREE_CHAIN, compiler, context);
                    final long withoutLocatedBytes = assertSortedBytes(withoutLocatedSql, MemoryTag.NATIVE_TREE_CHAIN, compiler, context);
                    final long discOnlyBytes = assertSortedBytes(discOnlySql, MemoryTag.NATIVE_TREE_CHAIN, compiler, context);
                    Assert.assertTrue("costly keys copied with located j: withLocated=" + withLocatedBytes + ", cheap=" + cheapBytes,
                            withLocatedBytes - cheapBytes >= groupsCount * 4 * Double.BYTES);
                    Assert.assertTrue("costly keys copied without located columns: withoutLocated=" + withoutLocatedBytes + ", cheap=" + cheapBytes,
                            withoutLocatedBytes - cheapBytes >= groupsCount * 4 * Double.BYTES);
                    Assert.assertTrue("percentile_disc/approx_median copied: discOnly=" + discOnlyBytes + ", cheap=" + cheapBytes,
                            discOnlyBytes - cheapBytes >= groupsCount * 4 * Double.BYTES);
                    // When located is empty, OrderBy drops the 8-byte locator column (stride 40 -> 32, saving 262_144 bytes).
                    Assert.assertTrue("empty located omits locator column in OrderBy: withLocated=" + withLocatedBytes + ", withoutLocated=" + withoutLocatedBytes,
                            withLocatedBytes - withoutLocatedBytes >= groupsCount * Long.BYTES / 4);
                    // With a fixed-size key decoded from sort entries (LONG), empty located drops StoredRows entirely.
                    final long longWithLocated = assertSortedBytes(longWithLocatedSql, MemoryTag.NATIVE_TREE_CHAIN, compiler, context);
                    final long longWithoutLocated = assertSortedBytes(longWithoutLocatedSql, MemoryTag.NATIVE_TREE_CHAIN, compiler, context);
                    Assert.assertTrue("empty located drops StoredRows locator: withLocated=" + longWithLocated + ", withoutLocated=" + longWithoutLocated,
                            longWithLocated - longWithoutLocated >= groupsCount * Long.BYTES / 4);
                    engine.execute("DROP ALL", context);
                },
                configuration,
                LOG
        ));
    }

    @Test
    public void testErrorOfAGroup() throws Exception {
        assertOnWorkers((workers, compiler, context) -> {
            // the sum of the group 5 is too large
            final String sql = "SELECT v % 9 k, count() n, sum(CASE WHEN v % 9 = 5 THEN 9e75::DECIMAL(76, 0) ELSE 1::DECIMAL(76, 0) END) s FROM t GROUP BY k ORDER BY k LIMIT ";
            context.setQueryEngine(QueryEngine.BATCH);
            try (RecordCursorFactory factory = compiler.compile(sql + "5", context).getRecordCursorFactory()) {
                final StringBuilder expected = new StringBuilder();
                for (int k = 0; k < 5; k++) {
                    final int count = 20_000 / 9 + (k > 0 && k <= 20_000 % 9 ? 1 : 0);
                    expected.append(k).append('\t').append(count).append('\t').append(count).append('\n');
                }
                Assert.assertEquals(expected.toString(), rows(factory, context));
            }
            for (String limit : new String[]{"6", "5, 6", "-4", "9"}) {
                try (RecordCursorFactory factory = compiler.compile(sql + limit, context).getRecordCursorFactory()) {
                    rows(factory, context);
                    Assert.fail(limit);
                } catch (CairoException e) {
                    TestUtils.assertContains(e.getFlyweightMessage(), "sum aggregation failed: Overflow in addition");
                    Assert.assertEquals(sql.indexOf("sum("), e.getPosition());
                }
            }
        });
    }

    @Test
    public void testGroupingSets() throws Exception {
        assertOnWorkers((workers, compiler, context) -> {
            for (String order : ORDERS) {
                final String sql = "SELECT u k, z, count() n, max(w) m FROM t GROUP BY ROLLUP(u, z)" + order.replace(", k", ", k, z").replace("BY k", "BY k, z");
                Assert.assertTrue(sql, assertRows(sql, compiler, context) > 0);
            }
        });
    }

    @Test
    public void testGroupsByBuildRow() throws Exception {
        assertOnWorkers((workers, compiler, context) -> {
            for (String order : ORDERS) {
                assertCopies(0, "SELECT d.id k, d.name, count() n, sum(t.w) s, d.city FROM t JOIN d ON t.j = d.id GROUP BY d.id, d.name, d.city" + order, compiler, context);
                // the sort reads a key that the number of the row leads to
                assertCopies(0, "SELECT d.name k, count() n, d.id, d.city FROM t JOIN d ON t.j = d.id GROUP BY d.id, d.name, d.city" + order, compiler, context);
            }
            assertCopies(0, "SELECT sum(t.w) s, d.city FROM t JOIN d ON t.j = d.id GROUP BY d.id, d.name, d.city ORDER BY s DESC, d.id LIMIT 10", compiler, context);
        });
    }

    @Test
    public void testKeys() throws Exception {
        assertOnWorkers((workers, compiler, context) -> {
            for (String key : new String[]{"j", "v", "u", "s", "z", "e", "v::DECIMAL(40, 2)", "ts"}) {
                for (String order : ORDERS) {
                    assertCopies(0, "SELECT " + key + " k, count() n, sum(w) s, min(v) a, max(u) b FROM t GROUP BY k" + order, compiler, context);
                    assertCopies(0, "SELECT z, " + key + " k, u, count() n, sum(w) s FROM t GROUP BY z, k, u ORDER BY k, u DESC, z" + (order.contains("LIMIT") ? order.substring(order.indexOf(" LIMIT")) : ""), compiler, context);
                }
            }
        });
    }

    @Test
    public void testNoGroups() throws Exception {
        assertOnWorkers((workers, compiler, context) -> {
            assertCopies(0, "SELECT u k, count() n, max(w) m FROM t WHERE v < 0 GROUP BY u ORDER BY n, k LIMIT 10", compiler, context);
            assertCopies(0, "SELECT u k, count() n, max(w) m FROM t GROUP BY u ORDER BY n, k LIMIT 0", compiler, context);
            assertCopies(0, "SELECT u k, count() n, max(w) m FROM t GROUP BY u ORDER BY n, k LIMIT 100_000, 100_010", compiler, context);
        });
    }

    @Test
    public void testStagesBetweenGroupsAndSort() throws Exception {
        assertOnWorkers((workers, compiler, context) -> {
            for (String order : ORDERS) {
                assertCopies(0, "SELECT u k, count() n, max(w) m, sum(v) s FROM t GROUP BY u HAVING sum(v) % 3 > 0" + order, compiler, context);
                assertRows("SELECT k, n, m || k t, s * n x FROM (SELECT u k, count() n, max(w) m, sum(v) s FROM t GROUP BY u)" + order, compiler, context);
                // under another operator
                assertRows("SELECT k % 7 a, count() c, sum(n) d, max(t) e FROM (SELECT j k, count() n, max(u) t FROM t GROUP BY j" + order + ") GROUP BY a ORDER BY a", compiler, context);
            }
        });
    }

    /**
     * Expects the rows of LEGACY, and that the sorts of the query copy {@code bytes} bytes of texts in its two executions, with
     * the entry of 16 bytes that a long text has.
     */
    private static void assertCopies(long bytes, String sql, SqlCompiler compiler, SqlExecutionContext context) throws SqlException {
        final BatchTestHooks hooks = context.getCairoEngine().getBatchTestHooks();
        final AtomicLong copied = new AtomicLong();
        hooks.setRetainedCopyObserver(copied::addAndGet);
        try {
            assertRows(sql, compiler, context);
        } finally {
            hooks.setRetainedCopyObserver(null);
        }
        Assert.assertEquals(sql, bytes, copied.get());
    }

    private static void assertOnWorkers(WorkerTest test) throws Exception {
        for (int workers : new int[]{1, 4}) {
            assertMemoryLeak(() -> TestUtils.execute(
                    new TestWorkerPool("sorted-groups", workers, Metrics.DISABLED, WorkerPoolMode.FIBER_HOST),
                    (engine, compiler, context) -> {
                        // the drivers of an execution share few rows too
                        engine.getBatchTestHooks().setSmallDataShared(workers > 1);
                        engine.execute(
                                """
                                        CREATE TABLE t AS (
                                            SELECT x v, (x * 7) % 6_000 j, (x % 97)::DOUBLE w, ('a longer text ' || x % 5_000)::VARCHAR u, ('s' || x % 11)::SYMBOL s,
                                                (x % 5)::INT z, 'a text ' || x % 3_000 e, (x % 4_000 * 1_000_000)::TIMESTAMP ts
                                            FROM long_sequence(20_000)
                                        )""",
                                context
                        );
                        engine.execute("CREATE TABLE d AS (SELECT x id, ('the name of ' || x)::VARCHAR name, 'the city of ' || x % 100 city FROM long_sequence(5_000))", context);
                        test.run(workers, compiler, context);
                        engine.execute("DROP ALL", context);
                    },
                    configuration,
                    LOG
            ));
        }
    }

    /**
     * Expects the rows that LEGACY returns, twice from one factory, and returns how many characters they have.
     */
    private static int assertRows(String sql, SqlCompiler compiler, SqlExecutionContext context) throws SqlException {
        final String expected;
        final QueryEngine previousEngine = context.getQueryEngine();
        context.setQueryEngine(QueryEngine.LEGACY);
        try (RecordCursorFactory factory = compiler.compile(sql, context).getRecordCursorFactory()) {
            expected = rows(factory, context);
        }
        context.setQueryEngine(QueryEngine.BATCH);
        try (RecordCursorFactory factory = compiler.compile(sql, context).getRecordCursorFactory()) {
            for (int i = 0; i < 2; i++) {
                TestUtils.assertEquals(sql, expected, rows(factory, context));
            }
        } finally {
            context.setQueryEngine(previousEngine);
        }
        return expected.length();
    }

    private static long assertSortedBytes(String sql, int memoryTag, SqlCompiler compiler, SqlExecutionContext context) throws SqlException {
        final String expected;
        final QueryEngine previousEngine = context.getQueryEngine();
        context.setQueryEngine(QueryEngine.LEGACY);
        try (RecordCursorFactory factory = compiler.compile(sql, context).getRecordCursorFactory()) {
            expected = rows(factory, context);
        }
        context.setQueryEngine(QueryEngine.BATCH);
        long firstExecutionBytes = 0;
        final long factoryBaseline = Unsafe.getMemUsedByTag(memoryTag);
        try (RecordCursorFactory factory = compiler.compile(sql, context).getRecordCursorFactory()) {
            final StringSink sink = new StringSink();
            for (int i = 0; i < 2; i++) {
                sink.clear();
                final long before = Unsafe.getMemUsedByTag(memoryTag);
                try (RecordCursor cursor = factory.getCursor(context)) {
                    Assert.assertTrue(sql, cursor.hasNext());
                    final long delta = Unsafe.getMemUsedByTag(memoryTag) - before;
                    if (i == 0) {
                        firstExecutionBytes = delta;
                    }
                    CursorPrinter.println(cursor.getRecord(), factory.getMetadata(), sink);
                    while (cursor.hasNext()) {
                        CursorPrinter.println(cursor.getRecord(), factory.getMetadata(), sink);
                    }
                }
                TestUtils.assertEquals(sql, expected, sink);
            }
        } finally {
            context.setQueryEngine(previousEngine);
        }
        Assert.assertEquals("factory close must release kept memory for " + sql, factoryBaseline, Unsafe.getMemUsedByTag(memoryTag));
        return firstExecutionBytes;
    }

    private static String rows(RecordCursorFactory factory, SqlExecutionContext context) throws SqlException {
        final StringSink sink = new StringSink();
        try (RecordCursor cursor = factory.getCursor(context)) {
            CursorPrinter.println(cursor, factory.getMetadata(), sink, false, false);
        }
        return sink.toString();
    }

    @FunctionalInterface
    private interface WorkerTest {
        void run(int workers, SqlCompiler compiler, SqlExecutionContext context) throws Exception;
    }
}
