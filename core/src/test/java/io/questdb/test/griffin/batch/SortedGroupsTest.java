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
import io.questdb.cairo.CursorPrinter;
import io.questdb.cairo.sql.AtomicBooleanCircuitBreaker;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.griffin.QueryEngine;
import io.questdb.griffin.SqlCompiler;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.SqlExecutionContextImpl;
import io.questdb.griffin.batch.BatchTestHooks;
import io.questdb.mp.WorkerPoolMode;
import io.questdb.std.MemoryTag;
import io.questdb.std.MemoryTracker;
import io.questdb.std.MemoryTrackerWorkload;
import io.questdb.std.Unsafe;
import io.questdb.std.str.StringSink;
import io.questdb.test.AbstractCairoTest;
import io.questdb.test.mp.TestWorkerPool;
import io.questdb.test.tools.TestUtils;
import org.junit.Assert;
import org.junit.Test;

import java.util.concurrent.atomic.AtomicInteger;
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
                    // With a fixed-size key decoded from sort entries (LONG), Naming::Locator coexists with told keys,
                    // so BOTH longWithLocated and longWithoutLocated drop StoredRows entirely (no 8-byte locator row store).
                    final long longWithLocated = assertSortedBytes(longWithLocatedSql, MemoryTag.NATIVE_TREE_CHAIN, compiler, context);
                    final long longWithoutLocated = assertSortedBytes(longWithoutLocatedSql, MemoryTag.NATIVE_TREE_CHAIN, compiler, context);
                    Assert.assertTrue("Naming::Locator with told LONG key drops StoredRows: withLocated=" + longWithLocated
                                    + ", withoutLocated=" + longWithoutLocated,
                            Math.abs(longWithLocated - longWithoutLocated) < groupsCount * Long.BYTES / 4);
                    Assert.assertTrue("both omit StoredRows relative to copied DOUBLE keys: withLocated=" + longWithLocated
                                    + ", doubleWithLocated=" + withLocatedBytes,
                            withLocatedBytes - longWithLocated >= groupsCount * 4 * Double.BYTES);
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
    public void testGroupsFreeingWithToTopAssertQueryMemoryLimitAndCancel() throws Exception {
        final int groupCount = 300_000;
        final String groups = "SELECT v, k, count() n, sum(v) s, min(v) a, max(v) b, first(k) f FROM big GROUP BY v, k";
        // Verify AbstractCairoTest.assertQuery().returns(...) (which runs cursor.toTop() and cursor invariants)
        assertMemoryLeak(() -> {
            execute("CREATE TABLE big AS (SELECT x * 7 % " + groupCount + " v, x % 1_000 k FROM long_sequence(" + groupCount + "))");
            final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
            try {
                sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
                assertQuery(groups + " ORDER BY v LIMIT 5").returns("""
                        v\tk\tn\ts\ta\tb\tf
                        0\t0\t1\t0\t0\t0\t0
                        1\t143\t1\t1\t1\t1\t143
                        2\t286\t1\t2\t2\t2\t286
                        3\t429\t1\t3\t3\t3\t429
                        4\t572\t1\t4\t4\t4\t572
                        """);
                assertQuery("SELECT sum(n) n, sum(s) s, sum(a) a, sum(b) b FROM (" + groups + ")").returns("""
                        n\ts\ta\tb
                        300000\t44999850000\t44999850000\t44999850000
                        """);
                assertQuery("SELECT /*+ PARALLEL(1) */ v, k, count() n, sum(v) s FROM big GROUP BY v, k ORDER BY v LIMIT 5").returns("""
                        v\tk\tn\ts
                        0\t0\t1\t0
                        1\t143\t1\t1
                        2\t286\t1\t2
                        3\t429\t1\t3
                        4\t572\t1\t4
                        """);
            } finally {
                sqlExecutionContext.setQueryEngine(previousEngine);
                execute("DROP TABLE big");
            }
        });

        // Memory limit (generous + tight OOM) and mid-execution cancellation on both 1 and 4 workers
        assertOnWorkers((workers, compiler, context) -> {
            context.getCairoEngine().execute("CREATE TABLE big AS (SELECT x * 7 % " + groupCount + " v, x % 1_000 k FROM long_sequence(" + groupCount + "))", context);
            final String limitSql = groups + " ORDER BY v LIMIT 10";
            final String batchSortSql = "SELECT v, k, n, s, a, b, f, systimestamp() >= 0 r FROM (" + groups + ") ORDER BY v LIMIT 10";
            final String sumSql = "SELECT sum(n) n, sum(s) s FROM (" + groups + ")";
            final String p1Groups = groups.replaceFirst("SELECT ", "SELECT /*+ PARALLEL(1) */ ");

            // Generous memory limit succeeds with zero leaked tracked bytes
            setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 256L << 20);
            try (
                    MemoryTracker tracker = context.getCairoEngine().getMemoryTrackerProvider().acquire(context.getSecurityContext(), 1, MemoryTrackerWorkload.QUERY);
                    SqlExecutionContextImpl limited = new SqlExecutionContextImpl(context.getCairoEngine(), workers)
            ) {
                limited.with(context.getSecurityContext(), null, null, -1, null);
                limited.setMemoryTracker(tracker);
                limited.setQueryEngine(QueryEngine.BATCH);
                assertRowsWithToTop(limitSql, compiler, limited);
                Assert.assertEquals(0, tracker.getUsed());
                assertRowsWithToTop(sumSql, compiler, limited);
                Assert.assertEquals(0, tracker.getUsed());
            } finally {
                setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 0);
            }

            // Too-tight memory limit fails cleanly with OOM and zero leaked bytes, and subsequent execution succeeds
            setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 2L << 20);
            try (
                    MemoryTracker tracker = context.getCairoEngine().getMemoryTrackerProvider().acquire(context.getSecurityContext(), 1, MemoryTrackerWorkload.QUERY);
                    SqlExecutionContextImpl tight = new SqlExecutionContextImpl(context.getCairoEngine(), workers)
            ) {
                tight.with(context.getSecurityContext(), null, null, -1, null);
                tight.setMemoryTracker(tracker);
                tight.setQueryEngine(QueryEngine.BATCH);
                try (RecordCursorFactory factory = compiler.compile(limitSql, tight).getRecordCursorFactory()) {
                    rows(factory, tight);
                    Assert.fail("expected OOM for " + limitSql);
                } catch (CairoException e) {
                    Assert.assertTrue(e.getFlyweightMessage().toString(), e.isOutOfMemory());
                }
                Assert.assertEquals(0, tracker.getUsed());
            } finally {
                setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 0);
            }
            assertRowsWithToTop(limitSql, compiler, context);

            // (i) Mid-execution cancellation after reading rows of a 300k-group un-ordered query, where
            // some partitions are already freed and most remain unfreed, on both HashGroupsInput and PARALLEL(1) HashGroupBy.
            setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 256L << 20);
            try (
                    MemoryTracker tracker = context.getCairoEngine().getMemoryTrackerProvider().acquire(context.getSecurityContext(), 1, MemoryTrackerWorkload.QUERY);
                    SqlExecutionContextImpl cancelled = new SqlExecutionContextImpl(context.getCairoEngine(), workers)
            ) {
                final AtomicBooleanCircuitBreaker breaker = new AtomicBooleanCircuitBreaker(context.getCairoEngine());
                cancelled.with(context.getSecurityContext(), null, null, -1, breaker);
                cancelled.setMemoryTracker(tracker);
                cancelled.setQueryEngine(QueryEngine.BATCH);
                for (String sql : new String[]{groups, p1Groups}) {
                    try (RecordCursorFactory factory = compiler.compile(sql, cancelled).getRecordCursorFactory()) {
                        try (RecordCursor cursor = factory.getCursor(cancelled)) {
                            int read = 0;
                            while (read < 5_000 && cursor.hasNext()) {
                                cursor.getRecord();
                                read++;
                            }
                            Assert.assertEquals(5_000, read);
                            breaker.cancel();
                            while (cursor.hasNext()) {
                                cursor.getRecord();
                            }
                            Assert.fail("expected mid-scan cancellation for " + sql);
                        } catch (CairoException e) {
                            Assert.assertTrue(e.getFlyweightMessage().toString(), e.isInterruption());
                        } finally {
                            breaker.reset();
                        }
                        Assert.assertEquals(0, tracker.getUsed());
                        // The same factory executes cleanly after cancellation.
                        int count = 0;
                        try (RecordCursor cursor = factory.getCursor(cancelled)) {
                            while (cursor.hasNext()) {
                                cursor.getRecord();
                                count++;
                            }
                        }
                        Assert.assertEquals(groupCount, count);
                    }
                    Assert.assertEquals(0, tracker.getUsed());
                }

                // (ii) Deterministic mid-free-round cancellation on both SortedInput (LocalSinks) and BatchSort (completeAlone).
                final BatchTestHooks hooks = context.getCairoEngine().getBatchTestHooks();
                final CountingCircuitBreaker counting = new CountingCircuitBreaker(context.getCairoEngine());
                final String[] freeRoundQueries = {limitSql, batchSortSql};
                for (int i = 0; i < freeRoundQueries.length; i++) {
                    final String sql = freeRoundQueries[i];
                    final boolean isSortedInput = i == 0;
                    final String expected;
                    final QueryEngine previousEngine = context.getQueryEngine();
                    context.setQueryEngine(QueryEngine.LEGACY);
                    try (RecordCursorFactory refFactory = compiler.compile(sql, context).getRecordCursorFactory()) {
                        expected = rows(refFactory, context);
                    } finally {
                        context.setQueryEngine(previousEngine);
                    }
                    cancelled.with(context.getSecurityContext(), null, null, -1, counting);
                    try (RecordCursorFactory factory = compiler.compile(sql, cancelled).getRecordCursorFactory()) {
                        counting.reset(isSortedInput);
                        hooks.setRetainedCopyObserver(_ -> counting.arm(128));
                        try (RecordCursor cursor = factory.getCursor(cancelled)) {
                            while (cursor.hasNext()) {
                                cursor.getRecord();
                            }
                            Assert.fail("expected free-round cancellation for " + sql);
                        } catch (CairoException e) {
                            Assert.assertTrue(e.getFlyweightMessage().toString(), e.isInterruption());
                        } finally {
                            hooks.setRetainedCopyObserver(null);
                        }
                        Assert.assertTrue("expected copyObserver to arm breaker before free round for " + sql, counting.isArmed());
                        final int checks = counting.getChecks();
                        if (isSortedInput) {
                            Assert.assertTrue("workers=" + workers + " checks=" + checks + " for " + sql,
                                    checks >= 128 && checks < 256);
                        } else {
                            Assert.assertEquals("workers=" + workers + " for " + sql, 128, checks);
                        }
                        Assert.assertEquals(0, tracker.getUsed());

                        // The same factory executes cleanly after mid-free-round cancellation.
                        counting.reset(isSortedInput);
                        TestUtils.assertEquals(sql, expected, rows(factory, cancelled));
                    }
                    Assert.assertEquals(0, tracker.getUsed());
                }
            } finally {
                setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 0);
            }
            assertRowsWithToTop(limitSql, compiler, context);
        });
    }

    /**
     * The drivers free the groups that no one reads again: those that a LIMIT leaves out, and those that the operator above
     * the groups has read, across multi-worker and single-worker ({@code PARALLEL(1)}) plans, and {@code cursor.toTop()}
     * re-executes cleanly.
     */
    @Test
    public void testGroupsThatNoOneReadsAgainAreFreed() throws Exception {
        final int groupCount = 300_000;
        // the two keys and five numbers
        final long groupBytes = groupCount * 7L * Long.BYTES;
        final String groups = "SELECT v, k, count() n, sum(v) s, min(v) a, max(v) b, first(k) f FROM big GROUP BY v, k";
        final String[] allFreedQueries = {
                // no group is left
                groups + " ORDER BY v LIMIT 400_000, 400_010",
                groups + " HAVING count() > 10 ORDER BY v LIMIT 10",
                "SELECT sum(n) n, sum(s) s, sum(a) a, sum(b) b, sum(f) f FROM (" + groups + ")",
        };
        final String[] limitKeptQueries = {
                groups + " ORDER BY v LIMIT 1",
                groups + " ORDER BY v LIMIT 10",
                groups + " ORDER BY k DESC, v LIMIT 7, 20",
                groups + " ORDER BY s LIMIT -10",
                groups + " HAVING v % 3 = 0 ORDER BY b DESC LIMIT 1",
        };
        assertOnWorkers((workers, compiler, context) -> {
            context.getCairoEngine().execute(
                    "CREATE TABLE big AS (" +
                            "SELECT x * 7 % " + groupCount + " v, x % 1_000 k, " +
                            "('text ' || x % 1_000)::VARCHAR e, " +
                            "('s' || x % 37)::SYMBOL sym, " +
                            "(x % 97)::DOUBLE w " +
                            "FROM long_sequence(" + groupCount + "))",
                    context
            );
            context.getCairoEngine().execute(
                    "CREATE TABLE big_d AS (" +
                            "SELECT x - 1 id, x * 13 val, ('name-' || x)::VARCHAR name " +
                            "FROM long_sequence(250_000))",
                    context
            );
            context.getCairoEngine().execute(
                    "CREATE TABLE big_skew_r AS (" +
                            "SELECT CASE WHEN x <= 290_000 THEN 0L ELSE x - 290_000 END k, x n " +
                            "FROM long_sequence(290_100))",
                    context
            );
            // the order of all groups needs each of them
            final long all = usedAtFirstRow(groups + " ORDER BY v", compiler, context);
            Assert.assertTrue("all " + all, all > groupBytes);
            for (String sql : allFreedQueries) {
                assertRowsWithToTop(sql, compiler, context);
                final long used = usedAtFirstRow(sql, compiler, context);
                // every partition is freed; only driver[0] scratch and the empty grouping shell remain
                Assert.assertTrue("workers=" + workers + " " + sql + ", used=" + used + " of all=" + all, used < (4L << 20) && used * 6 < all);
            }
            for (String sql : limitKeptQueries) {
                assertRowsWithToTop(sql, compiler, context);
                final long used = usedAtFirstRow(sql, compiler, context);
                // only the few partitions holding the kept rows remain
                Assert.assertTrue("workers=" + workers + " " + sql + ", used=" + used + " of all=" + all, used < all / 3);
            }
            // Boundary LIMIT 2_048 (all parts kept, keep() exits early) and LIMIT 2_049 (rowCount > BATCH_ROW_COUNT)
            // both retain partitions compared to LIMIT 10.
            final long used10 = usedAtFirstRow(groups + " ORDER BY v LIMIT 10", compiler, context);
            for (String boundarySql : new String[]{groups + " ORDER BY v LIMIT 2_048", groups + " ORDER BY v LIMIT 2_049"}) {
                assertRowsWithToTop(boundarySql, compiler, context);
                final long used = usedAtFirstRow(boundarySql, compiler, context);
                Assert.assertTrue("workers=" + workers + " " + boundarySql + ", used=" + used + ", all=" + all + ", used10=" + used10,
                        used > all / 2 && used > used10 * 3);
            }

            // BatchSort (sortsInDrivers == false via volatile systimestamp() payload) over HashGroupsInput + RetainedGroups
            final String batchSortSql = "SELECT v, k, n, s, a, b, f, systimestamp() >= 0 r FROM (" + groups + ") ORDER BY v LIMIT 10";
            TestUtils.assertContains(explain(groups + " ORDER BY v LIMIT 10", false, compiler, context), "Partial Top K");
            Assert.assertFalse("expected BatchSort without Partial Top K", explain(batchSortSql, false, compiler, context).contains("Partial Top K"));
            assertRowsWithToTop(batchSortSql, compiler, context);
            final long batchSortUsed = usedAtFirstRow(batchSortSql, compiler, context);
            Assert.assertTrue("workers=" + workers + " batchSortUsed=" + batchSortUsed + " of all=" + all, batchSortUsed < all / 3);

            // BuildRowNumbers (isNumbered == true, NUMBER_SET = 1) at >= 4 MiB scale
            final String numberedBase = "SELECT d.id, d.val, count() n, sum(b.v) s, min(b.v) a, max(b.v) m, first(b.k) f FROM big b JOIN big_d d ON b.v = d.id GROUP BY d.id, d.val";
            TestUtils.assertContains(explain(numberedBase + " ORDER BY d.id LIMIT 10", true, compiler, context), "grouped by: build row");
            final long numberedFull = usedAtFirstRow(numberedBase + " ORDER BY d.id", compiler, context);
            final long numberedLimit = usedAtFirstRow(numberedBase + " ORDER BY d.id LIMIT 10", compiler, context);
            Assert.assertTrue("workers=" + workers + " numberedFull=" + numberedFull + ", numberedLimit=" + numberedLimit,
                    numberedFull > (10L << 20) && numberedLimit < numberedFull / 3);
            assertRowsWithToTop(numberedBase + " ORDER BY d.id LIMIT 10", compiler, context);
            assertRowsWithToTop("SELECT d.id, d.name, count() n, sum(b.v) s FROM big b JOIN big_d d ON b.v = d.id GROUP BY d.id, d.name ORDER BY d.id LIMIT 10", compiler, context);

            // SELECT DISTINCT (calls = [], state_size == 0) at >= 4 MiB scale
            final String distinctBase = "SELECT DISTINCT v, k, v + 1 a, v + 2 b FROM big";
            final long distinctFull = usedAtFirstRow(distinctBase + " ORDER BY v", compiler, context);
            final long distinctLimit = usedAtFirstRow(distinctBase + " ORDER BY v LIMIT 10", compiler, context);
            Assert.assertTrue("workers=" + workers + " distinctFull=" + distinctFull + ", distinctLimit=" + distinctLimit,
                    distinctFull > (8L << 20) && distinctLimit < distinctFull / 3);
            assertRowsWithToTop(distinctBase + " ORDER BY v LIMIT 10", compiler, context);
            assertRowsWithToTop("SELECT DISTINCT v, k FROM big ORDER BY v LIMIT 10", compiler, context);

            // Var-size LIMIT 10 queries: memory drops well below each query's own full-order baseline.
            // Driver-side aggregate/non-lasting arenas stay shared in Grouped.sources for kept rows, so
            // var-size aggregates and computed keys free > 50% while lasting native VARCHAR keys free > 67%.
            final String[][] varSizeQueries = {
                    {"SELECT v, count() n, string_agg(e, ',') t, count_distinct(k) d FROM big GROUP BY v", "2"},
                    {"SELECT v, count() n, array_agg(w) a, count_distinct(k) d FROM big GROUP BY v", "2"},
                    {"SELECT v, e, count() n FROM big GROUP BY v, e", "3"},
                    {"SELECT v, ('dyn-' || v)::VARCHAR d, count() n FROM big GROUP BY v, d", "2"},
                    {"SELECT v, e::STRING s, count() n FROM big GROUP BY v, s", "2"},
            };
            for (String[] entry : varSizeQueries) {
                final String base = entry[0];
                final int factor = Integer.parseInt(entry[1]);
                final String limitSql = base + " ORDER BY v LIMIT 10";
                assertRowsWithToTop(limitSql, compiler, context);
                final long fullUsed = usedAtFirstRow(base + " ORDER BY v", compiler, context);
                final long limitUsed = usedAtFirstRow(limitSql, compiler, context);
                Assert.assertTrue("workers=" + workers + " " + limitSql + ", limitUsed=" + limitUsed + " of fullUsed=" + fullUsed,
                        fullUsed > (8L << 20) && limitUsed * factor < fullUsed);
            }

            // HashGroupBy multi-morsel openMorsel() -> groups.restart() after groups.freePart(part) under RowPartitioning
            final String rowPartSql = "SELECT v, k, m, count(*) c FROM (SELECT v, k, max(w) m FROM big GROUP BY v, k) GROUP BY v, k, m ORDER BY v LIMIT 10";
            TestUtils.assertContains(explain(rowPartSql, false, compiler, context), "finds each group in one part of its input");
            assertRowsWithToTop(rowPartSql, compiler, context);
            // Skewed join puts 290k groups in a single morsel (> 262_144 spill threshold, so HashGroupBy spills to partitions and frees them) before subsequent morsels call groups.restart()
            final String skewedRowPartSql = "SELECT a, n, count(*) c, sum(m) s FROM (SELECT v a, max(w) m FROM big WHERE v < 80_000 GROUP BY v) JOIN big_skew_r ON a = k GROUP BY a, n ORDER BY a, n LIMIT 10";
            TestUtils.assertContains(explain(skewedRowPartSql, false, compiler, context), "finds each group in one part of its input");
            assertRowsWithToTop(skewedRowPartSql, compiler, context);

            // single-driver PARALLEL(1): 300k groups spill into partitions that HashGroupBy frees as downstream reads them
            if (workers == 1) {
                final String p1Groups = groups.replaceFirst("SELECT ", "SELECT /*+ PARALLEL(1) */ ");
                // reading directly from HashGroupBy still holds unread partitions at row 0
                final long p1Direct = usedAtFirstRow(p1Groups, compiler, context);
                Assert.assertTrue("p1Direct " + p1Direct, p1Direct > groupBytes);
                for (String sql : new String[]{
                        p1Groups + " ORDER BY v",
                        p1Groups + " ORDER BY v LIMIT 1",
                        p1Groups + " ORDER BY v LIMIT 10",
                        p1Groups + " ORDER BY v LIMIT 400_000, 400_010",
                        "SELECT /*+ PARALLEL(1) */ sum(n) n, sum(s) s, sum(a) a, sum(b) b, sum(f) f FROM (" + groups + ")",
                }) {
                    assertRowsWithToTop(sql, compiler, context);
                    final long used = usedAtFirstRow(sql, compiler, context);
                    Assert.assertTrue(sql + ", used=" + used + " of p1Direct=" + p1Direct, used < (4L << 20) && used * 6 < p1Direct);
                }
                // single-driver PARALLEL(1) below the spill threshold keeps groups in grouped.whole (part_bytes == 0)
                assertRowsWithToTop("SELECT /*+ PARALLEL(1) */ v, k, count() n, sum(v) s FROM big WHERE v < 50_000 GROUP BY v, k ORDER BY v LIMIT 10", compiler, context);
                assertRowsWithToTop("SELECT /*+ PARALLEL(1) */ sum(n) n, sum(s) s FROM (SELECT v, k, count() n, sum(v) s FROM big WHERE v < 50_000 GROUP BY v, k)", compiler, context);
            }

            // Additional large-scale shapes: VARCHAR order-by, SYMBOL, ROLLUP, GROUPING SETS, CTE + UNION ALL
            final String[] extraQueries = {
                    "SELECT v, e, count() n FROM big GROUP BY v, e ORDER BY v LIMIT 100",
                    "SELECT v, e, count() n FROM big GROUP BY v, e ORDER BY e, v LIMIT 10",
                    "SELECT v, sym, count() n, sum(v) s FROM big GROUP BY v, sym ORDER BY sym, v LIMIT 10",
                    "SELECT v, k, count() n, sum(v) s FROM big GROUP BY ROLLUP(v, k) ORDER BY v, k LIMIT 10",
                    "SELECT sum(n) n, sum(s) s FROM (SELECT v, k, count() n, sum(v) s FROM big GROUP BY GROUPING SETS ((v, k), (v), ()))",
                    "WITH g AS (" + groups + ") SELECT sum(n) n FROM (SELECT n FROM g UNION ALL SELECT n FROM g)",
            };
            for (String sql : extraQueries) {
                assertRowsWithToTop(sql, compiler, context);
            }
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

    /**
     * Expects the rows that LEGACY returns, on two passes of one cursor via {@code toTop()} and on a second cursor from the
     * same factory.
     */
    private static void assertRowsWithToTop(String sql, SqlCompiler compiler, SqlExecutionContext context) throws SqlException {
        final String expected;
        final QueryEngine previousEngine = context.getQueryEngine();
        context.setQueryEngine(QueryEngine.LEGACY);
        try (RecordCursorFactory factory = compiler.compile(sql, context).getRecordCursorFactory()) {
            expected = rows(factory, context);
        }
        context.setQueryEngine(QueryEngine.BATCH);
        try (RecordCursorFactory factory = compiler.compile(sql, context).getRecordCursorFactory()) {
            final StringSink sink = new StringSink();
            try (RecordCursor cursor = factory.getCursor(context)) {
                CursorPrinter.println(cursor, factory.getMetadata(), sink, false, false);
                TestUtils.assertEquals(sql + " (pass 1)", expected, sink);
                cursor.toTop();
                sink.clear();
                CursorPrinter.println(cursor, factory.getMetadata(), sink, false, false);
                TestUtils.assertEquals(sql + " (toTop pass 2)", expected, sink);
            }
            TestUtils.assertEquals(sql + " (cursor 2)", expected, rows(factory, context));
        } finally {
            context.setQueryEngine(previousEngine);
        }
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

    private static String explain(String sql, boolean isAnalyze, SqlCompiler compiler, SqlExecutionContext context) throws SqlException {
        final QueryEngine previousEngine = context.getQueryEngine();
        context.setQueryEngine(QueryEngine.BATCH);
        try (RecordCursorFactory factory = compiler.compile((isAnalyze ? "EXPLAIN ANALYZE " : "EXPLAIN ") + sql, context).getRecordCursorFactory()) {
            return rows(factory, context);
        } finally {
            context.setQueryEngine(previousEngine);
        }
    }

    private static String rows(RecordCursorFactory factory, SqlExecutionContext context) throws SqlException {
        final StringSink sink = new StringSink();
        try (RecordCursor cursor = factory.getCursor(context)) {
            CursorPrinter.println(cursor, factory.getMetadata(), sink, false, false);
        }
        return sink.toString();
    }

    /**
     * The bytes that the groups of {@code sql} have once its first row is there, or once it has none.
     */
    private static long usedAtFirstRow(String sql, SqlCompiler compiler, SqlExecutionContext context) throws SqlException {
        final QueryEngine previousEngine = context.getQueryEngine();
        context.setQueryEngine(QueryEngine.BATCH);
        final long before = Unsafe.getMemUsedByTag(MemoryTag.NATIVE_GROUP_BY_FUNCTION);
        try (
                RecordCursorFactory factory = compiler.compile(sql, context).getRecordCursorFactory();
                RecordCursor cursor = factory.getCursor(context)
        ) {
            cursor.hasNext();
            return Unsafe.getMemUsedByTag(MemoryTag.NATIVE_GROUP_BY_FUNCTION) - before;
        } finally {
            context.setQueryEngine(previousEngine);
        }
    }

    private static final class CountingCircuitBreaker extends AtomicBooleanCircuitBreaker {
        private final AtomicInteger checks = new AtomicInteger();
        private volatile int cancelAt = Integer.MAX_VALUE;
        private volatile boolean isArmed;
        private volatile boolean isCountingGetState;

        private CountingCircuitBreaker(CairoEngine engine) {
            super(engine, 0);
        }

        @Override
        public int getState() {
            if (isArmed && isCountingGetState) {
                tick();
            }
            return super.getState();
        }

        @Override
        public void statefulThrowExceptionIfTrippedNoThrottle() {
            if (isArmed && !isCountingGetState) {
                tick();
            }
            super.statefulThrowExceptionIfTrippedNoThrottle();
        }

        void arm(int cancelAt) {
            this.cancelAt = cancelAt;
            this.isArmed = true;
        }

        int getChecks() {
            return checks.get();
        }

        boolean isArmed() {
            return isArmed;
        }

        void reset(boolean isCountingGetState) {
            this.isArmed = false;
            this.isCountingGetState = isCountingGetState;
            this.cancelAt = Integer.MAX_VALUE;
            checks.set(0);
            super.reset();
        }

        private void tick() {
            if (checks.incrementAndGet() >= cancelAt) {
                cancel();
            }
        }
    }

    @FunctionalInterface
    private interface WorkerTest {
        void run(int workers, SqlCompiler compiler, SqlExecutionContext context) throws Exception;
    }
}
