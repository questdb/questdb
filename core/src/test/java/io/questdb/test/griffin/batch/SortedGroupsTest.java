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
import io.questdb.std.Numbers;
import io.questdb.std.Unsafe;
import io.questdb.std.datetime.microtime.MicrosFormatUtils;
import io.questdb.std.str.StringSink;
import io.questdb.test.AbstractCairoTest;
import io.questdb.test.mp.TestWorkerPool;
import io.questdb.test.tools.TestUtils;
import org.junit.Assert;
import org.junit.Test;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Comparator;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;

/**
 * An ORDER BY over the groups of a GROUP BY keeps where the groups are, and reads their other columns for the rows that it
 * emits, unless GROUPING SETS spread the groups over several tables. Results are verified against independently computed
 * expected rows (and unordered single-driver BATCH groups with independent column/bound checks for approximate aggregates),
 * and the bytes of the texts that the sort copies tell whether it kept the groups or their columns.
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
            final String base = "SELECT j k, count() n, string_agg(s, ',') t, count_distinct(v) d, approx_percentile(w, 0.5) p, array_agg(w) a FROM t GROUP BY j";
            final List<String[]> unordered = unorderedBatchGroups(base, compiler, context);
            verifyMemoryPerGroupRows(unordered);
            for (int o = 0; o < ORDERS.length; o++) {
                final String expected = sortAndSliceRows(unordered, longOrderComparator(o, 1, 0), o);
                assertCopies(0, base + ORDERS[o], expected, compiler, context);
            }
        });
    }

    @Test
    public void testCostlySortKeys() throws Exception {
        // a sort of all groups keeps the results that it orders them by, as the kernel computes one from all values of the group
        assertOnWorkers((workers, compiler, context) -> {
            final String groups = "SELECT j k, count() n, string_agg(u, ',') t, string_agg(s, ',') r FROM t GROUP BY j";
            final List<StringAggGroup> stringAggGroups = buildStringAggGroups();
            long textBytes = 0;
            for (StringAggGroup g : stringAggGroups) {
                textBytes += 16L + g.t.length();
            }
            assertCopies(2 * textBytes, groups + " ORDER BY t, k", formatStringAggGroups(stringAggGroups,
                    Comparator.comparing((StringAggGroup g) -> g.t).thenComparingLong(g -> g.k), Integer.MAX_VALUE), compiler, context);
            assertCopies(2 * textBytes, groups + " ORDER BY n, t DESC, k", formatStringAggGroups(stringAggGroups,
                    Comparator.comparingLong((StringAggGroup g) -> g.n)
                            .thenComparing((StringAggGroup g) -> g.t, Comparator.reverseOrder())
                            .thenComparingLong(g -> g.k), Integer.MAX_VALUE), compiler, context);
            assertCopies(0, groups + " ORDER BY t DESC, k LIMIT 20", formatStringAggGroups(stringAggGroups,
                    Comparator.comparing((StringAggGroup g) -> g.t, Comparator.reverseOrder())
                            .thenComparingLong(g -> g.k), 20), compiler, context);
            // the texts may be too much for a query with a limit
            setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 1L << 30);
            try {
                assertCopies(0, groups + " ORDER BY t, k", formatStringAggGroups(stringAggGroups,
                        Comparator.comparing((StringAggGroup g) -> g.t).thenComparingLong(g -> g.k), Integer.MAX_VALUE), compiler, context);
            } finally {
                setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 0);
            }

            final String costlyBaseA = "SELECT j k, percentile_cont(w, 0.3) p, mode(z) m, approx_count_distinct(v) d, approx_percentile(w, 0.5) a, min(u) t FROM t GROUP BY j";
            final String costlyBaseB = "SELECT percentile_disc(w, 0.7) p, mode(w) m, approx_count_distinct(v) d, approx_median(w) a, j k FROM t GROUP BY j";
            final List<String[]> unorderedA = unorderedBatchGroups(costlyBaseA, compiler, context);
            final List<String[]> unorderedB = unorderedBatchGroups(costlyBaseB, compiler, context);
            verifyCostlyBaseARows(unorderedA);
            verifyCostlyBaseBRows(unorderedB);
            final String[] costlyOrders = {" ORDER BY p, k", " ORDER BY m DESC, k", " ORDER BY d, a, k", " ORDER BY p, m, d, a, k", " ORDER BY p DESC, k LIMIT 30"};
            for (int o = 0; o < costlyOrders.length; o++) {
                final String order = costlyOrders[o];
                final int limit = o == 4 ? 30 : Integer.MAX_VALUE;
                assertCopies(0, costlyBaseA + order, sortAndLimitRows(unorderedA, costlyOrderComparatorA(o), limit), compiler, context);
                // the sort keys alone
                assertCopies(0, costlyBaseB + order, sortAndLimitRows(unorderedB, costlyOrderComparatorB(o), limit), compiler, context);
            }

            // fixed-size costly sort keys (three DOUBLEs = 24 bytes/group) are copied into OrderBy rather than located,
            // and dropping the non-costly column j empties the located set so SortedRows omits the locator column and RowFetch
            final String cheapSql = "SELECT j k, min(v::DOUBLE) p, max(v::DOUBLE) m, avg(v::DOUBLE) a FROM t GROUP BY j ORDER BY p, m, a";
            Assert.assertTrue(cheapSql, assertRows(cheapSql, expectedTCheapDoubleGroups(), compiler, context) > 0);

            final String withLocatedBase = "SELECT j k, percentile_cont(v::DOUBLE, 0.3) p, mode(v::DOUBLE) m, approx_percentile(v::DOUBLE, 0.5) a FROM t GROUP BY j";
            final List<String[]> withLocatedUnordered = unorderedBatchGroups(withLocatedBase, compiler, context);
            verifyTNumericCostlyRows(withLocatedUnordered, 1, 2, 3, true);
            final String withLocatedSql = withLocatedBase + " ORDER BY p, m, a";
            Assert.assertTrue(withLocatedSql, assertRows(withLocatedSql,
                    sortAndLimitRows(withLocatedUnordered, double3Comparator(1, 2, 3), Integer.MAX_VALUE), compiler, context) > 0);

            final String withoutLocatedBase = "SELECT percentile_cont(v::DOUBLE, 0.3) p, mode(v::DOUBLE) m, approx_percentile(v::DOUBLE, 0.5) a FROM t GROUP BY j";
            final List<String[]> withoutLocatedUnordered = unorderedBatchGroups(withoutLocatedBase, compiler, context);
            Assert.assertEquals(6_000, withoutLocatedUnordered.size());
            final String withoutLocatedSql = withoutLocatedBase + " ORDER BY p, m, a";
            Assert.assertTrue(withoutLocatedSql, assertRows(withoutLocatedSql,
                    sortAndLimitRows(withoutLocatedUnordered, double3Comparator(0, 1, 2), Integer.MAX_VALUE), compiler, context) > 0);

            final String medianOnlyBase = "SELECT percentile_disc(v::DOUBLE, 0.7) p, mode(v::DOUBLE) m, approx_median(v::DOUBLE) a FROM t GROUP BY j";
            final List<String[]> medianOnlyUnordered = unorderedBatchGroups(medianOnlyBase, compiler, context);
            Assert.assertEquals(6_000, medianOnlyUnordered.size());
            final String medianOnlySql = medianOnlyBase + " ORDER BY p, m, a";
            Assert.assertTrue(medianOnlySql, assertRows(medianOnlySql,
                    sortAndLimitRows(medianOnlyUnordered, double3Comparator(0, 1, 2), Integer.MAX_VALUE), compiler, context) > 0);

            final String longWithLocatedBase = "SELECT min(v % 1) k, approx_count_distinct(v) d FROM t GROUP BY j";
            final List<String[]> longWithUnordered = unorderedBatchGroups(longWithLocatedBase, compiler, context);
            verifyTLongDistinctRows(longWithUnordered, true);
            final String longWithLocatedSql = longWithLocatedBase + " ORDER BY d";
            Assert.assertTrue(longWithLocatedSql, assertRows(longWithLocatedSql,
                    sortAndLimitRows(longWithUnordered, Comparator.comparingLong(r -> Long.parseLong(r[1])), Integer.MAX_VALUE), compiler, context) > 0);

            final String longWithoutLocatedBase = "SELECT approx_count_distinct(v) d FROM t GROUP BY j";
            final List<String[]> longWithoutUnordered = unorderedBatchGroups(longWithoutLocatedBase, compiler, context);
            verifyTLongDistinctRows(longWithoutUnordered, false);
            final String longWithoutLocatedSql = longWithoutLocatedBase + " ORDER BY d";
            Assert.assertTrue(longWithoutLocatedSql, assertRows(longWithoutLocatedSql,
                    sortAndLimitRows(longWithoutUnordered, Comparator.comparingLong(r -> Long.parseLong(r[0])), Integer.MAX_VALUE), compiler, context) > 0);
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
                    final int groupsCount = 32_768;
                    // Four DOUBLE sort keys (32 bytes/row) keep stride=32 when located is empty vs stride=40 with the 8-byte locator.
                    final String cheapSql = "SELECT j k, min(v::DOUBLE) p, max(v::DOUBLE) m, avg(v::DOUBLE) a, sum(v::DOUBLE) b FROM t32 GROUP BY j ORDER BY p, m, a, b";
                    final String withLocatedBase = "SELECT j k, percentile_cont(v::DOUBLE, 0.3) p, mode(v::DOUBLE) m, approx_percentile(v::DOUBLE, 0.5) a, approx_median(v::DOUBLE) b FROM t32 GROUP BY j";
                    final String withoutLocatedBase = "SELECT percentile_cont(v::DOUBLE, 0.3) p, mode(v::DOUBLE) m, approx_percentile(v::DOUBLE, 0.5) a, approx_median(v::DOUBLE) b FROM t32 GROUP BY j";
                    final String discOnlyBase = "SELECT percentile_disc(v::DOUBLE, 0.7) p, mode(v::DOUBLE) m, approx_median(v::DOUBLE) a, approx_percentile(v::DOUBLE, 0.5) b FROM t32 GROUP BY j";
                    final String longWithLocatedSql = "SELECT min(v % 1) k, approx_count_distinct(v) d FROM t32 GROUP BY j ORDER BY d";
                    final String longWithoutLocatedSql = "SELECT approx_count_distinct(v) d FROM t32 GROUP BY j ORDER BY d";

                    final List<String[]> withLocatedUnordered = unorderedBatchGroups(withLocatedBase, compiler, context);
                    verifyT32Rows(withLocatedUnordered, true, groupsCount);
                    final List<String[]> withoutLocatedUnordered = unorderedBatchGroups(withoutLocatedBase, compiler, context);
                    verifyT32Rows(withoutLocatedUnordered, false, groupsCount);
                    final List<String[]> discOnlyUnordered = unorderedBatchGroups(discOnlyBase, compiler, context);
                    verifyT32Rows(discOnlyUnordered, false, groupsCount);

                    final long cheapBytes = assertSortedBytes(cheapSql, expectedT32Cheap(groupsCount), MemoryTag.NATIVE_TREE_CHAIN, compiler, context);
                    final long withLocatedBytes = assertSortedBytes(withLocatedBase + " ORDER BY p, m, a, b",
                            sortAndLimitRows(withLocatedUnordered, double4Comparator(1, 2, 3, 4), Integer.MAX_VALUE), MemoryTag.NATIVE_TREE_CHAIN, compiler, context);
                    final long withoutLocatedBytes = assertSortedBytes(withoutLocatedBase + " ORDER BY p, m, a, b",
                            sortAndLimitRows(withoutLocatedUnordered, double4Comparator(0, 1, 2, 3), Integer.MAX_VALUE), MemoryTag.NATIVE_TREE_CHAIN, compiler, context);
                    final long discOnlyBytes = assertSortedBytes(discOnlyBase + " ORDER BY p, m, a, b",
                            sortAndLimitRows(discOnlyUnordered, double4Comparator(0, 1, 2, 3), Integer.MAX_VALUE), MemoryTag.NATIVE_TREE_CHAIN, compiler, context);
                    Assert.assertTrue("costly keys copied with located j: withLocated=" + withLocatedBytes + ", cheap=" + cheapBytes,
                            withLocatedBytes - cheapBytes >= groupsCount * 4L * Double.BYTES);
                    Assert.assertTrue("costly keys copied without located columns: withoutLocated=" + withoutLocatedBytes + ", cheap=" + cheapBytes,
                            withoutLocatedBytes - cheapBytes >= groupsCount * 4L * Double.BYTES);
                    Assert.assertTrue("percentile_disc/approx_median copied: discOnly=" + discOnlyBytes + ", cheap=" + cheapBytes,
                            discOnlyBytes - cheapBytes >= groupsCount * 4L * Double.BYTES);
                    // When located is empty, OrderBy drops the 8-byte locator column (stride 40 -> 32, saving 262_144 bytes).
                    Assert.assertTrue("empty located omits locator column in OrderBy: withLocated=" + withLocatedBytes + ", withoutLocated=" + withoutLocatedBytes,
                            withLocatedBytes - withoutLocatedBytes >= groupsCount * Long.BYTES / 4L);
                    // With a fixed-size key decoded from sort entries (LONG), Naming::Locator coexists with told keys,
                    // so BOTH longWithLocated and longWithoutLocated drop StoredRows entirely (no 8-byte locator row store).
                    final long longWithLocated = assertSortedBytes(longWithLocatedSql, repeatLine("0\t1\n", groupsCount), MemoryTag.NATIVE_TREE_CHAIN, compiler, context);
                    final long longWithoutLocated = assertSortedBytes(longWithoutLocatedSql, repeatLine("1\n", groupsCount), MemoryTag.NATIVE_TREE_CHAIN, compiler, context);
                    Assert.assertTrue("Naming::Locator with told LONG key drops StoredRows: withLocated=" + longWithLocated
                                    + ", withoutLocated=" + longWithoutLocated,
                            Math.abs(longWithLocated - longWithoutLocated) < groupsCount * Long.BYTES / 4L);
                    Assert.assertTrue("both omit StoredRows relative to copied DOUBLE keys: withLocated=" + longWithLocated
                                    + ", doubleWithLocated=" + withLocatedBytes,
                            withLocatedBytes - longWithLocated >= groupsCount * 4L * Double.BYTES);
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
        final List<RollupGroup> rollupGroups = buildRollupGroups();
        assertOnWorkers((workers, compiler, context) -> {
            for (int o = 0; o < ORDERS.length; o++) {
                final String order = ORDERS[o];
                final String sql = "SELECT u k, z, count() n, max(w) m FROM t GROUP BY ROLLUP(u, z)" + order.replace(", k", ", k, z").replace("BY k", "BY k, z");
                Assert.assertTrue(sql, assertRows(sql, expectedRollup(rollupGroups, o), compiler, context) > 0);
            }
        });
    }

    @Test
    public void testGroupsByBuildRow() throws Exception {
        final List<BuildRowGroup> buildGroups = buildJoinGroups();
        assertOnWorkers((workers, compiler, context) -> {
            for (int o = 0; o < ORDERS.length; o++) {
                final String order = ORDERS[o];
                assertCopies(0, "SELECT d.id k, d.name, count() n, sum(t.w) s, d.city FROM t JOIN d ON t.j = d.id GROUP BY d.id, d.name, d.city" + order,
                        expectedBuildRowById(buildGroups, o), compiler, context);
                // the sort reads a key that the number of the row leads to
                assertCopies(0, "SELECT d.name k, count() n, d.id, d.city FROM t JOIN d ON t.j = d.id GROUP BY d.id, d.name, d.city" + order,
                        expectedBuildRowByName(buildGroups, o), compiler, context);
            }
            assertCopies(0, "SELECT sum(t.w) s, d.city FROM t JOIN d ON t.j = d.id GROUP BY d.id, d.name, d.city ORDER BY s DESC, d.id LIMIT 10",
                    expectedBuildRowTopSum(buildGroups), compiler, context);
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

            final String expectedLimit10 = expectedBigGroups(0, 10, false);
            final String expectedBatchSort10 = expectedBigGroups(0, 10, true);
            final String expectedSum = "300000\t44999850000\n";

            // Generous memory limit succeeds with zero leaked tracked bytes
            setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 256L << 20);
            try (
                    MemoryTracker tracker = context.getCairoEngine().getMemoryTrackerProvider().acquire(context.getSecurityContext(), 1, MemoryTrackerWorkload.QUERY);
                    SqlExecutionContextImpl limited = new SqlExecutionContextImpl(context.getCairoEngine(), workers)
            ) {
                limited.with(context.getSecurityContext(), null, null, -1, null);
                limited.setMemoryTracker(tracker);
                limited.setQueryEngine(QueryEngine.BATCH);
                assertRowsWithToTop(limitSql, expectedLimit10, compiler, limited);
                Assert.assertEquals(0, tracker.getUsed());
                assertRowsWithToTop(sumSql, expectedSum, compiler, limited);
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
            assertRowsWithToTop(limitSql, expectedLimit10, compiler, context);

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
                // Decline fused Top-N so limitSql lowers to HashGroups -> SortedInput with RetainedGroups.
                final BatchTestHooks hooks = context.getCairoEngine().getBatchTestHooks();
                final CountingCircuitBreaker counting = new CountingCircuitBreaker(context.getCairoEngine());
                final String[] freeRoundQueries = {limitSql, batchSortSql};
                final String[] freeRoundExpected = {expectedLimit10, expectedBatchSort10};
                hooks.setGroupMergeFusionDeclined(true);
                try {
                    for (int i = 0; i < freeRoundQueries.length; i++) {
                        final String sql = freeRoundQueries[i];
                        final boolean isSortedInput = i == 0;
                        final String expected = freeRoundExpected[i];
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
                    hooks.setGroupMergeFusionDeclined(false);
                }
            } finally {
                setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 0);
            }
            assertRowsWithToTop(limitSql, expectedLimit10, compiler, context);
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
        final String[][] allFreedQueries = {
                // no group is left
                {groups + " ORDER BY v LIMIT 400_000, 400_010", ""},
                {groups + " HAVING count() > 10 ORDER BY v LIMIT 10", ""},
                {"SELECT sum(n) n, sum(s) s, sum(a) a, sum(b) b, sum(f) f FROM (" + groups + ")", "300000\t44999850000\t44999850000\t44999850000\t149850000\n"},
        };
        final String[][] limitKeptQueries = {
                {groups + " ORDER BY v LIMIT 1", expectedBigGroups(0, 1, false)},
                {groups + " ORDER BY v LIMIT 10", expectedBigGroups(0, 10, false)},
                {groups + " ORDER BY k DESC, v LIMIT 7, 20", expectedBigOrderByKDescV(7, 20)},
                {groups + " ORDER BY s LIMIT -10", expectedBigGroups(299_990, 300_000, false)},
                {groups + " HAVING v % 3 = 0 ORDER BY b DESC LIMIT 1", expectedBigGroups(299_997, 299_998, false)},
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
            // Decline fused Top-N so LIMIT queries exercise HashGroups -> SortedInput + RetainedGroups partition freeing.
            final BatchTestHooks hooks = context.getCairoEngine().getBatchTestHooks();
            hooks.setGroupMergeFusionDeclined(true);
            try {
                // the order of all groups needs each of them
                final long all = usedAtFirstRow(groups + " ORDER BY v", compiler, context);
                Assert.assertTrue("all " + all, all > groupBytes);
                for (String[] entry : allFreedQueries) {
                    final String sql = entry[0];
                    assertRowsWithToTop(sql, entry[1], compiler, context);
                    final long used = usedAtFirstRow(sql, compiler, context);
                    // every partition is freed; only driver[0] scratch and the empty grouping shell remain
                    Assert.assertTrue("workers=" + workers + " " + sql + ", used=" + used + " of all=" + all, used < (4L << 20) && used * 6 < all);
                }
                for (String[] entry : limitKeptQueries) {
                    final String sql = entry[0];
                    assertRowsWithToTop(sql, entry[1], compiler, context);
                    final long used = usedAtFirstRow(sql, compiler, context);
                    // only the few partitions holding the kept rows remain
                    Assert.assertTrue("workers=" + workers + " " + sql + ", used=" + used + " of all=" + all, used < all / 3);
                }
                // Boundary LIMIT 2_048 (all parts kept, keep() exits early) and LIMIT 2_049 (rowCount > BATCH_ROW_COUNT)
                // both retain partitions compared to LIMIT 10.
                final long used10 = usedAtFirstRow(groups + " ORDER BY v LIMIT 10", compiler, context);
                final String[][] boundaryQueries = {
                        {groups + " ORDER BY v LIMIT 2_048", expectedBigGroups(0, 2_048, false)},
                        {groups + " ORDER BY v LIMIT 2_049", expectedBigGroups(0, 2_049, false)},
                };
                for (String[] entry : boundaryQueries) {
                    final String boundarySql = entry[0];
                    assertRowsWithToTop(boundarySql, entry[1], compiler, context);
                    final long used = usedAtFirstRow(boundarySql, compiler, context);
                    Assert.assertTrue("workers=" + workers + " " + boundarySql + ", used=" + used + ", all=" + all + ", used10=" + used10,
                            used > all / 2 && used > used10 * 3);
                }

                // BatchSort (sortsInDrivers == false via volatile systimestamp() payload) over HashGroupsInput + RetainedGroups
                final String batchSortSql = "SELECT v, k, n, s, a, b, f, systimestamp() >= 0 r FROM (" + groups + ") ORDER BY v LIMIT 10";
                TestUtils.assertContains(explain(groups + " ORDER BY v LIMIT 10", false, compiler, context), "Partial Top K");
                Assert.assertFalse("expected BatchSort without Partial Top K", explain(batchSortSql, false, compiler, context).contains("Partial Top K"));
                assertRowsWithToTop(batchSortSql, expectedBigGroups(0, 10, true), compiler, context);
                final long batchSortUsed = usedAtFirstRow(batchSortSql, compiler, context);
                Assert.assertTrue("workers=" + workers + " batchSortUsed=" + batchSortUsed + " of all=" + all, batchSortUsed < all / 3);

                // BuildRowNumbers (isNumbered == true, NUMBER_SET = 1) at >= 4 MiB scale
                final String numberedBase = "SELECT d.id, d.val, count() n, sum(b.v) s, min(b.v) a, max(b.v) m, first(b.k) f FROM big b JOIN big_d d ON b.v = d.id GROUP BY d.id, d.val";
                TestUtils.assertContains(explain(numberedBase + " ORDER BY d.id LIMIT 10", true, compiler, context), "grouped by: build row");
                final long numberedFull = usedAtFirstRow(numberedBase + " ORDER BY d.id", compiler, context);
                final long numberedLimit = usedAtFirstRow(numberedBase + " ORDER BY d.id LIMIT 10", compiler, context);
                Assert.assertTrue("workers=" + workers + " numberedFull=" + numberedFull + ", numberedLimit=" + numberedLimit,
                        numberedFull > (10L << 20) && numberedLimit < numberedFull / 3);
                assertRowsWithToTop(numberedBase + " ORDER BY d.id LIMIT 10", expectedBigNumbered(10, false), compiler, context);
                assertRowsWithToTop("SELECT d.id, d.name, count() n, sum(b.v) s FROM big b JOIN big_d d ON b.v = d.id GROUP BY d.id, d.name ORDER BY d.id LIMIT 10",
                        expectedBigNumbered(10, true), compiler, context);

                // SELECT DISTINCT (calls = [], state_size == 0) at >= 4 MiB scale
                final String distinctBase = "SELECT DISTINCT v, k, v + 1 a, v + 2 b FROM big";
                final long distinctFull = usedAtFirstRow(distinctBase + " ORDER BY v", compiler, context);
                final long distinctLimit = usedAtFirstRow(distinctBase + " ORDER BY v LIMIT 10", compiler, context);
                Assert.assertTrue("workers=" + workers + " distinctFull=" + distinctFull + ", distinctLimit=" + distinctLimit,
                        distinctFull > (8L << 20) && distinctLimit < distinctFull / 3);
                assertRowsWithToTop(distinctBase + " ORDER BY v LIMIT 10", expectedBigDistinct(10, true), compiler, context);
                assertRowsWithToTop("SELECT DISTINCT v, k FROM big ORDER BY v LIMIT 10", expectedBigDistinct(10, false), compiler, context);

                // Var-size LIMIT 10 queries: memory drops well below each query's own full-order baseline.
                // Driver-side aggregate/non-lasting arenas stay shared in Grouped.sources for kept rows, so
                // var-size aggregates and computed keys free > 50% while lasting native VARCHAR keys free > 67%.
                final String[][] varSizeQueries = {
                        {"SELECT v, count() n, string_agg(e, ',') t, count_distinct(k) d FROM big GROUP BY v", "2", expectedBigVarSize(0, 10)},
                        {"SELECT v, count() n, array_agg(w) a, count_distinct(k) d FROM big GROUP BY v", "2", expectedBigVarSize(1, 10)},
                        {"SELECT v, e, count() n FROM big GROUP BY v, e", "3", expectedBigVarSize(2, 10)},
                        {"SELECT v, ('dyn-' || v)::VARCHAR d, count() n FROM big GROUP BY v, d", "2", expectedBigVarSize(3, 10)},
                        {"SELECT v, e::STRING s, count() n FROM big GROUP BY v, s", "2", expectedBigVarSize(2, 10)},
                };
                for (String[] entry : varSizeQueries) {
                    final String base = entry[0];
                    final int factor = Integer.parseInt(entry[1]);
                    final String limitSql = base + " ORDER BY v LIMIT 10";
                    assertRowsWithToTop(limitSql, entry[2], compiler, context);
                    final long fullUsed = usedAtFirstRow(base + " ORDER BY v", compiler, context);
                    final long limitUsed = usedAtFirstRow(limitSql, compiler, context);
                    Assert.assertTrue("workers=" + workers + " " + limitSql + ", limitUsed=" + limitUsed + " of fullUsed=" + fullUsed,
                            fullUsed > (8L << 20) && limitUsed * factor < fullUsed);
                }

                // HashGroupBy multi-morsel openMorsel() -> groups.restart() after groups.freePart(part) under RowPartitioning
                final String rowPartSql = "SELECT v, k, m, count(*) c FROM (SELECT v, k, max(w) m FROM big GROUP BY v, k) GROUP BY v, k, m ORDER BY v LIMIT 10";
                TestUtils.assertContains(explain(rowPartSql, false, compiler, context), "finds each group in one part of its input");
                assertRowsWithToTop(rowPartSql, expectedBigRowPart(10), compiler, context);
                // Skewed join puts 290k groups in a single morsel (> 262_144 spill threshold, so HashGroupBy spills to partitions and frees them) before subsequent morsels call groups.restart()
                final String skewedRowPartSql = "SELECT a, n, count(*) c, sum(m) s FROM (SELECT v a, max(w) m FROM big WHERE v < 80_000 GROUP BY v) JOIN big_skew_r ON a = k GROUP BY a, n ORDER BY a, n LIMIT 10";
                TestUtils.assertContains(explain(skewedRowPartSql, false, compiler, context), "finds each group in one part of its input");
                assertRowsWithToTop(skewedRowPartSql, expectedBigSkewedRowPart(10), compiler, context);

                // single-driver PARALLEL(1): 300k groups spill into partitions that HashGroupBy frees as downstream reads them
                if (workers == 1) {
                    final String p1Groups = groups.replaceFirst("SELECT ", "SELECT /*+ PARALLEL(1) */ ");
                    // reading directly from HashGroupBy still holds unread partitions at row 0
                    final long p1Direct = usedAtFirstRow(p1Groups, compiler, context);
                    Assert.assertTrue("p1Direct " + p1Direct, p1Direct > groupBytes);
                    final String[][] p1Queries = {
                            {p1Groups + " ORDER BY v", expectedBigGroups(0, groupCount, false)},
                            {p1Groups + " ORDER BY v LIMIT 1", expectedBigGroups(0, 1, false)},
                            {p1Groups + " ORDER BY v LIMIT 10", expectedBigGroups(0, 10, false)},
                            {p1Groups + " ORDER BY v LIMIT 400_000, 400_010", ""},
                            {"SELECT /*+ PARALLEL(1) */ sum(n) n, sum(s) s, sum(a) a, sum(b) b, sum(f) f FROM (" + groups + ")", "300000\t44999850000\t44999850000\t44999850000\t149850000\n"},
                    };
                    for (String[] entry : p1Queries) {
                        final String sql = entry[0];
                        assertRowsWithToTop(sql, entry[1], compiler, context);
                        final long used = usedAtFirstRow(sql, compiler, context);
                        Assert.assertTrue(sql + ", used=" + used + " of p1Direct=" + p1Direct, used < (4L << 20) && used * 6 < p1Direct);
                    }
                    // single-driver PARALLEL(1) below the spill threshold keeps groups in grouped.whole (part_bytes == 0)
                    assertRowsWithToTop("SELECT /*+ PARALLEL(1) */ v, k, count() n, sum(v) s FROM big WHERE v < 50_000 GROUP BY v, k ORDER BY v LIMIT 10",
                            expectedBigP1Small(10), compiler, context);
                    assertRowsWithToTop("SELECT /*+ PARALLEL(1) */ sum(n) n, sum(s) s FROM (SELECT v, k, count() n, sum(v) s FROM big WHERE v < 50_000 GROUP BY v, k)",
                            "50000\t1249975000\n", compiler, context);
                }

                // Additional large-scale shapes: VARCHAR order-by, SYMBOL, ROLLUP, GROUPING SETS, CTE + UNION ALL
                final String[][] extraQueries = {
                        {"SELECT v, e, count() n FROM big GROUP BY v, e ORDER BY v LIMIT 100", expectedBigVarSize(2, 100)},
                        {"SELECT v, e, count() n FROM big GROUP BY v, e ORDER BY e, v LIMIT 10", expectedBigOrderByE(10)},
                        {"SELECT v, sym, count() n, sum(v) s FROM big GROUP BY v, sym ORDER BY sym, v LIMIT 10", expectedBigOrderBySym(10)},
                        {"SELECT v, k, count() n, sum(v) s FROM big GROUP BY ROLLUP(v, k) ORDER BY v, k LIMIT 10", expectedBigRollup(10)},
                        {"SELECT sum(n) n, sum(s) s FROM (SELECT v, k, count() n, sum(v) s FROM big GROUP BY GROUPING SETS ((v, k), (v), ()))", "900000\t134999550000\n"},
                        {"WITH g AS (" + groups + ") SELECT sum(n) n FROM (SELECT n FROM g UNION ALL SELECT n FROM g)", "600000\n"},
                };
                for (String[] entry : extraQueries) {
                    assertRowsWithToTop(entry[0], entry[1], compiler, context);
                }
            } finally {
                hooks.setGroupMergeFusionDeclined(false);
            }
        });
    }

    @Test
    public void testKeys() throws Exception {
        final String[] keys = {"j", "v", "u", "s", "z", "e", "v::DECIMAL(40, 2)", "ts"};
        final List<List<SingleKeyGroup>> singleByKey = new ArrayList<>(keys.length);
        final List<List<TripleKeyGroup>> tripleByKey = new ArrayList<>(keys.length);
        for (int k = 0; k < keys.length; k++) {
            singleByKey.add(buildSingleKeyGroups(k));
            tripleByKey.add(buildTripleKeyGroups(k));
        }
        assertOnWorkers((workers, compiler, context) -> {
            for (int k = 0; k < keys.length; k++) {
                final String key = keys[k];
                final List<SingleKeyGroup> single = singleByKey.get(k);
                final List<TripleKeyGroup> triple = tripleByKey.get(k);
                for (int o = 0; o < ORDERS.length; o++) {
                    final String order = ORDERS[o];
                    assertCopies(0, "SELECT " + key + " k, count() n, sum(w) s, min(v) a, max(u) b FROM t GROUP BY k" + order,
                            expectedSingleKey(single, o), compiler, context);
                    assertCopies(0, "SELECT z, " + key + " k, u, count() n, sum(w) s FROM t GROUP BY z, k, u ORDER BY k, u DESC, z" + (order.contains("LIMIT") ? order.substring(order.indexOf(" LIMIT")) : ""),
                            expectedTripleKey(triple, o), compiler, context);
                }
            }
        });
    }

    @Test
    public void testNoGroups() throws Exception {
        assertOnWorkers((workers, compiler, context) -> {
            assertCopies(0, "SELECT u k, count() n, max(w) m FROM t WHERE v < 0 GROUP BY u ORDER BY n, k LIMIT 10", "", compiler, context);
            assertCopies(0, "SELECT u k, count() n, max(w) m FROM t GROUP BY u ORDER BY n, k LIMIT 0", "", compiler, context);
            assertCopies(0, "SELECT u k, count() n, max(w) m FROM t GROUP BY u ORDER BY n, k LIMIT 100_000, 100_010", "", compiler, context);
        });
    }

    @Test
    public void testStagesBetweenGroupsAndSort() throws Exception {
        final List<StageUGroup> uGroups = buildStageUGroups();
        final List<StageJGroup> jGroups = buildStageJGroups();
        assertOnWorkers((workers, compiler, context) -> {
            for (int o = 0; o < ORDERS.length; o++) {
                final String order = ORDERS[o];
                assertCopies(0, "SELECT u k, count() n, max(w) m, sum(v) s FROM t GROUP BY u HAVING sum(v) % 3 > 0" + order,
                        expectedStageHaving(uGroups, o), compiler, context);
                assertRows("SELECT k, n, m || k t, s * n x FROM (SELECT u k, count() n, max(w) m, sum(v) s FROM t GROUP BY u)" + order,
                        expectedStageProject(uGroups, o), compiler, context);
                // under another operator
                assertRows("SELECT k % 7 a, count() c, sum(n) d, max(t) e FROM (SELECT j k, count() n, max(u) t FROM t GROUP BY j" + order + ") GROUP BY a ORDER BY a",
                        expectedStageOuter(jGroups, o), compiler, context);
            }
        });
    }

    /**
     * Expects {@code expected}, and that the sorts of the query copy {@code bytes} bytes of texts in its two executions,
     * with the entry of 16 bytes that a long text has.
     */
    private static void assertCopies(long bytes, String sql, String expected, SqlCompiler compiler, SqlExecutionContext context) throws SqlException {
        final BatchTestHooks hooks = context.getCairoEngine().getBatchTestHooks();
        final AtomicLong copied = new AtomicLong();
        hooks.setRetainedCopyObserver(copied::addAndGet);
        try {
            assertRows(sql, expected, compiler, context);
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
     * Expects {@code expected}, twice from one factory, and returns how many characters it has.
     */
    private static int assertRows(String sql, String expected, SqlCompiler compiler, SqlExecutionContext context) throws SqlException {
        final QueryEngine previousEngine = context.getQueryEngine();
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
     * Expects {@code expected}, on two passes of one cursor via {@code toTop()} and on a second cursor from the
     * same factory.
     */
    private static void assertRowsWithToTop(String sql, String expected, SqlCompiler compiler, SqlExecutionContext context) throws SqlException {
        final QueryEngine previousEngine = context.getQueryEngine();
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

    private static long assertSortedBytes(String sql, String expected, int memoryTag, SqlCompiler compiler, SqlExecutionContext context) throws SqlException {
        final QueryEngine previousEngine = context.getQueryEngine();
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

    private static long bigX(long v) {
        return v == 0 ? 300_000L : (v * 257_143L) % 300_000L;
    }

    private static List<BuildRowGroup> buildJoinGroups() {
        final long[] counts = new long[5_001];
        final long[] sumW = new long[5_001];
        for (int x = 1; x <= 20_000; x++) {
            final int j = (int) ((x * 7L) % 6_000L);
            if (j >= 1 && j <= 5_000) {
                counts[j]++;
                sumW[j] += x % 97;
            }
        }
        final List<BuildRowGroup> list = new ArrayList<>(5_000);
        for (int id = 1; id <= 5_000; id++) {
            if (counts[id] > 0) {
                list.add(new BuildRowGroup(id, "the name of " + id, "the city of " + (id % 100), counts[id], sumW[id]));
            }
        }
        return list;
    }

    private static List<RollupGroup> buildRollupGroups() {
        final long[] counts = new long[5_000];
        final int[] maxW = new int[5_000];
        int grandMax = -1;
        for (int x = 1; x <= 20_000; x++) {
            final int uIdx = x % 5_000;
            final int w = x % 97;
            counts[uIdx]++;
            if (w > maxW[uIdx]) {
                maxW[uIdx] = w;
            }
            if (w > grandMax) {
                grandMax = w;
            }
        }
        final List<RollupGroup> list = new ArrayList<>(10_001);
        list.add(new RollupGroup(null, Numbers.INT_NULL, 20_000L, grandMax));
        for (int uIdx = 0; uIdx < 5_000; uIdx++) {
            final String u = "a longer text " + uIdx;
            list.add(new RollupGroup(u, Numbers.INT_NULL, counts[uIdx], maxW[uIdx]));
            list.add(new RollupGroup(u, uIdx % 5, counts[uIdx], maxW[uIdx]));
        }
        return list;
    }

    private static List<SingleKeyGroup> buildSingleKeyGroups(int keyKind) {
        final Map<Object, SingleKeyGroup> map = new HashMap<>();
        final StringSink tsSink = new StringSink();
        for (int x = 1; x <= 20_000; x++) {
            final long numKey;
            final String strKey;
            final Object mapKey;
            switch (keyKind) {
                case 0 -> { // j
                    numKey = (x * 7L) % 6_000L;
                    strKey = Long.toString(numKey);
                    mapKey = numKey;
                }
                case 1 -> { // v
                    numKey = x;
                    strKey = Long.toString(numKey);
                    mapKey = numKey;
                }
                case 2 -> { // u
                    numKey = 0;
                    strKey = "a longer text " + (x % 5_000);
                    mapKey = strKey;
                }
                case 3 -> { // s
                    numKey = 0;
                    strKey = "s" + (x % 11);
                    mapKey = strKey;
                }
                case 4 -> { // z
                    numKey = x % 5;
                    strKey = Long.toString(numKey);
                    mapKey = numKey;
                }
                case 5 -> { // e
                    numKey = 0;
                    strKey = "a text " + (x % 3_000);
                    mapKey = strKey;
                }
                case 6 -> { // v::DECIMAL(40, 2)
                    numKey = x;
                    strKey = x + ".00";
                    mapKey = numKey;
                }
                case 7 -> { // ts
                    numKey = (x % 4_000L) * 1_000_000L;
                    tsSink.clear();
                    MicrosFormatUtils.appendDateTimeUSec(tsSink, numKey);
                    strKey = tsSink.toString();
                    mapKey = numKey;
                }
                default -> throw new AssertionError(keyKind);
            }
            final boolean isNumeric = keyKind == 0 || keyKind == 1 || keyKind == 4 || keyKind == 6 || keyKind == 7;
            final String u = "a longer text " + (x % 5_000);
            final long w = x % 97;
            SingleKeyGroup g = map.get(mapKey);
            if (g == null) {
                g = new SingleKeyGroup(isNumeric, numKey, strKey, x, u);
                map.put(mapKey, g);
            }
            g.n++;
            g.sumW += w;
            if (x < g.minV) {
                g.minV = x;
            }
            if (u.compareTo(g.maxU) > 0) {
                g.maxU = u;
            }
        }
        return new ArrayList<>(map.values());
    }

    private static List<StageJGroup> buildStageJGroups() {
        final StageJGroup[] groups = new StageJGroup[6_000];
        for (int x = 1; x <= 20_000; x++) {
            final int j = (int) ((x * 7L) % 6_000L);
            final String u = "a longer text " + (x % 5_000);
            StageJGroup g = groups[j];
            if (g == null) {
                g = new StageJGroup(j, u);
                groups[j] = g;
            }
            g.n++;
            if (u.compareTo(g.maxU) > 0) {
                g.maxU = u;
            }
        }
        return Arrays.asList(groups);
    }

    private static List<StageUGroup> buildStageUGroups() {
        final StageUGroup[] groups = new StageUGroup[5_000];
        for (int x = 1; x <= 20_000; x++) {
            final int uIdx = x % 5_000;
            final int w = x % 97;
            StageUGroup g = groups[uIdx];
            if (g == null) {
                g = new StageUGroup("a longer text " + uIdx);
                groups[uIdx] = g;
            }
            g.n++;
            if (w > g.maxW) {
                g.maxW = w;
            }
            g.sumV += x;
        }
        return Arrays.asList(groups);
    }

    private static List<StringAggGroup> buildStringAggGroups() {
        final long[] counts = new long[6_000];
        final StringBuilder[] uAgg = new StringBuilder[6_000];
        final StringBuilder[] sAgg = new StringBuilder[6_000];
        for (int x = 1; x <= 20_000; x++) {
            final int j = (int) ((x * 7L) % 6_000L);
            counts[j]++;
            if (uAgg[j] == null) {
                uAgg[j] = new StringBuilder();
                sAgg[j] = new StringBuilder();
            } else {
                uAgg[j].append(',');
                sAgg[j].append(',');
            }
            uAgg[j].append("a longer text ").append(x % 5_000);
            sAgg[j].append('s').append(x % 11);
        }
        final List<StringAggGroup> list = new ArrayList<>(6_000);
        for (int j = 0; j < 6_000; j++) {
            list.add(new StringAggGroup(j, counts[j], uAgg[j].toString(), sAgg[j].toString()));
        }
        return list;
    }

    private static List<TripleKeyGroup> buildTripleKeyGroups(int keyKind) {
        final Map<String, TripleKeyGroup> map = new HashMap<>();
        final StringSink tsSink = new StringSink();
        final boolean isNumeric = keyKind == 0 || keyKind == 1 || keyKind == 4 || keyKind == 6 || keyKind == 7;
        for (int x = 1; x <= 20_000; x++) {
            final int z = x % 5;
            final String u = "a longer text " + (x % 5_000);
            final long numKey;
            final String strKey;
            switch (keyKind) {
                case 0 -> {
                    numKey = (x * 7L) % 6_000L;
                    strKey = Long.toString(numKey);
                }
                case 1 -> {
                    numKey = x;
                    strKey = Long.toString(numKey);
                }
                case 2 -> {
                    numKey = 0;
                    strKey = u;
                }
                case 3 -> {
                    numKey = 0;
                    strKey = "s" + (x % 11);
                }
                case 4 -> {
                    numKey = z;
                    strKey = Long.toString(z);
                }
                case 5 -> {
                    numKey = 0;
                    strKey = "a text " + (x % 3_000);
                }
                case 6 -> {
                    numKey = x;
                    strKey = x + ".00";
                }
                case 7 -> {
                    numKey = (x % 4_000L) * 1_000_000L;
                    tsSink.clear();
                    MicrosFormatUtils.appendDateTimeUSec(tsSink, numKey);
                    strKey = tsSink.toString();
                }
                default -> throw new AssertionError(keyKind);
            }
            final String mapKey = z + "|" + strKey + "|" + u;
            TripleKeyGroup g = map.get(mapKey);
            if (g == null) {
                g = new TripleKeyGroup(z, isNumeric, numKey, strKey, u);
                map.put(mapKey, g);
            }
            g.n++;
            g.sumW += x % 97;
        }
        return new ArrayList<>(map.values());
    }

    private static int compareNullableStr(String a, String b) {
        if (a == null) {
            return b == null ? 0 : -1;
        }
        if (b == null) {
            return 1;
        }
        return a.compareTo(b);
    }

    private static Comparator<String[]> costlyOrderComparatorA(int o) {
        // cols: 0=k(long), 1=p(double), 2=m(int), 3=d(long), 4=a(double), 5=t(str)
        return switch (o) {
            case 0 -> Comparator.comparingDouble((String[] r) -> Double.parseDouble(r[1]))
                    .thenComparingLong(r -> Long.parseLong(r[0]));
            case 1 -> Comparator.comparingInt((String[] r) -> Integer.parseInt(r[2])).reversed()
                    .thenComparingLong(r -> Long.parseLong(r[0]));
            case 2 -> Comparator.comparingLong((String[] r) -> Long.parseLong(r[3]))
                    .thenComparingDouble(r -> Double.parseDouble(r[4]))
                    .thenComparingLong(r -> Long.parseLong(r[0]));
            case 3 -> Comparator.comparingDouble((String[] r) -> Double.parseDouble(r[1]))
                    .thenComparingInt(r -> Integer.parseInt(r[2]))
                    .thenComparingLong(r -> Long.parseLong(r[3]))
                    .thenComparingDouble(r -> Double.parseDouble(r[4]))
                    .thenComparingLong(r -> Long.parseLong(r[0]));
            case 4 -> Comparator.comparingDouble((String[] r) -> Double.parseDouble(r[1])).reversed()
                    .thenComparingLong(r -> Long.parseLong(r[0]));
            default -> throw new AssertionError(o);
        };
    }

    private static Comparator<String[]> costlyOrderComparatorB(int o) {
        // cols: 0=p(double), 1=m(double), 2=d(long), 3=a(double), 4=k(long)
        return switch (o) {
            case 0 -> Comparator.comparingDouble((String[] r) -> Double.parseDouble(r[0]))
                    .thenComparingLong(r -> Long.parseLong(r[4]));
            case 1 -> Comparator.comparingDouble((String[] r) -> Double.parseDouble(r[1])).reversed()
                    .thenComparingLong(r -> Long.parseLong(r[4]));
            case 2 -> Comparator.comparingLong((String[] r) -> Long.parseLong(r[2]))
                    .thenComparingDouble(r -> Double.parseDouble(r[3]))
                    .thenComparingLong(r -> Long.parseLong(r[4]));
            case 3 -> Comparator.comparingDouble((String[] r) -> Double.parseDouble(r[0]))
                    .thenComparingDouble(r -> Double.parseDouble(r[1]))
                    .thenComparingLong(r -> Long.parseLong(r[2]))
                    .thenComparingDouble(r -> Double.parseDouble(r[3]))
                    .thenComparingLong(r -> Long.parseLong(r[4]));
            case 4 -> Comparator.comparingDouble((String[] r) -> Double.parseDouble(r[0])).reversed()
                    .thenComparingLong(r -> Long.parseLong(r[4]));
            default -> throw new AssertionError(o);
        };
    }

    private static Comparator<String[]> double3Comparator(int c0, int c1, int c2) {
        return Comparator.comparingDouble((String[] r) -> Double.parseDouble(r[c0]))
                .thenComparingDouble(r -> Double.parseDouble(r[c1]))
                .thenComparingDouble(r -> Double.parseDouble(r[c2]));
    }

    private static Comparator<String[]> double4Comparator(int c0, int c1, int c2, int c3) {
        return Comparator.comparingDouble((String[] r) -> Double.parseDouble(r[c0]))
                .thenComparingDouble(r -> Double.parseDouble(r[c1]))
                .thenComparingDouble(r -> Double.parseDouble(r[c2]))
                .thenComparingDouble(r -> Double.parseDouble(r[c3]));
    }

    private static String expectedBigDistinct(int limit, boolean withPlusCols) {
        final StringSink sink = new StringSink();
        for (int v = 0; v < limit; v++) {
            final long k = bigX(v) % 1_000L;
            sink.put(v).put('\t').put(k);
            if (withPlusCols) {
                sink.put('\t').put(v + 1).put('\t').put(v + 2);
            }
            sink.put('\n');
        }
        return sink.toString();
    }

    private static String expectedBigGroups(int fromV, int toV, boolean withFlag) {
        final StringSink sink = new StringSink();
        for (int v = fromV; v < toV; v++) {
            final long k = bigX(v) % 1_000L;
            sink.put(v).put('\t').put(k).putAscii("\t1\t").put(v).put('\t').put(v).put('\t').put(v).put('\t').put(k);
            if (withFlag) {
                sink.putAscii("\ttrue");
            }
            sink.put('\n');
        }
        return sink.toString();
    }

    private static String expectedBigNumbered(int limit, boolean withName) {
        final StringSink sink = new StringSink();
        for (int id = 0; id < limit; id++) {
            if (withName) {
                sink.put(id).putAscii("\tname-").put(id + 1).putAscii("\t1\t").put(id).put('\n');
            } else {
                final long k = bigX(id) % 1_000L;
                sink.put(id).put('\t').put((id + 1L) * 13L).putAscii("\t1\t").put(id).put('\t').put(id).put('\t').put(id).put('\t').put(k).put('\n');
            }
        }
        return sink.toString();
    }

    private static String expectedBigOrderByE(int limit) {
        final long[] vs = new long[300];
        for (int i = 0; i < 300; i++) {
            final long x = (i + 1L) * 1_000L;
            vs[i] = (x * 7L) % 300_000L;
        }
        Arrays.sort(vs);
        final StringSink sink = new StringSink();
        for (int i = 0; i < limit; i++) {
            sink.put(vs[i]).putAscii("\ttext 0\t1\n");
        }
        return sink.toString();
    }

    private static String expectedBigOrderByKDescV(int lo, int hi) {
        final long[] vs = new long[300];
        for (int i = 0; i < 300; i++) {
            final long x = i * 1_000L + 999L;
            vs[i] = (x * 7L) % 300_000L;
        }
        Arrays.sort(vs);
        final StringSink sink = new StringSink();
        for (int i = lo; i < hi; i++) {
            final long v = vs[i];
            sink.put(v).putAscii("\t999\t1\t").put(v).put('\t').put(v).put('\t').put(v).putAscii("\t999\n");
        }
        return sink.toString();
    }

    private static String expectedBigOrderBySym(int limit) {
        final int count = 300_000 / 37;
        final long[] vs = new long[count];
        for (int i = 0; i < count; i++) {
            final long x = (i + 1L) * 37L;
            vs[i] = (x * 7L) % 300_000L;
        }
        Arrays.sort(vs);
        final StringSink sink = new StringSink();
        for (int i = 0; i < limit; i++) {
            sink.put(vs[i]).putAscii("\ts0\t1\t").put(vs[i]).put('\n');
        }
        return sink.toString();
    }

    private static String expectedBigP1Small(int limit) {
        final StringSink sink = new StringSink();
        for (int v = 0; v < limit; v++) {
            sink.put(v).put('\t').put(bigX(v) % 1_000L).putAscii("\t1\t").put(v).put('\n');
        }
        return sink.toString();
    }

    private static String expectedBigRollup(int limit) {
        final StringSink sink = new StringSink();
        int emitted = 0;
        if (emitted++ < limit) {
            sink.putAscii("null\tnull\t300000\t44999850000\n");
        }
        for (int v = 0; emitted < limit; v++) {
            if (emitted++ < limit) {
                sink.put(v).putAscii("\tnull\t1\t").put(v).put('\n');
            }
            if (emitted++ < limit) {
                sink.put(v).put('\t').put(bigX(v) % 1_000L).putAscii("\t1\t").put(v).put('\n');
            }
        }
        return sink.toString();
    }

    private static String expectedBigRowPart(int limit) {
        final StringSink sink = new StringSink();
        for (int v = 0; v < limit; v++) {
            final long x = bigX(v);
            sink.put(v).put('\t').put(x % 1_000L).put('\t');
            Numbers.append(sink, (double) (x % 97L));
            sink.putAscii("\t1\n");
        }
        return sink.toString();
    }

    private static String expectedBigSkewedRowPart(int limit) {
        final double w0 = (double) (bigX(0) % 97L);
        final StringSink sink = new StringSink();
        for (int n = 1; n <= limit; n++) {
            sink.putAscii("0\t").put(n).putAscii("\t1\t");
            Numbers.append(sink, w0);
            sink.put('\n');
        }
        return sink.toString();
    }

    private static String expectedBigVarSize(int variant, int limit) {
        final StringSink sink = new StringSink();
        for (int v = 0; v < limit; v++) {
            final long x = bigX(v);
            final long k = x % 1_000L;
            switch (variant) {
                case 0 -> sink.put(v).putAscii("\t1\ttext ").put(k).putAscii("\t1\n");
                case 1 -> {
                    sink.put(v).putAscii("\t1\t[");
                    Numbers.append(sink, (double) (x % 97L));
                    sink.putAscii("]\t1\n");
                }
                case 2 -> sink.put(v).putAscii("\ttext ").put(k).putAscii("\t1\n");
                case 3 -> sink.put(v).putAscii("\tdyn-").put(v).putAscii("\t1\n");
                default -> throw new AssertionError(variant);
            }
        }
        return sink.toString();
    }

    private static String expectedBuildRowById(List<BuildRowGroup> groups, int o) {
        final List<BuildRowGroup> copy = new ArrayList<>(groups);
        copy.sort(switch (o) {
            case 0 -> Comparator.comparingLong((BuildRowGroup g) -> g.n).reversed().thenComparingLong(g -> g.id);
            case 1 ->
                    Comparator.comparingLong((BuildRowGroup g) -> g.n).thenComparing(Comparator.comparingLong((BuildRowGroup g) -> g.id).reversed());
            case 2 -> Comparator.comparingLong(g -> g.id);
            case 3 -> Comparator.comparingLong((BuildRowGroup g) -> g.id).reversed();
            case 4 -> Comparator.comparingLong((BuildRowGroup g) -> g.n).thenComparingLong(g -> g.id);
            default -> throw new AssertionError(o);
        });
        final StringSink sink = new StringSink();
        for (BuildRowGroup g : sliceForOrder(copy, o)) {
            sink.put(g.id).put('\t').put(g.name).put('\t').put(g.n).put('\t');
            Numbers.append(sink, (double) g.sumW);
            sink.put('\t').put(g.city).put('\n');
        }
        return sink.toString();
    }

    private static String expectedBuildRowByName(List<BuildRowGroup> groups, int o) {
        final List<BuildRowGroup> copy = new ArrayList<>(groups);
        copy.sort(switch (o) {
            case 0 -> Comparator.comparingLong((BuildRowGroup g) -> g.n).reversed().thenComparing(g -> g.name);
            case 1 ->
                    Comparator.comparingLong((BuildRowGroup g) -> g.n).thenComparing(g -> g.name, Comparator.reverseOrder());
            case 2 -> Comparator.comparing(g -> g.name);
            case 3 -> Comparator.comparing((BuildRowGroup g) -> g.name, Comparator.reverseOrder());
            case 4 -> Comparator.comparingLong((BuildRowGroup g) -> g.n).thenComparing(g -> g.name);
            default -> throw new AssertionError(o);
        });
        final StringSink sink = new StringSink();
        for (BuildRowGroup g : sliceForOrder(copy, o)) {
            sink.put(g.name).put('\t').put(g.n).put('\t').put(g.id).put('\t').put(g.city).put('\n');
        }
        return sink.toString();
    }

    private static String expectedBuildRowTopSum(List<BuildRowGroup> groups) {
        final List<BuildRowGroup> copy = new ArrayList<>(groups);
        copy.sort(Comparator.comparingLong((BuildRowGroup g) -> g.sumW).reversed().thenComparingLong(g -> g.id));
        final StringSink sink = new StringSink();
        for (int i = 0, lim = Math.min(10, copy.size()); i < lim; i++) {
            final BuildRowGroup g = copy.get(i);
            Numbers.append(sink, (double) g.sumW);
            sink.put('\t').put(g.city).put('\n');
        }
        return sink.toString();
    }

    private static String expectedRollup(List<RollupGroup> groups, int o) {
        final List<RollupGroup> copy = new ArrayList<>(groups);
        copy.sort(switch (o) {
            case 0 -> // ORDER BY n DESC, k, z LIMIT 10
                    Comparator.comparingLong((RollupGroup g) -> g.n).reversed()
                            .thenComparing((a, b) -> compareNullableStr(a.k, b.k))
                            .thenComparingInt(g -> g.z);
            case 1 -> // ORDER BY n, k, z DESC LIMIT -10
                    Comparator.comparingLong((RollupGroup g) -> g.n)
                            .thenComparing((a, b) -> compareNullableStr(a.k, b.k))
                            .thenComparing(Comparator.comparingInt((RollupGroup g) -> g.z).reversed());
            case 2 -> // ORDER BY k, z LIMIT 5, 4_000
                    Comparator.comparing((RollupGroup g) -> g.k, SortedGroupsTest::compareNullableStr)
                            .thenComparingInt(g -> g.z);
            case 3 -> // ORDER BY k, z DESC
                    Comparator.comparing((RollupGroup g) -> g.k, SortedGroupsTest::compareNullableStr)
                            .thenComparing(Comparator.comparingInt((RollupGroup g) -> g.z).reversed());
            case 4 -> // ORDER BY n, k, z
                    Comparator.comparingLong((RollupGroup g) -> g.n)
                            .thenComparing((a, b) -> compareNullableStr(a.k, b.k))
                            .thenComparingInt(g -> g.z);
            default -> throw new AssertionError(o);
        });
        final StringSink sink = new StringSink();
        for (RollupGroup g : sliceForOrder(copy, o)) {
            if (g.k != null) {
                sink.put(g.k);
            }
            sink.put('\t');
            if (g.z == Numbers.INT_NULL) {
                sink.putAscii("null");
            } else {
                sink.put(g.z);
            }
            sink.put('\t').put(g.n).put('\t');
            Numbers.append(sink, (double) g.maxW);
            sink.put('\n');
        }
        return sink.toString();
    }

    private static String expectedSingleKey(List<SingleKeyGroup> groups, int o) {
        final List<SingleKeyGroup> copy = new ArrayList<>(groups);
        final Comparator<SingleKeyGroup> keyAsc = (a, b) -> a.isNumeric ? Long.compare(a.numKey, b.numKey) : a.strKey.compareTo(b.strKey);
        copy.sort(switch (o) {
            case 0 -> Comparator.comparingLong((SingleKeyGroup g) -> g.n).reversed().thenComparing(keyAsc);
            case 1 -> Comparator.comparingLong((SingleKeyGroup g) -> g.n).thenComparing(keyAsc.reversed());
            case 2 -> keyAsc;
            case 3 -> keyAsc.reversed();
            case 4 -> Comparator.comparingLong((SingleKeyGroup g) -> g.n).thenComparing(keyAsc);
            default -> throw new AssertionError(o);
        });
        final StringSink sink = new StringSink();
        for (SingleKeyGroup g : sliceForOrder(copy, o)) {
            sink.put(g.strKey).put('\t').put(g.n).put('\t');
            Numbers.append(sink, (double) g.sumW);
            sink.put('\t').put(g.minV).put('\t').put(g.maxU).put('\n');
        }
        return sink.toString();
    }

    private static String expectedStageHaving(List<StageUGroup> groups, int o) {
        final List<StageUGroup> filtered = new ArrayList<>();
        for (StageUGroup g : groups) {
            if (g.sumV % 3L > 0L) {
                filtered.add(g);
            }
        }
        sortStageU(filtered, o);
        final StringSink sink = new StringSink();
        for (StageUGroup g : sliceForOrder(filtered, o)) {
            sink.put(g.u).put('\t').put(g.n).put('\t');
            Numbers.append(sink, (double) g.maxW);
            sink.put('\t').put(g.sumV).put('\n');
        }
        return sink.toString();
    }

    private static String expectedStageOuter(List<StageJGroup> groups, int o) {
        final List<StageJGroup> copy = new ArrayList<>(groups);
        copy.sort(switch (o) {
            case 0 -> Comparator.comparingLong((StageJGroup g) -> g.n).reversed().thenComparingLong(g -> g.j);
            case 1 ->
                    Comparator.comparingLong((StageJGroup g) -> g.n).thenComparing(Comparator.comparingLong((StageJGroup g) -> g.j).reversed());
            case 2 -> Comparator.comparingLong(g -> g.j);
            case 3 -> Comparator.comparingLong((StageJGroup g) -> g.j).reversed();
            case 4 -> Comparator.comparingLong((StageJGroup g) -> g.n).thenComparingLong(g -> g.j);
            default -> throw new AssertionError(o);
        });
        final long[] c = new long[7];
        final long[] d = new long[7];
        final String[] e = new String[7];
        for (StageJGroup g : sliceForOrder(copy, o)) {
            final int a = (int) (g.j % 7);
            c[a]++;
            d[a] += g.n;
            if (e[a] == null || g.maxU.compareTo(e[a]) > 0) {
                e[a] = g.maxU;
            }
        }
        final StringSink sink = new StringSink();
        for (int a = 0; a < 7; a++) {
            if (c[a] > 0) {
                sink.put(a).put('\t').put(c[a]).put('\t').put(d[a]).put('\t').put(e[a]).put('\n');
            }
        }
        return sink.toString();
    }

    private static String expectedStageProject(List<StageUGroup> groups, int o) {
        final List<StageUGroup> copy = new ArrayList<>(groups);
        sortStageU(copy, o);
        final StringSink sink = new StringSink();
        for (StageUGroup g : sliceForOrder(copy, o)) {
            sink.put(g.u).put('\t').put(g.n).put('\t');
            Numbers.append(sink, (double) g.maxW);
            sink.put(g.u).put('\t').put(g.sumV * g.n).put('\n');
        }
        return sink.toString();
    }

    private static String expectedT32Cheap(int groupsCount) {
        final StringSink sink = new StringSink();
        for (int x = 1; x <= groupsCount; x++) {
            sink.put(x);
            for (int c = 0; c < 4; c++) {
                sink.put('\t');
                Numbers.append(sink, (double) x);
            }
            sink.put('\n');
        }
        return sink.toString();
    }

    private static String expectedTCheapDoubleGroups() {
        final long[] minV = new long[6_000];
        final long[] maxV = new long[6_000];
        final long[] sumV = new long[6_000];
        final int[] count = new int[6_000];
        Arrays.fill(minV, Long.MAX_VALUE);
        for (int x = 1; x <= 20_000; x++) {
            final int j = (int) ((x * 7L) % 6_000L);
            if (x < minV[j]) {
                minV[j] = x;
            }
            if (x > maxV[j]) {
                maxV[j] = x;
            }
            sumV[j] += x;
            count[j]++;
        }
        final Integer[] order = new Integer[6_000];
        for (int j = 0; j < 6_000; j++) {
            order[j] = j;
        }
        Arrays.sort(order, Comparator.comparingDouble((Integer j) -> (double) minV[j])
                .thenComparingDouble(j -> (double) maxV[j])
                .thenComparingDouble(j -> (double) sumV[j] / count[j]));
        final StringSink sink = new StringSink();
        for (int j : order) {
            sink.put(j).put('\t');
            Numbers.append(sink, (double) minV[j]);
            sink.put('\t');
            Numbers.append(sink, (double) maxV[j]);
            sink.put('\t');
            Numbers.append(sink, (double) sumV[j] / count[j]);
            sink.put('\n');
        }
        return sink.toString();
    }

    private static String expectedTripleKey(List<TripleKeyGroup> groups, int o) {
        final List<TripleKeyGroup> copy = new ArrayList<>(groups);
        copy.sort((a, b) -> {
            int cmp = a.isNumeric ? Long.compare(a.numKey, b.numKey) : a.strKey.compareTo(b.strKey);
            if (cmp != 0) {
                return cmp;
            }
            cmp = b.u.compareTo(a.u);
            return cmp != 0 ? cmp : Integer.compare(a.z, b.z);
        });
        final StringSink sink = new StringSink();
        for (TripleKeyGroup g : sliceForOrder(copy, o)) {
            sink.put(g.z).put('\t').put(g.strKey).put('\t').put(g.u).put('\t').put(g.n).put('\t');
            Numbers.append(sink, (double) g.sumW);
            sink.put('\n');
        }
        return sink.toString();
    }

    private static String formatStringAggGroups(List<StringAggGroup> groups, Comparator<StringAggGroup> cmp, int limit) {
        final List<StringAggGroup> copy = new ArrayList<>(groups);
        copy.sort(cmp);
        final StringSink sink = new StringSink();
        for (int i = 0, lim = Math.min(limit, copy.size()); i < lim; i++) {
            final StringAggGroup g = copy.get(i);
            sink.put(g.k).put('\t').put(g.n).put('\t').put(g.t).put('\t').put(g.r).put('\n');
        }
        return sink.toString();
    }

    private static Comparator<String[]> longOrderComparator(int o, int nCol, int kCol) {
        return switch (o) {
            case 0 -> Comparator.comparingLong((String[] r) -> Long.parseLong(r[nCol])).reversed()
                    .thenComparingLong(r -> Long.parseLong(r[kCol]));
            case 1 -> Comparator.comparingLong((String[] r) -> Long.parseLong(r[nCol]))
                    .thenComparing(Comparator.comparingLong((String[] r) -> Long.parseLong(r[kCol])).reversed());
            case 2 -> Comparator.comparingLong(r -> Long.parseLong(r[kCol]));
            case 3 -> Comparator.comparingLong((String[] r) -> Long.parseLong(r[kCol])).reversed();
            case 4 -> Comparator.comparingLong((String[] r) -> Long.parseLong(r[nCol]))
                    .thenComparingLong(r -> Long.parseLong(r[kCol]));
            default -> throw new AssertionError(o);
        };
    }

    private static String repeatLine(String line, int count) {
        final StringBuilder sb = new StringBuilder(line.length() * count);
        for (int i = 0; i < count; i++) {
            sb.append(line);
        }
        return sb.toString();
    }

    private static <T> List<T> sliceForOrder(List<T> sorted, int o) {
        final int n = sorted.size();
        return switch (o) {
            case 0 -> sorted.subList(0, Math.min(10, n));
            case 1 -> sorted.subList(Math.max(0, n - 10), n);
            case 2 -> sorted.subList(Math.min(5, n), Math.min(4_000, n));
            case 3, 4 -> sorted;
            default -> throw new AssertionError(o);
        };
    }

    private static String sortAndLimitRows(List<String[]> rows, Comparator<String[]> cmp, int limit) {
        final List<String[]> copy = new ArrayList<>(rows);
        copy.sort(cmp);
        final StringBuilder sb = new StringBuilder();
        for (int i = 0, lim = Math.min(limit, copy.size()); i < lim; i++) {
            final String[] r = copy.get(i);
            for (int c = 0; c < r.length; c++) {
                if (c > 0) {
                    sb.append('\t');
                }
                sb.append(r[c]);
            }
            sb.append('\n');
        }
        return sb.toString();
    }

    private static String sortAndSliceRows(List<String[]> rows, Comparator<String[]> cmp, int o) {
        final List<String[]> copy = new ArrayList<>(rows);
        copy.sort(cmp);
        final StringBuilder sb = new StringBuilder();
        for (String[] r : sliceForOrder(copy, o)) {
            for (int c = 0; c < r.length; c++) {
                if (c > 0) {
                    sb.append('\t');
                }
                sb.append(r[c]);
            }
            sb.append('\n');
        }
        return sb.toString();
    }

    private static void sortStageU(List<StageUGroup> list, int o) {
        list.sort(switch (o) {
            case 0 -> Comparator.comparingLong((StageUGroup g) -> g.n).reversed().thenComparing(g -> g.u);
            case 1 ->
                    Comparator.comparingLong((StageUGroup g) -> g.n).thenComparing(g -> g.u, Comparator.reverseOrder());
            case 2 -> Comparator.comparing(g -> g.u);
            case 3 -> Comparator.comparing((StageUGroup g) -> g.u, Comparator.reverseOrder());
            case 4 -> Comparator.comparingLong((StageUGroup g) -> g.n).thenComparing(g -> g.u);
            default -> throw new AssertionError(o);
        });
    }

    /**
     * Runs an unordered single-driver GROUP BY on BATCH (bypassing SortedRows/RowFetch) and parses its rows.
     */
    private static List<String[]> unorderedBatchGroups(String baseGroupSql, SqlCompiler compiler, SqlExecutionContext context) throws SqlException {
        final QueryEngine previousEngine = context.getQueryEngine();
        context.setQueryEngine(QueryEngine.BATCH);
        final String p1Sql = baseGroupSql.replaceFirst("SELECT ", "SELECT /*+ PARALLEL(1) */ ");
        final String raw;
        try (RecordCursorFactory factory = compiler.compile(p1Sql, context).getRecordCursorFactory()) {
            raw = rows(factory, context);
        } finally {
            context.setQueryEngine(previousEngine);
        }
        final List<String[]> result = new ArrayList<>();
        if (!raw.isEmpty()) {
            final String[] lines = raw.split("\n");
            for (String line : lines) {
                result.add(line.split("\t", -1));
            }
        }
        return result;
    }

    private static void verifyCostlyBaseARows(List<String[]> rows) {
        Assert.assertEquals(6_000, rows.size());
        final List<List<Integer>> wsByJ = new ArrayList<>(6_000);
        final String[] minU = new String[6_000];
        final int[] zByJ = new int[6_000];
        for (int j = 0; j < 6_000; j++) {
            wsByJ.add(new ArrayList<>(4));
        }
        for (int x = 1; x <= 20_000; x++) {
            final int j = (int) ((x * 7L) % 6_000L);
            wsByJ.get(j).add(x % 97);
            zByJ[j] = x % 5;
            final String u = "a longer text " + (x % 5_000);
            if (minU[j] == null || u.compareTo(minU[j]) < 0) {
                minU[j] = u;
            }
        }
        for (String[] r : rows) {
            final int j = Integer.parseInt(r[0]);
            final List<Integer> ws = wsByJ.get(j);
            ws.sort(Integer::compareTo);
            final double pos = 0.3 * (ws.size() - 1);
            final int lo = (int) Math.floor(pos);
            final int hi = (int) Math.ceil(pos);
            final double expectedP = ws.get(lo) + (ws.get(hi) - ws.get(lo)) * (pos - lo);
            Assert.assertEquals(expectedP, Double.parseDouble(r[1]), 1e-9);
            Assert.assertEquals(zByJ[j], Integer.parseInt(r[2]));
            final long d = Long.parseLong(r[3]);
            Assert.assertTrue("approx_count_distinct out of bounds: " + d, d >= 2 && d <= 5);
            final double a = Double.parseDouble(r[4]);
            Assert.assertTrue("approx_percentile out of range: " + a,
                    a >= Math.max(0.0, ws.get(0) * 0.85 - 1.0) && a <= ws.get(ws.size() - 1) * 1.15 + 1.0);
            Assert.assertEquals(minU[j], r[5]);
        }
    }

    private static void verifyCostlyBaseBRows(List<String[]> rows) {
        Assert.assertEquals(6_000, rows.size());
        final List<List<Integer>> wsByJ = new ArrayList<>(6_000);
        for (int j = 0; j < 6_000; j++) {
            wsByJ.add(new ArrayList<>(4));
        }
        for (int x = 1; x <= 20_000; x++) {
            wsByJ.get((int) ((x * 7L) % 6_000L)).add(x % 97);
        }
        for (String[] r : rows) {
            final int j = Integer.parseInt(r[4]);
            final List<Integer> ws = wsByJ.get(j);
            ws.sort(Integer::compareTo);
            final int discIdx = Math.max(0, (int) Math.ceil(0.7 * ws.size()) - 1);
            Assert.assertEquals((double) ws.get(discIdx), Double.parseDouble(r[0]), 1e-9);
            final double m = Double.parseDouble(r[1]);
            Assert.assertTrue("mode not in group values: " + m, ws.contains((int) m));
            final long d = Long.parseLong(r[2]);
            Assert.assertTrue("approx_count_distinct out of bounds: " + d, d >= 2 && d <= 5);
            final double a = Double.parseDouble(r[3]);
            Assert.assertTrue("approx_median out of range: " + a,
                    a >= Math.max(0.0, ws.get(0) * 0.85 - 1.0) && a <= ws.get(ws.size() - 1) * 1.15 + 1.0);
        }
    }

    private static void verifyMemoryPerGroupRows(List<String[]> rows) {
        Assert.assertEquals(6_000, rows.size());
        final int[] count = new int[6_000];
        final StringBuilder[] sAgg = new StringBuilder[6_000];
        final StringBuilder[] wArr = new StringBuilder[6_000];
        final int[] minW = new int[6_000];
        final int[] maxW = new int[6_000];
        Arrays.fill(minW, Integer.MAX_VALUE);
        Arrays.fill(maxW, Integer.MIN_VALUE);
        for (int x = 1; x <= 20_000; x++) {
            final int j = (int) ((x * 7L) % 6_000L);
            final int w = x % 97;
            count[j]++;
            if (w < minW[j]) {
                minW[j] = w;
            }
            if (w > maxW[j]) {
                maxW[j] = w;
            }
            if (sAgg[j] == null) {
                sAgg[j] = new StringBuilder();
                wArr[j] = new StringBuilder("[");
            } else {
                sAgg[j].append(',');
                wArr[j].append(',');
            }
            sAgg[j].append('s').append(x % 11);
            wArr[j].append(w).append(".0");
        }
        for (String[] r : rows) {
            final int j = Integer.parseInt(r[0]);
            Assert.assertEquals(count[j], Integer.parseInt(r[1]));
            Assert.assertEquals(sAgg[j].toString(), r[2]);
            Assert.assertEquals(count[j], Integer.parseInt(r[3]));
            final double p = Double.parseDouble(r[4]);
            Assert.assertTrue("approx_percentile out of range: " + p,
                    p >= Math.max(0.0, minW[j] * 0.85 - 1.0) && p <= maxW[j] * 1.15 + 1.0);
            Assert.assertEquals(wArr[j] + "]", r[5]);
        }
    }

    private static void verifyT32Rows(List<String[]> rows, boolean hasK, int groupsCount) {
        Assert.assertEquals(groupsCount, rows.size());
        final int off = hasK ? 1 : 0;
        for (String[] r : rows) {
            final double p = Double.parseDouble(r[off]);
            final double m = Double.parseDouble(r[off + 1]);
            final double a = Double.parseDouble(r[off + 2]);
            final double b = Double.parseDouble(r[off + 3]);
            if (hasK) {
                Assert.assertEquals(Long.parseLong(r[0]), (long) p);
            }
            Assert.assertEquals(p, m, 1e-9);
            final double tol = Math.max(2.0, p * 0.15);
            Assert.assertEquals(p, a, tol);
            Assert.assertEquals(p, b, tol);
        }
    }

    private static void verifyTLongDistinctRows(List<String[]> rows, boolean hasK) {
        Assert.assertEquals(6_000, rows.size());
        final int dCol = hasK ? 1 : 0;
        for (String[] r : rows) {
            if (hasK) {
                Assert.assertEquals("0", r[0]);
            }
            final long d = Long.parseLong(r[dCol]);
            Assert.assertTrue("approx_count_distinct out of bounds: " + d, d >= 2 && d <= 5);
        }
    }

    private static void verifyTNumericCostlyRows(List<String[]> rows, int pCol, int mCol, int aCol, boolean hasK) {
        Assert.assertEquals(6_000, rows.size());
        final List<List<Long>> vsByJ = new ArrayList<>(6_000);
        for (int j = 0; j < 6_000; j++) {
            vsByJ.add(new ArrayList<>(4));
        }
        for (int x = 1; x <= 20_000; x++) {
            vsByJ.get((int) ((x * 7L) % 6_000L)).add((long) x);
        }
        for (String[] r : rows) {
            if (hasK) {
                final int j = Integer.parseInt(r[0]);
                final List<Long> vs = vsByJ.get(j);
                final double pos = 0.3 * (vs.size() - 1);
                final int lo = (int) Math.floor(pos);
                final int hi = (int) Math.ceil(pos);
                final double expectedP = vs.get(lo) + (vs.get(hi) - vs.get(lo)) * (pos - lo);
                Assert.assertEquals(expectedP, Double.parseDouble(r[pCol]), 1e-6);
                final long m = (long) Double.parseDouble(r[mCol]);
                Assert.assertTrue("mode not in group: " + m, vs.contains(m));
                final double a = Double.parseDouble(r[aCol]);
                Assert.assertTrue("approx_percentile out of range: " + a,
                        a >= Math.max(0.0, vs.get(0) * 0.85 - 1.0) && a <= vs.get(vs.size() - 1) * 1.15 + 1.0);
            }
        }
    }

    private record BuildRowGroup(long id, String name, String city, long n, long sumW) {
    }

    private record RollupGroup(String k, int z, long n, int maxW) {
    }

    private static final class SingleKeyGroup {
        final boolean isNumeric;
        final long numKey;
        final String strKey;
        String maxU;
        long minV;
        long n;
        long sumW;

        SingleKeyGroup(boolean isNumeric, long numKey, String strKey, long minV, String maxU) {
            this.isNumeric = isNumeric;
            this.numKey = numKey;
            this.strKey = strKey;
            this.minV = minV;
            this.maxU = maxU;
        }
    }

    private static final class StageJGroup {
        final long j;
        String maxU;
        long n;

        StageJGroup(long j, String maxU) {
            this.j = j;
            this.maxU = maxU;
        }
    }

    private static final class StageUGroup {
        final String u;
        int maxW = -1;
        long n;
        long sumV;

        StageUGroup(String u) {
            this.u = u;
        }
    }

    private record StringAggGroup(long k, long n, String t, String r) {
    }

    private static final class TripleKeyGroup {
        final boolean isNumeric;
        final long numKey;
        final String strKey;
        final String u;
        final int z;
        long n;
        long sumW;

        TripleKeyGroup(int z, boolean isNumeric, long numKey, String strKey, String u) {
            this.z = z;
            this.isNumeric = isNumeric;
            this.numKey = numKey;
            this.strKey = strKey;
            this.u = u;
        }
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
