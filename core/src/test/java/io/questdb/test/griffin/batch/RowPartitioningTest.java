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
import io.questdb.cairo.CursorPrinter;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.griffin.QueryEngine;
import io.questdb.griffin.SqlCompiler;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.mp.WorkerPoolMode;
import io.questdb.std.Numbers;
import io.questdb.std.Uuid;
import io.questdb.std.str.StringSink;
import io.questdb.test.AbstractCairoTest;
import io.questdb.test.mp.TestWorkerPool;
import io.questdb.test.tools.TestUtils;
import org.junit.Assert;
import org.junit.Test;

import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;

/**
 * A GROUP BY over groups whose keys its own keys contain aggregates each part of them in one driver, without partial
 * states and a merge. Each query states how many of its GROUP BYs do, and its output is checked against an
 * independent plain-Java reference model over the generated tables.
 */
public class RowPartitioningTest extends AbstractCairoTest {
    private static final String WHOLE_GROUPS_NOTE = "finds each group in one part of its input";
    private static final Object[][] QUERIES = {
            // the same key, more keys, other aggregates
            {1, "SELECT a, m, count(*) c FROM (SELECT a, max(b) m FROM t GROUP BY a) GROUP BY a, m ORDER BY a, m"},
            {1, "SELECT m, a, sum(s) z, avg(s) v FROM (SELECT a, b, max(v) m, sum(v) s FROM t GROUP BY a, b) GROUP BY b, m, a ORDER BY a, m, z"},
            {1, "SELECT a, m, count_distinct(b) c, last(b) g FROM (SELECT a, b, max(v) % 3 m FROM t GROUP BY a, b HAVING b = 2) GROUP BY a, b, m ORDER BY a, m"},
            // three levels: the second keeps the parts of the first for the third
            {2, "SELECT a, m, n, count(*) c FROM (SELECT a, m, max(s) n FROM (SELECT a, b % 2 m, sum(v) s FROM t GROUP BY a, b % 2) GROUP BY a, m) GROUP BY a, m, n ORDER BY a, m"},
            // the keys pass HAVING and a projection under other names; one is computed below the first GROUP BY
            {1, "SELECT x, y, sum(c) z FROM (SELECT x, b y, c FROM (SELECT a + 1 x, b, count(*) c FROM t GROUP BY a + 1, b)) WHERE c > 1 GROUP BY x, y ORDER BY x, y"},
            // each type of key, NULL included
            {1, "SELECT s, m, count(*) c FROM (SELECT s, max(v) m FROM t GROUP BY s) GROUP BY s, m ORDER BY s"},
            {1, "SELECT w, m, count(*) c FROM (SELECT w, max(v) m FROM t GROUP BY w) GROUP BY w, m ORDER BY w"},
            {1, "SELECT d, m, count(*) c FROM (SELECT d, max(v) m FROM t GROUP BY d) GROUP BY d, m ORDER BY d"},
            {1, "SELECT u, m, count(*) c FROM (SELECT u, max(v) m FROM t GROUP BY u) GROUP BY u, m ORDER BY m, u"},
            // joins that these rows probe keep them in their morsels; the other side of an INNER join's key equals the key
            {1, "SELECT a, n, sum(s) z FROM (SELECT a, sum(v) s FROM t GROUP BY a) JOIN r ON a = k GROUP BY a, n ORDER BY a, n"},
            {1, "SELECT k, n, sum(s) z FROM (SELECT a, sum(v) s FROM t GROUP BY a) JOIN r ON a = k GROUP BY k, n ORDER BY k, n"},
            {1, "SELECT rw, count(*) c FROM (SELECT s, sum(v) z FROM t GROUP BY s) q JOIN (SELECT w rw, n FROM r) ON q.s = rw GROUP BY rw ORDER BY rw"},
            {1, "SELECT a, n, sum(s) z FROM (SELECT a, sum(v) s FROM t GROUP BY a) LEFT JOIN r ON a = k GROUP BY a, n ORDER BY a, n"},
            {1, "SELECT a, m, count(*) c FROM (SELECT a, max(b) m FROM t GROUP BY a) WHERE a IN (SELECT k FROM r) GROUP BY a, m ORDER BY a"},
            {1, "SELECT a, m, count(*) c FROM (SELECT a, max(b) m FROM t GROUP BY a) q WHERE NOT EXISTS (SELECT 1 FROM r WHERE r.k = q.a) GROUP BY a, m ORDER BY a"},
            // the step after it aggregates again by a key of its own
            {1, "SELECT n, sum(z) y FROM (SELECT k, n, sum(s) z FROM (SELECT a, sum(v) s FROM t GROUP BY a) JOIN r ON a = k GROUP BY k, n) GROUP BY n ORDER BY n"},
            // a key is missing
            {0, "SELECT m, count(*) c FROM (SELECT a, max(b) m FROM t GROUP BY a) GROUP BY m ORDER BY m"},
            {0, "SELECT a, sum(s) z FROM (SELECT a, b, sum(v) s FROM t GROUP BY a, b) GROUP BY a ORDER BY a"},
            {0, "SELECT sum(s) z, count(*) c FROM (SELECT a, sum(v) s FROM t GROUP BY a)"},
            // a value computed from a key is not the key
            {0, "SELECT x, count(*) c FROM (SELECT a % 10 x, s FROM (SELECT a, sum(v) s FROM t GROUP BY a)) GROUP BY x ORDER BY x"},
            {0, "SELECT x, count(*) c FROM (SELECT a::LONG x, s FROM (SELECT a, sum(v) s FROM t GROUP BY a)) GROUP BY x ORDER BY x"},
            // the build key of a LEFT join is NULL for rows of many parts
            {0, "SELECT k, sum(s) z FROM (SELECT a, sum(v) s FROM t GROUP BY a) LEFT JOIN r ON a = k GROUP BY k ORDER BY k"},
            // the rows of the other side that nothing matched are in morsels of their own
            {0, "SELECT a, sum(s) z, count(*) c FROM (SELECT a, sum(v) s FROM t GROUP BY a) FULL JOIN r ON a = k GROUP BY a ORDER BY a"},
            {0, "SELECT a, sum(s) z, count(*) c FROM r RIGHT JOIN (SELECT a, sum(v) s FROM t GROUP BY a) ON a = k AND n > 3 GROUP BY a, s ORDER BY a"},
            // DOUBLEs that compare equal may group apart
            {0, "SELECT e, count(*) c FROM (SELECT d, sum(v) s FROM t GROUP BY d) JOIN (SELECT n / 2.0 e FROM r) ON d = e GROUP BY e ORDER BY e"},
            // both branches hold rows of a key
            {0, "SELECT a, sum(s) z FROM (SELECT a, sum(v) s FROM t GROUP BY a UNION ALL SELECT k, count(*) FROM r GROUP BY k) GROUP BY a ORDER BY a"},
    };

    @Test
    public void testGroupsOfManyBatchesInEachPart() throws Exception {
        // too few groups to partition them, so a morsel is a share of them that takes several batches
        final String sql = "SELECT x, m, count(*) c, sum(m) s FROM (SELECT v % 50_000 x, max(v) m FROM t GROUP BY v % 50_000) GROUP BY x, m ORDER BY x";
        final StringSink expected = new StringSink();
        expected.put("x\tm\tc\ts\n");
        for (int x = 0; x < 50_000; x++) {
            final long m = x == 0 ? 50_000L : (x <= 10_000 ? x + 50_000L : x);
            expected.put(x).put('\t').put(m).put("\t1\t").put(m).put('\n');
        }
        assertOnWorkers((compiler, context, model) -> {
            assertWholeGroups(1, sql, compiler, context);
            assertRows(sql, expected, compiler, context);
        }, 60_000, 997);
    }

    @Test
    public void testGroupsOfOnePart() throws Exception {
        // one driver merges the few groups of all drivers
        assertOnWorkers(RowPartitioningTest::assertQueries, 20_000, 997);
    }

    @Test
    public void testGroupsOfSeveralParts() throws Exception {
        // the drivers partition groups by a hash of the key once they have 65_536 of them together
        assertOnWorkers(RowPartitioningTest::assertQueries, 150_000, 99_991);
    }

    @Test
    public void testNoRows() throws Exception {
        // a join may build the side without rows, whose parts are then not those of its output
        assertOnWorkers((compiler, context, model) -> {
            for (int i = 0; i < QUERIES.length; i++) {
                assertRows((String) QUERIES[i][1], model.expected(i), compiler, context);
            }
        }, 0, 997);
    }

    /**
     * Runs {@code queries} on 4 workers over a table of {@code rows} rows with {@code keys} values of its key {@code a}.
     */
    private static void assertOnWorkers(Queries queries, int rows, int keys) throws Exception {
        assertMemoryLeak(() -> {
            final TestWorkerPool pool = new TestWorkerPool("row-partitioning", 4, Metrics.DISABLED, WorkerPoolMode.FIBER_HOST);
            TestUtils.execute(pool, (engine, compiler, context) -> {
                // the drivers of a few rows show what those of many do
                engine.getBatchTestHooks().setSmallDataShared(true);
                engine.execute("CREATE TABLE t AS (SELECT CASE WHEN x % 11 = 0 THEN NULL ELSE (x % " + keys + ")::INT END a, (x % 7)::INT b, x v,"
                        + " CASE WHEN x % 13 = 0 THEN NULL ELSE (x % 5)::SYMBOL END s, CASE WHEN x % 17 = 0 THEN NULL ELSE (x % 401)::VARCHAR END w,"
                        + " CASE WHEN x % 19 = 0 THEN NULL ELSE (x % 301) / 2.0 END d, to_uuid(x % 101, 1) u"
                        + " FROM long_sequence(" + rows + "))", context);
                engine.execute("CREATE TABLE r AS (SELECT CASE WHEN x % 23 = 0 THEN NULL ELSE (x % 1_500)::INT END k, x % 9 n,"
                        + " (x % 6)::VARCHAR w FROM long_sequence(3_000))", context);
                queries.run(compiler, context, new ReferenceModel(rows, keys));
            }, configuration, LOG);
        });
    }

    private static void assertQueries(SqlCompiler compiler, SqlExecutionContext context, ReferenceModel model) throws Exception {
        for (int i = 0; i < QUERIES.length; i++) {
            final String sql = (String) QUERIES[i][1];
            assertWholeGroups((int) QUERIES[i][0], sql, compiler, context);
            assertRows(sql, model.expected(i), compiler, context);
        }
    }

    /**
     * Checks that two executions of one plan of {@code sql} return {@code expected}.
     */
    private static void assertRows(String sql, CharSequence expected, SqlCompiler compiler, SqlExecutionContext context) throws Exception {
        final QueryEngine previousEngine = context.getQueryEngine();
        context.setQueryEngine(QueryEngine.BATCH);
        final StringSink rows = new StringSink();
        try (RecordCursorFactory factory = compiler.compile(sql, context).getRecordCursorFactory()) {
            for (int i = 0; i < 2; i++) {
                try (RecordCursor cursor = factory.getCursor(context)) {
                    CursorPrinter.println(cursor, factory.getMetadata(), rows);
                    TestUtils.assertEquals(sql, expected, rows);
                }
            }
        } finally {
            context.setQueryEngine(previousEngine);
        }
    }

    /**
     * Checks that {@code count} GROUP BYs of {@code sql} aggregate whole groups in a part of their input.
     */
    private static void assertWholeGroups(int count, String sql, SqlCompiler compiler, SqlExecutionContext context) throws Exception {
        final StringSink sink = new StringSink();
        final QueryEngine previousEngine = context.getQueryEngine();
        context.setQueryEngine(QueryEngine.BATCH);
        try {
            TestUtils.printSql(compiler, context, "EXPLAIN " + sql, sink);
        } finally {
            context.setQueryEngine(previousEngine);
        }
        final String plan = sink.toString();
        Assert.assertEquals(sql + '\n' + plan, count, plan.lines().filter(line -> line.endsWith(WHOLE_GROUPS_NOTE)).count());
    }

    @FunctionalInterface
    private interface Queries {
        void run(SqlCompiler compiler, SqlExecutionContext context, ReferenceModel model) throws Exception;
    }

    /**
     * Independent plain-Java model computing the exact output of every query in {@link #QUERIES}
     * directly from the deterministic generators of {@code t} and {@code r}.
     */
    private static final class ReferenceModel {
        private final TreeMap<Integer, long[]> byA = new TreeMap<>();
        private final TreeMap<Long, long[]> byAB = new TreeMap<>();
        private final TreeMap<Long, Long> sumVByABMod2 = new TreeMap<>();
        private final TreeMap<Integer, Long> maxVByAWhereB2 = new TreeMap<>();
        private final boolean[] hasS = new boolean[6];
        private final long[] maxVByS = new long[6];
        private final TreeMap<String, Long> maxVByW = new TreeMap<>(Comparator.nullsFirst(Comparator.naturalOrder()));
        private final TreeMap<Double, Long> maxVByD = new TreeMap<>((a, b) -> {
            final boolean na = Double.isNaN(a);
            final boolean nb = Double.isNaN(b);
            if (na && nb) {
                return 0;
            }
            if (na) {
                return -1;
            }
            if (nb) {
                return 1;
            }
            return Double.compare(a, b);
        });
        private final boolean[] hasU = new boolean[101];
        private final long[] maxVByU = new long[101];
        private final int[] cntRByK = new int[1_500];
        private final int[][] cntRByKN = new int[1_500][9];
        private final int[] cntRByKNGt3 = new int[1_500];
        private final int[] cntRByW = new int[6];
        private final int[] cntRByN = new int[9];
        private final int[] cntRNullByN = new int[9];
        private final int cntRNullK;
        private final int cntRNullNGt3;
        private final int rows;
        private final long totalSumV;

        private ReferenceModel(int rows, int keys) {
            this.rows = rows;
            long sumAll = 0;
            for (int x = 1; x <= rows; x++) {
                final int a = (x % 11 == 0) ? Numbers.INT_NULL : (x % keys);
                final int b = x % 7;
                final long v = x;
                sumAll += v;

                final long[] aggA = byA.get(a);
                if (aggA == null) {
                    byA.put(a, new long[]{b, v, 1L});
                } else {
                    if (b > aggA[0]) {
                        aggA[0] = b;
                    }
                    aggA[1] += v;
                    aggA[2]++;
                }

                final long abKey = (((long) a) << 32) | (b & 0xFFFFFFFFL);
                final long[] aggAB = byAB.get(abKey);
                if (aggAB == null) {
                    byAB.put(abKey, new long[]{v, v, 1L});
                } else {
                    if (v > aggAB[0]) {
                        aggAB[0] = v;
                    }
                    aggAB[1] += v;
                    aggAB[2]++;
                }

                if (b == 2) {
                    maxVByAWhereB2.put(a, v);
                }

                final long amKey = (((long) a) << 32) | (b & 1L);
                sumVByABMod2.merge(amKey, v, Long::sum);

                final int sIdx = (x % 13 == 0) ? 0 : (x % 5) + 1;
                hasS[sIdx] = true;
                maxVByS[sIdx] = v;

                final String w = (x % 17 == 0) ? null : Integer.toString(x % 401);
                maxVByW.put(w, v);

                final double d = (x % 19 == 0) ? Double.NaN : (x % 301) / 2.0;
                maxVByD.put(d, v);

                final int uLo = x % 101;
                hasU[uLo] = true;
                maxVByU[uLo] = v;
            }
            this.totalSumV = sumAll;

            int nullK = 0;
            int nullNGt3 = 0;
            for (int x = 1; x <= 3_000; x++) {
                final int n = x % 9;
                cntRByW[x % 6]++;
                cntRByN[n]++;
                if (x % 23 == 0) {
                    nullK++;
                    cntRNullByN[n]++;
                    if (n > 3) {
                        nullNGt3++;
                    }
                } else {
                    final int k = x % 1_500;
                    cntRByK[k]++;
                    cntRByKN[k][n]++;
                    if (n > 3) {
                        cntRByKNGt3[k]++;
                    }
                }
            }
            this.cntRNullK = nullK;
            this.cntRNullNGt3 = nullNGt3;
        }

        private int countR(int a) {
            if (a == Numbers.INT_NULL) {
                return cntRNullK;
            }
            return a >= 0 && a < 1_500 ? cntRByK[a] : 0;
        }

        private int[] countRByN(int a) {
            if (a == Numbers.INT_NULL) {
                return cntRNullByN;
            }
            return a >= 0 && a < 1_500 ? cntRByKN[a] : null;
        }

        private int countRNGt3(int a) {
            if (a == Numbers.INT_NULL) {
                return cntRNullNGt3;
            }
            return a >= 0 && a < 1_500 ? cntRByKNGt3[a] : 0;
        }

        private StringSink expected(int q) {
            final StringSink sink = new StringSink();
            switch (q) {
                case 0 -> {
                    sink.put("a\tm\tc\n");
                    for (Map.Entry<Integer, long[]> e : byA.entrySet()) {
                        sink.put(e.getKey().intValue()).put('\t').put(e.getValue()[0]).put("\t1\n");
                    }
                }
                case 1 -> {
                    sink.put("m\ta\tz\tv\n");
                    final List<long[]> list = new ArrayList<>(byAB.size());
                    for (Map.Entry<Long, long[]> e : byAB.entrySet()) {
                        final int a = (int) (e.getKey() >> 32);
                        list.add(new long[]{a, e.getValue()[0], e.getValue()[1]});
                    }
                    list.sort((x, y) -> {
                        int cmp = Integer.compare((int) x[0], (int) y[0]);
                        if (cmp != 0) {
                            return cmp;
                        }
                        cmp = Long.compare(x[1], y[1]);
                        return cmp != 0 ? cmp : Long.compare(x[2], y[2]);
                    });
                    for (long[] row : list) {
                        sink.put(row[1]).put('\t').put((int) row[0]).put('\t').put(row[2]).put('\t').put((double) row[2]).put('\n');
                    }
                }
                case 2 -> {
                    sink.put("a\tm\tc\tg\n");
                    for (Map.Entry<Integer, Long> e : maxVByAWhereB2.entrySet()) {
                        sink.put(e.getKey().intValue()).put('\t').put(e.getValue() % 3).put("\t1\t2\n");
                    }
                }
                case 3 -> {
                    sink.put("a\tm\tn\tc\n");
                    for (Map.Entry<Long, Long> e : sumVByABMod2.entrySet()) {
                        final int a = (int) (e.getKey() >> 32);
                        final int m = (int) (e.getKey() & 1L);
                        sink.put(a).put('\t').put(m).put('\t').put(e.getValue().longValue()).put("\t1\n");
                    }
                }
                case 4 -> {
                    sink.put("x\ty\tz\n");
                    for (Map.Entry<Long, long[]> e : byAB.entrySet()) {
                        final long cnt = e.getValue()[2];
                        if (cnt > 1) {
                            final int a = (int) (e.getKey() >> 32);
                            final int b = (int) (long) e.getKey();
                            final int xVal = a == Numbers.INT_NULL ? Numbers.INT_NULL : a + 1;
                            sink.put(xVal).put('\t').put(b).put('\t').put(cnt).put('\n');
                        }
                    }
                }
                case 5 -> {
                    sink.put("s\tm\tc\n");
                    for (int i = 0; i < 6; i++) {
                        if (hasS[i]) {
                            if (i > 0) {
                                sink.put(i - 1);
                            }
                            sink.put('\t').put(maxVByS[i]).put("\t1\n");
                        }
                    }
                }
                case 6 -> {
                    sink.put("w\tm\tc\n");
                    for (Map.Entry<String, Long> e : maxVByW.entrySet()) {
                        if (e.getKey() != null) {
                            sink.put(e.getKey());
                        }
                        sink.put('\t').put(e.getValue().longValue()).put("\t1\n");
                    }
                }
                case 7 -> {
                    sink.put("d\tm\tc\n");
                    for (Map.Entry<Double, Long> e : maxVByD.entrySet()) {
                        final double d = e.getKey();
                        if (Numbers.isFinite(d)) {
                            sink.put(d);
                        } else {
                            sink.put("null");
                        }
                        sink.put('\t').put(e.getValue().longValue()).put("\t1\n");
                    }
                }
                case 8 -> {
                    sink.put("u\tm\tc\n");
                    final List<long[]> list = new ArrayList<>();
                    for (int u = 0; u < 101; u++) {
                        if (hasU[u]) {
                            list.add(new long[]{u, maxVByU[u]});
                        }
                    }
                    list.sort(Comparator.comparingLong(row -> row[1]));
                    for (long[] row : list) {
                        new Uuid(row[0], 1).toSink(sink);
                        sink.put('\t').put(row[1]).put("\t1\n");
                    }
                }
                case 9, 10 -> {
                    sink.put(q == 9 ? "a\tn\tz\n" : "k\tn\tz\n");
                    for (Map.Entry<Integer, long[]> e : byA.entrySet()) {
                        final int a = e.getKey();
                        final int[] byN = countRByN(a);
                        if (byN != null) {
                            final long sumV = e.getValue()[1];
                            for (int n = 0; n < 9; n++) {
                                if (byN[n] > 0) {
                                    sink.put(a).put('\t').put(n).put('\t').put(sumV * byN[n]).put('\n');
                                }
                            }
                        }
                    }
                }
                case 11 -> {
                    sink.put("rw\tc\n");
                    for (int sv = 0; sv < 5; sv++) {
                        if (hasS[sv + 1]) {
                            sink.put(sv).put('\t').put(cntRByW[sv]).put('\n');
                        }
                    }
                }
                case 12 -> {
                    sink.put("a\tn\tz\n");
                    for (Map.Entry<Integer, long[]> e : byA.entrySet()) {
                        final int a = e.getKey();
                        final long sumV = e.getValue()[1];
                        final int[] byN = countRByN(a);
                        if (byN == null || countR(a) == 0) {
                            sink.put(a).put("\tnull\t").put(sumV).put('\n');
                        } else {
                            for (int n = 0; n < 9; n++) {
                                if (byN[n] > 0) {
                                    sink.put(a).put('\t').put(n).put('\t').put(sumV * byN[n]).put('\n');
                                }
                            }
                        }
                    }
                }
                case 13 -> {
                    sink.put("a\tm\tc\n");
                    for (Map.Entry<Integer, long[]> e : byA.entrySet()) {
                        final int a = e.getKey();
                        if (countR(a) > 0) {
                            sink.put(a).put('\t').put(e.getValue()[0]).put("\t1\n");
                        }
                    }
                }
                case 14 -> {
                    sink.put("a\tm\tc\n");
                    for (Map.Entry<Integer, long[]> e : byA.entrySet()) {
                        final int a = e.getKey();
                        if (countR(a) == 0) {
                            sink.put(a).put('\t').put(e.getValue()[0]).put("\t1\n");
                        }
                    }
                }
                case 15 -> {
                    sink.put("n\ty\n");
                    final long[] yByN = new long[9];
                    final boolean[] hasN = new boolean[9];
                    for (Map.Entry<Integer, long[]> e : byA.entrySet()) {
                        final int[] byN = countRByN(e.getKey());
                        if (byN != null) {
                            final long sumV = e.getValue()[1];
                            for (int n = 0; n < 9; n++) {
                                if (byN[n] > 0) {
                                    yByN[n] += sumV * byN[n];
                                    hasN[n] = true;
                                }
                            }
                        }
                    }
                    for (int n = 0; n < 9; n++) {
                        if (hasN[n]) {
                            sink.put(n).put('\t').put(yByN[n]).put('\n');
                        }
                    }
                }
                case 16 -> {
                    sink.put("m\tc\n");
                    final long[] cntByM = new long[7];
                    for (long[] agg : byA.values()) {
                        cntByM[(int) agg[0]]++;
                    }
                    for (int m = 0; m < 7; m++) {
                        if (cntByM[m] > 0) {
                            sink.put(m).put('\t').put(cntByM[m]).put('\n');
                        }
                    }
                }
                case 17 -> {
                    sink.put("a\tz\n");
                    for (Map.Entry<Integer, long[]> e : byA.entrySet()) {
                        sink.put(e.getKey().intValue()).put('\t').put(e.getValue()[1]).put('\n');
                    }
                }
                case 18 -> {
                    sink.put("z\tc\n");
                    if (rows == 0) {
                        sink.put("null\t0\n");
                    } else {
                        sink.put(totalSumV).put('\t').put(byA.size()).put('\n');
                    }
                }
                case 19 -> {
                    sink.put("x\tc\n");
                    long nullCnt = 0;
                    final long[] cntByMod = new long[10];
                    for (Integer aObj : byA.keySet()) {
                        final int a = aObj;
                        if (a == Numbers.INT_NULL) {
                            nullCnt++;
                        } else {
                            cntByMod[a % 10]++;
                        }
                    }
                    if (nullCnt > 0) {
                        sink.put("null\t").put(nullCnt).put('\n');
                    }
                    for (int m = 0; m < 10; m++) {
                        if (cntByMod[m] > 0) {
                            sink.put(m).put('\t').put(cntByMod[m]).put('\n');
                        }
                    }
                }
                case 20 -> {
                    sink.put("x\tc\n");
                    for (Integer aObj : byA.keySet()) {
                        sink.put(aObj.intValue()).put("\t1\n");
                    }
                }
                case 21 -> {
                    sink.put("k\tz\n");
                    long nullSum = 0;
                    boolean hasNull = false;
                    for (Map.Entry<Integer, long[]> e : byA.entrySet()) {
                        final int a = e.getKey();
                        final int matches = countR(a);
                        if (a == Numbers.INT_NULL) {
                            nullSum += e.getValue()[1] * (matches > 0 ? matches : 1L);
                            hasNull = true;
                        } else if (matches == 0) {
                            nullSum += e.getValue()[1];
                            hasNull = true;
                        }
                    }
                    if (hasNull) {
                        sink.put("null\t").put(nullSum).put('\n');
                    }
                    for (Map.Entry<Integer, long[]> e : byA.entrySet()) {
                        final int a = e.getKey();
                        if (a != Numbers.INT_NULL) {
                            final int matches = countR(a);
                            if (matches > 0) {
                                sink.put(a).put('\t').put(e.getValue()[1] * matches).put('\n');
                            }
                        }
                    }
                }
                case 22 -> {
                    sink.put("a\tz\tc\n");
                    long unmatchedRight = 0;
                    for (int k = 0; k < 1_500; k++) {
                        if (cntRByK[k] > 0 && !byA.containsKey(k)) {
                            unmatchedRight += cntRByK[k];
                        }
                    }
                    final long[] nullA = byA.get(Numbers.INT_NULL);
                    if (nullA != null) {
                        final long matchedNullCnt = cntRNullK > 0 ? cntRNullK : 1L;
                        sink.put("null\t").put(nullA[1] * matchedNullCnt).put('\t').put(matchedNullCnt + unmatchedRight).put('\n');
                    } else if (cntRNullK + unmatchedRight > 0) {
                        sink.put("null\tnull\t").put(cntRNullK + unmatchedRight).put('\n');
                    }
                    for (Map.Entry<Integer, long[]> e : byA.entrySet()) {
                        final int a = e.getKey();
                        if (a == Numbers.INT_NULL) {
                            continue;
                        }
                        final int matches = countR(a);
                        final long cnt = matches > 0 ? matches : 1L;
                        sink.put(a).put('\t').put(e.getValue()[1] * cnt).put('\t').put(cnt).put('\n');
                    }
                }
                case 23 -> {
                    sink.put("a\tz\tc\n");
                    for (Map.Entry<Integer, long[]> e : byA.entrySet()) {
                        final int a = e.getKey();
                        final int matches = countRNGt3(a);
                        final long cnt = matches > 0 ? matches : 1L;
                        sink.put(a).put('\t').put(e.getValue()[1] * cnt).put('\t').put(cnt).put('\n');
                    }
                }
                case 24 -> {
                    sink.put("e\tc\n");
                    for (int n = 0; n < 9; n++) {
                        final double e = n / 2.0;
                        if (maxVByD.containsKey(e)) {
                            sink.put(e).put('\t').put(cntRByN[n]).put('\n');
                        }
                    }
                }
                case 25 -> {
                    sink.put("a\tz\n");
                    final TreeMap<Integer, Long> unionSum = new TreeMap<>();
                    for (Map.Entry<Integer, long[]> e : byA.entrySet()) {
                        unionSum.merge(e.getKey(), e.getValue()[1], Long::sum);
                    }
                    if (cntRNullK > 0) {
                        unionSum.merge(Numbers.INT_NULL, (long) cntRNullK, Long::sum);
                    }
                    for (int k = 0; k < 1_500; k++) {
                        if (cntRByK[k] > 0) {
                            unionSum.merge(k, (long) cntRByK[k], Long::sum);
                        }
                    }
                    for (Map.Entry<Integer, Long> e : unionSum.entrySet()) {
                        sink.put(e.getKey().intValue()).put('\t').put(e.getValue().longValue()).put('\n');
                    }
                }
                default -> throw new IllegalArgumentException("unknown query index: " + q);
            }
            return sink;
        }
    }
}
