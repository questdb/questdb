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
import io.questdb.cairo.CairoEngine;
import io.questdb.cairo.CairoException;
import io.questdb.griffin.QueryEngine;
import io.questdb.griffin.SqlCompiler;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.mp.WorkerPoolMode;
import io.questdb.std.Numbers;
import io.questdb.std.str.StringSink;
import io.questdb.test.AbstractCairoTest;
import io.questdb.test.mp.TestWorkerPool;
import io.questdb.test.tools.TestUtils;
import org.junit.Assert;
import org.junit.Test;

import java.util.Arrays;

/**
 * The joins by time over inputs in any order: a table, its rows in descending order, and the same rows shuffled or in two
 * runs, whose time a TIMESTAMP clause names. Each matches the independently computed join results, and sorts an input
 * only where it reads it as time goes on.
 */
public class TimeJoinOrderTest extends AbstractCairoTest {
    // each join of the inputs $m and $s, whose rows the first columns tell apart, and the columns to sort these by
    private static final String[][] JOINS = {
            {"SELECT m.id, s.id sid FROM $m m ASOF JOIN $s s", "id"},
            {"SELECT m.id, s.id sid FROM $m m ASOF JOIN $s s ON (k)", "id"},
            {"SELECT m.id, s.id sid FROM $m m ASOF JOIN $s s ON (k) TOLERANCE 20s", "id"},
            {"SELECT m.id, s.id sid FROM $m m LT JOIN $s s ON (g)", "id"},
            {"SELECT m.id, s.id sid, r.id rid FROM $m m ASOF JOIN $s s ON (k) LT JOIN $s r", "id"},
            {"SELECT m.id, s.id sid FROM $m m SPLICE JOIN $s s", "id, sid"},
            {"SELECT m.id, s.id sid FROM $m m SPLICE JOIN $s s ON (g)", "id, sid"},
            {"SELECT m.id, h.offset, s.id sid FROM $m m HORIZON JOIN $s s ON (g) LIST (-30s, 0s, 10s) AS h", "id, offset"},
            {"SELECT h.offset, count() c, sum(s.id) FROM $m m HORIZON JOIN $s s RANGE FROM -5s TO 5s STEP 1s AS h", "offset"},
            {"SELECT m.id, count(s.id) c, sum(s.id) t FROM $m m WINDOW JOIN $s s ON (g) RANGE BETWEEN 30 SECONDS PRECEDING AND 2 SECONDS FOLLOWING EXCLUDE PREVAILING", "id"},
            {"SELECT m.id, max(s.id) t, first(s.id) f FROM $m m WINDOW JOIN $s s RANGE BETWEEN 10 SECONDS PRECEDING AND 10 SECONDS PRECEDING INCLUDE PREVAILING", "id"},
    };
    private static final String[] SOURCES = {
            "$t",
            "(SELECT * FROM $t ORDER BY ts DESC)",
            "((SELECT * FROM $t_shuffled) TIMESTAMP(ts))",
            "((SELECT * FROM $t WHERE id % 3 > 0 UNION ALL SELECT * FROM $t WHERE id % 3 = 0) TIMESTAMP(ts))"
    };

    @Test
    public void testCollectsNoRowAfterTheLastMatchOnFourWorkers() throws Exception {
        testCollectsNoRowAfterTheLastMatch(4);
    }

    @Test
    public void testCollectsNoRowAfterTheLastMatchOnOneWorker() throws Exception {
        testCollectsNoRowAfterTheLastMatch(1);
    }

    @Test
    public void testCollectsNoRowAfterTheLastMatchUnderLimitedMemoryOnFourWorkers() throws Exception {
        testCollectsNoRowAfterTheLastMatchUnderLimitedMemory(4);
    }

    @Test
    public void testCollectsNoRowAfterTheLastMatchUnderLimitedMemoryOnOneWorker() throws Exception {
        testCollectsNoRowAfterTheLastMatchUnderLimitedMemory(1);
    }

    @Test
    public void testMissingTimestamp() throws Exception {
        runOnWorkers(4, (compiler, context) -> {
            for (String join : new String[]{"ASOF JOIN", "LT JOIN", "SPLICE JOIN"}) {
                assertFails(compiler, context, "SELECT * FROM m_shuffled m " + join + " s", 27, "left side");
                assertFails(compiler, context, "SELECT * FROM m " + join + " s_shuffled s", 16, "right side");
            }
        });
    }

    @Test
    public void testMergesRowsThatOneDriverPutsOut() throws Exception {
        runOnWorkers(4, (compiler, context) -> {
            final String[] joins = {"ASOF JOIN $s s", "ASOF JOIN $s s ON (k) TOLERANCE 20s", "LT JOIN $s s ON (g)"};
            final String[] lefts = {
                    "(m LIMIT 3)",
                    "(m LIMIT 100, 2_500)",
                    "(m WHERE id < 0 LIMIT 5)",
                    // drivers compute the last column
                    "(SELECT *, upper(rpad(g || k, 20, 'x')) FROM (m LIMIT 2_500))"
            };
            final int[][] leftRanges = {{1, 3}, {101, 2_500}, {1, 0}, {1, 2_500}};
            for (int j = 0; j < joins.length; j++) {
                final String join = joins[j];
                for (int l = 0; l < lefts.length; l++) {
                    final String left = lefts[l];
                    final String sql = "SELECT m.id, s.id sid FROM " + left + " m " + join;
                    final String expected = expectedMergedDriverRows(j, leftRanges[l][0], leftRanges[l][1]);
                    // a deterministic non-fallible computed projection over a table scan uses Frame Lookup
                    final String projected = sql.replace("$s", "(SELECT ts, k, g, id + 0 id FROM s)");
                    TestUtils.assertEquals(projected, expected, batchRows(compiler, context, projected, "id"));
                    assertPlan(compiler, context, projected, " Join Frame Lookup", "Ordered Build");
                    // a single-stream ordered LIMIT right sweeps for brief left LIMITs and plans Ordered Build
                    // (switching adaptively at open time) for non-brief lefts
                    final boolean isBriefLeft = left.equals("(m LIMIT 3)") || left.equals("(m WHERE id < 0 LIMIT 5)");
                    final String limitRight = sql.replace("$s", "(SELECT * FROM s LIMIT 6_000)");
                    TestUtils.assertEquals(limitRight, expected, batchRows(compiler, context, limitRight, "id"));
                    if (isBriefLeft) {
                        assertPlan(compiler, context, limitRight, " Join Sweep", "Ordered Build");
                    } else {
                        assertPlan(compiler, context, limitRight, "Ordered Build", " Join Sweep");
                    }
                    // a parallel in-order non-table right sweeps for brief left LIMITs and builds in parallel for non-brief lefts
                    final String nonTable = sql.replace("$s", "((SELECT * FROM s WHERE id % 2 = 0 UNION ALL SELECT * FROM s WHERE id % 2 = 1 ORDER BY ts) TIMESTAMP(ts))");
                    TestUtils.assertEquals(nonTable, expected, batchRows(compiler, context, nonTable, "id"));
                    if (isBriefLeft) {
                        assertPlan(compiler, context, nonTable, " Join Sweep", "Ordered Build");
                    } else {
                        assertPlan(compiler, context, nonTable, "Ordered Build", " Join Sweep");
                    }
                    // it needs both sides in time order, and a table is searched
                    final String sorted = sql.replace("$s", "((SELECT * FROM s_shuffled) TIMESTAMP(ts))");
                    TestUtils.assertEquals(sorted, expected, batchRows(compiler, context, sorted, "id"));
                    assertPlan(compiler, context, sorted, "Ordered Build", " Join Sweep");
                    assertPlan(compiler, context, sql.replace("$s", "s"), " Join Frame Lookup", " Join Sweep");
                }
            }
            // a step after one that the drivers of a scan run is theirs, too: computed table projection uses Frame Lookup,
            // while non-brief LIMIT and parallel non-table rights plan Ordered Build
            assertPlan(compiler, context, "SELECT m.id, s.id sid, r.id rid FROM m ASOF JOIN s ASOF JOIN (SELECT ts, id + 0 id FROM s) r", " Join Frame Lookup", "Ordered Build");
            assertPlan(compiler, context, "SELECT m.id, s.id sid, r.id rid FROM m ASOF JOIN s ASOF JOIN (SELECT * FROM s LIMIT 6_000) r", "Ordered Build", " Join Sweep");
            assertPlan(compiler, context, "SELECT m.id, s.id sid, r.id rid FROM m ASOF JOIN s ASOF JOIN ((SELECT * FROM s WHERE id % 2 = 0 UNION ALL SELECT * FROM s WHERE id % 2 = 1 ORDER BY ts) TIMESTAMP(ts)) r", "Ordered Build", " Join Sweep");
        });
    }

    @Test
    public void testOneDriver() throws Exception {
        testInputsInAnyOrder(1);
    }

    @Test
    public void testReadsTheRowsOfDriversInOrder() throws Exception {
        runOnWorkers(4, (compiler, context) -> {
            final String[] chains = {
                    "m ASOF JOIN s SPLICE JOIN s q",
                    "m ASOF JOIN (SELECT ts, k, id + 0 id FROM s) s ON (k) SPLICE JOIN s q ON (k)",
                    "m JOIN (SELECT k, max(id) id FROM s) s ON (k) SPLICE JOIN s q"
            };
            for (int i = 0; i < chains.length; i++) {
                // nothing above the joins reads an order
                final String sql = "SELECT count() c, sum(m.id * s.id) a, sum(m.id * q.id) b FROM " + chains[i];
                TestUtils.assertEquals(chains[i], expectedDriverOrderSummary(i), batchRows(compiler, context, sql, "c"));
            }
        });
    }

    @Test
    public void testSortsOnlyWhatIsReadInTimeOrder() throws Exception {
        runOnWorkers(4, (compiler, context) -> {
            for (String[] join : JOINS) {
                final boolean isSplice = join[0].contains("SPLICE");
                final boolean isHorizon = join[0].contains("HORIZON");
                final boolean isWindow = join[0].contains("WINDOW");
                final boolean isAggregated = join[0].startsWith("SELECT h.offset");
                for (int m = 0; m < SOURCES.length; m++) {
                    for (int s = 0; s < SOURCES.length; s++) {
                        final String sql = join(join[0], m, s);
                        final StringSink plan = new StringSink();
                        context.setQueryEngine(QueryEngine.BATCH);
                        TestUtils.printSql(compiler, context, "EXPLAIN " + sql, plan);
                        final int slaves = join[0].split("\\$s").length - 1;
                        // a join looks its left rows up in a table as time goes on, and in a build of any other rows in any
                        // order; both sides of a SPLICE advance together. The scan of a table delivers either order.
                        // Under an aggregate nobody sees the sort of a slave, which then is the table as well.
                        final boolean isLeftOrdered = isSplice || s == 0 && !isWindow || s == 1 && isAggregated;
                        final int left = m > 1 && isLeftOrdered ? 1 : 0;
                        // the sort that a query asks for under a build stays, unless an aggregate makes the order of the
                        // rows irrelevant, or the scan under a HORIZON or WINDOW JOIN delivers it
                        final int right = s > 1 && isSplice || s == 1 && !isSplice && !isHorizon && !isWindow && !isAggregated ? slaves : 0;
                        // the branches of a UNION ALL that are in time order merge instead of a sort
                        final int sorts = countOf(plan.toString(), "Sort ") - countOf(plan.toString(), "Partial Sort ") + countOf(plan.toString(), "Merge Union All");
                        Assert.assertEquals(sql + '\n' + plan, left + right, sorts);
                    }
                }
            }
        });
    }

    @Test
    public void testWorkers() throws Exception {
        testInputsInAnyOrder(4);
    }

    private static void assertFails(SqlCompiler compiler, SqlExecutionContext context, String sql, int position, String side) {
        for (QueryEngine engine : new QueryEngine[]{QueryEngine.LEGACY, QueryEngine.BATCH}) {
            context.setQueryEngine(engine);
            try {
                compiler.compile(sql, context).getRecordCursorFactory().close();
                Assert.fail(sql);
            } catch (SqlException e) {
                Assert.assertEquals(sql, position, e.getPosition());
                TestUtils.assertEquals(sql, side + " of time series join has no timestamp"
                        + (engine == QueryEngine.BATCH ? ", name one with TIMESTAMP(column)" : ""), e.getFlyweightMessage());
            }
        }
    }

    private static void assertPlan(SqlCompiler compiler, SqlExecutionContext context, String sql, String part, String missing) throws SqlException {
        context.setQueryEngine(QueryEngine.BATCH);
        final StringSink plan = new StringSink();
        TestUtils.printSql(compiler, context, "EXPLAIN " + sql, plan);
        TestUtils.assertContains(plan, part);
        TestUtils.assertNotContains(plan, missing);
    }

    private static int countOf(String text, String part) {
        int count = 0;
        for (int i = text.indexOf(part); i >= 0; i = text.indexOf(part, i + 1)) {
            count++;
        }
        return count;
    }

    private static String join(String join, int master, int slave) {
        return join.replace("$m", SOURCES[master].replace("$t", "m")).replace("$s", SOURCES[slave].replace("$t", "s"));
    }

    private static String batchRows(SqlCompiler compiler, SqlExecutionContext context, String sql, String columns) throws SqlException {
        context.setQueryEngine(QueryEngine.BATCH);
        final StringSink sink = new StringSink();
        TestUtils.printSql(compiler, context, "SELECT * FROM (" + sql + ") ORDER BY " + columns, sink);
        return sink.toString();
    }

    private static long asofS(long targetTs, int keyMode, int key, long toleranceMicros) {
        // s has id = 1..6000, ts = id * 2_000_000 + 1_000 (strictly increasing, never equals a multiple of 1_000_000).
        // keyMode: 0 = unkeyed, 1 = k (y % 11 == key), 2 = g (y % 6 == key)
        if (targetTs < 2_001_000L) {
            return Numbers.LONG_NULL;
        }
        final long maxY = Math.min(6_000L, (targetTs - 1_000L) / 2_000_000L);
        final long minTs = toleranceMicros >= 0 ? targetTs - toleranceMicros : Long.MIN_VALUE;
        if (keyMode == 0) {
            final long ts = maxY * 2_000_000L + 1_000L;
            return ts >= minTs ? maxY : Numbers.LONG_NULL;
        }
        final int mod = keyMode == 1 ? 11 : 6;
        final int rem = (int) (maxY % mod);
        long y = maxY - ((rem - key + mod) % mod);
        if (y < 1) {
            return Numbers.LONG_NULL;
        }
        final long ts = y * 2_000_000L + 1_000L;
        return ts >= minTs ? y : Numbers.LONG_NULL;
    }

    private static long collectRIdAtOrBefore(long targetTsUs) {
        if (targetTsUs < 1) {
            return Numbers.LONG_NULL;
        }
        if (targetTsUs < 4_096) {
            return targetTsUs;
        }
        if (targetTsUs == 4_096) {
            return 4_100;
        }
        return Math.min(14_100L, targetTsUs + 4);
    }

    private static String expectedCollectNoRowAfterLastMatch(int joinIdx, int[] leftIds, boolean isLeftNs) {
        final long offScale = isLeftNs ? 1_000L : 1L;
        final StringSink sink = new StringSink();
        switch (joinIdx) {
            case 0 -> {
                sink.put("id\trid\n");
                for (int id : leftIds) {
                    sink.put(id).put('\t').put(collectRIdAtOrBefore(id * 1_024L)).put('\n');
                }
            }
            case 1 -> {
                sink.put("id\trid\n");
                for (int id : leftIds) {
                    sink.put(id).put('\t').put(collectRIdAtOrBefore(id * 1_024L - 1)).put('\n');
                }
            }
            case 2 -> {
                sink.put("id\trid\tqid\n");
                for (int id : leftIds) {
                    final long ts = id * 1_024L;
                    sink.put(id).put('\t').put(collectRIdAtOrBefore(ts)).put('\t').put(collectRIdAtOrBefore(ts - 1)).put('\n');
                }
            }
            case 3, 4 -> {
                final long[] offsets = joinIdx == 3 ? new long[]{-1_024, -1, 0, 5, 3_000} : new long[]{-1_024, -512};
                sink.put("id\toffset\trid\n");
                for (int id : leftIds) {
                    final long ts = id * 1_024L;
                    // For these offsets, rid is strictly increasing across offsets, matching ORDER BY id, rid.
                    for (long off : offsets) {
                        sink.put(id).put('\t').put(off * offScale).put('\t').put(collectRIdAtOrBefore(ts + off)).put('\n');
                    }
                }
            }
            case 5, 6, 7 -> {
                sink.put("id\trid\tc\n");
                for (int id : leftIds) {
                    final long ts = id * 1_024L;
                    final long lo;
                    final long hi;
                    if (joinIdx == 5) {
                        lo = ts - 3;
                        hi = ts;
                    } else if (joinIdx == 6) {
                        lo = ts;
                        hi = ts + 3_000;
                    } else {
                        lo = ts - 9;
                        hi = ts - 7;
                    }
                    long maxId = Numbers.LONG_NULL;
                    long count = 0;
                    // r has 14,100 rows: id 1..4096 -> ts = id; id 4097..4100 -> ts = 4096; id 4101..14100 -> ts = id - 4.
                    for (int rId = 1; rId <= 14_100; rId++) {
                        final long rTs = rId <= 4_096 ? rId : (rId <= 4_100 ? 4_096 : rId - 4);
                        if (rTs >= lo && rTs <= hi) {
                            maxId = rId;
                            count++;
                        }
                    }
                    sink.put(id).put('\t').put(maxId).put('\t').put(count).put('\n');
                }
            }
            default -> throw new AssertionError("unexpected join index: " + joinIdx);
        }
        return sink.toString();
    }

    private static String expectedDriverOrderSummary(int chainIdx) {
        final long[] leftSId = new long[4_001];
        if (chainIdx == 0) {
            for (int x = 1; x <= 4_000; x++) {
                leftSId[x] = asofS(x * 3_000_000L, 0, 0, -1);
            }
        } else if (chainIdx == 1) {
            for (int x = 1; x <= 4_000; x++) {
                leftSId[x] = asofS(x * 3_000_000L, 1, x % 7, -1);
            }
        } else {
            final long[] maxSByK = new long[11];
            for (int y = 1; y <= 6_000; y++) {
                maxSByK[y % 11] = y;
            }
            for (int x = 1; x <= 4_000; x++) {
                leftSId[x] = maxSByK[x % 7];
            }
        }
        final boolean keyedK = chainIdx == 1;
        final int buckets = keyedK ? 11 : 1;
        final long[] lastMId = new long[buckets];
        final long[] lastSId = new long[buckets];
        final long[] lastQId = new long[buckets];
        Arrays.fill(lastMId, Numbers.LONG_NULL);
        Arrays.fill(lastSId, Numbers.LONG_NULL);
        Arrays.fill(lastQId, Numbers.LONG_NULL);

        long count = 0;
        long sumA = 0;
        long sumB = 0;
        int m = 1;
        int q = 1;
        while (m <= 4_000 || q <= 6_000) {
            final long mTs = m <= 4_000 ? m * 3_000_000L : Long.MAX_VALUE;
            final long qTs = q <= 6_000 ? q * 2_000_000L + 1_000L : Long.MAX_VALUE;
            final long outM;
            final long outS;
            final long outQ;
            if (mTs < qTs) {
                final int b = keyedK ? m % 7 : 0;
                lastMId[b] = m;
                lastSId[b] = leftSId[m];
                outM = m;
                outS = leftSId[m];
                outQ = lastQId[b];
                m++;
            } else {
                final int b = keyedK ? q % 11 : 0;
                lastQId[b] = q;
                outM = lastMId[b];
                outS = lastSId[b];
                outQ = q;
                q++;
            }
            count++;
            if (outM != Numbers.LONG_NULL && outS != Numbers.LONG_NULL) {
                sumA += outM * outS;
            }
            if (outM != Numbers.LONG_NULL && outQ != Numbers.LONG_NULL) {
                sumB += outM * outQ;
            }
        }
        return "c\ta\tb\n" + count + '\t' + sumA + '\t' + sumB + '\n';
    }

    private static String expectedJoinRows(int joinIdx) {
        final StringSink sink = new StringSink();
        switch (joinIdx) {
            case 0 -> {
                sink.put("id\tsid\n");
                for (int x = 1; x <= 4_000; x++) {
                    sink.put(x).put('\t').put(asofS(x * 3_000_000L, 0, 0, -1)).put('\n');
                }
            }
            case 1 -> {
                sink.put("id\tsid\n");
                for (int x = 1; x <= 4_000; x++) {
                    sink.put(x).put('\t').put(asofS(x * 3_000_000L, 1, x % 7, -1)).put('\n');
                }
            }
            case 2 -> {
                sink.put("id\tsid\n");
                for (int x = 1; x <= 4_000; x++) {
                    sink.put(x).put('\t').put(asofS(x * 3_000_000L, 1, x % 7, 20_000_000L)).put('\n');
                }
            }
            case 3 -> {
                sink.put("id\tsid\n");
                for (int x = 1; x <= 4_000; x++) {
                    sink.put(x).put('\t').put(asofS(x * 3_000_000L, 2, x % 5, -1)).put('\n');
                }
            }
            case 4 -> {
                sink.put("id\tsid\trid\n");
                for (int x = 1; x <= 4_000; x++) {
                    final long ts = x * 3_000_000L;
                    sink.put(x).put('\t').put(asofS(ts, 1, x % 7, -1)).put('\t').put(asofS(ts, 0, 0, -1)).put('\n');
                }
            }
            case 5, 6 -> {
                final boolean keyedG = joinIdx == 6;
                final int buckets = keyedG ? 6 : 1;
                final long[] lastM = new long[buckets];
                final long[] lastS = new long[buckets];
                Arrays.fill(lastM, Numbers.LONG_NULL);
                Arrays.fill(lastS, Numbers.LONG_NULL);
                final long[][] pairs = new long[10_000][2];
                int n = 0;
                int m = 1;
                int s = 1;
                while (m <= 4_000 || s <= 6_000) {
                    final long mTs = m <= 4_000 ? m * 3_000_000L : Long.MAX_VALUE;
                    final long sTs = s <= 6_000 ? s * 2_000_000L + 1_000L : Long.MAX_VALUE;
                    if (mTs < sTs) {
                        final int b = keyedG ? m % 5 : 0;
                        lastM[b] = m;
                        pairs[n][0] = m;
                        pairs[n][1] = lastS[b];
                        n++;
                        m++;
                    } else {
                        final int b = keyedG ? s % 6 : 0;
                        lastS[b] = s;
                        pairs[n][0] = lastM[b];
                        pairs[n][1] = s;
                        n++;
                        s++;
                    }
                }
                Arrays.sort(pairs, 0, n, (a, b) -> {
                    final int cmp = Long.compare(a[0], b[0]);
                    return cmp != 0 ? cmp : Long.compare(a[1], b[1]);
                });
                sink.put("id\tsid\n");
                for (int i = 0; i < n; i++) {
                    sink.put(pairs[i][0]).put('\t').put(pairs[i][1]).put('\n');
                }
            }
            case 7 -> {
                sink.put("id\toffset\tsid\n");
                final long[] offsets = {-30_000_000L, 0L, 10_000_000L};
                for (int x = 1; x <= 4_000; x++) {
                    final long ts = x * 3_000_000L;
                    final int g = x % 5;
                    for (long off : offsets) {
                        sink.put(x).put('\t').put(off).put('\t').put(asofS(ts + off, 2, g, -1)).put('\n');
                    }
                }
            }
            case 8 -> {
                sink.put("offset\tc\tsum\n");
                for (long offSec = -5; offSec <= 5; offSec++) {
                    final long off = offSec * 1_000_000L;
                    long sum = 0;
                    for (int x = 1; x <= 4_000; x++) {
                        final long sid = asofS(x * 3_000_000L + off, 0, 0, -1);
                        if (sid != Numbers.LONG_NULL) {
                            sum += sid;
                        }
                    }
                    sink.put(off).put("\t4000\t").put(sum).put('\n');
                }
            }
            case 9 -> {
                sink.put("id\tc\tt\n");
                for (int x = 1; x <= 4_000; x++) {
                    final long ts = x * 3_000_000L;
                    final long lo = ts - 30_000_000L;
                    final long hi = ts + 2_000_000L;
                    final int g = x % 5;
                    final long yLo = lo <= 2_001_000L ? 1 : (lo - 1_000L + 1_999_999L) / 2_000_000L;
                    final long yHi = hi < 2_001_000L ? 0 : Math.min(6_000L, (hi - 1_000L) / 2_000_000L);
                    long count = 0;
                    long sum = 0;
                    for (long y = yLo; y <= yHi; y++) {
                        if (y % 6 == g) {
                            count++;
                            sum += y;
                        }
                    }
                    sink.put(x).put('\t').put(count).put('\t').put(count > 0 ? sum : Numbers.LONG_NULL).put('\n');
                }
            }
            case 10 -> {
                sink.put("id\tt\tf\n");
                for (int x = 1; x <= 4_000; x++) {
                    final long lo = x * 3_000_000L - 10_000_000L;
                    final long prev = asofS(lo, 0, 0, -1);
                    sink.put(x).put('\t').put(prev).put('\t').put(prev).put('\n');
                }
            }
            default -> throw new AssertionError("unexpected join index: " + joinIdx);
        }
        return sink.toString();
    }

    private static String expectedMergedDriverRows(int joinKind, int fromId, int toId) {
        final StringSink sink = new StringSink();
        sink.put("id\tsid\n");
        for (int x = fromId; x <= toId; x++) {
            final long ts = x * 3_000_000L;
            final long sid = switch (joinKind) {
                case 0 -> asofS(ts, 0, 0, -1);
                case 1 -> asofS(ts, 1, x % 7, 20_000_000L);
                case 2 -> asofS(ts, 2, x % 5, -1);
                default -> throw new AssertionError("unexpected join kind: " + joinKind);
            };
            sink.put(x).put('\t').put(sid).put('\n');
        }
        return sink.toString();
    }

    private void runOnWorkers(int workers, Check check) throws Exception {
        final TestWorkerPool pool = new TestWorkerPool(workers, WorkerPoolMode.FIBER_HOST);
        assertMemoryLeak(() -> TestUtils.execute(pool, (engine, compiler, context) -> {
            // no two rows of a table have one time, so each match is one row
            engine.execute("CREATE TABLE m AS (SELECT x id, (x % 7)::INT k, ('g' || x % 5)::SYMBOL g, (x * 3_000_000)::TIMESTAMP ts "
                    + "FROM long_sequence(4_000)) TIMESTAMP(ts) PARTITION BY HOUR", context);
            engine.execute("CREATE TABLE s AS (SELECT x id, (x % 11)::INT k, ('g' || x % 6)::SYMBOL g, (x * 2_000_000 + 1_000)::TIMESTAMP ts "
                    + "FROM long_sequence(6_000)) TIMESTAMP(ts) PARTITION BY HOUR", context);
            engine.execute("CREATE TABLE m_shuffled AS (SELECT * FROM m ORDER BY id * 7_919 % 4_001)", context);
            engine.execute("CREATE TABLE s_shuffled AS (SELECT * FROM s ORDER BY id * 7_919 % 6_007)", context);
            check.run(compiler, context);
        }, configuration, LOG));
    }

    private void testCollectsNoRowAfterTheLastMatch(int workers) throws Exception {
        runOnWorkers(workers, (compiler, context) -> {
            final CairoEngine engine = context.getCairoEngine();
            // a batch of right rows ends with the time of the last left row, which the next batch goes on with
            engine.execute("CREATE TABLE l AS (SELECT x id, (x * 1_024)::TIMESTAMP ts FROM long_sequence(4)) TIMESTAMP(ts) PARTITION BY DAY", context);
            engine.execute("CREATE TABLE r AS (SELECT x id, least(x, 4_096)::TIMESTAMP ts FROM long_sequence(4_100)) TIMESTAMP(ts) PARTITION BY DAY", context);
            engine.execute("INSERT INTO r SELECT 4_100 + x, (4_096 + x)::TIMESTAMP FROM long_sequence(10_000)", context);
            engine.execute("CREATE TABLE ln AS (SELECT id, ts::TIMESTAMP_NS ts FROM l) TIMESTAMP(ts) PARTITION BY DAY", context);
            engine.execute("CREATE TABLE rn AS (SELECT id, ts::TIMESTAMP_NS ts FROM r) TIMESTAMP(ts) PARTITION BY DAY", context);
            final String[] lefts = {"l", "ln", "(l WHERE ts <= 3_072)", "(l WHERE ts > 5_000)"};
            final int[][] leftIdSets = {{1, 2, 3, 4}, {1, 2, 3, 4}, {1, 2, 3}, {}};
            final boolean[] leftIsNs = {false, true, false, false};
            final String[] joins = {
                    "SELECT l.id, r.id rid FROM $l l ASOF JOIN $r r",
                    "SELECT l.id, r.id rid FROM $l l LT JOIN $r r",
                    "SELECT l.id, r.id rid, q.id qid FROM $l l ASOF JOIN $r r LT JOIN $r q",
                    "SELECT l.id, h.offset, r.id rid FROM $l l HORIZON JOIN $r r LIST (-1024U, -1U, 0s, 5U, 3000U) AS h",
                    "SELECT l.id, h.offset, r.id rid FROM $l l HORIZON JOIN $r r LIST (-1024U, -512U) AS h",
                    "SELECT l.id, max(r.id) rid, count() c FROM $l l WINDOW JOIN $r r RANGE BETWEEN 3 MICROSECONDS PRECEDING AND CURRENT ROW EXCLUDE PREVAILING",
                    "SELECT l.id, max(r.id) rid, count() c FROM $l l WINDOW JOIN $r r RANGE BETWEEN CURRENT ROW AND 3 MILLISECONDS FOLLOWING EXCLUDE PREVAILING",
                    "SELECT l.id, max(r.id) rid, count() c FROM $l l WINDOW JOIN $r r RANGE BETWEEN 9 MICROSECONDS PRECEDING AND 7 MICROSECONDS PRECEDING INCLUDE PREVAILING"
            };
            for (int li = 0; li < lefts.length; li++) {
                final String left = lefts[li];
                for (String right : new String[]{"r", "rn"}) {
                    for (int ji = 0; ji < joins.length; ji++) {
                        final String sql = joins[ji].replace("$l", left);
                        final String expected = expectedCollectNoRowAfterLastMatch(ji, leftIdSets[li], leftIsNs[li]);
                        // the drivers collect the rows of a projection that computes a column
                        final String collected = sql.replace("$r", "(SELECT id + 0 id, ts FROM " + right + ")");
                        TestUtils.assertEquals(collected, expected, batchRows(compiler, context, collected, "id, rid"));
                    }
                }
            }
        });
    }

    private void testCollectsNoRowAfterTheLastMatchUnderLimitedMemory(int workers) throws Exception {
        runOnWorkers(workers, (compiler, context) -> {
            final CairoEngine engine = context.getCairoEngine();
            engine.execute("CREATE TABLE l AS (SELECT x id, (x * 1_000)::TIMESTAMP ts FROM long_sequence(1_000)) TIMESTAMP(ts) PARTITION BY HOUR", context);
            engine.execute("CREATE TABLE r AS (SELECT x id, (x * 1_000)::TIMESTAMP ts FROM long_sequence(1_000_000)) TIMESTAMP(ts) PARTITION BY HOUR", context);
            engine.execute("CREATE TABLE r_empty (id LONG, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY HOUR", context);
            // Use an ordered UNION ALL on ASOF/LT so the right side genuinely builds an Ordered Build (a plain
            // projection over table r uses Frame Lookup, and a single-stream LIMIT sweeps without materializing all 1M rows).
            final String wide = "(SELECT id, ts, rpad(id::VARCHAR, 200, 'x') t FROM r)";
            final String wideSubquery = "((SELECT id, ts, rpad(id::VARCHAR, 200, 'x') t FROM r"
                    + " UNION ALL SELECT id, ts, rpad(id::VARCHAR, 200, 'x') t FROM r_empty ORDER BY ts) TIMESTAMP(ts))";
            for (String join : new String[]{
                    "SELECT max(length(r.t)) n, max(r.id) id FROM $l l ASOF JOIN " + wideSubquery + " r",
                    "SELECT max(length(r.t)) n, max(r.id) + 1 id FROM $l l LT JOIN " + wideSubquery + " r",
                    "SELECT max(length(r.t)) n, max(r.id) id FROM $l l HORIZON JOIN " + wide + " r LIST (-1s, 0s) AS h",
                    "SELECT max(length(t)) n, max(id) id FROM (SELECT last(r.t) t, last(r.id) id FROM $l l WINDOW JOIN " + wide
                            + " r RANGE BETWEEN 5 MILLISECONDS PRECEDING AND CURRENT ROW EXCLUDE PREVAILING)"
            }) {
                context.setQueryEngine(QueryEngine.BATCH);
                setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 64L << 20);
                try {
                    for (String left : new String[]{"l", "(r WHERE ts <= 1_000_000)"}) {
                        final StringSink sink = new StringSink();
                        TestUtils.printSql(compiler, context, join.replace("$l", left), sink);
                        TestUtils.assertEquals(join, "n\tid\n200\t1000\n", sink);
                    }
                    if (workers == 1 && (join.contains(" ASOF ") || join.contains(" LT "))) {
                        // a sweep on one driver keeps few rows, however far it reads
                        continue;
                    }
                    // the last of these left rows needs all right rows
                    try {
                        TestUtils.printSql(compiler, context, join.replace("$l", "(r WHERE id % 1_000 = 0)"), new StringSink());
                        Assert.fail(join);
                    } catch (CairoException e) {
                        Assert.assertTrue(e.isOutOfMemory());
                    }
                } finally {
                    setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 0);
                }
            }
        });
    }

    private void testInputsInAnyOrder(int workers) throws Exception {
        runOnWorkers(workers, (compiler, context) -> {
            for (int ji = 0; ji < JOINS.length; ji++) {
                final String[] join = JOINS[ji];
                final String expected = expectedJoinRows(ji);
                for (int m = 0; m < SOURCES.length; m++) {
                    for (int s = 0; s < SOURCES.length; s++) {
                        final String sql = join(join[0], m, s);
                        TestUtils.assertEquals(sql, expected, batchRows(compiler, context, sql, join[1]));
                    }
                }
            }
        });
    }

    @FunctionalInterface
    private interface Check {
        void run(SqlCompiler compiler, SqlExecutionContext context) throws Exception;
    }
}
