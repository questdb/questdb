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
import io.questdb.cairo.CursorPrinter;
import io.questdb.cairo.MicrosTimestampDriver;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.cairo.sql.SqlExecutionCircuitBreaker;
import io.questdb.griffin.QueryEngine;
import io.questdb.griffin.SqlCompiler;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.SqlExecutionContextImpl;
import io.questdb.griffin.TextPlanSink;
import io.questdb.griffin.engine.functions.test.TestLatchedCounterFunctionFactory;
import io.questdb.mp.WorkerPoolMode;
import io.questdb.std.str.StringSink;
import io.questdb.test.AbstractCairoTest;
import io.questdb.test.griffin.CustomisableRunnable;
import io.questdb.test.mp.TestWorkerPool;
import io.questdb.test.tools.TestUtils;
import org.junit.Assert;
import org.junit.Test;

import java.time.LocalDate;
import java.time.ZoneId;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.function.IntPredicate;
import java.util.regex.Pattern;

/**
 * The batch engine finds the last groups of a GROUP BY by time from the end of the table, and reads no more rows than it
 * has to. Expected results are computed independently from the deterministic input tables.
 */
public class LastGroupsTest extends AbstractCairoTest {
    private static final String BACKWARD = "order: ts desc";
    private static final long DAY_MICROS = 86_400_000_000L;
    private static final long HOUR_MICROS = 3_600_000_000L;
    // of a query whose last groups lie in the last two days
    private static final int LAST_ROWS = lastRows(2);
    private static final int ROWS = 50_000;
    private static final Pattern SORT_BY_TIME = Pattern.compile("Sort workers: \\d+\\s+keys: \\[ts[,\\]]");
    private static final int TIES_ROWS = 5_000;

    /**
     * An aggregate that does not depend on the order of the last rows needs none, and no sort restores it.
     */
    @Test
    public void testAggregatesOfLastRows() throws Exception {
        run((engine, compiler, context) -> {
            final String groups = "FROM (SELECT ts, sum(v) s FROM t WHERE test_latched_counter() SAMPLE BY 1h LIMIT -20)";
            final String rows = "FROM (SELECT * FROM t WHERE test_latched_counter() ORDER BY ts, v LIMIT -20)";
            final long[] hourSums = hourlySumsOfT();
            long gSum = 0;
            final Map<Long, Long> gModMax = new TreeMap<>();
            for (int h = 814; h <= 833; h++) {
                final long s = hourSums[h];
                gSum += s;
                gModMax.merge(s % 5, s, Math::max);
            }
            final StringSink expectedModMax = new StringSink();
            expectedModMax.put("k\tm\n");
            for (Map.Entry<Long, Long> e : gModMax.entrySet()) {
                expectedModMax.put(e.getKey()).put('\t').put(e.getValue()).put('\n');
            }
            final long[] rowKSums = new long[5];
            for (int x = 49_981; x <= 50_000; x++) {
                rowKSums[x % 5] += x;
            }
            final StringSink expectedRowKSums = new StringSink();
            expectedRowKSums.put("k\ts\n");
            for (int k = 0; k < 5; k++) {
                expectedRowKSums.put('s').put(k).put('\t').put(rowKSums[k]).put('\n');
            }
            final String[][] unordered = {
                    {"SELECT count() c, sum(s) s, min(ts) lo, max(ts) hi " + groups,
                            "c\ts\tlo\thi\n20\t" + gSum + '\t' + formatTs(814L * HOUR_MICROS) + '\t' + formatTs(833L * HOUR_MICROS) + '\n'},
                    {"SELECT s % 5 k, max(s) m " + groups + " ORDER BY k", expectedModMax.toString()},
                    {"SELECT k, sum(v) s " + rows + " ORDER BY k", expectedRowKSums.toString()},
            };
            for (String[] testCase : unordered) {
                assertRows(compiler, context, testCase[0], testCase[1], true, LAST_ROWS);
                assertSortsByTime(compiler, context, testCase[0], false);
            }
            final String[][] ordered = {
                    {"SELECT first(s) a, last(s) b " + groups, "a\tb\n" + hourSums[814] + '\t' + hourSums[833] + '\n'},
                    {"SELECT first(v) a, last(v) b " + rows, "a\tb\n49981\t50000\n"}
            };
            for (String[] testCase : ordered) {
                assertRows(compiler, context, testCase[0], testCase[1], true, LAST_ROWS);
                assertSortsByTime(compiler, context, testCase[0], true);
            }
        });
    }

    /**
     * The rows of a group come from the last one on, and none of them takes memory of its own.
     */
    @Test
    public void testArraysOfRowsReadBackward() throws Exception {
        run((engine, compiler, context) -> {
            engine.execute("""
                    CREATE TABLE a AS (
                        SELECT ts, ARRAY[v, v % 7, v % 11, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, -v]::DOUBLE[] a FROM t
                    ) TIMESTAMP(ts) PARTITION BY DAY""", context);
            for (String function : new String[]{"avg", "max", "min", "sum"}) {
                final String sql = "SELECT ts, array_elem_" + function + "(a) r FROM a SAMPLE BY 1M ORDER BY ts DESC";
                final String expected = expectedMonthlyArrayAgg(function);
                // a block for each row takes 12 MiB and more
                setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 4L * 1024 * 1024);
                try {
                    assertRows(compiler, context, sql, expected, true, 0);
                } finally {
                    setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 0);
                }
            }
        });
    }

    /**
     * The groups of a bucket come in the order of their first rows, also where the LIMIT has the table read from its end.
     */
    @Test
    public void testGroupsOfABucketKeepTheirOrder() throws Exception {
        run((engine, compiler, context) -> {
            engine.execute("CREATE TABLE g (ts TIMESTAMP, k SYMBOL) TIMESTAMP(ts) PARTITION BY DAY", context);
            engine.execute("""
                    INSERT INTO g VALUES
                    ('2024-01-01T00:10', 'c'),
                    ('2024-01-01T01:10', 'a'), ('2024-01-01T01:20', 'b'), ('2024-01-01T01:30', 'a')""", context);
            final QueryEngine previousEngine = context.getQueryEngine();
            context.setQueryEngine(QueryEngine.BATCH);
            try {
                final String sql = "SELECT ts, k, count() c FROM g SAMPLE BY 1h";
                final String c = "2024-01-01T00:00:00.000000Z\tc\t1";
                final String a = "2024-01-01T01:00:00.000000Z\ta\t2";
                final String b = "2024-01-01T01:00:00.000000Z\tb\t1";
                Assert.assertEquals(List.of(c, a, b), lines(compiler, context, sql));
                Assert.assertEquals(List.of(b), lines(compiler, context, sql + " LIMIT -1"));
                Assert.assertEquals(List.of(a), lines(compiler, context, sql + " LIMIT -2, -1"));
                Assert.assertEquals(List.of(c, a), lines(compiler, context, sql + " LIMIT -3, -1"));
                // read backward throughout, as the rows of a table are
                Assert.assertEquals(List.of(b, a, c), lines(compiler, context, sql + " ORDER BY ts DESC"));
            } finally {
                context.setQueryEngine(previousEngine);
            }
        });
    }

    @Test
    public void testLastGroupsOfOtherShapes() throws Exception {
        run((engine, compiler, context) -> {
            final long[] hourSums = hourlySumsOfT();
            final long[] filteredHourSums = hourlySumsOfT(x -> x % 100 < 50);

            // Sort filtered hourly sums ascending for ORDER BY s LIMIT -3
            final Integer[] byFilteredSum = new Integer[834];
            for (int h = 0; h < 834; h++) {
                byFilteredSum[h] = h;
            }
            Arrays.sort(byFilteredSum, Comparator.comparingLong((Integer h) -> filteredHourSums[h]).thenComparingInt(h -> h));
            final StringSink expectedOrderByS = new StringSink();
            expectedOrderByS.put("ts\ts\n");
            for (int i = 831; i < 834; i++) {
                final int h = byFilteredSum[i];
                expectedOrderByS.put(formatTs(h * HOUR_MICROS)).put('\t').put(filteredHourSums[h]).put('\n');
            }

            // Filtered hourly sums < 100_000, last 3
            final List<Integer> below100k = new ArrayList<>();
            for (int h = 0; h < 834; h++) {
                if (filteredHourSums[h] < 100_000) {
                    below100k.add(h);
                }
            }
            final StringSink expectedBelow100k = new StringSink();
            expectedBelow100k.put("ts\ts\n");
            for (int i = Math.max(0, below100k.size() - 3); i < below100k.size(); i++) {
                final int h = below100k.get(i);
                expectedBelow100k.put(formatTs(h * HOUR_MICROS)).put('\t').put(filteredHourSums[h]).put('\n');
            }

            // ALIGN TO FIRST OBSERVATION (starts at 1970-01-01T00:01:00Z, 60 rows per bucket, last bucket 49_981..50_000)
            final StringSink expectedFirstObs = new StringSink();
            expectedFirstObs.put("ts\ts\n");
            for (int h = 831; h <= 833; h++) {
                final long lo = h * 60L + 1;
                final long hi = Math.min(ROWS, (h + 1) * 60L);
                final long sum = (lo + hi) * (hi - lo + 1) / 2;
                expectedFirstObs.put(formatTs(h * HOUR_MICROS + 60_000_000L)).put('\t').put(sum).put('\n');
            }

            // FROM '1969-12-30' TO '1970-02-07' FILL(PREV) LIMIT -10: hours 878..887 carry hour 833's sum
            final StringSink expectedPre1970Fill = new StringSink();
            expectedPre1970Fill.put("ts\ts\n");
            for (int h = 878; h <= 887; h++) {
                expectedPre1970Fill.put(formatTs(h * HOUR_MICROS)).put('\t').put(hourSums[833]).put('\n');
            }

            // GROUP BY hour(ts) ORDER BY h LIMIT -3 -> h = 21, 22, 23
            final long[] byHourOfDay = new long[24];
            for (int x = 1; x <= ROWS; x++) {
                byHourOfDay[(x / 60) % 24] += x;
            }
            final StringSink expectedHourOfDay = new StringSink();
            expectedHourOfDay.put("h\ts\n");
            for (int h = 21; h <= 23; h++) {
                expectedHourOfDay.put(h).put('\t').put(byHourOfDay[h]).put('\n');
            }

            // ORDER BY k, ts LIMIT -3 -> k = s4, hours 831, 832, 833
            final StringSink expectedByKTs = new StringSink();
            expectedByKTs.put("ts\tk\ts\n");
            for (int h = 831; h <= 833; h++) {
                long sum = 0;
                final int lo = h * 60;
                final int hi = Math.min(ROWS, lo + 59);
                for (int x = lo; x <= hi; x++) {
                    if (x % 5 == 4) {
                        sum += x;
                    }
                }
                expectedByKTs.put(formatTs(h * HOUR_MICROS)).put("\ts4\t").put(sum).put('\n');
            }

            // Europe/London 1d FROM '1900-01-05' FILL(NULL) LIMIT -400
            final ZoneId london = ZoneId.of("Europe/London");
            final StringSink expectedLondon = new StringSink();
            expectedLondon.put("ts\ts\n");
            for (int i = 399; i >= 0; i--) {
                final long ts = LocalDate.of(1970, 1, 1).minusDays(i).atStartOfDay(london).toInstant().getEpochSecond() * 1_000_000L;
                expectedLondon.put(formatTs(ts)).put('\t').put(i == 0 ? "55" : "null").put('\n');
            }

            final String[][] queries = {
                    // a fill of each key or between two groups, or a grid that begins at the first row, needs the groups before
                    {"SELECT ts, k, sum(v) s FROM t WHERE v % 100 < 50 SAMPLE BY 1h FILL(NULL) ORDER BY ts, k LIMIT -3",
                            "ts\tk\ts\n"
                                    + formatTs(833L * HOUR_MICROS) + "\ts2\tnull\n"
                                    + formatTs(833L * HOUR_MICROS) + "\ts3\tnull\n"
                                    + formatTs(833L * HOUR_MICROS) + "\ts4\tnull\n"},
                    {"SELECT ts, sum(v) s FROM t WHERE v % 100 < 50 SAMPLE BY 1h FILL(LINEAR) LIMIT -3",
                            expectedHourSumsRange(filteredHourSums, 831, 834)},
                    {"SELECT ts, sum(v) s FROM t WHERE v % 100 < 50 SAMPLE BY 1h FILL(PREV) LIMIT -$1::LONG, -10",
                            expectedHourSumsRange(filteredHourSums, 824, 831)},
                    {"SELECT ts, sum(v) s FROM t WHERE v % 100 < 50 SAMPLE BY 1h FILL(PREV) LIMIT -10, $2::LONG",
                            expectedHourSumsRange(filteredHourSums, 824, 831)},
                    {"SELECT ts, sum(v) s FROM u SAMPLE BY 1d FROM '1900-01-05' FILL(NULL) ALIGN TO CALENDAR TIME ZONE 'Europe/London' LIMIT -400",
                            expectedLondon.toString()},
                    {"SELECT ts, sum(v) s FROM t WHERE v % 100 < 50 SAMPLE BY 1h FILL(NULL) ORDER BY s LIMIT -3",
                            expectedOrderByS.toString()},
                    {"SELECT * FROM (SELECT ts, sum(v) s FROM t WHERE v % 100 < 50 SAMPLE BY 1h FILL(NULL)) WHERE s < 100_000 LIMIT -3",
                            expectedBelow100k.toString()},
                    {"SELECT ts, sum(v) s FROM t SAMPLE BY 1h ALIGN TO FIRST OBSERVATION LIMIT -3",
                            expectedFirstObs.toString()},
                    // the plan does not show the order of buckets that count from a time before 1970
                    {"SELECT ts, sum(v) s FROM t SAMPLE BY 1h FROM '1969-12-30' TO '1970-02-07' FILL(PREV) LIMIT -10",
                            expectedPre1970Fill.toString()},
                    // these keys do not go up with the time
                    {"SELECT hour(ts) h, sum(v) s FROM t GROUP BY h ORDER BY h LIMIT -3",
                            expectedHourOfDay.toString()},
                    {"SELECT k, max(ts) m FROM t GROUP BY k ORDER BY k LIMIT -3",
                            "k\tm\ns2\t" + formatTs(49_997L * 60_000_000L) + "\ns3\t" + formatTs(49_998L * 60_000_000L) + "\ns4\t" + formatTs(49_999L * 60_000_000L) + '\n'},
                    {"SELECT k, max(ts) m FROM t GROUP BY k ORDER BY m LIMIT -3",
                            "k\tm\ns3\t" + formatTs(49_998L * 60_000_000L) + "\ns4\t" + formatTs(49_999L * 60_000_000L) + "\ns0\t" + formatTs(50_000L * 60_000_000L) + '\n'},
                    {"SELECT u, count() c FROM (SELECT (50_000 - v)::TIMESTAMP u FROM t) GROUP BY u ORDER BY u LIMIT -3",
                            "u\tc\n" + formatTs(49_997L) + "\t1\n" + formatTs(49_998L) + "\t1\n" + formatTs(49_999L) + "\t1\n"},
                    // the first ones of the order
                    {"SELECT ts, sum(v) s FROM t SAMPLE BY 1h ORDER BY ts DESC LIMIT -3",
                            "ts\ts\n"
                                    + formatTs(2L * HOUR_MICROS) + '\t' + hourSums[2] + '\n'
                                    + formatTs(HOUR_MICROS) + '\t' + hourSums[1] + '\n'
                                    + formatTs(0L) + '\t' + hourSums[0] + '\n'},
                    {"SELECT * FROM (SELECT ts, sum(v) s FROM t SAMPLE BY 1h LIMIT -3) ORDER BY s LIMIT -2",
                            expectedHourSumsRange(hourSums, 831, 833)},
                    {"SELECT ts, sum(v) s FROM t SAMPLE BY 1h LIMIT 830, -2",
                            expectedHourSumsRange(hourSums, 830, 832)},
                    {"SELECT ts, sum(v) s FROM t SAMPLE BY 1h LIMIT 3",
                            expectedHourSumsRange(hourSums, 0, 3)},
                    // counts whose sign the planner does not know
                    {"SELECT ts, sum(v) s FROM t SAMPLE BY 1h LIMIT $2::LONG",
                            expectedHourSumsRange(hourSums, 831, 834)},
                    {"SELECT ts, sum(v) s FROM t SAMPLE BY 1h LIMIT -$1::LONG, -2",
                            expectedHourSumsRange(hourSums, 831, 832)},
                    {"SELECT ts, k, sum(v) s FROM t SAMPLE BY 1h ORDER BY k, ts LIMIT -3",
                            expectedByKTs.toString()},
                    // the rows of a join
                    {"SELECT ts, count() c FROM (SELECT t.ts, t.v FROM t JOIN u ON t.k = u.k) SAMPLE BY 1h ORDER BY ts LIMIT -3",
                            "ts\tc\n"
                                    + formatTs(831L * HOUR_MICROS) + "\t120\n"
                                    + formatTs(832L * HOUR_MICROS) + "\t120\n"
                                    + formatTs(833L * HOUR_MICROS) + "\t42\n"},
            };
            context.getBindVariableService().setLong(0, 3);
            context.getBindVariableService().setLong(1, -3);
            for (String[] testCase : queries) {
                final String sql = testCase[0];
                assertRows(compiler, context, sql, testCase[1], sql.contains("DESC") || sql.contains("LIMIT -3)"), ROWS * 2L);
            }
        });
    }

    @Test
    public void testDistinctTimestampAndKeyNegativeLimit() throws Exception {
        run((engine, compiler, context) -> {
            engine.execute("""
                    CREATE TABLE w (ts TIMESTAMP, a INT) TIMESTAMP(ts) PARTITION BY DAY
                    """, context);
            engine.execute("""
                    INSERT INTO w VALUES
                        ('2024-01-01T00:00:01.000000Z', 1),
                        ('2024-01-01T00:00:01.000000Z', 2),
                        ('2024-01-01T00:00:02.000000Z', 10),
                        ('2024-01-01T00:00:02.000000Z', 20),
                        ('2024-01-01T00:00:02.000000Z', 10),
                        ('2024-01-01T00:00:03.000000Z', 100),
                        ('2024-01-01T00:00:03.000000Z', 200),
                        ('2024-01-01T00:00:03.000000Z', 300)
                    """, context);

            final QueryEngine previousEngine = context.getQueryEngine();
            try {
                context.setQueryEngine(QueryEngine.BATCH);
                final String baseSql = "SELECT DISTINCT ts, a FROM w ORDER BY ts";
                final List<String> all = lines(compiler, context, baseSql);
                Assert.assertEquals(7, all.size());
                // Distinct rows at each timestamp must remain in ascending timestamp order under negative LIMIT.
                for (int n : new int[]{1, 2, 3, 4, 5, 7, 10}) {
                    final String limited = baseSql + " LIMIT -" + n;
                    final List<String> actual = lines(compiler, context, limited);
                    final int expectedSize = Math.min(n, all.size());
                    Assert.assertEquals(limited, expectedSize, actual.size());
                    // Compare timestamp column order (and exact tail slice for ordered tie-breaking).
                    Assert.assertEquals(limited + " timestamps",
                            keys(all.subList(all.size() - expectedSize, all.size()), 1),
                            keys(actual, 1));
                }
                final List<String> rangeActual = lines(compiler, context, baseSql + " LIMIT -5, -2");
                Assert.assertEquals(3, rangeActual.size());
                Assert.assertEquals(keys(all.subList(2, 5), 1), keys(rangeActual, 1));

                // Deterministic tie-broken variant with ORDER BY ts, a LIMIT -n.
                final String orderedSql = "SELECT DISTINCT ts, a FROM w ORDER BY ts, a";
                final List<String> allOrdered = lines(compiler, context, orderedSql);
                for (int n : new int[]{1, 2, 3, 5}) {
                    final String limited = orderedSql + " LIMIT -" + n;
                    Assert.assertEquals(limited, allOrdered.subList(allOrdered.size() - n, allOrdered.size()), lines(compiler, context, limited));
                }
                Assert.assertEquals(allOrdered.subList(2, 5), lines(compiler, context, orderedSql + " LIMIT -5, -2"));

                // Larger table with timestamp ties across partitions.
                createTies(engine, context);
                final String tiesSql = "SELECT DISTINCT ts, a FROM ties ORDER BY ts";
                final List<String> tiesAll = lines(compiler, context, tiesSql);
                for (int n : new int[]{1, 3, 10, 50}) {
                    final String limited = tiesSql + " LIMIT -" + n;
                    final List<String> actual = lines(compiler, context, limited);
                    Assert.assertEquals(limited, n, actual.size());
                    Assert.assertEquals(limited + " timestamps",
                            keys(tiesAll.subList(tiesAll.size() - n, tiesAll.size()), 1),
                            keys(actual, 1));
                }
            } finally {
                context.setQueryEngine(previousEngine);
            }
        });
    }

    @Test
    public void testLastGroupsOfTime() throws Exception {
        run((engine, compiler, context) -> {
            final long[] hourSums = hourlySumsOfT();
            final String last3Hours = expectedHourSumsRange(hourSums, 831, 834);

            // Order-dependent aggregates for hours 831..833
            final StringSink expectedOrderAgg = new StringSink();
            expectedOrderAgg.put("ts\ta\tb\tc\td\te\tf\n");
            for (int h = 831; h <= 833; h++) {
                final int lo = h * 60;
                final int hi = Math.min(ROWS, lo + 59);
                int firstN = -1;
                int lastN = -1;
                final StringSink aggW = new StringSink();
                for (int x = lo; x <= hi; x++) {
                    if (x % 3 == 0) {
                        if (firstN < 0) {
                            firstN = x;
                        }
                        lastN = x;
                    }
                    if (x > lo) {
                        aggW.put(',');
                    }
                    aggW.put('w').put(x);
                }
                expectedOrderAgg.put(formatTs(h * HOUR_MICROS)).put('\t').put(lo).put('\t').put(hi).put('\t')
                        .put(firstN).put('\t').put(lastN).put("\tw").put(lo).put('\t').put(aggW).put('\n');
            }

            // Hour 833 (49_980..50_000): s0 has 5 rows, s1..s4 have 4 rows each
            final String h833 = formatTs(833L * HOUR_MICROS);
            final String h832 = formatTs(832L * HOUR_MICROS);
            final StringSink expectedLast2Buckets = new StringSink();
            expectedLast2Buckets.put("ts\tk\tc\n");
            for (int k = 0; k < 5; k++) {
                expectedLast2Buckets.put(h832).put("\ts").put(k).put("\t12\n");
            }
            for (int k = 0; k < 5; k++) {
                expectedLast2Buckets.put(h833).put("\ts").put(k).put('\t').put(k == 0 ? 5 : 4).put('\n');
            }

            // sum(v) * 2 - 1 for hour 833, k = s1..s4
            final StringSink expectedExprOnSum = new StringSink();
            expectedExprOnSum.put("ts\tk\ts\n");
            for (int k = 1; k <= 4; k++) {
                long sum = 0;
                for (int x = 49_980; x <= 50_000; x++) {
                    if (x % 5 == k) {
                        sum += x;
                    }
                }
                expectedExprOnSum.put(h833).put("\ts").put(k).put('\t').put(sum * 2 - 1).put('\n');
            }

            // WHERE s % 7 = 1 LIMIT -3
            final List<Integer> mod7Hours = new ArrayList<>();
            for (int h = 0; h < 834; h++) {
                if (hourSums[h] % 7 == 1) {
                    mod7Hours.add(h);
                }
            }
            final StringSink expectedMod7 = new StringSink();
            expectedMod7.put("ts\tc\ts\n");
            for (int i = mod7Hours.size() - 3; i < mod7Hours.size(); i++) {
                final int h = mod7Hours.get(i);
                final int c = h == 0 ? 59 : h == 833 ? 21 : 60;
                expectedMod7.put(formatTs(h * HOUR_MICROS)).put('\t').put(c).put('\t').put(hourSums[h]).put('\n');
            }

            final String[][] queries = {
                    {"SELECT ts, sum(v) s FROM t WHERE test_latched_counter() SAMPLE BY 1h LIMIT -3", last3Hours},
                    {"SELECT ts, sum(v) s FROM t WHERE test_latched_counter() SAMPLE BY 1h ORDER BY ts LIMIT -3", last3Hours},
                    {"SELECT ts, sum(v) s FROM t WHERE test_latched_counter() GROUP BY ts ORDER BY ts LIMIT -3",
                            "ts\ts\n"
                                    + formatTs(49_998L * 60_000_000L) + "\t49998\n"
                                    + formatTs(49_999L * 60_000_000L) + "\t49999\n"
                                    + formatTs(50_000L * 60_000_000L) + "\t50000\n"},
                    // calls that depend on the order of the rows
                    {"""
                            SELECT ts, first(v) a, last(v) b, first_not_null(n) c, last_not_null(n) d, first(w) e, string_agg(w, ',') f
                            FROM t WHERE test_latched_counter() SAMPLE BY 1h LIMIT -3""", expectedOrderAgg.toString()},
                    // more keys, with ties of the last bucket and without
                    {"SELECT ts, k, count() c FROM t WHERE test_latched_counter() SAMPLE BY 1h ORDER BY ts, k LIMIT -4",
                            "ts\tk\tc\n" + h833 + "\ts1\t4\n" + h833 + "\ts2\t4\n" + h833 + "\ts3\t4\n" + h833 + "\ts4\t4\n"},
                    {"SELECT ts, k, count() c FROM t WHERE test_latched_counter() SAMPLE BY 1h ORDER BY ts, k DESC LIMIT -4",
                            "ts\tk\tc\n" + h833 + "\ts3\t4\n" + h833 + "\ts2\t4\n" + h833 + "\ts1\t4\n" + h833 + "\ts0\t5\n"},
                    // the last two buckets
                    {"SELECT * FROM (SELECT ts, k, count() c FROM t WHERE test_latched_counter() SAMPLE BY 1h LIMIT -10) ORDER BY ts, k",
                            expectedLast2Buckets.toString()},
                    // the steps between the groups and the LIMIT
                    {"SELECT ts, k, sum(v) * 2 - 1 s FROM t WHERE test_latched_counter() SAMPLE BY 1h ORDER BY ts, k LIMIT -4",
                            expectedExprOnSum.toString()},
                    {"SELECT * FROM (SELECT ts, count() c, sum(v) s FROM t WHERE test_latched_counter() SAMPLE BY 1h) WHERE s % 7 = 1 LIMIT -3",
                            expectedMod7.toString()},
                    {"SELECT s FROM (SELECT ts, sum(v) s FROM t WHERE test_latched_counter() SAMPLE BY 1h) LIMIT -3",
                            "s\n" + hourSums[831] + '\n' + hourSums[832] + '\n' + hourSums[833] + '\n'},
                    {"SELECT timestamp_floor('2h', ts) h, max(v) m FROM t WHERE test_latched_counter() GROUP BY h ORDER BY h LIMIT -3",
                            "h\tm\n"
                                    + formatTs(828L * HOUR_MICROS) + "\t49799\n"
                                    + formatTs(830L * HOUR_MICROS) + "\t49919\n"
                                    + formatTs(832L * HOUR_MICROS) + "\t50000\n"},
                    // ranges, and counts that come with the execution
                    {"SELECT ts, sum(v) s FROM t WHERE test_latched_counter() SAMPLE BY 1h LIMIT -5, -2",
                            expectedHourSumsRange(hourSums, 829, 832)},
                    {"SELECT ts, sum(v) s FROM t WHERE test_latched_counter() SAMPLE BY 1h LIMIT -2, -5",
                            expectedHourSumsRange(hourSums, 829, 832)},
                    {"SELECT ts, sum(v) s FROM t WHERE test_latched_counter() SAMPLE BY 1h LIMIT -5, 0",
                            expectedHourSumsRange(hourSums, 829, 834)},
                    {"SELECT ts, sum(v) s FROM t WHERE test_latched_counter() SAMPLE BY 1h LIMIT -5, -5",
                            "ts\ts\n"},
                    {"SELECT ts, v FROM t WHERE test_latched_counter() ORDER BY ts, v LIMIT -5, -2",
                            "ts\tv\n"
                                    + formatTs(49_996L * 60_000_000L) + "\t49996\n"
                                    + formatTs(49_997L * 60_000_000L) + "\t49997\n"
                                    + formatTs(49_998L * 60_000_000L) + "\t49998\n"},
                    {"SELECT ts, sum(v) s FROM t WHERE test_latched_counter() SAMPLE BY 1h LIMIT -$1::LONG", last3Hours},
                    // the statement around it
                    {"SELECT * FROM (SELECT ts, sum(v) s FROM t WHERE test_latched_counter() SAMPLE BY 1h LIMIT -3) ORDER BY ts DESC",
                            "ts\ts\n"
                                    + formatTs(833L * HOUR_MICROS) + '\t' + hourSums[833] + '\n'
                                    + formatTs(832L * HOUR_MICROS) + '\t' + hourSums[832] + '\n'
                                    + formatTs(831L * HOUR_MICROS) + '\t' + hourSums[831] + '\n'},
                    {"SELECT max(s) m FROM (SELECT ts, sum(v) s FROM t WHERE test_latched_counter() SAMPLE BY 1h LIMIT -3)",
                            "m\n" + Math.max(hourSums[831], Math.max(hourSums[832], hourSums[833])) + '\n'},
                    {"WITH l AS (SELECT ts, sum(v) s FROM t WHERE test_latched_counter() SAMPLE BY 1h LIMIT -3) SELECT l.ts, l.s, u.v FROM l JOIN u ON l.s = u.v",
                            "ts\ts\tv\n"},
                    {"(SELECT ts, sum(v) s FROM t WHERE test_latched_counter() SAMPLE BY 1h LIMIT -3) UNION ALL (SELECT u.ts, u.v FROM u LIMIT 1)",
                            last3Hours + formatTs(60_000_000L) + "\t1\n"},
                    {"SELECT ts, s, row_number() OVER (ORDER BY ts) r FROM (SELECT ts, sum(v) s FROM t WHERE test_latched_counter() SAMPLE BY 1h LIMIT -3)",
                            "ts\ts\tr\n"
                                    + formatTs(831L * HOUR_MICROS) + '\t' + hourSums[831] + "\t1\n"
                                    + formatTs(832L * HOUR_MICROS) + '\t' + hourSums[832] + "\t2\n"
                                    + formatTs(833L * HOUR_MICROS) + '\t' + hourSums[833] + "\t3\n"},
            };
            context.getBindVariableService().setLong(0, 3);
            for (String[] testCase : queries) {
                assertRows(compiler, context, testCase[0], testCase[1], true, LAST_ROWS);
            }
            // parts of the table in other formats
            engine.execute("ALTER TABLE t CONVERT PARTITION TO PARQUET WHERE ts > '1970-01-20'", context);
            for (String[] testCase : queries) {
                assertRows(compiler, context, testCase[0], testCase[1], true, LAST_ROWS);
            }
        });
    }

    /**
     * The last rows of a FILL without keys need as many groups, whether the FILL adds rows between them, after them, or none.
     */
    @Test
    public void testLastRowsOfFill() throws Exception {
        run((engine, compiler, context) -> {
            // buckets without a row, and groups without a value
            final String rows = " FROM t WHERE test_latched_counter() AND v % 400 < 150 SAMPLE BY 1h";
            final IntPredicate mod400 = x -> x % 400 < 150;
            final long day0 = 0L;
            final long day10 = 9L * DAY_MICROS;
            final long day20 = 19L * DAY_MICROS;
            final long feb07 = 37L * DAY_MICROS;

            final List<String> fillNullSC = expectedHourlyFillSC(mod400, day0, -1, 0L, false, null);
            final List<String> fillPrevSC = expectedHourlyFillSC(mod400, day0, -1, 0L, true, null);
            final List<String> fillPrevConst7 = expectedHourlyFillSC(mod400, day0, -1, 0L, true, "7");
            final List<String> fillNullPrevFirst = expectedHourlyFillNullPrevFirst(mod400);
            final List<String> fillPrevS = expectedHourlyFillS(mod400, day0, -1, 0L, true, 1);
            final List<String> fillPrev2S = expectedHourlyFillS(mod400, day0, -1, 0L, true, 2);
            final List<String> fillPrevSDesc = new ArrayList<>(slice(fillPrevS, fillPrevS.size() - 10, fillPrevS.size()));
            Collections.reverse(fillPrevSDesc);
            final List<String> fillPrevFeb07 = expectedHourlyFillS(mod400, day0, feb07, 0L, true, 1);
            final List<String> fillNullJan10To20 = expectedHourlyFillS(mod400, day10, day20, 0L, false, 1);
            final List<String> fillPrevOffset20 = expectedHourlyFillS(mod400, Long.MIN_VALUE, -1, 20L * 60_000_000L, true, 1);
            // Asia/Kolkata is fixed UTC+05:30, so hourly calendar buckets align to :30 UTC (offset +30m = -30m mod 1h)
            final List<String> fillPrevKolkata = expectedHourlyFillS(mod400, Long.MIN_VALUE, -1, 30L * 60_000_000L, true, 1);

            final String[][] queries = {
                    {"SELECT ts, sum(v) s, count() c" + rows + " FILL(NULL) LIMIT -10",
                            formatRows("ts\ts\tc", slice(fillNullSC, -10, 0))},
                    {"SELECT ts, sum(v) s, count() c" + rows + " FILL(PREV) LIMIT -10",
                            formatRows("ts\ts\tc", slice(fillPrevSC, -10, 0))},
                    {"SELECT ts, sum(v) s, count() c" + rows + " FILL(PREV, 7) LIMIT -3",
                            formatRows("ts\ts\tc", slice(fillPrevConst7, -3, 0))},
                    {"SELECT ts, sum(v) s, first(CASE WHEN v % 3 = 0 THEN w END) f" + rows + " FILL(NULL, PREV) LIMIT -10",
                            formatRows("ts\ts\tf", slice(fillNullPrevFirst, -10, 0))},
                    {"SELECT ts, sum(v) s, count() c" + rows + " FILL(PREV) LIMIT -10, -3",
                            formatRows("ts\ts\tc", slice(fillPrevSC, -10, -3))},
                    {"SELECT ts, sum(v) s, count() c" + rows + " FILL(PREV) LIMIT -3, -10",
                            formatRows("ts\ts\tc", slice(fillPrevSC, -10, -3))},
                    {"SELECT ts, sum(v) s, count() c" + rows + " FILL(NULL) LIMIT -4, 0",
                            formatRows("ts\ts\tc", slice(fillNullSC, -4, 0))},
                    {"SELECT ts, sum(v) s, count() c" + rows + " FILL(PREV) LIMIT -$1::LONG",
                            formatRows("ts\ts\tc", slice(fillPrevSC, -3, 0))},
                    {"SELECT ts, sum(v) s, count() c" + rows + " FILL(PREV) ORDER BY ts LIMIT -10",
                            formatRows("ts\ts\tc", slice(fillPrevSC, -10, 0))},
                    {"SELECT ts, 2 * sum(v) s" + rows + " FILL(PREV) LIMIT -10",
                            formatRows("ts\ts", slice(fillPrev2S, -10, 0))},
                    {"SELECT * FROM (SELECT ts, sum(v) s" + rows + " FILL(PREV) LIMIT -10) ORDER BY ts DESC",
                            formatRows("ts\ts", fillPrevSDesc)},
                    {"SELECT ts, sum(v) s" + rows + " FROM '1970-01-01' TO '1970-02-07' FILL(PREV) LIMIT -10",
                            formatRows("ts\ts", slice(fillPrevFeb07, -10, 0))},
                    {"SELECT ts, sum(v) s" + rows + " FROM '1970-01-10' TO '1970-01-20' FILL(NULL) LIMIT -10",
                            formatRows("ts\ts", slice(fillNullJan10To20, -10, 0))},
                    {"SELECT ts, sum(v) s" + rows + " FILL(PREV) ALIGN TO CALENDAR WITH OFFSET '00:20' LIMIT -10",
                            formatRows("ts\ts", slice(fillPrevOffset20, -10, 0))},
                    {"SELECT ts, sum(v) s" + rows + " FILL(PREV) ALIGN TO CALENDAR TIME ZONE 'Asia/Kolkata' LIMIT -10",
                            formatRows("ts\ts", slice(fillPrevKolkata, -10, 0))},
            };
            context.getBindVariableService().setLong(0, 3);
            for (String[] testCase : queries) {
                assertRows(compiler, context, testCase[0], testCase[1], true, LAST_ROWS);
            }
            // a day has 12 groups
            final List<String> fillNullFeb07 = expectedHourlyFillS(mod400, day0, feb07, 0L, false, 1);
            assertRows(
                    compiler,
                    context,
                    "SELECT ts, sum(v) s" + rows + " FROM '1970-01-01' TO '1970-02-07' FILL(NULL) LIMIT -100",
                    formatRows("ts\ts", slice(fillNullFeb07, -100, 0)),
                    true,
                    lastRows(9)
            );
            // more rows than there are groups, and no group at all
            final List<String> tailGt49900 = expectedHourlyFillS(x -> x > 49_900, day0, -1, 0L, false, 1);
            final StringSink expectedMin49990 = new StringSink();
            expectedMin49990.put("ts\ts\n");
            for (int m = 49_971; m <= 50_000; m++) {
                expectedMin49990.put(formatTs(m * 60_000_000L)).put('\t').put(m > 49_990 ? Integer.toString(m) : "null").put('\n');
            }
            final long sumGt49000 = (49_001L + 50_000L) * 1_000L / 2;
            final List<String> dayGt49000 = new ArrayList<>();
            for (int d = 4; d <= 34; d++) {
                dayGt49000.add(formatTs(d * DAY_MICROS) + '\t' + (d == 34 ? Long.toString(sumGt49000) : "null"));
            }
            final List<String> tailGt49990 = expectedHourlyFillS(x -> x > 49_990, day0, -1, 0L, false, 1);
            final StringSink expectedEmpty1970 = new StringSink();
            expectedEmpty1970.put("ts\ts\n");
            for (int h = 14; h <= 23; h++) {
                expectedEmpty1970.put(formatTs(h * HOUR_MICROS)).put("\tnull\n");
            }
            final long jan02_1990 = LocalDate.of(1990, 1, 2).atStartOfDay(ZoneOffset.UTC).toEpochSecond() * 1_000_000L;
            final StringSink expectedEmpty1990 = new StringSink();
            expectedEmpty1990.put("ts\ts\n");
            for (int i = 10; i >= 1; i--) {
                expectedEmpty1990.put(formatTs(jan02_1990 - i * HOUR_MICROS)).put("\tnull\n");
            }
            for (String[] testCase : new String[][]{
                    {"SELECT ts, sum(v) s, count() c" + rows + " FILL(PREV) LIMIT -100_000",
                            formatRows("ts\ts\tc", fillPrevSC)},
                    {"SELECT ts, sum(v) s, count() c" + rows + " FILL(PREV) LIMIT -800",
                            formatRows("ts\ts\tc", slice(fillPrevSC, -800, 0))},
                    {"SELECT ts, sum(v) s FROM empty SAMPLE BY 1h FILL(NULL) LIMIT -10",
                            "ts\ts\n"},
                    {"SELECT ts, sum(v) s FROM empty SAMPLE BY 1h FROM '1970-01-01' TO '1970-01-02' FILL(NULL) LIMIT -10",
                            expectedEmpty1970.toString()},
                    // fewer groups than the LIMIT reads rows, and many buckets from FROM on
                    {"SELECT ts, sum(v) s FROM t WHERE v > 49_900 SAMPLE BY 1h FROM '1970-01-01' FILL(NULL) LIMIT -10",
                            formatRows("ts\ts", slice(tailGt49900, -10, 0))},
                    {"SELECT ts, sum(v) s FROM t WHERE v > 49_990 SAMPLE BY 1m FROM '1970-01-01' FILL(PREV) LIMIT -30",
                            expectedMin49990.toString()},
                    {"SELECT ts, sum(v) s FROM t WHERE v > 49_000 SAMPLE BY 1d FROM '1970-01-05' FILL(NULL) LIMIT -7",
                            formatRows("ts\ts", slice(dayGt49000, -7, 0))},
                    {"SELECT ts, sum(v) s FROM t WHERE v > 49_000 SAMPLE BY 1d FROM '1970-01-05' FILL(NULL) LIMIT -70",
                            formatRows("ts\ts", dayGt49000)},
                    {"SELECT ts, sum(v) s FROM t WHERE v > 49_990 SAMPLE BY 1h FROM '1970-01-01' FILL(NULL) LIMIT -$1::LONG",
                            formatRows("ts\ts", slice(tailGt49990, -3, 0))},
                    {"SELECT ts, sum(v) s FROM empty SAMPLE BY 1h FROM '1970-01-01' TO '1990-01-02' FILL(NULL) LIMIT -10",
                            expectedEmpty1990.toString()},
            }) {
                assertRows(compiler, context, testCase[0], testCase[1], true, ROWS);
            }
            // a negative number turns the LIMIT round, to the first rows from FROM on
            context.getBindVariableService().setLong(0, -3);
            assertRows(
                    compiler,
                    context,
                    "SELECT ts, sum(v) s FROM t WHERE v > 49_990 SAMPLE BY 1h FROM '1970-01-01' FILL(NULL) LIMIT -$1::LONG",
                    formatRows("ts\ts", tailGt49990.subList(0, 3)),
                    true,
                    ROWS
            );
        });
    }

    /**
     * 2 billion buckets from FROM on, of which the LIMIT reads ten: the fill makes about as many.
     */
    @Test
    public void testLastRowsOfFillFromLongAgo() throws Exception {
        run((engine, compiler, context) -> {
            engine.execute("CREATE TABLE late AS (SELECT '2040-01-01'::TIMESTAMP ts, 10 v FROM long_sequence(1)) TIMESTAMP(ts) PARTITION BY DAY", context);
            context.setQueryEngine(QueryEngine.BATCH);
            for (String table : new String[]{"late", "empty"}) {
                final StringSink actual = new StringSink();
                TestUtils.printSql(
                        compiler,
                        context,
                        "SELECT ts, sum(v) s FROM " + table + " SAMPLE BY 1s FROM '1970-01-01' TO '2040-01-01T00:00:02' FILL(NULL) LIMIT -3",
                        actual
                );
                TestUtils.assertEquals(
                        "ts\ts\n2039-12-31T23:59:59.000000Z\tnull\n2040-01-01T00:00:00.000000Z\t" + (table.equals("late") ? "10" : "null")
                                + "\n2040-01-01T00:00:01.000000Z\tnull\n",
                        actual
                );
            }
        });
    }

    /**
     * Only early groups pass the filter, or fewer than the LIMIT asks for: the query reads each row of the table once.
     */
    @Test
    public void testLateGroupsDoNotPass() throws Exception {
        run((engine, compiler, context) -> {
            final long[] hourSums = hourlySumsOfT();
            final String groups = "SELECT * FROM (SELECT ts, sum(v) s FROM t WHERE test_latched_counter() SAMPLE BY 1h) WHERE ";
            for (long limit : new long[]{100_000, 10_000, 0}) {
                final List<Integer> matching = new ArrayList<>();
                for (int h = 0; h < 834; h++) {
                    if (hourSums[h] < limit) {
                        matching.add(h);
                    }
                }
                final StringSink expected = new StringSink();
                expected.put("ts\ts\n");
                for (int i = Math.max(0, matching.size() - 3); i < matching.size(); i++) {
                    final int h = matching.get(i);
                    expected.put(formatTs(h * HOUR_MICROS)).put('\t').put(hourSums[h]).put('\n');
                }
                assertRows(compiler, context, groups + "s < " + limit + " LIMIT -3", expected.toString(), true, ROWS);
            }
        });
    }

    @Test
    public void testLimitsAroundTheNumberOfGroups() throws Exception {
        run((engine, compiler, context) -> {
            final long[] tSums = hourlySumsOfT();
            final List<String> tRows = new ArrayList<>(834);
            for (int h = 0; h < 834; h++) {
                final int c = h == 0 ? 59 : h == 833 ? 21 : 60;
                tRows.add(formatTs(h * HOUR_MICROS) + '\t' + tSums[h] + '\t' + c);
            }
            final List<String> uRows = List.of(formatTs(0L) + "\t55\t10");
            final List<String> emptyRows = List.of();
            for (String table : new String[]{"t", "u", "empty"}) {
                final List<String> all = switch (table) {
                    case "t" -> tRows;
                    case "u" -> uRows;
                    default -> emptyRows;
                };
                for (int count : new int[]{0, 1, 2, 833, 834, 835, 100_000}) {
                    final String expected = formatRows("ts\ts\tc", slice(all, -count, 0));
                    assertRows(compiler, context, "SELECT ts, sum(v) s, count() c FROM " + table + " SAMPLE BY 1h LIMIT -" + count, expected, count != 0, ROWS);
                }
            }
        });
    }

    /**
     * SQL defines no order of rows with equal keys, but a LIMIT returns the rows that stand at its places of the full result,
     * from either end, so that pages of it neither repeat nor skip a row.
     */
    @Test
    public void testLimitsReadThePlacesOfTheFullOrder() throws Exception {
        assertLimitsReadThePlacesOfTheFullOrder();
    }

    /**
     * The drivers of a query share frames of a part of a day each.
     */
    @Test
    public void testLimitsReadThePlacesOfTheFullOrderFromManyFrames() throws Exception {
        setProperty(PropertyKey.CAIRO_SQL_PAGE_FRAME_MAX_ROWS, 100);
        assertLimitsReadThePlacesOfTheFullOrder();
    }

    /**
     * A sort leaves rows with equal keys in the order of the table, also where the scan under it reads the table backward
     * for the first key, and those of a join in the order of its first input.
     */
    @Test
    public void testTiesKeepTheOrderOfTheTable() throws Exception {
        run((engine, compiler, context) -> {
            createTies(engine, context);
            final int[] kCounts = new int[3];
            for (int x = 1; x <= TIES_ROWS; x++) {
                kCounts[(x / 4) % 3]++;
            }
            final QueryEngine previousEngine = context.getQueryEngine();
            context.setQueryEngine(QueryEngine.BATCH);
            try {
                final String[] queries = {
                        "SELECT ts, a, v FROM ties ORDER BY ts DESC, a",
                        "SELECT ts, a, v FROM ties WHERE v % 5 > 1 ORDER BY ts DESC, a",
                        "SELECT k, v FROM ties ORDER BY k",
                        "SELECT l.ts ts, l.v v, r.w w FROM ties l ASOF JOIN u r ORDER BY ts DESC",
                        "SELECT l.ts ts, l.v v, r.n n FROM ties l JOIN (SELECT k, count() n FROM ties) r ON l.k = r.k ORDER BY r.n",
                        "SELECT l.ts ts, l.v v, r.n n FROM (SELECT * FROM ties LIMIT 4_900) l JOIN (SELECT k, count() n FROM ties) r ON l.k = r.k ORDER BY ts DESC"
                };
                for (int q = 0; q < queries.length; q++) {
                    final List<String> expected = expectedTiesOrderRows(q, kCounts);
                    Assert.assertEquals(queries[q], expected, lines(compiler, context, queries[q]));
                }
            } finally {
                context.setQueryEngine(previousEngine);
            }
        });
    }

    private static void assertLimitsReadThePlacesOfTheFullOrder() throws Exception {
        run((engine, compiler, context) -> {
            createTies(engine, context);
            // few rows have as many drivers as many
            engine.getBatchTestHooks().setSmallDataShared(true);
            assertLimitsReadThePlacesOfTheFullOrder(compiler, context);
            try (SqlExecutionContextImpl alone = new SqlExecutionContextImpl(engine, 0)) {
                alone.with(context.getSecurityContext(), context.getBindVariableService(), null, -1, SqlExecutionCircuitBreaker.NOOP_CIRCUIT_BREAKER);
                assertLimitsReadThePlacesOfTheFullOrder(compiler, alone);
            }
        });
    }

    private static void assertLimitsReadThePlacesOfTheFullOrder(SqlCompiler compiler, SqlExecutionContext context) throws Exception {
        // the full result, and the number of its first columns that are the keys
        final Object[][] queries = {
                {"SELECT ts, v FROM ties", 1},
                {"SELECT ts, v FROM ties ORDER BY ts", 1},
                {"SELECT ts, v FROM ties ORDER BY ts DESC", 1},
                {"SELECT ts, a, v FROM ties ORDER BY ts, a", 2},
                {"SELECT ts, a, v FROM ties WHERE v % 5 > 1 ORDER BY ts, a DESC", 2},
                {"SELECT ts, a, v FROM ties ORDER BY ts DESC, a", 2},
                {"SELECT a, k, v FROM ties ORDER BY a, k DESC", 2},
                {"SELECT ts + 1 t, -a b, v FROM ties ORDER BY ts, a", 2},
                {"SELECT * FROM (SELECT ts, a, v FROM ties ORDER BY ts DESC LIMIT 4_800) ORDER BY ts, a", 2},
                {"SELECT * FROM (SELECT ts, a, v FROM ties ORDER BY ts DESC LIMIT 4_800) ORDER BY ts DESC, a", 2},
                {"SELECT k, v FROM (SELECT ts, k, v FROM ties ORDER BY ts DESC LIMIT 4_800) ORDER BY k", 1},
                {"SELECT * FROM (SELECT ts, v FROM ties LIMIT 100) ORDER BY ts DESC", 1},
                {"SELECT * FROM (SELECT ts, v FROM ties LIMIT -100) ORDER BY ts DESC", 1},
                {"SELECT * FROM (SELECT k, v FROM ties ORDER BY k LIMIT 50) ORDER BY k DESC", 1},
                {"SELECT ts, v FROM ties LATEST ON ts PARTITION BY k ORDER BY ts DESC", 1},
                {"SELECT l.ts ts, l.v v, r.n n FROM ties l JOIN (SELECT k, count() n FROM ties) r ON l.k = r.k ORDER BY ts DESC", 1},
                // a range from the end under another LIMIT
                {"SELECT * FROM (SELECT ts, a, v FROM ties ORDER BY ts, a LIMIT -5)", 2},
                {"SELECT * FROM (SELECT ts, a, v FROM ties ORDER BY ts, a LIMIT -200, -50)", 2},
                {"SELECT * FROM (SELECT ts, v FROM ties ORDER BY ts LIMIT -5)", 1},
                // groups, of which several have the time of a bucket
                {"SELECT ts, k, count() c FROM ties SAMPLE BY 1h", 1},
                {"SELECT ts, k, count() c FROM ties SAMPLE BY 5m", 1},
                {"SELECT ts, c, k FROM (SELECT ts, k, count() c FROM ties SAMPLE BY 1h) ORDER BY ts, c", 2},
                {"SELECT ts, k, count() c FROM ties SAMPLE BY 1h ORDER BY ts, c", 1},
                {"SELECT ts, k, a, last(v) l FROM ties SAMPLE BY 7m ORDER BY ts", 1},
                {"SELECT ts, k, count() c FROM ties SAMPLE BY 1h ORDER BY ts DESC", 1},
                {"SELECT ts, a, first(v) f FROM ties GROUP BY ts, a ORDER BY ts", 1},
                {"SELECT DISTINCT timestamp_floor('5m', ts) t, k FROM ties ORDER BY t", 1},
        };
        final QueryEngine previousEngine = context.getQueryEngine();
        try {
            context.setQueryEngine(QueryEngine.BATCH);
            for (int q = 0; q < queries.length; q++) {
                final String sql = (String) queries[q][0];
                final int keyCount = (int) queries[q][1];
                final List<String> all = lines(compiler, context, sql);
                Assert.assertEquals(sql, expectedTiesLimitKeys(q), keys(all, keyCount));
                final int count = all.size();
                final int[][] places = {
                        {0, 7}, {3, 9}, {count - 7, count}, {count - 7, count - 2}, {count - 90, count - 1}, {count - 1, count},
                        {count - 4_000, count}, {count - 4_500, count - 100}
                };
                final String[] limits = {"7", "3, 9", "-7", "-7, -2", "-1, -90", "-1", "-4_000", "-4_500, -100"};
                for (int i = 0; i < limits.length; i++) {
                    final String limited = sql + " LIMIT " + limits[i];
                    final List<String> actual = lines(compiler, context, limited);
                    Assert.assertEquals(limited, all.subList(clamp(places[i][0], count), clamp(places[i][1], count)), actual);
                }
            }
        } finally {
            context.setQueryEngine(previousEngine);
        }
    }

    /**
     * Asserts that BATCH returns {@code expected}, reads the table {@code t} backward or not, and at most
     * {@code maxReads} rows of it by {@code test_latched_counter()}.
     */
    private static void assertRows(SqlCompiler compiler, SqlExecutionContext context, String sql, String expected, boolean isBackward, long maxReads) throws Exception {
        final StringSink actual = new StringSink();
        final QueryEngine previousEngine = context.getQueryEngine();
        context.setQueryEngine(QueryEngine.BATCH);
        try (RecordCursorFactory factory = compiler.compile(sql, context).getRecordCursorFactory()) {
            final TextPlanSink plan = new TextPlanSink();
            plan.of(factory, context);
            Assert.assertEquals(sql + '\n' + plan.getSink(), isBackward, plan.getSink().toString().contains(BACKWARD));
            for (int round = 0; round < 3; round++) {
                TestLatchedCounterFunctionFactory.reset(null);
                try (RecordCursor cursor = factory.getCursor(context)) {
                    CursorPrinter.println(cursor, factory.getMetadata(), actual);
                }
                TestUtils.assertEquals(sql, expected, actual);
                actual.clear();
                final long reads = TestLatchedCounterFunctionFactory.getCount();
                Assert.assertTrue(sql + ", reads=" + reads, reads <= maxReads);
            }
        } finally {
            context.setQueryEngine(previousEngine);
        }
    }

    private static void assertSortsByTime(SqlCompiler compiler, SqlExecutionContext context, String sql, boolean isSorted) throws Exception {
        final QueryEngine previousEngine = context.getQueryEngine();
        context.setQueryEngine(QueryEngine.BATCH);
        try (RecordCursorFactory factory = compiler.compile(sql, context).getRecordCursorFactory()) {
            final TextPlanSink plan = new TextPlanSink();
            plan.of(factory, context);
            Assert.assertEquals(sql + '\n' + plan.getSink(), isSorted, SORT_BY_TIME.matcher(plan.getSink()).find());
        } finally {
            context.setQueryEngine(previousEngine);
        }
    }

    private static int clamp(int place, int count) {
        return Math.min(Math.max(place, 0), count);
    }

    private static void createTies(CairoEngine engine, SqlExecutionContext context) throws SqlException {
        engine.execute("""
                CREATE TABLE ties AS (
                    SELECT (x / 3 * 60_000_000)::TIMESTAMP ts, x / 2 % 3 a, x v, ('s' || x / 4 % 3)::SYMBOL k FROM long_sequence(5_000)
                ) TIMESTAMP(ts) PARTITION BY DAY""", context);
    }

    private static List<String> expectedHourlyFillNullPrevFirst(IntPredicate filter) {
        final Map<Long, Long> sumByBucket = new HashMap<>();
        final Map<Long, String> firstByBucket = new HashMap<>();
        long minBucket = Long.MAX_VALUE;
        long maxBucket = Long.MIN_VALUE;
        for (int x = 1; x <= ROWS; x++) {
            if (!filter.test(x)) {
                continue;
            }
            final long bucket = (x / 60L) * HOUR_MICROS;
            minBucket = Math.min(minBucket, bucket);
            maxBucket = Math.max(maxBucket, bucket);
            sumByBucket.merge(bucket, (long) x, Long::sum);
            firstByBucket.putIfAbsent(bucket, x % 3 == 0 ? "w" + x : "");
        }
        final List<String> out = new ArrayList<>();
        String prevFirst = "";
        for (long b = minBucket; b <= maxBucket; b += HOUR_MICROS) {
            final Long s = sumByBucket.get(b);
            if (s != null) {
                prevFirst = firstByBucket.get(b);
                out.add(formatTs(b) + '\t' + s + '\t' + prevFirst);
            } else {
                out.add(formatTs(b) + "\tnull\t" + prevFirst);
            }
        }
        return out;
    }

    private static List<String> expectedHourlyFillS(IntPredicate filter, long fromTs, long toTs, long offsetMicros, boolean isPrev, long scale) {
        final Map<Long, Long> sumByBucket = new HashMap<>();
        long minBucket = Long.MAX_VALUE;
        long maxBucket = Long.MIN_VALUE;
        for (int x = 1; x <= ROWS; x++) {
            if (!filter.test(x)) {
                continue;
            }
            final long ts = x * 60_000_000L;
            if (fromTs != Long.MIN_VALUE && ts < fromTs) {
                continue;
            }
            if (toTs >= 0 && ts >= toTs) {
                continue;
            }
            final long bucket = Math.floorDiv(ts - offsetMicros, HOUR_MICROS) * HOUR_MICROS + offsetMicros;
            minBucket = Math.min(minBucket, bucket);
            maxBucket = Math.max(maxBucket, bucket);
            sumByBucket.merge(bucket, (long) x, Long::sum);
        }
        final long startBucket = fromTs != Long.MIN_VALUE ? fromTs : minBucket;
        final long endBucket = toTs >= 0 ? toTs - HOUR_MICROS : maxBucket;
        final List<String> out = new ArrayList<>();
        String prev = "null";
        for (long b = startBucket; b <= endBucket; b += HOUR_MICROS) {
            final Long s = sumByBucket.get(b);
            if (s != null) {
                final String formatted = Long.toString(s * scale);
                prev = formatted;
                out.add(formatTs(b) + '\t' + formatted);
            } else {
                out.add(formatTs(b) + '\t' + (isPrev ? prev : "null"));
            }
        }
        return out;
    }

    private static List<String> expectedHourlyFillSC(IntPredicate filter, long fromTs, long toTs, long offsetMicros, boolean isPrev, String constCountFill) {
        final Map<Long, Long> sumByBucket = new HashMap<>();
        final Map<Long, Long> countByBucket = new HashMap<>();
        long minBucket = Long.MAX_VALUE;
        long maxBucket = Long.MIN_VALUE;
        for (int x = 1; x <= ROWS; x++) {
            if (!filter.test(x)) {
                continue;
            }
            final long ts = x * 60_000_000L;
            if (fromTs != Long.MIN_VALUE && ts < fromTs) {
                continue;
            }
            if (toTs >= 0 && ts >= toTs) {
                continue;
            }
            final long bucket = Math.floorDiv(ts - offsetMicros, HOUR_MICROS) * HOUR_MICROS + offsetMicros;
            minBucket = Math.min(minBucket, bucket);
            maxBucket = Math.max(maxBucket, bucket);
            sumByBucket.merge(bucket, (long) x, Long::sum);
            countByBucket.merge(bucket, 1L, Long::sum);
        }
        final long startBucket = fromTs != Long.MIN_VALUE ? fromTs : minBucket;
        final long endBucket = toTs >= 0 ? toTs - HOUR_MICROS : maxBucket;
        final List<String> out = new ArrayList<>();
        String prevS = "null";
        String prevC = "null";
        for (long b = startBucket; b <= endBucket; b += HOUR_MICROS) {
            final Long s = sumByBucket.get(b);
            if (s != null) {
                prevS = Long.toString(s);
                prevC = Long.toString(countByBucket.get(b));
                out.add(formatTs(b) + '\t' + prevS + '\t' + prevC);
            } else {
                final String fillS = isPrev ? prevS : "null";
                final String fillC = constCountFill != null ? constCountFill : (isPrev ? prevC : "null");
                out.add(formatTs(b) + '\t' + fillS + '\t' + fillC);
            }
        }
        return out;
    }

    private static String expectedHourSumsRange(long[] hourSums, int lo, int hi) {
        final StringSink sink = new StringSink();
        sink.put("ts\ts\n");
        for (int h = lo; h < hi; h++) {
            sink.put(formatTs(h * HOUR_MICROS)).put('\t').put(hourSums[h]).put('\n');
        }
        return sink.toString();
    }

    private static String expectedMonthlyArrayAgg(String function) {
        final StringSink sink = new StringSink();
        sink.put("ts\tr\n");
        // Month 2 (1970-02-01): x = 44_640..50_000; Month 1 (1970-01-01): x = 1..44_639
        final int[][] months = {
                {44_640, ROWS, 31},
                {1, 44_639, 0}
        };
        for (int[] m : months) {
            final int lo = m[0];
            final int hi = m[1];
            final long count = hi - lo + 1;
            final double[] agg = new double[16];
            if ("max".equals(function)) {
                Arrays.fill(agg, Double.NEGATIVE_INFINITY);
            } else if ("min".equals(function)) {
                Arrays.fill(agg, Double.POSITIVE_INFINITY);
            }
            for (int v = lo; v <= hi; v++) {
                final double[] row = {v, v % 7, v % 11, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, -v};
                for (int i = 0; i < 16; i++) {
                    switch (function) {
                        case "avg", "sum" -> agg[i] += row[i];
                        case "max" -> agg[i] = Math.max(agg[i], row[i]);
                        case "min" -> agg[i] = Math.min(agg[i], row[i]);
                        default -> throw new AssertionError(function);
                    }
                }
            }
            if ("avg".equals(function)) {
                for (int i = 0; i < 16; i++) {
                    agg[i] /= count;
                }
            }
            sink.put(formatTs(m[2] * DAY_MICROS)).put("\t[");
            for (int i = 0; i < 16; i++) {
                if (i > 0) {
                    sink.put(',');
                }
                sink.put(agg[i]);
            }
            sink.put("]\n");
        }
        return sink.toString();
    }

    private static List<String> expectedTiesLimitKeys(int queryIndex) {
        final List<Integer> allXs = new ArrayList<>(TIES_ROWS);
        for (int x = 1; x <= TIES_ROWS; x++) {
            allXs.add(x);
        }
        final List<Integer> tail4800 = new ArrayList<>(4_800);
        for (int x = 201; x <= TIES_ROWS; x++) {
            tail4800.add(x);
        }
        return switch (queryIndex) {
            case 0, 1 -> allXs.stream().map(x -> formatTs((x / 3L) * 60_000_000L)).toList();
            case 2, 15 -> {
                allXs.sort(Comparator.comparingLong((Integer x) -> x / 3L).reversed());
                yield allXs.stream().map(x -> formatTs((x / 3L) * 60_000_000L)).toList();
            }
            case 3 -> {
                allXs.sort(Comparator.comparingLong((Integer x) -> x / 3L).thenComparingInt(x -> (x / 2) % 3));
                yield allXs.stream().map(x -> formatTs((x / 3L) * 60_000_000L) + '\t' + ((x / 2) % 3)).toList();
            }
            case 4 -> {
                final List<Integer> filtered = allXs.stream().filter(x -> x % 5 > 1).collect(ArrayList::new, ArrayList::add, ArrayList::addAll);
                filtered.sort(Comparator.comparingLong((Integer x) -> x / 3L).thenComparing(Comparator.comparingInt((Integer x) -> (x / 2) % 3).reversed()));
                yield filtered.stream().map(x -> formatTs((x / 3L) * 60_000_000L) + '\t' + ((x / 2) % 3)).toList();
            }
            case 5 -> {
                allXs.sort(Comparator.comparingLong((Integer x) -> x / 3L).reversed().thenComparingInt(x -> (x / 2) % 3));
                yield allXs.stream().map(x -> formatTs((x / 3L) * 60_000_000L) + '\t' + ((x / 2) % 3)).toList();
            }
            case 6 -> {
                allXs.sort(Comparator.comparingInt((Integer x) -> (x / 2) % 3).thenComparing(Comparator.comparingInt((Integer x) -> (x / 4) % 3).reversed()));
                yield allXs.stream().map(x -> ((x / 2) % 3) + "\ts" + ((x / 4) % 3)).toList();
            }
            case 7 -> {
                allXs.sort(Comparator.comparingLong((Integer x) -> x / 3L).thenComparingInt(x -> (x / 2) % 3));
                yield allXs.stream().map(x -> formatTs((x / 3L) * 60_000_000L + 1L) + '\t' + (-((x / 2) % 3))).toList();
            }
            case 8 -> {
                tail4800.sort(Comparator.comparingLong((Integer x) -> x / 3L).thenComparingInt(x -> (x / 2) % 3));
                yield tail4800.stream().map(x -> formatTs((x / 3L) * 60_000_000L) + '\t' + ((x / 2) % 3)).toList();
            }
            case 9 -> {
                tail4800.sort(Comparator.comparingLong((Integer x) -> x / 3L).reversed().thenComparingInt(x -> (x / 2) % 3));
                yield tail4800.stream().map(x -> formatTs((x / 3L) * 60_000_000L) + '\t' + ((x / 2) % 3)).toList();
            }
            case 10 -> {
                tail4800.sort(Comparator.comparingInt((Integer x) -> (x / 4) % 3));
                yield tail4800.stream().map(x -> "s" + ((x / 4) % 3)).toList();
            }
            case 11 -> {
                final List<Integer> first100 = new ArrayList<>(allXs.subList(0, 100));
                first100.sort(Comparator.comparingLong((Integer x) -> x / 3L).reversed());
                yield first100.stream().map(x -> formatTs((x / 3L) * 60_000_000L)).toList();
            }
            case 12 -> {
                final List<Integer> last100 = new ArrayList<>(allXs.subList(TIES_ROWS - 100, TIES_ROWS));
                last100.sort(Comparator.comparingLong((Integer x) -> x / 3L).reversed());
                yield last100.stream().map(x -> formatTs((x / 3L) * 60_000_000L)).toList();
            }
            case 13 -> Collections.nCopies(50, "s0");
            case 14 -> {
                final long[] latestTs = new long[3];
                for (int x = 1; x <= TIES_ROWS; x++) {
                    latestTs[(x / 4) % 3] = (x / 3L) * 60_000_000L;
                }
                Arrays.sort(latestTs);
                yield List.of(formatTs(latestTs[2]), formatTs(latestTs[1]), formatTs(latestTs[0]));
            }
            case 16 -> {
                allXs.sort(Comparator.comparingLong((Integer x) -> x / 3L).thenComparingInt(x -> (x / 2) % 3));
                yield allXs.subList(TIES_ROWS - 5, TIES_ROWS).stream().map(x -> formatTs((x / 3L) * 60_000_000L) + '\t' + ((x / 2) % 3)).toList();
            }
            case 17 -> {
                allXs.sort(Comparator.comparingLong((Integer x) -> x / 3L).thenComparingInt(x -> (x / 2) % 3));
                yield allXs.subList(TIES_ROWS - 200, TIES_ROWS - 50).stream().map(x -> formatTs((x / 3L) * 60_000_000L) + '\t' + ((x / 2) % 3)).toList();
            }
            case 18 ->
                    allXs.subList(TIES_ROWS - 5, TIES_ROWS).stream().map(x -> formatTs((x / 3L) * 60_000_000L)).toList();
            case 19, 22 -> expectedTiesSampledKeys(HOUR_MICROS, false, false, false);
            case 20, 26 -> expectedTiesSampledKeys(5L * 60_000_000L, false, false, false);
            case 21 -> expectedTiesSampledKeys(HOUR_MICROS, true, false, false);
            case 23 -> expectedTiesSampledKeys(7L * 60_000_000L, false, true, false);
            case 24 -> expectedTiesSampledKeys(HOUR_MICROS, false, false, true);
            case 25 -> {
                final TreeMap<Long, Set<Integer>> groups = new TreeMap<>();
                for (int x = 1; x <= TIES_ROWS; x++) {
                    groups.computeIfAbsent((x / 3L) * 60_000_000L, _ -> new HashSet<>()).add((x / 2) % 3);
                }
                final List<String> out = new ArrayList<>();
                for (Map.Entry<Long, Set<Integer>> e : groups.entrySet()) {
                    final String ts = formatTs(e.getKey());
                    for (int i = 0; i < e.getValue().size(); i++) {
                        out.add(ts);
                    }
                }
                yield out;
            }
            default -> throw new AssertionError(queryIndex);
        };
    }

    private static List<String> expectedTiesOrderRows(int queryIndex, int[] kCounts) {
        final List<Integer> xs = new ArrayList<>(TIES_ROWS);
        final int maxX = queryIndex == 5 ? 4_900 : TIES_ROWS;
        for (int x = 1; x <= maxX; x++) {
            if (queryIndex == 1 && x % 5 <= 1) {
                continue;
            }
            xs.add(x);
        }
        return switch (queryIndex) {
            case 0, 1 -> {
                xs.sort(Comparator.comparingLong((Integer x) -> x / 3L).reversed()
                        .thenComparingInt(x -> (x / 2) % 3)
                        .thenComparingInt(x -> x));
                yield xs.stream().map(x -> formatTs((x / 3L) * 60_000_000L) + '\t' + ((x / 2) % 3) + '\t' + x).toList();
            }
            case 2 -> {
                xs.sort(Comparator.comparingInt((Integer x) -> (x / 4) % 3).thenComparingInt(x -> x));
                yield xs.stream().map(x -> "s" + ((x / 4) % 3) + '\t' + x).toList();
            }
            case 3 -> {
                xs.sort(Comparator.comparingLong((Integer x) -> x / 3L).reversed().thenComparingInt(x -> x));
                yield xs.stream().map(x -> {
                    final int m = x / 3;
                    final String w = m == 0 ? "" : "w" + Math.min(10, m);
                    return formatTs(m * 60_000_000L) + '\t' + x + '\t' + w;
                }).toList();
            }
            case 4 -> {
                xs.sort(Comparator.comparingInt((Integer x) -> kCounts[(x / 4) % 3]).thenComparingInt(x -> x));
                yield xs.stream().map(x -> formatTs((x / 3L) * 60_000_000L) + '\t' + x + '\t' + kCounts[(x / 4) % 3]).toList();
            }
            case 5 -> {
                xs.sort(Comparator.comparingLong((Integer x) -> x / 3L).reversed().thenComparingInt(x -> x));
                yield xs.stream().map(x -> formatTs((x / 3L) * 60_000_000L) + '\t' + x + '\t' + kCounts[(x / 4) % 3]).toList();
            }
            default -> throw new AssertionError(queryIndex);
        };
    }

    private static List<String> expectedTiesSampledKeys(long bucketMicros, boolean includeCount, boolean includeA, boolean isDesc) {
        final TreeMap<Long, Map<Integer, Integer>> buckets = new TreeMap<>(isDesc ? Comparator.<Long>reverseOrder() : Comparator.naturalOrder());
        for (int x = 1; x <= TIES_ROWS; x++) {
            final long bucket = ((x / 3L) * 60_000_000L / bucketMicros) * bucketMicros;
            final int key = includeA ? ((x / 4) % 3) * 3 + ((x / 2) % 3) : (x / 4) % 3;
            buckets.computeIfAbsent(bucket, _ -> new HashMap<>()).merge(key, 1, Integer::sum);
        }
        final List<String> out = new ArrayList<>();
        for (Map.Entry<Long, Map<Integer, Integer>> e : buckets.entrySet()) {
            final String ts = formatTs(e.getKey());
            if (includeCount) {
                final List<Integer> counts = new ArrayList<>(e.getValue().values());
                Collections.sort(counts);
                for (int c : counts) {
                    out.add(ts + '\t' + c);
                }
            } else {
                for (int i = 0; i < e.getValue().size(); i++) {
                    out.add(ts);
                }
            }
        }
        return out;
    }

    private static String formatRows(String header, List<String> rows) {
        final StringSink sink = new StringSink();
        sink.put(header).put('\n');
        for (String row : rows) {
            sink.put(row).put('\n');
        }
        return sink.toString();
    }

    private static String formatTs(long micros) {
        final StringSink sink = new StringSink();
        MicrosTimestampDriver.INSTANCE.append(sink, micros);
        return sink.toString();
    }

    private static long[] hourlySumsOfT() {
        return hourlySumsOfT(_ -> true);
    }

    private static long[] hourlySumsOfT(IntPredicate filter) {
        final long[] sums = new long[834];
        for (int x = 1; x <= ROWS; x++) {
            if (filter.test(x)) {
                sums[x / 60] += x;
            }
        }
        return sums;
    }

    private static List<String> slice(List<String> rows, int lo, int hi) {
        if (lo == 0 && hi == 0) {
            return List.of();
        }
        final int n = rows.size();
        final int start = clamp(lo < 0 ? n + lo : lo, n);
        final int end = clamp(hi <= 0 ? n + hi : hi, n);
        return start >= end ? List.of() : rows.subList(start, end);
    }

    private static List<String> keys(List<String> lines, int keyCount) {
        return lines.stream().map(line -> String.join("\t", Arrays.copyOf(line.split("\t"), keyCount))).toList();
    }

    /**
     * The most rows that a query reads whose last groups lie in the last {@code days} days, each a morsel of 1,440 rows:
     * while the LIMIT takes the last of these morsels, the five drivers may be at any of the 20 from there on, four for
     * each, however long the consumer takes.
     */
    private static int lastRows(int days) {
        return (days - 1 + 5 * 4) * 1_440;
    }

    private static List<String> lines(SqlCompiler compiler, SqlExecutionContext context, String sql) throws Exception {
        final StringSink rows = new StringSink();
        TestUtils.printSql(compiler, context, sql, rows);
        return rows.toString().lines().skip(1).toList();
    }

    private static void run(CustomisableRunnable runnable) throws Exception {
        assertMemoryLeak(() -> TestUtils.execute(new TestWorkerPool("groups", 4, Metrics.DISABLED, WorkerPoolMode.FIBER_HOST), (engine, compiler, context) -> {
            engine.execute("""
                    CREATE TABLE t AS (
                        SELECT (x * 60_000_000)::TIMESTAMP ts, x v, CASE WHEN x % 3 = 0 THEN x END n, ('s' || x % 5)::SYMBOL k, ('w' || x)::VARCHAR w
                        FROM long_sequence(50_000)
                    ) TIMESTAMP(ts) PARTITION BY DAY""", context);
            engine.execute("CREATE TABLE u AS (SELECT * FROM t LIMIT 10) TIMESTAMP(ts) PARTITION BY DAY", context);
            engine.execute("CREATE TABLE empty AS (SELECT * FROM t WHERE false) TIMESTAMP(ts) PARTITION BY DAY", context);
            runnable.run(engine, compiler, context);
        }, configuration, LOG));
    }
}
