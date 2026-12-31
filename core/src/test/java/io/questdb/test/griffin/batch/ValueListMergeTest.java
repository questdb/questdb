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

import io.questdb.cairo.CairoConfiguration;
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.ImplicitCastException;
import io.questdb.cairo.MicrosTimestampDriver;
import io.questdb.cairo.sql.Function;
import io.questdb.cairo.sql.Record;
import io.questdb.griffin.FunctionFactoryDescriptor;
import io.questdb.griffin.QueryEngine;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.batch.expr.HostFunctionFactory;
import io.questdb.griffin.engine.functions.BooleanFunction;
import io.questdb.griffin.engine.functions.IntFunction;
import io.questdb.std.IntList;
import io.questdb.std.Numbers;
import io.questdb.std.ObjList;
import io.questdb.std.str.StringSink;
import io.questdb.test.AbstractCairoTest;
import io.questdb.test.tools.TestUtils;
import org.junit.Assert;
import org.junit.Test;

import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * The batch engine merges the tests of one value against constants into one list.
 */
public class ValueListMergeTest extends AbstractCairoTest {

    @Test
    public void testChainOfManyValues() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t AS (SELECT x, ('s' || x)::SYMBOL sym FROM long_sequence(200))");
            final StringBuilder excluded = new StringBuilder("sym != 's1'");
            final StringBuilder listed = new StringBuilder("x = 1");
            for (int i = 2; i <= 20_000; i++) {
                if (i % 2 == 0) {
                    excluded.append(" AND sym != 's").append(i).append('\'');
                } else {
                    listed.append(" OR ").append(i).append(" = x");
                }
            }
            final QueryEngine previous = sqlExecutionContext.getQueryEngine();
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            try {
                assertQuery("SELECT count(), sum(x) FROM t WHERE " + excluded).noLeakCheck().noRandomAccess().sizeMayVary().returns("""
                        count\tsum
                        99\t9999
                        """);
                assertQuery("SELECT count(), sum(x) FROM t WHERE " + listed).noLeakCheck().noRandomAccess().sizeMayVary().returns("""
                        count\tsum
                        100\t10000
                        """);
            } finally {
                sqlExecutionContext.setQueryEngine(previous);
            }
        });
    }

    @Test
    public void testEveryTypeDecidesAlike() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t (x INT, b BYTE, sh SHORT, i INT, l LONG, c CHAR, ip IPv4, u UUID, h LONG256, s STRING, v VARCHAR, y SYMBOL)");
            execute("""
                    INSERT INTO t VALUES
                    (1, 0, 0, 0, 0, 'a', '0.0.0.1', '11111111-1111-1111-1111-111111111111', 0x00, '', '', ''),
                    (2, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL),
                    (3, -128, -32768, -2147483647, -9223372036854775807, 'b', '255.255.255.255', '22222222-2222-2222-2222-222222222222', 0x01, 'a', 'a', 'a'),
                    (4, 127, 32767, 2147483647, 9223372036854775807, 'z', '128.0.0.0', '33333333-3333-3333-3333-333333333333', 0xff, 'b', 'b', 'b'),
                    (5, 1, 1, 1, 1, 'ż', '1.1.1.1', 'ffffffff-ffff-ffff-ffff-ffffffffffff', 0x02, 'żółć 😀', 'żółć 😀', 'żółć 😀'),
                    (6, 5, 5, 5, 5, '5', '0.0.0.5', '55555555-5555-5555-5555-555555555555', 0x05, 'a text of more than twelve bytes', 'a text of more than twelve bytes', 'a text of more than twelve bytes')
                    """);
            assertMerged("b",
                    new String[]{"0", "0", "-128", "127", "1", "5"},
                    new boolean[]{true, true, true, true, false, false},
                    "0", "-128", "127", "300", "null::INT");
            assertMerged("sh",
                    new String[]{"0", "0", "-32768", "32767", "1", "5"},
                    new boolean[]{true, true, true, true, false, false},
                    "0", "-32768", "32767", "70000", "null::INT");
            assertMerged("i",
                    new String[]{"0", "null", "-2147483647", "2147483647", "1", "5"},
                    new boolean[]{true, true, true, true, false, true},
                    "0", "-2147483647", "2147483647", "5L", "null");
            assertMerged("l",
                    new String[]{"0", "null", "-9223372036854775807", "9223372036854775807", "1", "5"},
                    new boolean[]{true, true, true, true, false, false},
                    "0", "-9223372036854775807", "9223372036854775807", "null::INT", "null");
            assertMerged("i + 1",
                    new String[]{"1", "null", "-2147483646", "null", "2", "6"},
                    new boolean[]{true, true, false, true, true, true},
                    "1", "6", "null", "2::SHORT", "3::BYTE");
            assertMerged("c",
                    new String[]{"a", "", "b", "z", "\u017c", "5"},
                    new boolean[]{true, false, false, false, true, true},
                    "'a'", "'\u017c'", "'5'", "'q'");
            assertMerged("ip",
                    new String[]{"0.0.0.1", "", "255.255.255.255", "128.0.0.0", "1.1.1.1", "0.0.0.5"},
                    new boolean[]{true, false, true, false, true, false},
                    "'0.0.0.1'", "'255.255.255.255'", "'1.1.1.1'::IPv4", "'9.9.9.9'");
            assertMerged("u",
                    new String[]{
                            "11111111-1111-1111-1111-111111111111", "",
                            "22222222-2222-2222-2222-222222222222", "33333333-3333-3333-3333-333333333333",
                            "ffffffff-ffff-ffff-ffff-ffffffffffff", "55555555-5555-5555-5555-555555555555"
                    },
                    new boolean[]{true, false, false, false, true, false},
                    "'11111111-1111-1111-1111-111111111111'", "'ffffffff-ffff-ffff-ffff-ffffffffffff'::UUID",
                    "'99999999-9999-9999-9999-999999999999'");
            assertMerged("h",
                    new String[]{"0x00", "", "0x01", "0xff", "0x02", "0x05"},
                    new boolean[]{true, false, false, true, false, true},
                    "0x00", "0xff", "0x05", "0x77");
            final String[] textVals = {"", "", "a", "b", "\u017c\u00f3\u0142\u0107 \uD83D\uDE00", "a text of more than twelve bytes"};
            final boolean[] textMatches = {true, true, true, false, true, true};
            for (String key : new String[]{"s", "v", "y", "lower(s)"}) {
                assertMerged(key, textVals, textMatches,
                        "''", "'a'", "'\u017c\u00f3\u0142\u0107 \uD83D\uDE00'", "'a text of more than twelve bytes'::VARCHAR", "null", "'A'", "'absent'");
            }
            assertMerged("upper(v)",
                    new String[]{"", "", "A", "B", "\u017b\u00d3\u0141\u0106 \uD83D\uDE00", "A TEXT OF MORE THAN TWELVE BYTES"},
                    new boolean[]{true, true, true, false, false, false},
                    "''", "'a'", "'\u017c\u00f3\u0142\u0107 \uD83D\uDE00'", "'a text of more than twelve bytes'::VARCHAR", "null", "'A'", "'absent'");
        });
    }

    @Test
    public void testJoinConditionsOverColumnsThatNothingElseReads() throws Exception {
        assertMemoryLeak(() -> {
            createSmallTable();
            final int n = 300;
            final int[] ti = new int[n];
            final long[] tl = new long[n];
            final String[] ts = new String[n];
            final long[] tts = new long[n];
            for (int x = 1; x <= n; x++) {
                ti[x - 1] = x % 10;
                tl[x - 1] = x % 7;
                ts[x - 1] = x % 3 == 0 ? "a" : x % 3 == 1 ? "b" : "c";
                tts[x - 1] = x * 43_200_000_000L;
            }

            // Q1: FULL JOIN + INNER JOIN WHERE a.s <> 'a' AND a.s <> 'b'
            final long[] q1Counts = new long[7];
            for (int b = 0; b < n; b++) {
                long aMatches = 0;
                long cMatches = 0;
                for (int a = 0; a < n; a++) {
                    if (ti[a] == ti[b] && !ts[a].equals("a") && !ts[a].equals("b")) {
                        aMatches++;
                    }
                    if (ti[a] == ti[b]) {
                        cMatches++;
                    }
                }
                q1Counts[(int) tl[b]] += aMatches * cMatches;
            }
            assertBatch("SELECT b.l, count() r FROM t a FULL JOIN t b ON a.i = b.i JOIN t c ON c.i = b.i WHERE a.s <> 'a' AND a.s <> 'b' ORDER BY 1",
                    formatBucketCounts(q1Counts, -1));

            // Q2: RIGHT JOIN ON a.i = b.i AND (a.l + b.l = 3 OR a.l + b.l = 4)
            final long[] q2Counts = new long[7];
            for (int b = 0; b < n; b++) {
                long matches = 0;
                for (int a = 0; a < n; a++) {
                    final long sum = tl[a] + tl[b];
                    if (ti[a] == ti[b] && (sum == 3 || sum == 4)) {
                        matches++;
                    }
                }
                q2Counts[(int) tl[b]] += Math.max(1, matches);
            }
            assertBatch("SELECT b.l, count() r FROM t a RIGHT JOIN t b ON a.i = b.i AND (a.l + b.l = 3 OR a.l + b.l = 4) ORDER BY 1",
                    formatBucketCounts(q2Counts, -1));

            // Q3: FULL JOIN ON a.i = b.i WHERE a.l + b.l = 3 OR a.l + b.l = 4 OR a.l + b.l IS NULL
            final long[] q3Counts = new long[7];
            for (int b = 0; b < n; b++) {
                for (int a = 0; a < n; a++) {
                    final long sum = tl[a] + tl[b];
                    if (ti[a] == ti[b] && (sum == 3 || sum == 4)) {
                        q3Counts[(int) tl[b]]++;
                    }
                }
            }
            assertBatch("SELECT b.l, count() r FROM t a FULL JOIN t b ON a.i = b.i WHERE a.l + b.l = 3 OR a.l + b.l = 4 OR a.l + b.l IS NULL ORDER BY 1",
                    formatBucketCounts(q3Counts, -1));

            // Q4: CROSS JOIN UNNEST(ARRAY[1.0, 2.0, 3.0]) LEFT JOIN t b ON a.i = b.i AND (u.x::INT = 1 OR u.x::INT = 2)
            final long[] q4Counts = new long[7];
            long q4NullCount = 0;
            for (int a = 0; a < n; a++) {
                for (int ux = 1; ux <= 3; ux++) {
                    if (ux == 1 || ux == 2) {
                        for (int b = 0; b < n; b++) {
                            if (ti[a] == ti[b]) {
                                q4Counts[(int) tl[b]]++;
                            }
                        }
                    } else {
                        q4NullCount++;
                    }
                }
            }
            assertBatch("SELECT b.l, count() r FROM t a CROSS JOIN UNNEST(ARRAY[1.0, 2.0, 3.0]) u(x) LEFT JOIN t b ON a.i = b.i AND (u.x::INT = 1 OR u.x::INT = 2) ORDER BY 1",
                    formatBucketCounts(q4Counts, q4NullCount));

            // Q5: WINDOW JOIN RANGE BETWEEN 9 days PRECEDING AND 9 days FOLLOWING (defaults to INCLUDE PREVAILING)
            final long nineDays = 9L * 86_400_000_000L;
            final List<long[]> wjRows = new ArrayList<>(n);
            for (int a = 0; a < n; a++) {
                final long lo = tts[a] - nineDays;
                final long hi = tts[a] + nineDays;
                long sum = 0;
                boolean hasMatch = false;
                boolean hasAtLo = false;
                int prevB = -1;
                for (int b = 0; b < n; b++) {
                    if (ti[a] != ti[b] || (!ts[b].equals("a") && !ts[b].equals("b"))) {
                        continue;
                    }
                    if (tts[b] < lo) {
                        prevB = b;
                    } else if (tts[b] <= hi) {
                        if (tts[b] == lo) {
                            hasAtLo = true;
                        }
                        sum += tl[b];
                        hasMatch = true;
                    }
                }
                if (!hasAtLo && prevB >= 0) {
                    sum += tl[prevB];
                    hasMatch = true;
                }
                wjRows.add(new long[]{tl[a], hasMatch ? sum : Numbers.LONG_NULL});
            }
            wjRows.sort(Comparator.comparingLong((long[] r) -> r[0]).thenComparingLong(r -> r[1]));
            final StringSink wjExpected = new StringSink();
            wjExpected.put("l\tr\n");
            for (long[] row : wjRows) {
                wjExpected.put(row[0]).put('\t').put(row[1]).put('\n');
            }
            // the other joins read their columns the same way
            assertBatch("SELECT a.l, sum(b.l) r FROM t a WINDOW JOIN t b ON a.i = b.i AND (b.s = 'a' OR b.s = 'b') "
                    + "RANGE BETWEEN 9 days PRECEDING AND 9 days FOLLOWING ORDER BY 1, 2", wjExpected.toString());
        });
    }

    @Test
    public void testListTakesThePlaceOfItsFirstTest() throws Exception {
        assertMemoryLeak(() -> {
            createSmallTable();
            final List<int[]> q1Rows = new ArrayList<>();
            final List<int[]> q2Rows = new ArrayList<>();
            for (int x = 1; x <= 300; x++) {
                final int i = x % 10;
                final int l = x % 7;
                final String s = x % 3 == 0 ? "a" : x % 3 == 1 ? "b" : "c";
                if (i != 1 && l > 0 && i != 2 && i != 3 && !s.equals("a") && i != 4 && !s.equals("b")) {
                    q1Rows.add(new int[]{i, l, x});
                }
                if (i == 1 || s.equals("a") || i == 2 || i == 3 || l > 5) {
                    q2Rows.add(new int[]{i, l, x});
                }
            }
            assertBatchPlan("SELECT * FROM t WHERE i != 1 AND l > 0 AND i NOT IN (2, 3) AND s != 'a' AND 4 != i AND s != 'b'",
                    "filter: i NOT IN (1, 2, 3, 4) AND l > 0 AND s NOT IN ('a', 'b')",
                    formatSmallTableRows(q1Rows));
            assertBatchPlan("SELECT * FROM t WHERE i = 1 OR s = 'a' OR i IN (2, 3) OR l > 5",
                    "filter: i IN (1, 2, 3) OR s = 'a' OR l > 5",
                    formatSmallTableRows(q2Rows));
        });
    }

    @Test
    public void testNestedChains() throws Exception {
        assertMemoryLeak(() -> {
            createSmallTable();
            final List<int[]> all = new ArrayList<>(300);
            for (int x = 1; x <= 300; x++) {
                all.add(new int[]{x % 10, x % 7, x});
            }
            all.sort(Comparator.comparingInt((int[] r) -> r[0]).thenComparingInt(r -> r[1]).thenComparingInt(r -> r[2]));

            // Q1: CASE WHEN
            final StringSink q1 = new StringSink();
            q1.put("i\tr\n");
            for (int[] row : all) {
                final int i = row[0];
                final String r = (i == 1 || i == 2) ? "low" : (i != 3 && i != 4) ? "other" : "high";
                q1.put(i).put('\t').put(r).put('\n');
            }
            assertBatch("SELECT i, CASE WHEN i = 1 OR i = 2 THEN 'low' WHEN i != 3 AND i != 4 THEN 'other' ELSE 'high' END r FROM t ORDER BY i, l", q1.toString());

            // Q2: Nested AND/OR filter
            final StringSink q2 = new StringSink();
            q2.put("i\tl\n");
            for (int[] row : all) {
                final int i = row[0];
                final int l = row[1];
                final int x = row[2];
                final String s = x % 3 == 0 ? "a" : x % 3 == 1 ? "b" : "c";
                if (((i == 1 || i == 2) && l != 3) && (l != 4 && (s.equals("a") || s.equals("b") || i == 7))) {
                    q2.put(i).put('\t').put(l).put('\n');
                }
            }
            assertBatch("SELECT i, l FROM t WHERE ((i = 1 OR i = 2) AND l != 3) AND (l != 4 AND (s = 'a' OR s = 'b' OR i = 7)) ORDER BY i, l", q2.toString());

            // Q3: FILTER on aggregate with NOT (i = 1 OR i = 2)
            final long[] q3Sums = new long[10];
            for (int x = 1; x <= 300; x++) {
                final int i = x % 10;
                if (i != 1 && i != 2 && (x % 3 == 0 || x % 3 == 1)) {
                    q3Sums[i] += x % 7;
                }
            }
            final StringSink q3 = new StringSink();
            q3.put("i\tr\n");
            for (int i = 0; i < 10; i++) {
                if (i != 1 && i != 2) {
                    q3.put(i).put('\t').put(q3Sums[i]).put('\n');
                }
            }
            assertBatch("SELECT i, sum(l) FILTER (WHERE s = 'a' OR s = 'b') r FROM t WHERE NOT (i = 1 OR i = 2) ORDER BY i", q3.toString());

            // Q4: LEFT JOIN with expression OR
            final List<long[]> q4Rows = new ArrayList<>();
            for (int a = 1; a <= 300; a++) {
                final int ai = a % 10;
                final long al = a % 7;
                boolean matched = false;
                for (int b = 1; b <= 300; b++) {
                    final long bl = b % 7;
                    if (b % 10 == ai && (al + bl == 3 || al + bl == 4)) {
                        q4Rows.add(new long[]{ai, bl});
                        matched = true;
                    }
                }
                if (!matched) {
                    q4Rows.add(new long[]{ai, Numbers.LONG_NULL});
                }
            }
            q4Rows.sort(Comparator.comparingLong((long[] r) -> r[0]).thenComparingLong(r -> r[1]));
            final StringSink q4 = new StringSink();
            q4.put("i\tl\n");
            for (long[] row : q4Rows) {
                q4.put(row[0]).put('\t').put(row[1]).put('\n');
            }
            assertBatch("SELECT a.i, b.l FROM t a LEFT JOIN t b ON a.i = b.i AND (a.l + b.l = 3 OR a.l + b.l = 4) ORDER BY 1, 2", q4.toString());
        });
    }

    @Test
    public void testTestsThatAListDecidesOtherwiseStay() throws Exception {
        assertMemoryLeak(() -> {
            createSmallTable();
            for (String chain : new String[]{
                    // equal within a tolerance
                    "d = 1.0 OR d = 2.0",
                    // a list reads the text as a day
                    "ts = '1970-01-01' OR ts = '1970-01-02'",
                    // a value for each test
                    "rnd_int(1, 9, 0) = 1 OR rnd_int(1, 9, 0) = 2",
                    // no constants
                    "i = l OR i = l + 1",
                    "i = 1 OR l = 1",
                    "i = 1 AND i = 2",
                    "i != 1 OR i != 2"
            }) {
                TestUtils.assertNotContains(batchPlan("SELECT * FROM t WHERE " + chain), " IN (");
            }
            final List<int[]> dRows = new ArrayList<>();
            for (int x = 1; x <= 300; x++) {
                final int d = x % 5;
                if (d == 1 || d == 2) {
                    dRows.add(new int[]{x % 10, x % 7});
                }
            }
            dRows.sort(Comparator.comparingInt((int[] r) -> r[0]).thenComparingInt(r -> r[1]));
            final StringSink dExpected = new StringSink();
            dExpected.put("i\tl\n");
            for (int[] row : dRows) {
                dExpected.put(row[0]).put('\t').put(row[1]).put('\n');
            }
            assertBatch("SELECT i, l FROM t WHERE d = 1.00000000001 OR d = 2.0 ORDER BY i, l", dExpected.toString());
            assertBatch("SELECT i, l FROM t WHERE ts = '1970-01-01' OR ts = '1970-01-02' ORDER BY i, l", """
                    i\tl
                    2\t2
                    """);
        });
    }

    @Test
    public void testObservedAndFallibleBarriersAndOverriddenNotIn() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t (id INT, i INT, s STRING)");
            execute("INSERT INTO t VALUES (1, 1, '1'), (2, 2, 'bad'), (3, 3, '3'), (4, 1, 'bad'), (5, 2, '2')");

            final AtomicInteger valCalls = new AtomicInteger();
            final AtomicInteger predCalls = new AtomicInteger();
            final ObjList<FunctionFactoryDescriptor> valDesc = new ObjList<>();
            valDesc.add(new FunctionFactoryDescriptor(new HostFunctionFactory() {
                @Override
                public boolean canReadAhead() {
                    return false;
                }

                @Override
                public Constness getConstness() {
                    return Constness.ARGUMENTS;
                }

                @Override
                public int getResultType(IntList argTypes) {
                    return ColumnType.INT;
                }

                @Override
                public String getSignature() {
                    return "obs_val(I)";
                }

                @Override
                public Function newInstance(int position, ObjList<Function> args, IntList argPositions, CairoConfiguration configuration, SqlExecutionContext executionContext) {
                    final Function arg = args.getQuick(0);
                    return new IntFunction() {
                        @Override
                        public int getInt(Record rec) {
                            valCalls.incrementAndGet();
                            return arg.getInt(rec);
                        }
                    };
                }
            }));
            final ObjList<FunctionFactoryDescriptor> predDesc = new ObjList<>();
            predDesc.add(new FunctionFactoryDescriptor(new HostFunctionFactory() {
                @Override
                public boolean canReadAhead() {
                    return false;
                }

                @Override
                public Constness getConstness() {
                    return Constness.ARGUMENTS;
                }

                @Override
                public int getResultType(IntList argTypes) {
                    return ColumnType.BOOLEAN;
                }

                @Override
                public String getSignature() {
                    return "obs_pred(I)";
                }

                @Override
                public Function newInstance(int position, ObjList<Function> args, IntList argPositions, CairoConfiguration configuration, SqlExecutionContext executionContext) {
                    final Function arg = args.getQuick(0);
                    return new BooleanFunction() {
                        @Override
                        public boolean getBool(Record rec) {
                            predCalls.incrementAndGet();
                            return arg.getInt(rec) == 99;
                        }
                    };
                }
            }));
            engine.getFunctionFactoryCache().getFactories().put("obs_val", valDesc);
            engine.getFunctionFactoryCache().getFactories().put("obs_pred", predDesc);
            try {
                // M1a: observed key must NOT merge obs_val(i) = 1 OR obs_val(i) = 2 into IN
                final String obsKeySql = "SELECT id FROM t WHERE obs_val(i) = 1 OR obs_val(i) = 2 ORDER BY id";
                TestUtils.assertNotContains(batchPlan(obsKeySql), " IN (");
                final StringSink actual = new StringSink();
                valCalls.set(0);
                printBatch(obsKeySql, actual);
                TestUtils.assertEquals(obsKeySql, "id\n1\n2\n4\n5\n", actual);
                // Rows 1,4 short-circuit after 1 call; rows 2,3,5 evaluate both terms (2 calls each) => 8 calls.
                Assert.assertEquals(8, valCalls.get());

                // M1b: non-adjacent tests must NOT merge across an observed OR/AND barrier
                final String obsOrBarrier = "SELECT id FROM t WHERE i = 1 OR obs_pred(i) OR i = 2 ORDER BY id";
                TestUtils.assertNotContains(batchPlan(obsOrBarrier), " IN (");
                actual.clear();
                predCalls.set(0);
                printBatch(obsOrBarrier, actual);
                TestUtils.assertEquals(obsOrBarrier, "id\n1\n2\n4\n5\n", actual);
                // Rows 1,4 short-circuit on i = 1; rows 2,3,5 evaluate obs_pred(i) => 3 calls.
                Assert.assertEquals(3, predCalls.get());

                final String obsAndBarrier = "SELECT id FROM t WHERE i != 1 AND NOT obs_pred(i) AND i != 2 ORDER BY id";
                TestUtils.assertNotContains(batchPlan(obsAndBarrier), " NOT IN (");
                actual.clear();
                predCalls.set(0);
                printBatch(obsAndBarrier, actual);
                TestUtils.assertEquals(obsAndBarrier, "id\n3\n", actual);
                // Rows 2 (i=2), 3 (i=3), 5 (i=2) pass i != 1, so obs_pred must evaluate on all 3 rows (not 1).
                Assert.assertEquals(3, predCalls.get());

                // Fallible barrier: i = 2 with s = 'bad' must still evaluate s = 99 (implicit STRING->INT cast) and fail
                final String fallibleBarrier = "SELECT id FROM t WHERE i = 1 OR s = 99 OR i = 2 ORDER BY id";
                TestUtils.assertNotContains(batchPlan(fallibleBarrier), " IN (");
                assertImplicitCastFailure(fallibleBarrier, "inconvertible value: `bad`");

                // Non-adjacent fallible terms separated by an intervening guard must NOT merge across the guard,
                // while adjacent fallible terms after a guard still merge safely without evaluating on guarded-out rows.
                final String nonAdjacentFallible = "SELECT id FROM t WHERE s != 'bad' AND s::DECIMAL(10, 2)::INT != 1 AND i != 9 AND s::DECIMAL(10, 2)::INT != 3 ORDER BY id";
                TestUtils.assertNotContains(batchPlan(nonAdjacentFallible), " NOT IN (");
                assertBatch(nonAdjacentFallible, "id\n5\n");

                final String adjacentFallible = "SELECT id FROM t WHERE s != 'bad' AND s::DECIMAL(10, 2)::INT != 1 AND s::DECIMAL(10, 2)::INT != 3 ORDER BY id";
                TestUtils.assertContains(batchPlan(adjacentFallible), " NOT IN (");
                assertBatch(adjacentFallible, "id\n5\n");

                // A trailing fallible term must NOT be pulled ahead of an intervening guard
                // (even rows have s = 'bad', so id % 2 != 0 in AND and id % 2 = 0 in OR guard s != 99 / s = 99).
                final String fallibleBehindAndGuard = "SELECT id FROM t WHERE s != '1' AND id % 2 != 0 AND s != 99 ORDER BY id";
                TestUtils.assertNotContains(batchPlan(fallibleBehindAndGuard), " NOT IN (");
                assertBatch(fallibleBehindAndGuard, "id\n3\n5\n");

                final String fallibleBehindOrGuard = "SELECT id FROM t WHERE s = '1' OR id % 2 = 0 OR s = 99 ORDER BY id";
                TestUtils.assertNotContains(batchPlan(fallibleBehindOrGuard), " IN (");
                assertBatch(fallibleBehindOrGuard, "id\n1\n2\n4\n");

                // Non-adjacent i != 2 must NOT jump ahead of the fallible s::DECIMAL(10, 2)::INT != 9 barrier
                // (row 2 has i=2, s='bad', so evaluation must reach the cast and fail).
                final String infallibleAroundFallibleGuard = "SELECT id FROM t WHERE i != 1 AND s::DECIMAL(10, 2)::INT != 9 AND i != 2 ORDER BY id";
                TestUtils.assertNotContains(batchPlan(infallibleAroundFallibleGuard), " NOT IN (");
                assertImplicitCastFailure(infallibleAroundFallibleGuard, "inconvertible value: `bad`");
            } finally {
                engine.getFunctionFactoryCache().getFactories().remove("obs_val");
                engine.getFunctionFactoryCache().getFactories().remove("obs_pred");
            }

            // M2: NOT (x IN (...)) where inner IN is overridden by a custom factory (non-intrinsic) must NOT merge
            final AtomicInteger customInCalls = new AtomicInteger();
            final ObjList<FunctionFactoryDescriptor> existingIn = engine.getFunctionFactoryCache().getFactories().get("in");
            final ObjList<FunctionFactoryDescriptor> overriddenIn = new ObjList<>();
            overriddenIn.add(new FunctionFactoryDescriptor(new HostFunctionFactory() {
                @Override
                public Constness getConstness() {
                    return Constness.ARGUMENTS;
                }

                @Override
                public int getResultType(IntList argTypes) {
                    return ColumnType.BOOLEAN;
                }

                @Override
                public String getSignature() {
                    return "in(IV)";
                }

                @Override
                public Function newInstance(int position, ObjList<Function> args, IntList argPositions, CairoConfiguration configuration, SqlExecutionContext executionContext) {
                    final Function lhs = args.getQuick(0);
                    return new BooleanFunction() {
                        @Override
                        public boolean getBool(Record rec) {
                            customInCalls.incrementAndGet();
                            return lhs.getInt(rec) == 1;
                        }
                    };
                }
            }));
            engine.getFunctionFactoryCache().getFactories().put("in", overriddenIn);
            try {
                final String notInSql = "SELECT id FROM t WHERE i != 3 AND NOT (i IN (2, 99)) ORDER BY id";
                TestUtils.assertContains(batchPlan(notInSql), "i != 3 AND ");
                customInCalls.set(0);
                final StringSink actual = new StringSink();
                printBatch(notInSql, actual);
                TestUtils.assertEquals(notInSql, "id\n2\n5\n", actual);
                // Rows 1, 2, 4, 5 pass i != 3 and invoke the custom IN factory.
                Assert.assertEquals(4, customInCalls.get());
            } finally {
                engine.getFunctionFactoryCache().getFactories().put("in", existingIn);
            }
        });
    }

    private static String formatBucketCounts(long[] counts, long nullCount) {
        final StringSink sink = new StringSink();
        sink.put("l\tr\n");
        if (nullCount > 0) {
            sink.put("null\t").put(nullCount).put('\n');
        }
        for (int i = 0; i < counts.length; i++) {
            if (counts[i] > 0) {
                sink.put(i).put('\t').put(counts[i]).put('\n');
            }
        }
        return sink.toString();
    }

    private static String formatSmallTableRows(List<int[]> rows) {
        rows.sort(Comparator.comparingInt((int[] r) -> r[0]).thenComparingInt(r -> r[1]).thenComparingInt(r -> r[2]));
        final StringSink sink = new StringSink();
        sink.put("i\tl\td\ts\tts\n");
        for (int[] row : rows) {
            final int i = row[0];
            final int l = row[1];
            final int x = row[2];
            final double d = x % 5;
            final String s = x % 3 == 0 ? "a" : x % 3 == 1 ? "b" : "c";
            sink.put(i).put('\t').put(l).put('\t').put(d).put('\t').put(s).put('\t');
            MicrosTimestampDriver.INSTANCE.append(sink, x * 43_200_000_000L);
            sink.put('\n');
        }
        return sink.toString();
    }

    private static String join(String key, String operator, String[] values, String conjunction) {
        final StringSink sink = new StringSink();
        for (int i = 0; i < values.length; i++) {
            if (i > 0) {
                sink.put(conjunction);
            }
            // every second test names the constant first
            if (i % 2 == 0) {
                sink.put(key).put(operator).put(values[i]);
            } else {
                sink.put(values[i]).put(operator).put(key);
            }
        }
        return sink.toString();
    }

    private void assertBatch(String sql, String expected) throws Exception {
        final StringSink actual = new StringSink();
        printBatch(sql, actual);
        TestUtils.assertEquals(sql, expected, actual);
    }

    private void assertBatchPlan(String sql, String filter, String expected) throws Exception {
        TestUtils.assertContains(batchPlan(sql), filter);
        assertBatch(sql + " ORDER BY i, l", expected);
    }

    private void assertImplicitCastFailure(String sql, String expectedMessage) throws Exception {
        try {
            printBatch(sql, new StringSink());
            Assert.fail("expected cast failure: " + sql);
        } catch (ImplicitCastException e) {
            TestUtils.assertContains(e.getFlyweightMessage(), expectedMessage);
        }
    }

    /**
     * Tests the key against the values in chains of either kind, in a projection and in a filter.
     */
    private void assertMerged(String key, String[] keyDisplay, boolean[] expectedAny, String... values) throws Exception {
        final String any = join(key, " = ", values, " OR ");
        final String none = join(key, " != ", values, " AND ");
        final String[] chains = {
                any,
                none,
                any + " OR " + key + " IN (" + values[0] + ", " + values[1] + ")",
                none + " AND " + key + " NOT IN (" + values[1] + ")"
        };
        final boolean[] isAny = {true, false, true, false};
        for (int ci = 0; ci < chains.length; ci++) {
            final String chain = chains[ci];
            final StringSink projExpected = new StringSink();
            projExpected.put("x\tk\tr\n");
            final StringSink filterExpected = new StringSink();
            filterExpected.put("x\n");
            for (int r = 0; r < 6; r++) {
                final boolean match = isAny[ci] ? expectedAny[r] : !expectedAny[r];
                projExpected.put(r + 1).put('\t').put(keyDisplay[r]).put('\t').put(match).put('\n');
                if (match) {
                    filterExpected.put(r + 1).put('\n');
                }
            }
            assertBatch("SELECT x, " + key + " k, " + chain + " r FROM t ORDER BY x", projExpected.toString());
            assertBatch("SELECT x FROM t WHERE " + chain + " ORDER BY x", filterExpected.toString());
            final String plan = batchPlan("SELECT x FROM t WHERE " + chain);
            TestUtils.assertContains(plan, " IN (");
            TestUtils.assertNotContains(plan, " OR ");
            TestUtils.assertNotContains(plan, " AND ");
        }
    }

    private String batchPlan(String sql) throws Exception {
        final StringSink plan = new StringSink();
        printBatch("EXPLAIN " + sql, plan);
        return plan.toString();
    }

    private void createSmallTable() throws Exception {
        execute("CREATE TABLE t AS (SELECT (x % 10)::INT i, x % 7 l, (x % 5)::DOUBLE d, (CASE WHEN x % 3 = 0 THEN 'a' WHEN x % 3 = 1 THEN 'b' ELSE 'c' END) s, "
                + "(x * 43_200_000_000)::TIMESTAMP ts FROM long_sequence(300)) TIMESTAMP(ts) PARTITION BY MONTH");
    }

    private void printBatch(String sql, StringSink sink) throws Exception {
        final QueryEngine previous = sqlExecutionContext.getQueryEngine();
        sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
        try {
            printSql(sql, sink);
        } finally {
            sqlExecutionContext.setQueryEngine(previous);
        }
    }
}
