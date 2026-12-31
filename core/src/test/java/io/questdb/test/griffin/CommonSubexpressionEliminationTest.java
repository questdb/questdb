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

package io.questdb.test.griffin;

import io.questdb.Metrics;
import io.questdb.ParanoiaState;
import io.questdb.PropertyKey;
import io.questdb.cairo.CairoEngine;
import io.questdb.cairo.CairoException;
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.GenericRecordMetadata;
import io.questdb.cairo.TableColumnMetadata;
import io.questdb.cairo.sql.Function;
import io.questdb.cairo.sql.Record;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.griffin.FunctionFactory;
import io.questdb.griffin.QueryEngine;
import io.questdb.griffin.SqlCompiler;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.batch.BatchCopier;
import io.questdb.griffin.batch.BatchRecord;
import io.questdb.griffin.batch.BatchView;
import io.questdb.griffin.batch.ColumnView;
import io.questdb.griffin.batch.expr.HostFunctionFactory;
import io.questdb.griffin.batch.plan.BatchPlannerTestHooks;
import io.questdb.griffin.engine.functions.UnaryFunction;
import io.questdb.griffin.engine.functions.decimal.Decimal128Function;
import io.questdb.griffin.engine.functions.decimal.Decimal256Function;
import io.questdb.mp.WorkerPoolMode;
import io.questdb.std.Decimal128;
import io.questdb.std.Decimal256;
import io.questdb.std.DirectIntList;
import io.questdb.std.IntList;
import io.questdb.std.MemoryTag;
import io.questdb.std.Numbers;
import io.questdb.std.ObjList;
import io.questdb.std.Unsafe;
import io.questdb.std.datetime.microtime.MicrosFormatUtils;
import io.questdb.std.str.StringSink;
import io.questdb.test.mp.TestWorkerPool;
import io.questdb.test.tools.TestUtils;
import org.junit.Assert;
import org.junit.Test;

import java.math.BigDecimal;
import java.math.RoundingMode;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Map;
import java.util.TreeMap;

/**
 * Tests BATCH-only common subexpression elimination: verifies plan factoring, exact results,
 * strict preservation of LEGACY plans, and safety against hoisting fallible, guarded, or
 * non-deterministic subtrees.
 */
public class CommonSubexpressionEliminationTest extends AbstractBatchPlanTest {

    @Test
    public void testDoesNotHoistDayIntervalOutOfNanoInPredicate() throws Exception {
        setCurrentMicros(MicrosFormatUtils.parseTimestamp("2024-02-29T12:00:00.000000Z"));
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t (id INT, t TIMESTAMP, n TIMESTAMP_NS, z STRING)");
            // Test nanosecond end-of-day timestamps (23:59:59.999999999) against today/yesterday/tomorrow
            // with a column timezone so CSE sees repeated day-interval calls across mixed precisions.
            execute("""
                    INSERT INTO t VALUES
                        (1, '2024-02-29T23:59:59.999999Z', '2024-02-29T23:59:59.999999999Z', 'UTC'),
                        (2, '2024-02-28T23:59:59.999999Z', '2024-02-28T23:59:59.999999999Z', 'UTC'),
                        (3, '2024-03-01T23:59:59.999999Z', '2024-03-01T23:59:59.999999999Z', 'UTC'),
                        (4, '2024-02-29T20:59:59.999999Z', '2024-02-29T20:59:59.999999999Z', '+03:00'),
                        (5, '2024-02-28T20:59:59.999999Z', '2024-02-28T20:59:59.999999999Z', '+03:00'),
                        (6, '2024-03-01T20:59:59.999999Z', '2024-03-01T20:59:59.999999999Z', '+03:00'),
                        (7, '2024-02-29T23:59:59.999999Z', '2024-02-29T23:59:59.999999999Z', 'invalid-zone')""");
            // Omit ORDER BY so CSE runs on the projection instead of deferring to sort-payload optimization.
            final String mixedSql = """
                    SELECT id,
                        t IN today(z) AS mt, n IN today(z) AS nt,
                        t IN yesterday(z) AS my, n IN yesterday(z) AS ny,
                        t IN tomorrow(z) AS mm, n IN tomorrow(z) AS nm
                    FROM t""";
            final String mixedPlan = explain(QueryEngine.BATCH, mixedSql);
            Assert.assertFalse("CSE must not hoist today/yesterday/tomorrow as standalone interval columns\n" + mixedPlan, mixedPlan.contains("AS cse"));
            final String expectedMixed = """
                    id\tmt\tnt\tmy\tny\tmm\tnm
                    1\ttrue\ttrue\tfalse\tfalse\tfalse\tfalse
                    2\tfalse\tfalse\ttrue\ttrue\tfalse\tfalse
                    3\tfalse\tfalse\tfalse\tfalse\ttrue\ttrue
                    4\ttrue\ttrue\tfalse\tfalse\tfalse\tfalse
                    5\tfalse\tfalse\ttrue\ttrue\tfalse\tfalse
                    6\tfalse\tfalse\tfalse\tfalse\ttrue\ttrue
                    7\tfalse\tfalse\tfalse\tfalse\tfalse\tfalse
                    """;
            TestUtils.assertEquals(expectedMixed, rows(QueryEngine.BATCH, mixedSql));

            // Shared non-day argument subexpressions inside today(...) still hoist while today(...) stays attached to IN.
            final String argCseSql = "SELECT id, t IN today(upper(z)) AS mt, n IN today(upper(z)) AS nt FROM t";
            final String argCsePlan = explain(QueryEngine.BATCH, argCseSql);
            Assert.assertTrue("expected shared argument CSE\n" + argCsePlan, argCsePlan.contains("AS cse"));
            Assert.assertFalse("today(...) itself must not be hoisted\n" + argCsePlan, argCsePlan.contains("today(upper(t.z)) AS cse"));
            final String expectedArgCse = """
                    id\tmt\tnt
                    1\ttrue\ttrue
                    2\tfalse\tfalse
                    3\tfalse\tfalse
                    4\ttrue\ttrue
                    5\tfalse\tfalse
                    6\tfalse\tfalse
                    7\tfalse\tfalse
                    """;
            TestUtils.assertEquals(expectedArgCse, rows(QueryEngine.BATCH, argCseSql));

            // Standalone today(z) alongside n IN today(z) must not hoist today(z) and must preserve nanosecond precision.
            final String standaloneAndInSql = "SELECT id, today(z) AS iv, n IN today(z) AS nt FROM t";
            final String standaloneAndInPlan = explain(QueryEngine.BATCH, standaloneAndInSql);
            Assert.assertFalse("CSE must not hoist today(z) across standalone and IN\n" + standaloneAndInPlan, standaloneAndInPlan.contains("AS cse"));
            final String expectedStandaloneAndIn = """
                    id\tiv\tnt
                    1\t('2024-02-29T00:00:00.000Z', '2024-02-29T23:59:59.999Z')\ttrue
                    2\t('2024-02-29T00:00:00.000Z', '2024-02-29T23:59:59.999Z')\tfalse
                    3\t('2024-02-29T00:00:00.000Z', '2024-02-29T23:59:59.999Z')\tfalse
                    4\t('2024-02-28T21:00:00.000Z', '2024-02-29T20:59:59.999Z')\ttrue
                    5\t('2024-02-28T21:00:00.000Z', '2024-02-29T20:59:59.999Z')\tfalse
                    6\t('2024-02-28T21:00:00.000Z', '2024-02-29T20:59:59.999Z')\tfalse
                    7\t\tfalse
                    """;
            TestUtils.assertEquals(expectedStandaloneAndIn, rows(QueryEngine.BATCH, standaloneAndInSql));
        });
    }

    @Test
    public void testDoesNotHoistArrayStringOrFolded() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t (id INT, b BOOLEAN)");
            execute("INSERT INTO t VALUES (1, true), (2, false)");

            // current_schemas(b) returns ARRAY_STRING and lowers via FOLDED; hoisting it breaks
            // NativeArrayLowering.textSubscript and NativeSetLowering.inArray.
            final String subscriptSql = "SELECT id, (current_schemas(b))[1] AS s1, (current_schemas(b))[2] AS s2 FROM t";
            final String subscriptPlan = explain(QueryEngine.BATCH, subscriptSql);
            Assert.assertFalse("CSE must not hoist ARRAY_STRING / FOLDED\n" + subscriptPlan, subscriptPlan.contains("AS cse"));
            final String expectedSubscript = """
                    id\ts1\ts2
                    1\tpublic\tpublic
                    2\tpublic\tpublic
                    """;
            TestUtils.assertEquals(expectedSubscript, rows(QueryEngine.BATCH, subscriptSql));

            final String allSql = "SELECT id, 'public' != ALL(current_schemas(b)) AS a1, 'other' != ALL(current_schemas(b)) AS a2 FROM t";
            final String allPlan = explain(QueryEngine.BATCH, allSql);
            Assert.assertFalse("CSE must not hoist ARRAY_STRING / FOLDED in ALL\n" + allPlan, allPlan.contains("AS cse"));
            final String expectedAll = """
                    id\ta1\ta2
                    1\tfalse\ttrue
                    2\tfalse\ttrue
                    """;
            TestUtils.assertEquals(expectedAll, rows(QueryEngine.BATCH, allSql));

            // Non-ARRAY_STRING FOLDED calls also lower directly to constants and must not hoist.
            final String foldedSql = "SELECT id, format_type(id, id) AS f1, format_type(id, id) AS f2, typeOf(id) AS t1, typeOf(id) AS t2 FROM t";
            final String foldedPlan = explain(QueryEngine.BATCH, foldedSql);
            Assert.assertFalse("CSE must not hoist FOLDED calls\n" + foldedPlan, foldedPlan.contains("AS cse"));
            final String expectedFolded = """
                    id\tf1\tf2\tt1\tt2
                    1\t\t\tINT\tINT
                    2\t\t\tINT\tINT
                    """;
            TestUtils.assertEquals(expectedFolded, rows(QueryEngine.BATCH, foldedSql));
        });
    }

    @Test
    public void testDoesNotHoistSimplifiableSubstring() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t (id INT, s STRING, v VARCHAR)");
            execute("INSERT INTO t VALUES (1, 'hello', 'world'), (2, '', ''), (3, NULL, NULL)");

            // Simplifiable 3-arg STRING SUBSTRING (start + len < 1) returns NULL text but length 0 for
            // non-NULL input via SUBSTRING_LENGTH; hoisting turns length(...) into LENGTH_STR(NULL) = -1.
            final String expectedSimplifiable = """
                    id\tsub\tlen
                    1\t\t0
                    2\t\t0
                    3\t\t-1
                    """;
            for (String sql : new String[]{
                    "SELECT id, substring(s, -5, 2) AS sub, length(substring(s, -5, 2)) AS len FROM t",
                    "SELECT id, substring(v, -5, 2) AS sub, length(substring(v, -5, 2)) AS len FROM t",
                    "SELECT id, substring(s, 2147483647, 5) AS sub, length(substring(s, 2147483647, 5)) AS len FROM t",
                    "SELECT id, substring(v, 2147483647, 5) AS sub, length(substring(v, 2147483647, 5)) AS len FROM t",
                    "SELECT id, substring(s, (-5)::BYTE, 2::SHORT) AS sub, length(substring(s, (-5)::BYTE, 2::SHORT)) AS len FROM t",
            }) {
                final String plan = explain(QueryEngine.BATCH, sql);
                Assert.assertFalse("CSE must not hoist simplifiable substring: " + sql + "\n" + plan, plan.contains("AS cse"));
                TestUtils.assertEquals(sql, expectedSimplifiable, rows(QueryEngine.BATCH, sql));
            }

            // Normal non-simplifiable 3-arg SUBSTRING continues to hoist via CSE unchanged.
            final String normalSql = "SELECT id, substring(s, 1, 5) AS s1, upper(substring(s, 1, 5)) AS s2 FROM t";
            final String normalPlan = explain(QueryEngine.BATCH, normalSql);
            Assert.assertTrue("expected non-simplifiable substring CSE\n" + normalPlan, normalPlan.contains("AS cse"));
            final String expectedNormal = """
                    id\ts1\ts2
                    1\thello\tHELLO
                    2\t\t
                    3\t\t
                    """;
            TestUtils.assertEquals(expectedNormal, rows(QueryEngine.BATCH, normalSql));
        });
    }

    @Test
    public void testDoesNotHoistFallibleAheadOfEarlierFallible() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t (id INT, a DECIMAL(10, 2), b DECIMAL(10, 2))");
            execute("INSERT INTO t VALUES (1, 0.00m, 0.00m), (2, 2.00m, 4.00m)");

            // Column 0 (`1.00m / a`) fails at position 13; column 1 & 2 repeat `1.00m / b`.
            // CSE must NOT hoist `1.00m / b` ahead of `1.00m / a`.
            final String sql = "SELECT 1.00m / a AS r0, 1.00m / b AS r1, (1.00m / b) + 1.00m AS r2 FROM t";
            assertNotHoistedAndDivisionByZero(sql);
        });
    }

    @Test
    public void testDoesNotHoistFallibleOutOfGuardedBranches() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t (id INT, d DECIMAL(10, 2), len INT, txt VARCHAR, is_num BOOLEAN)");
            execute("""
                    INSERT INTO t VALUES
                        (1, 0.00m, -5, 'not_a_number', false),
                        (2, 2.00m, 3, '12345', true),
                        (3, 4.00m, 2, '999', true),
                        (4, NULL, -1, 'bad', false)""");

            // 1. Guarded DECIMAL division in CASE WHEN:
            //    (a) identical condition `d != 0.00m` CAN be CSE'd, while `10.00m / d` stays inside CASE!
            final String guardedDivSharedCond = """
                    SELECT id,
                        CASE WHEN d != 0.00m THEN 10.00m / d ELSE 0.00m END AS c1,
                        CASE WHEN d != 0.00m THEN (10.00m / d) + 1.00m ELSE 0.00m END AS c2
                    FROM t ORDER BY id""";
            final String sharedCondPlan = explain(QueryEngine.BATCH, guardedDivSharedCond);
            Assert.assertFalse("fallible division must stay inside CASE\n" + sharedCondPlan, sharedCondPlan.contains("/ t.d AS cse"));
            TestUtils.assertEquals("""
                    id\tc1\tc2
                    1\t0.0000\t0.0000
                    2\t5.0000\t6.0000
                    3\t2.5000\t3.5000
                    4\t\t
                    """, rows(QueryEngine.BATCH, guardedDivSharedCond));

            //    (b) distinct conditions: only the guarded division repeats -> NO CSE at all!
            final String guardedDiv = """
                    SELECT id,
                        CASE WHEN d != 0.00m THEN 10.00m / d ELSE 0.00m END AS c1,
                        CASE WHEN d > 0.00m THEN (10.00m / d) + 1.00m ELSE 0.00m END AS c2
                    FROM t ORDER BY id""";
            Assert.assertFalse(explain(QueryEngine.BATCH, guardedDiv).contains("AS cse"));
            TestUtils.assertEquals("""
                    id\tc1\tc2
                    1\t0.0000\t0.0000
                    2\t5.0000\t6.0000
                    3\t2.5000\t3.5000
                    4\t\t0.0000
                    """, rows(QueryEngine.BATCH, guardedDiv));

            // 2. Guarded DECIMAL division in aggregate FILTER (WHERE ...)
            final String guardedFilter = """
                    SELECT
                        sum(10.00m / d) FILTER (WHERE d != 0.00m) AS s1,
                        max(10.00m / d) FILTER (WHERE d > 0.00m) AS s2
                    FROM t""";
            Assert.assertFalse(explain(QueryEngine.BATCH, guardedFilter).contains("AS cse"));
            TestUtils.assertEquals("""
                    s1\ts2
                    7.5000\t5.0000
                    """, rows(QueryEngine.BATCH, guardedFilter));

            // 3. Guarded negative-length SUBSTRING in CASE WHEN
            final String guardedSubstr = """
                    SELECT id,
                        CASE WHEN len > 0 THEN substring(txt::STRING, 1, len) ELSE '' END AS s1,
                        CASE WHEN len >= 1 THEN length(substring(txt::STRING, 1, len)) ELSE 0 END AS s2
                    FROM t ORDER BY id""";
            Assert.assertFalse(explain(QueryEngine.BATCH, guardedSubstr).contains("AS cse"));
            TestUtils.assertEquals("""
                    id\ts1\ts2
                    1\t\t0
                    2\t123\t3
                    3\t99\t2
                    4\t\t0
                    """, rows(QueryEngine.BATCH, guardedSubstr));

            // 4. Guarded fallible CAST in CASE WHEN
            final String guardedCast = """
                    SELECT id,
                        CASE WHEN is_num THEN cast(txt AS INT) ELSE 0 END AS n1,
                        CASE WHEN is_num AND id > 0 THEN cast(txt AS INT) + 1 ELSE 0 END AS n2
                    FROM t ORDER BY id""";
            Assert.assertFalse(explain(QueryEngine.BATCH, guardedCast).contains("AS cse"));
            TestUtils.assertEquals("""
                    id\tn1\tn2
                    1\t0\t0
                    2\t12345\t12346
                    3\t999\t1000
                    4\t0\t0
                    """, rows(QueryEngine.BATCH, guardedCast));

            // 5. Short-circuit AND guarding a fallible expression
            final String guardedAnd = """
                    SELECT id,
                        (d != 0.00m AND (10.00m / d) > 1.00m) AS b1,
                        (d > 0.00m AND (10.00m / d) < 10.00m) AS b2
                    FROM t ORDER BY id""";
            Assert.assertFalse(explain(QueryEngine.BATCH, guardedAnd).contains("AS cse"));
            TestUtils.assertEquals("""
                    id\tb1\tb2
                    1\tfalse\tfalse
                    2\ttrue\ttrue
                    3\ttrue\ttrue
                    4\tfalse\tfalse
                    """, rows(QueryEngine.BATCH, guardedAnd));
        });
    }

    @Test
    public void testDoesNotCseVolatileOrRandomExpressions() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t (x LONG)");
            execute("INSERT INTO t SELECT x FROM long_sequence(50)");

            final String sql = "SELECT rnd_long(1, 1_000_000_000, 0) + x AS a, rnd_long(1, 1_000_000_000, 0) + x AS b FROM t";
            final String batchPlan = explain(QueryEngine.BATCH, sql);
            Assert.assertFalse("volatile rnd_long must never be CSE'd\n" + batchPlan, batchPlan.contains("AS cse"));

            // Two independent rnd_long calls must not collapse to identical columns.
            final String out = rows(QueryEngine.BATCH, "SELECT count(*) FROM (" + sql + ") WHERE a != b");
            Assert.assertFalse("expected distinct random draws", out.endsWith("\n0\n"));
        });
    }

    @Test
    public void testNestedAndProjectionCse() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t (id INT, a LONG, b LONG, c LONG, txt VARCHAR, ts TIMESTAMP) TIMESTAMP(ts)");
            execute("""
                    INSERT INTO t
                    SELECT x::INT, x * 3, x * 7 + 1, x % 11, ('item_' || x || '_end')::VARCHAR,
                           '2024-01-01T00:00:00.000000Z'::TIMESTAMP + x * 3_600_000_000L
                    FROM long_sequence(100)""");

            // Maximal subtree `(a + b) * c` hoisted; `a + b` appears only once outside it so stays unhoisted.
            final String nested = """
                    SELECT id,
                        ((a + b) * c) + 1 AS v1,
                        ((a + b) * c) + 2 AS v2,
                        (a + b) + 3 AS v3
                    FROM t""";
            final String nestedBatchPlan = explain(QueryEngine.BATCH, nested);
            final String nestedLegacyPlan = explain(QueryEngine.LEGACY, nested);
            TestUtils.assertContains(nestedBatchPlan, "AS cse");
            Assert.assertFalse("LEGACY plan must remain untouched\n" + nestedLegacyPlan, nestedLegacyPlan.contains("AS cse"));
            final StringSink expectedNested = new StringSink();
            expectedNested.put("id\tv1\tv2\tv3\n");
            final StringSink expectedText = new StringSink();
            expectedText.put("id\tt1\tt2\n");
            final StringSink expectedRegex = new StringSink();
            expectedRegex.put("id\tr1\tr2\n");
            final long[] daySum = new long[5];
            final long[] dayCnt = new long[5];
            for (int x = 1; x <= 100; x++) {
                final long a = x * 3L;
                final long b = x * 7L + 1L;
                final long c = x % 11L;
                final long ab = a + b;
                final long abc = ab * c;
                expectedNested.put(x).put('\t').put(abc + 1).put('\t').put(abc + 2).put('\t').put(ab + 3).put('\n');
                final String s = "item_" + x + "_end";
                expectedText.put(x).put('\t').put(s).put('\t').put(s.length()).put('\n');
                expectedRegex.put(x).put("\titem_X_end\t10\n");
                final int day = x / 24;
                daySum[day] += abc;
                dayCnt[day]++;
            }
            TestUtils.assertEquals(sorted(expectedNested), sorted(rows(QueryEngine.BATCH, nested)));

            // Repeated infallible string transformation is hoisted; fallible regexp_replace is not
            // hoisted across sibling projections so per-column error positions remain exact.
            final String textCse = """
                    SELECT id,
                        lower(txt) AS t1,
                        length(lower(txt)) AS t2
                    FROM t""";
            TestUtils.assertContains(explain(QueryEngine.BATCH, textCse), "AS cse");
            TestUtils.assertEquals(sorted(expectedText), sorted(rows(QueryEngine.BATCH, textCse)));

            final String regex = """
                    SELECT id,
                        regexp_replace(txt, '_[0-9]+_', '_X_') AS r1,
                        length(regexp_replace(txt, '_[0-9]+_', '_X_')) AS r2
                    FROM t ORDER BY id""";
            Assert.assertFalse("fallible regexp_replace must not hoist across sibling outputs", explain(QueryEngine.BATCH, regex).contains("AS cse"));
            TestUtils.assertEquals(expectedRegex.toString(), rows(QueryEngine.BATCH, regex));

            // Repeated extract & CASE in SELECT and GROUP BY
            final String extract = """
                    SELECT
                        extract(year FROM ts) * 100 + extract(month FROM ts) AS ym,
                        sum(CASE WHEN a > 50 THEN a + b ELSE 0 END) AS s1,
                        max(CASE WHEN a > 50 THEN a + b ELSE 0 END) AS s2
                    FROM t
                    GROUP BY extract(year FROM ts) * 100 + extract(month FROM ts)
                    ORDER BY ym""";
            TestUtils.assertContains(explain(QueryEngine.BATCH, extract), "AS cse");
            TestUtils.assertEquals("""
                    ym\ts1\ts2
                    202401\t49224\t1001
                    """, rows(QueryEngine.BATCH, extract));

            // SAMPLE BY with repeated aggregate subexpression preserves designated timestamp
            final String sampleBy = """
                    SELECT ts,
                        sum((a + b) * c) AS s1,
                        avg((a + b) * c) AS s2
                    FROM t
                    SAMPLE BY 1d
                    ORDER BY ts""";
            TestUtils.assertContains(explain(QueryEngine.BATCH, sampleBy), "AS cse");
            final StringSink expectedSampleBy = new StringSink();
            expectedSampleBy.put("ts\ts1\ts2\n");
            for (int d = 0; d < 5; d++) {
                expectedSampleBy.put("2024-01-0").put(d + 1).put("T00:00:00.000000Z\t")
                        .put(daySum[d]).put('\t').put((double) daySum[d] / dayCnt[d]).put('\n');
            }
            TestUtils.assertEquals(expectedSampleBy.toString(), rows(QueryEngine.BATCH, sampleBy));
        });
    }

    @Test
    public void testTpchQ1AndQ14FactorCommonDecimalProduct() throws Exception {
        final boolean prevParanoia = ParanoiaState.PLAN_PARANOIA_MODE;
        ParanoiaState.PLAN_PARANOIA_MODE = true;
        try {
            assertMemoryLeak(() -> {
                execute("""
                        CREATE TABLE lineitem AS (
                            SELECT
                                (1 + x % 20)::INT l_partkey,
                                (1 + x % 10)::DECIMAL(15, 2) l_quantity,
                                (x * 137 % 50_000 / 100.0)::DECIMAL(15, 2) l_extendedprice,
                                (x % 10 / 100.0)::DECIMAL(15, 2) l_discount,
                                (x % 8 / 100.0)::DECIMAL(15, 2) l_tax,
                                CASE WHEN x % 3 = 0 THEN 'R' ELSE 'N' END::VARCHAR l_returnflag,
                                CASE WHEN x % 2 = 0 THEN 'F' ELSE 'O' END::VARCHAR l_linestatus,
                                dateadd('d', (x % 100)::INT, '1998-06-01'::DATE)::DATE l_shipdate
                            FROM long_sequence(500)
                        )""");
                execute("""
                        CREATE TABLE part AS (
                            SELECT
                                x::INT p_partkey,
                                CASE WHEN x % 3 = 0 THEN 'PROMO BURNISHED BRASS' ELSE 'STANDARD POLISHED TIN' END::VARCHAR p_type
                            FROM long_sequence(20)
                        )""");

                // TPC-H Q1: `l_extendedprice * (1 - l_discount)` shared across sum_disc_price and sum_charge.
                final String q1 = """
                        SELECT
                            l_returnflag,
                            l_linestatus,
                            sum(l_quantity) AS sum_qty,
                            sum(l_extendedprice) AS sum_base_price,
                            sum(l_extendedprice * (1 - l_discount)) AS sum_disc_price,
                            sum(l_extendedprice * (1 - l_discount) * (1 + l_tax)) AS sum_charge,
                            avg(l_quantity) AS avg_qty,
                            avg(l_extendedprice) AS avg_price,
                            avg(l_discount) AS avg_disc,
                            count(*) AS count_order
                        FROM lineitem
                        WHERE l_shipdate <= '1998-09-02'::DATE
                        GROUP BY l_returnflag, l_linestatus
                        ORDER BY l_returnflag, l_linestatus""";
                final String q1BatchPlan = explain(QueryEngine.BATCH, q1);
                final String q1LegacyPlan = explain(QueryEngine.LEGACY, q1);
                TestUtils.assertContains(q1BatchPlan, "AS cse");
                Assert.assertFalse(q1LegacyPlan.contains("AS cse"));

                final BigDecimal[] sumQty = new BigDecimal[4];
                final BigDecimal[] sumBase = new BigDecimal[4];
                final BigDecimal[] sumDiscPrice = new BigDecimal[4];
                final BigDecimal[] sumCharge = new BigDecimal[4];
                final BigDecimal[] sumDisc = new BigDecimal[4];
                final long[] cntOrder = new long[4];
                for (int g = 0; g < 4; g++) {
                    sumQty[g] = BigDecimal.ZERO.setScale(2);
                    sumBase[g] = BigDecimal.ZERO.setScale(2);
                    sumDiscPrice[g] = BigDecimal.ZERO.setScale(4);
                    sumCharge[g] = BigDecimal.ZERO.setScale(6);
                    sumDisc[g] = BigDecimal.ZERO.setScale(2);
                }
                BigDecimal promoSum = BigDecimal.ZERO.setScale(4);
                BigDecimal totalSum = BigDecimal.ZERO.setScale(4);
                for (int x = 1; x <= 500; x++) {
                    final int dayOffset = x % 100;
                    final BigDecimal qty = BigDecimal.valueOf((1 + x % 10) * 100L, 2);
                    final BigDecimal ext = BigDecimal.valueOf(x * 137L % 50_000L, 2);
                    final BigDecimal disc = BigDecimal.valueOf(x % 10L, 2);
                    final BigDecimal tax = BigDecimal.valueOf(x % 8L, 2);
                    final BigDecimal discPrice = ext.multiply(BigDecimal.ONE.subtract(disc));
                    final BigDecimal charge = discPrice.multiply(BigDecimal.ONE.add(tax));
                    if (dayOffset <= 93) {
                        final int g = (x % 3 == 0 ? 2 : 0) + (x % 2 == 0 ? 0 : 1);
                        sumQty[g] = sumQty[g].add(qty);
                        sumBase[g] = sumBase[g].add(ext);
                        sumDiscPrice[g] = sumDiscPrice[g].add(discPrice);
                        sumCharge[g] = sumCharge[g].add(charge);
                        sumDisc[g] = sumDisc[g].add(disc);
                        cntOrder[g]++;
                    }
                    if (dayOffset < 92) {
                        final int partKey = 1 + x % 20;
                        if (partKey % 3 == 0) {
                            promoSum = promoSum.add(discPrice);
                        }
                        totalSum = totalSum.add(discPrice);
                    }
                }
                final String[][] groupLabels = {{"N", "F"}, {"N", "O"}, {"R", "F"}, {"R", "O"}};
                final StringSink expectedQ1 = new StringSink();
                expectedQ1.put("l_returnflag\tl_linestatus\tsum_qty\tsum_base_price\tsum_disc_price\tsum_charge\tavg_qty\tavg_price\tavg_disc\tcount_order\n");
                for (int g = 0; g < 4; g++) {
                    final BigDecimal c = BigDecimal.valueOf(cntOrder[g]);
                    expectedQ1.put(groupLabels[g][0]).put('\t').put(groupLabels[g][1]).put('\t')
                            .put(sumQty[g].toPlainString()).put('\t')
                            .put(sumBase[g].toPlainString()).put('\t')
                            .put(sumDiscPrice[g].toPlainString()).put('\t')
                            .put(sumCharge[g].toPlainString()).put('\t')
                            .put(sumQty[g].divide(c, 2, RoundingMode.HALF_EVEN).toPlainString()).put('\t')
                            .put(sumBase[g].divide(c, 2, RoundingMode.HALF_EVEN).toPlainString()).put('\t')
                            .put(sumDisc[g].divide(c, 2, RoundingMode.HALF_EVEN).toPlainString()).put('\t')
                            .put(cntOrder[g]).put('\n');
                }
                TestUtils.assertEquals(expectedQ1.toString(), rows(QueryEngine.BATCH, q1));

                // TPC-H Q14: `l_extendedprice * (1 - l_discount)` shared between guarded CASE and unconditional sum().
                final String q14 = """
                        SELECT
                            100.00 * sum(CASE WHEN p_type LIKE 'PROMO%' THEN l_extendedprice * (1 - l_discount) ELSE 0 END)
                                / sum(l_extendedprice * (1 - l_discount)) AS promo_revenue
                        FROM lineitem, part
                        WHERE l_partkey = p_partkey
                            AND l_shipdate >= '1998-06-01'::DATE
                            AND l_shipdate < '1998-09-01'::DATE""";
                final String q14BatchPlan = explain(QueryEngine.BATCH, q14);
                final String q14LegacyPlan = explain(QueryEngine.LEGACY, q14);
                TestUtils.assertContains(q14BatchPlan, "AS cse");
                Assert.assertFalse(q14LegacyPlan.contains("AS cse"));
                final BigDecimal expectedQ14 = promoSum.multiply(BigDecimal.valueOf(100))
                        .divide(totalSum, 8, RoundingMode.HALF_EVEN);
                TestUtils.assertEquals("promo_revenue\n" + expectedQ14.toPlainString() + "\n", rows(QueryEngine.BATCH, q14));
            });
        } finally {
            ParanoiaState.PLAN_PARANOIA_MODE = prevParanoia;
        }
    }

    @Test
    public void testSqlContextsBindsEmptyAndCompactDecimals() throws Exception {
        assertMemoryLeak(() -> {
            execute("""
                    CREATE TABLE t (
                        id INT,
                        grp SYMBOL,
                        a LONG,
                        b LONG,
                        price DECIMAL(15, 2),
                        disc DECIMAL(15, 2),
                        tax DECIMAL(15, 2),
                        ts TIMESTAMP
                    ) TIMESTAMP(ts) PARTITION BY DAY""");

            // 1. Empty table
            final String emptySql = "SELECT id, (a + b) * 3 AS x, (a + b) * 3 + 1 AS y FROM t";
            TestUtils.assertContains(explain(QueryEngine.BATCH, emptySql), "AS cse");
            TestUtils.assertEquals("id\tx\ty\n", rows(QueryEngine.BATCH, emptySql));

            // 2. Single row with NULLs
            execute("INSERT INTO t VALUES (1, 'g0', NULL, 5, NULL, 0.05m, 0.02m, '2024-01-01T00:00:00.000000Z')");
            TestUtils.assertEquals("id\tx\ty\n1\tnull\tnull\n", rows(QueryEngine.BATCH, emptySql));

            // 3. Populate multi-row dataset including all-NULL groups, negative values, and compact decimals
            execute("""
                    INSERT INTO t
                    SELECT
                        x::INT + 1,
                        'g' || (x % 4),
                        CASE WHEN x % 7 = 0 THEN NULL ELSE x * 5 - 50 END,
                        CASE WHEN x % 9 = 0 THEN NULL ELSE x * 3 + 11 END,
                        CASE WHEN x % 11 = 0 THEN NULL ELSE (x * 13 % 1000 / 100.0)::DECIMAL(15, 2) END,
                        (x % 5 / 100.0)::DECIMAL(15, 2),
                        (x % 4 / 100.0)::DECIMAL(15, 2),
                        '2024-01-01T00:00:00.000000Z'::TIMESTAMP + x * 60_000_000L
                    FROM long_sequence(120)""");

            final int nRows = 121;
            final int[] ids = new int[nRows];
            final int[] grps = new int[nRows];
            final long[] as = new long[nRows];
            final long[] bs = new long[nRows];
            final BigDecimal[] prices = new BigDecimal[nRows];
            final BigDecimal[] discs = new BigDecimal[nRows];
            final BigDecimal[] taxes = new BigDecimal[nRows];
            ids[0] = 1;
            grps[0] = 0;
            as[0] = Numbers.LONG_NULL;
            bs[0] = 5L;
            prices[0] = null;
            discs[0] = BigDecimal.valueOf(5, 2);
            taxes[0] = BigDecimal.valueOf(2, 2);
            for (int x = 1; x <= 120; x++) {
                ids[x] = x + 1;
                grps[x] = x % 4;
                as[x] = x % 7 == 0 ? Numbers.LONG_NULL : x * 5L - 50L;
                bs[x] = x % 9 == 0 ? Numbers.LONG_NULL : x * 3L + 11L;
                prices[x] = x % 11 == 0 ? null : BigDecimal.valueOf(x * 13L % 1000L, 2);
                discs[x] = BigDecimal.valueOf(x % 5L, 2);
                taxes[x] = BigDecimal.valueOf(x % 4L, 2);
            }

            // 4. CTE + subquery + computed ORDER BY + negative LIMIT
            final String cteSql = """
                    WITH base AS (
                        SELECT id, grp, (a + b) * 2 AS m1, (a + b) * 2 + 10 AS m2
                        FROM t
                    )
                    SELECT id, grp, m1 + m2 AS s1, (m1 + m2) * 3 AS s2
                    FROM base
                    ORDER BY s1, id
                    LIMIT -10""";
            TestUtils.assertContains(explain(QueryEngine.BATCH, cteSql), "AS cse");
            Assert.assertFalse(explain(QueryEngine.LEGACY, cteSql).contains("AS cse"));
            final long[] cteS1 = new long[nRows];
            final Integer[] order = new Integer[nRows];
            for (int i = 0; i < nRows; i++) {
                order[i] = i;
                if (as[i] == Numbers.LONG_NULL || bs[i] == Numbers.LONG_NULL) {
                    cteS1[i] = Numbers.LONG_NULL;
                } else {
                    final long m1 = (as[i] + bs[i]) * 2L;
                    cteS1[i] = m1 + (m1 + 10L);
                }
            }
            Arrays.sort(order, (i, j) -> {
                final int cmp = Long.compare(cteS1[i], cteS1[j]);
                return cmp != 0 ? cmp : Integer.compare(ids[i], ids[j]);
            });
            final StringSink expectedCte = new StringSink();
            expectedCte.put("id\tgrp\ts1\ts2\n");
            for (int k = nRows - 10; k < nRows; k++) {
                final int i = order[k];
                final long s1 = cteS1[i];
                final long s2 = s1 == Numbers.LONG_NULL ? Numbers.LONG_NULL : s1 * 3L;
                expectedCte.put(ids[i]).put("\tg").put(grps[i]).put('\t').put(s1).put('\t').put(s2).put('\n');
            }
            TestUtils.assertEquals(expectedCte.toString(), rows(QueryEngine.BATCH, cteSql));

            // 5. Window function with repeated expression
            final String windowSql = """
                    SELECT id,
                        sum((a + b) * 2) OVER (PARTITION BY grp ORDER BY ts) AS w1,
                        avg((a + b) * 2) OVER (PARTITION BY grp ORDER BY ts) AS w2
                    FROM t
                    ORDER BY id""";
            final long[] winSum = new long[4];
            final long[] winCnt = new long[4];
            final StringSink expectedWin = new StringSink();
            expectedWin.put("id\tw1\tw2\n");
            for (int i = 0; i < nRows; i++) {
                final int g = grps[i];
                if (as[i] != Numbers.LONG_NULL && bs[i] != Numbers.LONG_NULL) {
                    winSum[g] += (as[i] + bs[i]) * 2L;
                    winCnt[g]++;
                }
                expectedWin.put(ids[i]).put('\t');
                if (winCnt[g] == 0) {
                    expectedWin.put("null\tnull\n");
                } else {
                    expectedWin.put((double) winSum[g]).put('\t').put((double) winSum[g] / winCnt[g]).put('\n');
                }
            }
            TestUtils.assertEquals(expectedWin.toString(), rows(QueryEngine.BATCH, windowSql));

            // 6. UNION ALL / EXCEPT / INTERSECT
            final String setSql = """
                    (SELECT id, (a + b) * 2 AS v1, (a + b) * 2 + 1 AS v2 FROM t WHERE id <= 30
                     UNION ALL
                     SELECT id, (a + b) * 2 AS v1, (a + b) * 2 + 1 AS v2 FROM t WHERE id > 90)
                    ORDER BY id""";
            TestUtils.assertContains(explain(QueryEngine.BATCH, setSql), "AS cse");
            final StringSink expectedSet = new StringSink();
            expectedSet.put("id\tv1\tv2\n");
            for (int i = 0; i < nRows; i++) {
                if (ids[i] <= 30 || ids[i] > 90) {
                    final long v1 = (as[i] == Numbers.LONG_NULL || bs[i] == Numbers.LONG_NULL)
                            ? Numbers.LONG_NULL : (as[i] + bs[i]) * 2L;
                    final long v2 = v1 == Numbers.LONG_NULL ? Numbers.LONG_NULL : v1 + 1L;
                    expectedSet.put(ids[i]).put('\t').put(v1).put('\t').put(v2).put('\n');
                }
            }
            TestUtils.assertEquals(expectedSet.toString(), rows(QueryEngine.BATCH, setSql));

            // 7. Compact decimal CSE feeding GROUP BY + SUM/AVG
            final String decGroupSql = """
                    SELECT grp,
                        sum(price * (1 - disc)) AS s1,
                        avg(price * (1 - disc)) AS a1,
                        sum(price * (1 - disc) * (1 + tax)) AS s2
                    FROM t
                    GROUP BY grp
                    ORDER BY grp""";
            TestUtils.assertContains(explain(QueryEngine.BATCH, decGroupSql), "AS cse");
            final BigDecimal[] dgS1 = new BigDecimal[4];
            final BigDecimal[] dgS2 = new BigDecimal[4];
            final long[] dgCnt = new long[4];
            for (int g = 0; g < 4; g++) {
                dgS1[g] = BigDecimal.ZERO.setScale(4);
                dgS2[g] = BigDecimal.ZERO.setScale(6);
            }
            for (int i = 0; i < nRows; i++) {
                if (prices[i] != null) {
                    final int g = grps[i];
                    final BigDecimal v1 = prices[i].multiply(BigDecimal.ONE.subtract(discs[i]));
                    dgS1[g] = dgS1[g].add(v1);
                    dgS2[g] = dgS2[g].add(v1.multiply(BigDecimal.ONE.add(taxes[i])));
                    dgCnt[g]++;
                }
            }
            final StringSink expectedDecGroup = new StringSink();
            expectedDecGroup.put("grp\ts1\ta1\ts2\n");
            for (int g = 0; g < 4; g++) {
                final BigDecimal a1 = dgS1[g].divide(BigDecimal.valueOf(dgCnt[g]), 4, RoundingMode.HALF_EVEN);
                expectedDecGroup.put('g').put(g).put('\t')
                        .put(dgS1[g].toPlainString()).put('\t')
                        .put(a1.toPlainString()).put('\t')
                        .put(dgS2[g].toPlainString()).put('\n');
            }
            TestUtils.assertEquals(expectedDecGroup.toString(), rows(QueryEngine.BATCH, decGroupSql));

            // 8. Bind variables reused across executions with changing values
            final String bindSql = "SELECT id, (a + $1) * b AS p1, (a + $1) * b + $1 AS p2 FROM t ORDER BY id";
            for (long bindVal : new long[]{0L, 7L, -100L, Long.MIN_VALUE}) {
                bindVariableService.clear();
                bindVariableService.setLong(0, bindVal);
                final StringSink expectedBind = new StringSink();
                expectedBind.put("id\tp1\tp2\n");
                for (int i = 0; i < nRows; i++) {
                    final long p1 = (bindVal == Numbers.LONG_NULL || as[i] == Numbers.LONG_NULL || bs[i] == Numbers.LONG_NULL)
                            ? Numbers.LONG_NULL : (as[i] + bindVal) * bs[i];
                    final long p2 = p1 == Numbers.LONG_NULL ? Numbers.LONG_NULL : p1 + bindVal;
                    expectedBind.put(ids[i]).put('\t').put(p1).put('\t').put(p2).put('\n');
                }
                TestUtils.assertEquals(expectedBind.toString(), rows(QueryEngine.BATCH, bindSql));
            }
        });
    }

    /**
     * Gaps #8 & #9: Parallel CSE feeding a serial GroupingPlan (`first(id)`) and a serial outer
     * ProjectPlan (`rnd_long`) with wide compact DECIMAL128 and DECIMAL256 intermediates under >1 drivers.
     */
    @Test
    public void testParallelCompactDecimalCseAcrossGatherBoundaries() throws Exception {
        assertMemoryLeak(() -> TestUtils.execute(
                new TestWorkerPool("cse-compact", 4, Metrics.DISABLED, WorkerPoolMode.FIBER_HOST),
                (db, compiler, context) -> {
                    db.getBatchTestHooks().setSmallDataShared(true);
                    db.execute("""
                            CREATE TABLE t AS (
                                SELECT
                                    x::INT id,
                                    ('g' || (x % 5))::SYMBOL grp,
                                    CASE WHEN x % 9 = 0 THEN NULL ELSE (x * 13 % 5000 / 100.0)::DECIMAL(18, 2) END p128,
                                    (x % 7 / 100.0)::DECIMAL(18, 2) d128,
                                    CASE WHEN x % 11 = 0 THEN NULL ELSE (x * 17 % 5000 / 100.0)::DECIMAL(20, 2) END p256,
                                    (x % 5 / 100.0)::DECIMAL(20, 2) d256,
                                    (x % 4 / 100.0)::DECIMAL(15, 2) tax,
                                    ('2024-01-01T00:00:00.000000Z'::TIMESTAMP + x * 60_000_000L) ts
                                FROM long_sequence(500)
                            ) TIMESTAMP(ts) PARTITION BY DAY""", context);

                    final String[] queries = {
                            // Gap #8: Parallel CSE -> serial GroupingPlan (first(id) forces serial merge) on DECIMAL128 & DECIMAL256
                            """
                            SELECT grp,
                                first(id) AS first_id,
                                sum(p128 + d128) AS s128_1,
                                sum((p128 + d128) + 1.00m) AS s128_2,
                                sum(p256 * (1 - d256)) AS s256_1,
                                sum(p256 * (1 - d256) * (1 + tax)) AS s256_2
                            FROM t
                            GROUP BY grp
                            ORDER BY grp""",
                            // Gap #9: Parallel CSE -> serial outer ProjectPlan (rnd_long(0, 1, 0) * 0 forces serial)
                            """
                            SELECT id,
                                (p128 + d128) + 1.00m AS a1,
                                (p128 + d128) + 2.00m AS a2,
                                (p256 * (1 - d256)) + 1.00m AS b1,
                                (p256 * (1 - d256)) * 2.00m AS b2,
                                rnd_long(0, 1, 0) * 0 AS r
                            FROM t
                            ORDER BY id""",
                            // Gap #10 (parallel): SAMPLE BY with compact DECIMAL128 & DECIMAL256 CSE
                            """
                            SELECT ts,
                                first(id) AS fid,
                                sum(p128 + d128) AS s128_1,
                                sum((p128 + d128) + 1.00m) AS s128_2,
                                sum(p256 * (1 - d256)) AS s256_1,
                                sum(p256 * (1 - d256) * (1 + tax)) AS s256_2
                            FROM t
                            SAMPLE BY 1h
                            ORDER BY ts"""
                    };

                    final int[] firstId = new int[5];
                    final BigDecimal[] g128_1 = new BigDecimal[5];
                    final BigDecimal[] g128_2 = new BigDecimal[5];
                    final BigDecimal[] g256_1 = new BigDecimal[5];
                    final BigDecimal[] g256_2 = new BigDecimal[5];
                    for (int g = 0; g < 5; g++) {
                        g128_1[g] = BigDecimal.ZERO.setScale(2);
                        g128_2[g] = BigDecimal.ZERO.setScale(2);
                        g256_1[g] = BigDecimal.ZERO.setScale(4);
                        g256_2[g] = BigDecimal.ZERO.setScale(6);
                    }
                    final int[] hFirstId = new int[9];
                    final BigDecimal[] h128_1 = new BigDecimal[9];
                    final BigDecimal[] h128_2 = new BigDecimal[9];
                    final BigDecimal[] h256_1 = new BigDecimal[9];
                    final BigDecimal[] h256_2 = new BigDecimal[9];
                    for (int h = 0; h < 9; h++) {
                        h128_1[h] = BigDecimal.ZERO.setScale(2);
                        h128_2[h] = BigDecimal.ZERO.setScale(2);
                        h256_1[h] = BigDecimal.ZERO.setScale(4);
                        h256_2[h] = BigDecimal.ZERO.setScale(6);
                    }
                    final BigDecimal one2 = BigDecimal.valueOf(100, 2);
                    final BigDecimal two2 = BigDecimal.valueOf(200, 2);
                    final StringSink expectedProj = new StringSink();
                    expectedProj.put("id\ta1\ta2\tb1\tb2\tr\n");
                    for (int x = 1; x <= 500; x++) {
                        final int g = x % 5;
                        final int h = x / 60;
                        if (firstId[g] == 0) {
                            firstId[g] = x;
                        }
                        if (hFirstId[h] == 0) {
                            hFirstId[h] = x;
                        }
                        final BigDecimal p128 = x % 9 == 0 ? null : BigDecimal.valueOf(x * 13L % 5000L, 2);
                        final BigDecimal d128 = BigDecimal.valueOf(x % 7L, 2);
                        final BigDecimal p256 = x % 11 == 0 ? null : BigDecimal.valueOf(x * 17L % 5000L, 2);
                        final BigDecimal d256 = BigDecimal.valueOf(x % 5L, 2);
                        final BigDecimal tax = BigDecimal.valueOf(x % 4L, 2);
                        expectedProj.put(x).put('\t');
                        if (p128 != null) {
                            final BigDecimal sum128 = p128.add(d128);
                            final BigDecimal sum128Plus1 = sum128.add(one2);
                            g128_1[g] = g128_1[g].add(sum128);
                            g128_2[g] = g128_2[g].add(sum128Plus1);
                            h128_1[h] = h128_1[h].add(sum128);
                            h128_2[h] = h128_2[h].add(sum128Plus1);
                            expectedProj.put(sum128Plus1.toPlainString()).put('\t')
                                    .put(sum128.add(two2).toPlainString()).put('\t');
                        } else {
                            expectedProj.put("\t\t");
                        }
                        if (p256 != null) {
                            final BigDecimal prod256 = p256.multiply(BigDecimal.ONE.subtract(d256));
                            final BigDecimal prod256Tax = prod256.multiply(BigDecimal.ONE.add(tax));
                            g256_1[g] = g256_1[g].add(prod256);
                            g256_2[g] = g256_2[g].add(prod256Tax);
                            h256_1[h] = h256_1[h].add(prod256);
                            h256_2[h] = h256_2[h].add(prod256Tax);
                            expectedProj.put(prod256.add(one2).toPlainString()).put('\t')
                                    .put(prod256.multiply(two2).toPlainString()).put("\t0\n");
                        } else {
                            expectedProj.put("\t\t0\n");
                        }
                    }
                    final StringSink expectedGroup = new StringSink();
                    expectedGroup.put("grp\tfirst_id\ts128_1\ts128_2\ts256_1\ts256_2\n");
                    for (int g = 0; g < 5; g++) {
                        expectedGroup.put('g').put(g).put('\t').put(firstId[g]).put('\t')
                                .put(g128_1[g].toPlainString()).put('\t')
                                .put(g128_2[g].toPlainString()).put('\t')
                                .put(g256_1[g].toPlainString()).put('\t')
                                .put(g256_2[g].toPlainString()).put('\n');
                    }
                    final StringSink expectedSample = new StringSink();
                    expectedSample.put("ts\tfid\ts128_1\ts128_2\ts256_1\ts256_2\n");
                    for (int h = 0; h < 9; h++) {
                        expectedSample.put("2024-01-01T0").put(h).put(":00:00.000000Z\t").put(hFirstId[h]).put('\t')
                                .put(h128_1[h].toPlainString()).put('\t')
                                .put(h128_2[h].toPlainString()).put('\t')
                                .put(h256_1[h].toPlainString()).put('\t')
                                .put(h256_2[h].toPlainString()).put('\n');
                    }
                    final String[] expected = {
                            expectedGroup.toString(),
                            expectedProj.toString(),
                            expectedSample.toString()
                    };
                    for (int i = 0; i < queries.length; i++) {
                        TestUtils.assertEquals(queries[i], expected[i], runWith(compiler, context, QueryEngine.BATCH, queries[i]));
                    }
                },
                configuration,
                LOG
        ));
    }

    /**
     * Gap #10: Compact DECIMAL128/DECIMAL256 CSE consumed by an Op::Host function (Java fallback),
     * by serial SAMPLE BY, and directly by BatchCopier/ColumnBuffer and BatchRecord on LAYOUT_COMPACT.
     */
    @Test
    public void testCompactDecimalCseHostFallbackSampleByAndDirectLayout() throws Exception {
        assertMemoryLeak(() -> {
            // 1. Direct test of BatchCopier (ColumnBuffer.appendCompactFixed) and BatchRecord.getDecimal128/256
            //    on ColumnView.LAYOUT_COMPACT (both constant and non-constant, positive/negative/zero/LONG_NULL).
            final long[] compactVals = {0L, 12345L, -98765L, Numbers.LONG_NULL, (1L << 40), -(1L << 40)};
            final int n = compactVals.length;
            final long mem = Unsafe.malloc((long) n * Long.BYTES, MemoryTag.NATIVE_DEFAULT);
            try {
                for (int i = 0; i < n; i++) {
                    Unsafe.putLong(mem + (long) i * Long.BYTES, compactVals[i]);
                }
                final int t128 = ColumnType.getDecimalType(30, 4);
                final int t256 = ColumnType.getDecimalType(50, 4);
                final GenericRecordMetadata meta = new GenericRecordMetadata();
                meta.add(new TableColumnMetadata("d128", t128));
                meta.add(new TableColumnMetadata("d256", t256));
                meta.add(new TableColumnMetadata("c128", t128));
                meta.add(new TableColumnMetadata("c256", t256));
                meta.add(new TableColumnMetadata("cn128", t128));
                meta.add(new TableColumnMetadata("cn256", t256));

                final BatchCopier copier = new BatchCopier(meta);
                try (
                        BatchView src = new BatchView(6);
                        BatchView dst = new BatchView(6);
                        BatchRecord srcRec = new BatchRecord();
                        BatchRecord dstRec = new BatchRecord();
                        DirectIntList idx = new DirectIntList(n, MemoryTag.NATIVE_DEFAULT)
                ) {
                    src.getColumn(0).of(ColumnView.LAYOUT_COMPACT, mem, (long) n * Long.BYTES, 0, 0, null);
                    src.getColumn(0).mapIdentity(0);
                    src.getColumn(1).of(ColumnView.LAYOUT_COMPACT, mem, (long) n * Long.BYTES, 0, 0, null);
                    src.getColumn(1).mapIdentity(0);
                    src.getColumn(2).of(ColumnView.LAYOUT_COMPACT, mem + 2L * Long.BYTES, Long.BYTES, 0, 0, null);
                    src.getColumn(2).mapConstant();
                    src.getColumn(3).of(ColumnView.LAYOUT_COMPACT, mem + 2L * Long.BYTES, Long.BYTES, 0, 0, null);
                    src.getColumn(3).mapConstant();
                    src.getColumn(4).of(ColumnView.LAYOUT_COMPACT, mem + 3L * Long.BYTES, Long.BYTES, 0, 0, null);
                    src.getColumn(4).mapConstant();
                    src.getColumn(5).of(ColumnView.LAYOUT_COMPACT, mem + 3L * Long.BYTES, Long.BYTES, 0, 0, null);
                    src.getColumn(5).mapConstant();
                    src.setRowCount(n);

                    // Direct BatchRecord reads on LAYOUT_COMPACT
                    srcRec.of(src);
                    final Decimal128 d128 = new Decimal128();
                    final Decimal256 d256 = new Decimal256();
                    for (int i = 0; i < n; i++) {
                        srcRec.setRow(i);
                        srcRec.getDecimal128(0, d128);
                        srcRec.getDecimal256(1, d256);
                        assertCompactMatches(compactVals[i], d128, d256);
                        srcRec.getDecimal128(2, d128);
                        srcRec.getDecimal256(3, d256);
                        assertCompactMatches(compactVals[2], d128, d256);
                        srcRec.getDecimal128(4, d128);
                        srcRec.getDecimal256(5, d256);
                        Assert.assertTrue(d128.isNull());
                        Assert.assertTrue(d256.isNull());
                    }

                    // BatchCopier.append widens LAYOUT_COMPACT -> LAYOUT_FIXED in ColumnBuffer
                    copier.append(src, 0, n, dst);
                    dstRec.of(dst);
                    for (int i = 0; i < n; i++) {
                        dstRec.setRow(i);
                        dstRec.getDecimal128(0, d128);
                        dstRec.getDecimal256(1, d256);
                        assertCompactMatches(compactVals[i], d128, d256);
                        dstRec.getDecimal128(2, d128);
                        dstRec.getDecimal256(3, d256);
                        assertCompactMatches(compactVals[2], d128, d256);
                        dstRec.getDecimal128(4, d128);
                        dstRec.getDecimal256(5, d256);
                        Assert.assertTrue(d128.isNull());
                        Assert.assertTrue(d256.isNull());
                    }

                    // Indexed (non-contiguous) mapping on LAYOUT_COMPACT
                    for (int i = n - 1; i >= 0; i--) {
                        idx.add(i);
                    }
                    src.getColumn(0).mapIndexed(idx, n, n);
                    src.getColumn(1).mapIndexed(idx, n, n);
                    copier.clear(dst);
                    copier.append(src, 0, n, dst);
                    dstRec.of(dst);
                    for (int i = 0; i < n; i++) {
                        dstRec.setRow(i);
                        dstRec.getDecimal128(0, d128);
                        dstRec.getDecimal256(1, d256);
                        assertCompactMatches(compactVals[n - 1 - i], d128, d256);
                    }
                }
            } finally {
                Unsafe.free(mem, (long) n * Long.BYTES, MemoryTag.NATIVE_DEFAULT);
            }

            // 2. SQL end-to-end with Op::Host functions consuming compact DECIMAL128 & DECIMAL256 CSE
            //    plus serial SAMPLE BY!
            try (CairoEngine db = new CairoEngine(configuration) {
                @Override
                public Iterable<FunctionFactory> getFunctionFactories() {
                    final ArrayList<FunctionFactory> functions = new ArrayList<>();
                    functions.add(new HostDecimal128IdentityFactory());
                    functions.add(new HostDecimal256IdentityFactory());
                    super.getFunctionFactories().forEach(functions::add);
                    return functions;
                }
            }; SqlExecutionContext context = TestUtils.createSqlExecutionCtx(db); SqlCompiler compiler = db.getSqlCompiler()) {
                db.execute("""
                        CREATE TABLE t AS (
                            SELECT
                                x::INT id,
                                CASE WHEN x % 7 = 0 THEN NULL ELSE (x * 11 % 1000 / 100.0)::DECIMAL(18, 2) END p128,
                                (x % 5 / 100.0)::DECIMAL(18, 2) d128,
                                CASE WHEN x % 9 = 0 THEN NULL ELSE (x * 13 % 1000 / 100.0)::DECIMAL(20, 2) END p256,
                                (x % 4 / 100.0)::DECIMAL(20, 2) d256,
                                ('2024-01-01T00:00:00.000000Z'::TIMESTAMP + x * 600_000_000L) ts
                            FROM long_sequence(100)
                        ) TIMESTAMP(ts) PARTITION BY DAY""", context);

                final BigDecimal one2 = BigDecimal.valueOf(100, 2);
                final StringSink expectedHost = new StringSink();
                expectedHost.put("id\th1\tn1\th2\tn2\n");
                final BigDecimal[] hs1 = new BigDecimal[17];
                final long[] hc1 = new long[17];
                final BigDecimal[] hs2 = new BigDecimal[17];
                final long[] hc2 = new long[17];
                for (int h = 0; h < 17; h++) {
                    hs1[h] = BigDecimal.ZERO.setScale(2);
                    hs2[h] = BigDecimal.ZERO.setScale(4);
                }
                for (int x = 1; x <= 100; x++) {
                    final int h = x / 6;
                    final BigDecimal p128 = x % 7 == 0 ? null : BigDecimal.valueOf(x * 11L % 1000L, 2);
                    final BigDecimal d128 = BigDecimal.valueOf(x % 5L, 2);
                    final BigDecimal p256 = x % 9 == 0 ? null : BigDecimal.valueOf(x * 13L % 1000L, 2);
                    final BigDecimal d256 = BigDecimal.valueOf(x % 4L, 2);
                    expectedHost.put(x).put('\t');
                    if (p128 != null) {
                        final BigDecimal v1 = p128.add(d128);
                        hs1[h] = hs1[h].add(v1);
                        hc1[h]++;
                        expectedHost.put(v1.toPlainString()).put('\t').put(v1.add(one2).toPlainString()).put('\t');
                    } else {
                        expectedHost.put("\t\t");
                    }
                    if (p256 != null) {
                        final BigDecimal v2 = p256.multiply(BigDecimal.ONE.subtract(d256));
                        hs2[h] = hs2[h].add(v2);
                        hc2[h]++;
                        expectedHost.put(v2.toPlainString()).put('\t').put(v2.add(one2).toPlainString()).put('\n');
                    } else {
                        expectedHost.put("\t\n");
                    }
                }
                final StringSink expectedSample = new StringSink();
                expectedSample.put("ts\ts1\ta1\ts2\ta2\n");
                for (int h = 0; h < 17; h++) {
                    expectedSample.put("2024-01-01T");
                    if (h < 10) {
                        expectedSample.put('0');
                    }
                    expectedSample.put(h).put(":00:00.000000Z\t")
                            .put(hs1[h].toPlainString()).put('\t')
                            .put(hs1[h].divide(BigDecimal.valueOf(hc1[h]), 2, RoundingMode.HALF_EVEN).toPlainString()).put('\t')
                            .put(hs2[h].toPlainString()).put('\t')
                            .put(hs2[h].divide(BigDecimal.valueOf(hc2[h]), 4, RoundingMode.HALF_EVEN).toPlainString()).put('\n');
                }

                final String hostSql = """
                        SELECT id,
                            host_dec128(p128 + d128) AS h1,
                            (p128 + d128) + 1.00m AS n1,
                            host_dec256(p256 * (1 - d256)) AS h2,
                            (p256 * (1 - d256)) + 1.00m AS n2
                        FROM t
                        ORDER BY id""";
                TestUtils.assertEquals(expectedHost.toString(), runWith(compiler, context, QueryEngine.BATCH, hostSql));

                final String sampleSql = """
                        SELECT ts,
                            sum(p128 + d128) AS s1,
                            avg(p128 + d128) AS a1,
                            sum(p256 * (1 - d256)) AS s2,
                            avg(p256 * (1 - d256)) AS a2
                        FROM t
                        SAMPLE BY 1h
                        ORDER BY ts""";
                TestUtils.assertEquals(expectedSample.toString(), runWith(compiler, context, QueryEngine.BATCH, sampleSql));
            }
        });
    }

    /**
     * One thread aggregates the rows of a projection as they are, so the projection hands on compact decimals, as it does
     * to the drivers of a parallel plan. A reader that takes wide values alone, as a key or max() does, still gets those.
     */
    @Test
    public void testSerialPlanAggregatesCompactDecimals() throws Exception {
        assertMemoryLeak(() -> {
            execute("""
                    CREATE TABLE t (
                        grp SYMBOL,
                        price DECIMAL(15, 2),
                        disc DECIMAL(15, 2),
                        tax DECIMAL(15, 2),
                        ts TIMESTAMP
                    ) TIMESTAMP(ts) PARTITION BY DAY""");
            final String grouped = """
                    SELECT grp,
                        sum(price * (1 - disc)) AS s1,
                        avg(price * (1 - disc)) AS a1,
                        sum(price * (1 - disc) * (1 + tax)) AS s2
                    FROM t
                    GROUP BY grp
                    ORDER BY grp""";
            assertCompactColumns("cse,argument", "grp\ts1\ta1\ts2\n", grouped);
            // small values, NULLs in each operand, and a group of NULLs alone
            execute("""
                    INSERT INTO t
                    SELECT
                        'g' || (x % 5),
                        CASE WHEN x % 5 = 4 OR x % 11 = 0 THEN NULL ELSE (x * 13 % 5000 / 100.0 - 20)::DECIMAL(15, 2) END,
                        CASE WHEN x % 13 = 0 THEN NULL ELSE (x % 11 / 100.0)::DECIMAL(15, 2) END,
                        CASE WHEN x % 17 = 0 THEN NULL ELSE (x % 9 / 100.0)::DECIMAL(15, 2) END,
                        (x * 60_000_000L)::TIMESTAMP
                    FROM long_sequence(3000)""");
            final CompactDecimalRow[] baseRows = buildCompactDecimalRows(false);
            assertCompactColumns("cse,argument", expectedCompactGrouped(baseRows), grouped);
            assertCompactColumns("cse,argument", expectedCompactUngrouped(baseRows), """
                    SELECT sum(price * (1 - disc)) AS s1, sum(price * (1 - disc) * (1 + tax)) AS s2 FROM t""");
            assertCompactColumns("cse,argument", expectedCompactSampleBy(baseRows, false), """
                    SELECT ts, sum(price * (1 - disc)) AS s1, sum(price * (1 - disc) * (1 + tax)) AS s2
                    FROM t
                    SAMPLE BY 1h
                    ORDER BY ts""");
            // products of more than 64 bits, positive and negative, among those that need fewer
            execute("""
                    INSERT INTO t VALUES
                        ('big', 9999999999999.99m, 0.01m, 9999999999999.99m, '1970-01-04T00:00:00.000000Z'),
                        ('big', -9999999999999.99m, 9999999999999.99m, 0.02m, '1970-01-04T00:00:01.000000Z'),
                        ('big', 0.03m, 0.01m, 0.02m, '1970-01-04T00:00:02.000000Z')""");
            // the exact products: 9899999999999.9901 + 99999999999989800000000000.0101 + 0.0297, and with the tax
            // 99000000000009701999999999.990199 + 101999999999989596000000000.010302 + 0.030294
            TestUtils.assertEquals("""
                    s1\ts2
                    99999999999999700000000000.0299\t200999999999999298000000000.030795
                    """, rows(QueryEngine.BATCH, """
                    SELECT sum(price * (1 - disc)) AS s1, sum(price * (1 - disc) * (1 + tax)) AS s2
                    FROM t
                    WHERE grp = 'big'"""));
            final CompactDecimalRow[] allRows = buildCompactDecimalRows(true);
            final String expectedAllGrouped = expectedCompactGrouped(allRows);
            assertCompactColumns("cse,argument", expectedAllGrouped, grouped);
            assertCompactColumns("argument", expectedCompactGroupByKey(allRows), """
                    SELECT price * (1 - disc) AS k, sum(price * (1 - disc)) AS s1, sum(price * (1 - disc) * (1 + tax)) AS s2
                    FROM t
                    GROUP BY k
                    ORDER BY k""");
            assertCompactColumns("argument", expectedCompactMaxByGrp(allRows), """
                    SELECT grp, max(price * (1 - disc)) AS m, sum(price * (1 - disc) * (1 + tax)) AS s2
                    FROM t
                    GROUP BY grp
                    ORDER BY grp""");
            // the fill is an operation of its own over the groups, so the SAMPLE BY reads the projection as without one
            assertCompactColumns("cse,argument", expectedCompactSampleBy(allRows, true), """
                    SELECT ts, sum(price * (1 - disc)) AS s1, sum(price * (1 - disc) * (1 + tax)) AS s2
                    FROM t
                    SAMPLE BY 1h FILL(NULL)
                    ORDER BY ts""");
            // groups that end in the order of the timestamp, and a call that parallel plans run on one driver
            assertCompactColumns("cse,argument", expectedCompactGroupByTs(allRows), """
                    SELECT ts, sum(price * (1 - disc)) AS s1, sum(price * (1 - disc) * (1 + tax)) AS s2
                    FROM t
                    GROUP BY ts
                    ORDER BY ts""");
            assertCompactColumns("cse,argument", expectedCompactFirstByGrp(allRows), """
                    SELECT grp, first(price) AS f, sum(price * (1 - disc)) AS s1, sum(price * (1 - disc) * (1 + tax)) AS s2
                    FROM t
                    GROUP BY grp
                    ORDER BY grp""");
            // the same rows from Parquet, whose pages the projection reads through another layout
            execute("ALTER TABLE t CONVERT PARTITION TO PARQUET WHERE ts < '1970-01-04'");
            assertCompactColumns("cse,argument", expectedAllGrouped, grouped);
        });
    }

    /**
     * Gap #11: Fallible bind expressions, ColumnExpression.isCast(), and runtime-fallible batch ops
     * (`FROM_BASE64`, `BASE64`, `MATCH`, `TO_TIMEZONE`, `SPLIT_PART`, `ARRAY_SHIFT`, `CONCAT`) must
     * never be hoisted ahead of earlier errors and must report exact error types, messages, and positions.
     */
    @Test
    public void testDoesNotHoistFallibleBindsCastsOrRuntimeFallibleOps() throws Exception {
        assertMemoryLeak(() -> {
            execute("""
                    CREATE TABLE t (
                        id INT,
                        a DECIMAL(10, 2),
                        x LONG,
                        txt VARCHAR,
                        b64 VARCHAR,
                        tz VARCHAR,
                        pat VARCHAR,
                        part INT,
                        arr DOUBLE[],
                        ts TIMESTAMP,
                        ts_big TIMESTAMP,
                        ts_nano TIMESTAMP_NS
                    )""");
            execute("""
                    INSERT INTO t VALUES
                        (1, 0.00m, 10, 'not_a_num', '!!!bad_b64!!!', 'Not/A_Zone', '[unclosed', 0, ARRAY[1.0, 2.0], '2024-01-01T00:00:00.000000Z', '2900-01-01T00:00:00.000000Z', '2024-01-01T00:00:00.000000000Z'),
                        (2, 2.00m, 20, '42', 'YQ==', 'UTC', '42', 1, ARRAY[3.0, 4.0], '2024-01-01T01:00:00.000000Z', '2024-01-01T01:00:00.000000Z', '2024-01-01T01:00:00.000000000Z')""");

            // 1. Bind cast (`x + cast($1 AS LONG)`) and bind division (`x + (10.00m / $1)`)
            bindVariableService.clear();
            bindVariableService.setStr(0, "not_a_long");
            assertNotHoistedAndDivisionByZero("SELECT 1.00m / a AS r0, x + cast($1 AS LONG) AS r1, (x + cast($1 AS LONG)) + 1 AS r2 FROM t");

            bindVariableService.clear();
            bindVariableService.setDecimal(0, 0L, 0L, 0L, 0L, ColumnType.getDecimalType(10, 2));
            assertNotHoistedAndDivisionByZero("SELECT 1.00m / a AS r0, x + (10.00m / $1) AS r1, (x + (10.00m / $1)) + 1.00m AS r2 FROM t");

            // 2. Runtime-fallible batch ops: FROM_BASE64, TO_TIMEZONE, ARRAY_SHIFT, ColumnExpression cast
            bindVariableService.clear();
            final String[] fallibleQueries = {
                    "SELECT 1.00m / a AS r0, from_base64(b64) AS r1, length(from_base64(b64)) AS r2 FROM t",
                    "SELECT 1.00m / a AS r0, to_timezone(ts, tz) AS r1, extract(hour FROM to_timezone(ts, tz)) AS r2 FROM t",
                    "SELECT 1.00m / a AS r0, shift(arr, 1) AS r1, array_sum(shift(arr, 1)) AS r2 FROM t",
                    "SELECT 1.00m / a AS r0, cast(txt AS LONG) AS r1, cast(txt AS LONG) + 1 AS r2 FROM t",
                    // Coarse-time column widened to TIMESTAMP_NS overflows nanosecond range ('2900-01-01')
                    "SELECT 1.00m / a AS r0, ts_nano < ts_big AS r1, NOT (ts_nano < ts_big) AS r2 FROM t"
            };
            for (String sql : fallibleQueries) {
                assertNotHoistedAndDivisionByZero(sql);
            }

            // Coarse-time bind variable widened to TIMESTAMP_NS overflows nanosecond range ('2900-01-01')
            bindVariableService.clear();
            bindVariableService.setTimestamp(0, 29_348_006_400_000_000L);
            assertNotHoistedAndDivisionByZero("SELECT 1.00m / a AS r0, ts_nano < $1 AS r1, NOT (ts_nano < $1) AS r2 FROM t");
            bindVariableService.clear();

            // Coarse-time literal constant widened to TIMESTAMP_NS in `datediff` overflows nanosecond range;
            // must NOT hoist ahead of `1.00m / a`, so BATCH reports `Division by zero` (not `inconvertible value`).
            assertNotHoistedAndDivisionByZero("SELECT 1.00m / a AS r0, datediff('d', '2900-01-01T00:00:00.000000Z'::TIMESTAMP, ts_nano) AS r1, datediff('d', '2900-01-01T00:00:00.000000Z'::TIMESTAMP, ts_nano) + 1 AS r2 FROM t");

            // Runtime-fallible SPLIT_PART with bind index 0 (`SPLIT_PART` requires constant or placeholder index)
            bindVariableService.clear();
            bindVariableService.setInt(0, 0);
            final String splitPartSql = "SELECT 1.00m / a AS r0, split_part(txt, '_', $1) AS r1, length(split_part(txt, '_', $1)) AS r2 FROM t";
            Assert.assertFalse("SPLIT_PART must not hoist\n" + splitPartSql, explain(QueryEngine.BATCH, splitPartSql).contains("AS cse"));
            final SqlException splitPartErr = Assert.assertThrows(SqlException.class, () -> rows(QueryEngine.BATCH, splitPartSql));
            Assert.assertEquals(splitPartSql, 45, splitPartErr.getPosition());
            TestUtils.assertEquals("field position must not be zero", splitPartErr.getFlyweightMessage());

            // Runtime-fallible regex bind pattern (`MATCH` / `NOT_MATCH`): must not hoist
            bindVariableService.clear();
            bindVariableService.setStr(0, "[unclosed");
            final String matchSql = "SELECT 1.00m / a AS r0, txt ~ $1 AS r1, NOT (txt ~ $1) AS r2 FROM t";
            Assert.assertFalse("MATCH must not hoist\n" + matchSql, explain(QueryEngine.BATCH, matchSql).contains("AS cse"));
            final SqlException matchErr = Assert.assertThrows(SqlException.class, () -> rows(QueryEngine.BATCH, matchSql));
            Assert.assertEquals(matchSql, 39, matchErr.getPosition());
            TestUtils.assertContains(matchErr.getFlyweightMessage(), "Unclosed character class near index 8");
            bindVariableService.clear();

            // Also verify MATCH, BASE64, and CONCAT are not hoisted (may hit step/buffer limits)
            Assert.assertFalse(explain(QueryEngine.BATCH, "SELECT txt ~ '42' AS r1, NOT (txt ~ '42') AS r2 FROM t").contains("AS cse"));
            Assert.assertFalse(explain(QueryEngine.BATCH, "SELECT base64(from_base64('YQ=='), 100) AS r1, length(base64(from_base64('YQ=='), 100)) AS r2 FROM t").contains("AS cse"));
            Assert.assertFalse(explain(QueryEngine.BATCH, "SELECT concat(txt, '_x') AS r1, length(concat(txt, '_x')) AS r2 FROM t").contains("AS cse"));
        });
    }

    /**
     * Gap #12: Deeply nested expression stress test (500+ nested ops) verifying linear O(N) compile
     * time, no stack overflow, CSE factoring, and exact results.
     */
    @Test
    public void testDeeplyNestedExpressionLinearCompile() throws Exception {
        setProperty(PropertyKey.CAIRO_SQL_EXPRESSION_MAX_DEPTH, 2000);
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t (id INT, a LONG)");
            execute("INSERT INTO t SELECT x::INT, x FROM long_sequence(10)");

            final StringBuilder expr = new StringBuilder("a");
            long added = 0;
            for (int i = 1; i <= 510; i++) {
                expr.insert(0, '(').append(" + ").append(i & 7).append(')');
                added += (i & 7);
            }
            final String deep = expr.toString();
            final String sql = "SELECT id, " + deep + " + 1 AS v1, " + deep + " + 2 AS v2 FROM t";

            final long t0 = System.nanoTime();
            final String batchPlan = explain(QueryEngine.BATCH, sql);
            final long elapsedMs = (System.nanoTime() - t0) / 1_000_000L;
            Assert.assertTrue("deeply nested CSE took too long: " + elapsedMs + " ms", elapsedMs < 5_000L);
            TestUtils.assertContains(batchPlan, "AS cse");
            final StringSink expected = new StringSink();
            expected.put("id\tv1\tv2\n");
            for (int x = 1; x <= 10; x++) {
                expected.put(x).put('\t').put(x + added + 1).put('\t').put(x + added + 2).put('\n');
            }
            TestUtils.assertEquals(sorted(expected), sorted(rows(QueryEngine.BATCH, sql)));
        });
    }

    /**
     * Gap #13: `foldedSubqueries` and `administrativeFact` preservation under `PLAN_PARANOIA_MODE`.
     */
    @Test
    public void testPreservesFoldedSubqueriesUnderPlanParanoia() throws Exception {
        final boolean prevParanoia = ParanoiaState.PLAN_PARANOIA_MODE;
        ParanoiaState.PLAN_PARANOIA_MODE = true;
        try {
            assertMemoryLeak(() -> {
                execute("CREATE TABLE t (a LONG, s SYMBOL)");
                execute("INSERT INTO t VALUES (1, 'x'), (2, 'y'), (3, 'z'), (NULL, NULL)");
                execute("CREATE TABLE u (b SYMBOL)");
                execute("INSERT INTO u VALUES ('x'), ('y')");

                // View with a false conjunction folding a subquery onto the ConstantExpression,
                // alongside repeated CSE expressions under PLAN_PARANOIA_MODE.
                final QueryEngine prev = sqlExecutionContext.getQueryEngine();
                sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
                try {
                    execute("""
                            CREATE VIEW v_folded AS (
                                SELECT
                                    a + 1 AS c1,
                                    (a + 1) * 2 AS c2,
                                    (a > 0 AND false AND s IN (SELECT b FROM u)) AS f1,
                                    (a > 0 AND false AND s IN (SELECT b FROM u)) AS f2
                                FROM t
                                WHERE a > 0 OR (false AND s IN (SELECT b FROM u))
                            )""");
                } finally {
                    sqlExecutionContext.setQueryEngine(prev);
                }
                TestUtils.assertEquals(
                        sorted("""
                                c1\tc2\tf1\tf2
                                2\t4\tfalse\tfalse
                                3\t6\tfalse\tfalse
                                4\t8\tfalse\tfalse
                                """),
                        sorted(rows(QueryEngine.BATCH, "SELECT * FROM v_folded"))
                );
                TestUtils.assertEquals(
                        sorted("""
                                c1\tc2\tm1\tm2
                                2\t4\ttrue\tfalse
                                3\t6\ttrue\tfalse
                                4\t8\tfalse\tfalse
                                null\tnull\tfalse\tfalse
                                """),
                        sorted(rows(QueryEngine.BATCH, "SELECT a + 1 AS c1, (a + 1) * 2 AS c2, (s IN (SELECT b FROM u)) AS m1, (a > 0 AND false AND s IN (SELECT b FROM u)) AS m2 FROM t"))
                );
            });
        } finally {
            ParanoiaState.PLAN_PARANOIA_MODE = prevParanoia;
        }
    }

    /**
     * Gap #14: Top-K `ORDER BY ... LIMIT` deferral must NOT be defeated by CSE: projections whose
     * sort keys pass through directly stay deferred behind `Sort`, while sorts on computed keys
     * still benefit from CSE.
     */
    @Test
    public void testPreservesTopKSortPayloadDeferral() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t (id INT, k INT, a LONG, b LONG)");
            execute("INSERT INTO t SELECT x::INT, (x % 10)::INT, x * 3, x * 7 FROM long_sequence(200)");
            execute("CREATE TABLE u (k INT, w LONG)");
            execute("INSERT INTO u SELECT x::INT, x * 11 FROM long_sequence(10)");

            final String expectedScanTopK = """
                    id\tx\ty
                    1\t30\t31
                    2\t60\t61
                    3\t90\t91
                    4\t120\t121
                    5\t150\t151
                    6\t180\t181
                    7\t210\t211
                    8\t240\t241
                    9\t270\t271
                    10\t300\t301
                    """;

            // 1. Scan-backed Top-K ORDER BY id LIMIT 10: sortPayload defers projection to 10 rows!
            final String topKScan = "SELECT id, (a + b) * 3 AS x, (a + b) * 3 + 1 AS y FROM t ORDER BY id LIMIT 10";
            final String scanPlan = explain(QueryEngine.BATCH, topKScan);
            TestUtils.assertContains(scanPlan, "computes the rows the sort below it emits");
            Assert.assertFalse("CSE must not run eagerly before Top-K sort\n" + scanPlan, scanPlan.contains("AS cse"));
            TestUtils.assertEquals(expectedScanTopK, rows(QueryEngine.BATCH, topKScan));

            // 2. Join-backed Top-K ORDER BY t.id LIMIT 10: sortPayload defers projection to 10 rows!
            final String topKJoin = """
                    SELECT t.id, (t.a + t.b + u.w) * 3 AS x, (t.a + t.b + u.w) * 3 + 1 AS y
                    FROM t JOIN u ON t.k = u.k
                    ORDER BY t.id
                    LIMIT 10""";
            final String joinPlan = explain(QueryEngine.BATCH, topKJoin);
            TestUtils.assertContains(joinPlan, "computes the rows the sort below it emits");
            Assert.assertFalse("CSE must not defeat join Top-K deferral\n" + joinPlan, joinPlan.contains("AS cse"));
            TestUtils.assertEquals("""
                    id\tx\ty
                    1\t63\t64
                    2\t126\t127
                    3\t189\t190
                    4\t252\t253
                    5\t315\t316
                    6\t378\t379
                    7\t441\t442
                    8\t504\t505
                    9\t567\t568
                    11\t363\t364
                    """, rows(QueryEngine.BATCH, topKJoin));

            // 3. Sort on computed key `x`: sortPayload cannot defer -> CSE MUST still fire!
            final String sortComputed = "SELECT id, (a + b) * 3 AS x, (a + b) * 3 + 1 AS y FROM t ORDER BY x, id LIMIT 10";
            TestUtils.assertContains(explain(QueryEngine.BATCH, sortComputed), "AS cse");
            TestUtils.assertEquals(expectedScanTopK, rows(QueryEngine.BATCH, sortComputed));
        });
    }

    /**
     * Gap #15: Metadata & SQL-context matrix covering DECIMAL scale distinctions, TIMESTAMP vs
     * TIMESTAMP_NS, SYMBOL-returning CSE, FILTER (WHERE ...) on first(sym), views, materialized
     * views, UNION ALL, WINDOW, and JOIN.
     */
    @Test
    public void testMetadataAndSqlContextMatrix() throws Exception {
        assertMemoryLeak(() -> {
            execute("""
                    CREATE TABLE t (
                        id INT,
                        k INT,
                        a LONG,
                        b LONG,
                        d2 DECIMAL(10, 2),
                        d4 DECIMAL(10, 4),
                        sym1 SYMBOL,
                        sym2 SYMBOL,
                        flag BOOLEAN,
                        ts TIMESTAMP,
                        tns TIMESTAMP_NS
                    ) TIMESTAMP(ts) PARTITION BY DAY""");
            execute("""
                    INSERT INTO t
                    SELECT
                        x::INT,
                        (x % 5)::INT,
                        x * 3,
                        x * 7 + 1,
                        (x % 100 / 100.0)::DECIMAL(10, 2),
                        (x % 100 / 10000.0)::DECIMAL(10, 4),
                        's' || (x % 4),
                        'q' || (x % 3),
                        x % 2 = 0,
                        '2024-01-01T00:00:00.000000Z'::TIMESTAMP + x * 600_000_000L,
                        '2024-01-01T00:00:00.000000000Z'::TIMESTAMP_NS + x * 600_000_000_000L
                    FROM long_sequence(80)""");
            execute("CREATE TABLE dim (k INT, mult LONG)");
            execute("INSERT INTO dim VALUES (0, 2), (1, 3), (2, 5), (3, 7), (4, 11)");

            final StringSink expectedDecScales = new StringSink();
            expectedDecScales.put("id\ta1\ta2\tb1\tb2\n");
            final StringSink expectedTsPrec = new StringSink();
            expectedTsPrec.put("id\th_us1\th_us2\th_ns1\th_ns2\n");
            final StringSink expectedSymCse = new StringSink();
            expectedSymCse.put("id\ts1\ts2\n");
            final String[] firstSym = new String[5];
            final String[] lastSym = new String[5];
            final long[] filterSum = new long[5];
            final long[] mults = {2, 3, 5, 7, 11};
            final long[] winSum = new long[5];
            final long[] winMax = new long[5];
            Arrays.fill(winMax, Long.MIN_VALUE);
            final StringSink expectedJoinWin = new StringSink();
            expectedJoinWin.put("id\tw1\tw2\n");
            final StringSink expectedUnionAll = new StringSink();
            expectedUnionAll.put("id\tu1\tu2\n");
            final StringSink expectedView = new StringSink();
            expectedView.put("id\tx\ty\n");
            final long[] mvSum = new long[14];
            final long[] mvCnt = new long[14];
            for (int x = 1; x <= 80; x++) {
                final int k = x % 5;
                final long ab = x * 10L + 1L;
                final int h = x / 6;
                final String hh = h < 10 ? "0" + h : Integer.toString(h);
                expectedDecScales.put(x).put('\t')
                        .put(BigDecimal.valueOf(100L + x, 2).toPlainString()).put('\t')
                        .put(BigDecimal.valueOf(300L + x, 2).toPlainString()).put('\t')
                        .put(BigDecimal.valueOf(10_000L + x, 4).toPlainString()).put('\t')
                        .put(BigDecimal.valueOf(30_000L + x, 4).toPlainString()).put('\n');
                expectedTsPrec.put(x).put("\t2024-01-01T").put(hh).put(":00:00.000000Z\t").put(h)
                        .put("\t2024-01-01T").put(hh).put(":00:00.000000000Z\t").put(h).put('\n');
                final String symChoice = x % 2 == 0 ? "s" + (x % 4) : "q" + (x % 3);
                expectedSymCse.put(x).put('\t').put(symChoice).put("\t2\n");
                if (ab > 100) {
                    if (firstSym[k] == null) {
                        firstSym[k] = "s" + (x % 4);
                    }
                    lastSym[k] = "q" + (x % 3);
                    filterSum[k] += ab;
                }
                final long prod = ab * mults[k];
                winSum[k] += prod;
                winMax[k] = Math.max(winMax[k], prod);
                expectedJoinWin.put(x).put('\t').put((double) winSum[k]).put('\t').put(winMax[k]).put('\n');
                final long u1 = k < 2 ? ab * 2L : ab * 3L;
                expectedUnionAll.put(x).put('\t').put(u1).put('\t').put(u1 + 1).put('\n');
                expectedView.put(x).put('\t').put(ab * 3L).put('\t').put(ab * 3L + 1).put('\n');
                mvSum[h] += ab * 2L;
                mvCnt[h]++;
            }
            final StringSink expectedFilterFirstSym = new StringSink();
            expectedFilterFirstSym.put("k\tf1\tf2\ts1\n");
            for (int k = 0; k < 5; k++) {
                expectedFilterFirstSym.put(k).put('\t').put(firstSym[k]).put('\t').put(lastSym[k]).put('\t').put(filterSum[k]).put('\n');
            }
            final StringSink expectedMv = new StringSink();
            expectedMv.put("ts\ts1\ta1\n");
            for (int h = 0; h < 14; h++) {
                expectedMv.put("2024-01-01T");
                if (h < 10) {
                    expectedMv.put('0');
                }
                expectedMv.put(h).put(":00:00.000000Z\t").put(mvSum[h]).put('\t').put((double) mvSum[h] / mvCnt[h]).put('\n');
            }

            // 1. Different DECIMAL(p, s) scales must never collide in value numbering
            final String decScales = """
                    SELECT id,
                        (d2 + 1.00m) AS a1, (d2 + 1.00m) + 2.00m AS a2,
                        (d4 + 1.0000m) AS b1, (d4 + 1.0000m) + 2.0000m AS b2
                    FROM t""";
            TestUtils.assertContains(explain(QueryEngine.BATCH, decScales), "AS cse");
            TestUtils.assertEquals(sorted(expectedDecScales), sorted(rows(QueryEngine.BATCH, decScales)));

            // 2. TIMESTAMP vs TIMESTAMP_NS must never collide
            final String tsPrecision = """
                    SELECT id,
                        date_trunc('hour', ts) AS h_us1,
                        extract(hour FROM date_trunc('hour', ts)) AS h_us2,
                        date_trunc('hour', tns) AS h_ns1,
                        extract(hour FROM date_trunc('hour', tns)) AS h_ns2
                    FROM t""";
            TestUtils.assertContains(explain(QueryEngine.BATCH, tsPrecision), "AS cse");
            TestUtils.assertEquals(sorted(expectedTsPrec), sorted(rows(QueryEngine.BATCH, tsPrecision)));

            // 3. SYMBOL-returning CSE (`CASE` / `coalesce` of symbols)
            final String symCse = """
                    SELECT id,
                        CASE WHEN flag THEN sym1 ELSE sym2 END AS s1,
                        length(CASE WHEN flag THEN sym1 ELSE sym2 END) AS s2
                    FROM t""";
            TestUtils.assertEquals(sorted(expectedSymCse), sorted(rows(QueryEngine.BATCH, symCse)));

            // 4. FILTER (WHERE ...) on first(sym) with shared filter subexpression (zero-alloc FilteredAggregateFactory!)
            final String filterFirstSym = """
                    SELECT k,
                        first(sym1) FILTER (WHERE (a + b) > 100) AS f1,
                        last(sym2) FILTER (WHERE (a + b) > 100) AS f2,
                        sum(a + b) FILTER (WHERE (a + b) > 100) AS s1
                    FROM t
                    GROUP BY k
                    ORDER BY k""";
            TestUtils.assertContains(explain(QueryEngine.BATCH, filterFirstSym), "AS cse");
            TestUtils.assertEquals(expectedFilterFirstSym.toString(), rows(QueryEngine.BATCH, filterFirstSym));

            // 5. JOIN + WINDOW + UNION ALL
            final String joinWindow = """
                    SELECT t.id,
                        sum((t.a + t.b) * dim.mult) OVER (PARTITION BY t.k ORDER BY t.ts) AS w1,
                        max((t.a + t.b) * dim.mult) OVER (PARTITION BY t.k ORDER BY t.ts) AS w2
                    FROM t JOIN dim ON t.k = dim.k
                    ORDER BY t.id""";
            TestUtils.assertEquals(expectedJoinWin.toString(), rows(QueryEngine.BATCH, joinWindow));

            final String unionAll = """
                    SELECT id, (a + b) * 2 AS u1, (a + b) * 2 + 1 AS u2 FROM t WHERE k < 2
                    UNION ALL
                    SELECT id, (a + b) * 3 AS u1, (a + b) * 3 + 1 AS u2 FROM t WHERE k >= 2""";
            TestUtils.assertContains(explain(QueryEngine.BATCH, unionAll), "AS cse");
            TestUtils.assertEquals(sorted(expectedUnionAll), sorted(rows(QueryEngine.BATCH, unionAll)));

            // 6. Regular VIEW with CSE
            execute("CREATE VIEW v_cse AS (SELECT id, (a + b) * 3 AS x, (a + b) * 3 + 1 AS y FROM t)");
            TestUtils.assertContains(explain(QueryEngine.BATCH, "SELECT * FROM v_cse"), "AS cse");
            TestUtils.assertEquals(sorted(expectedView), sorted(rows(QueryEngine.BATCH, "SELECT * FROM v_cse")));

            // 7. MATERIALIZED VIEW with CSE (create + full refresh + query on WAL base table)
            execute("CREATE TABLE t_wal (a LONG, b LONG, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("INSERT INTO t_wal SELECT a, b, ts FROM t");
            drainWalQueue();
            final QueryEngine prev = sqlExecutionContext.getQueryEngine();
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            try {
                execute("""
                        CREATE MATERIALIZED VIEW mv_cse WITH BASE t_wal REFRESH MANUAL AS (
                            SELECT ts, sum((a + b) * 2) AS s1, avg((a + b) * 2) AS a1
                            FROM t_wal
                            SAMPLE BY 1h
                        ) PARTITION BY DAY""");
                execute("REFRESH MATERIALIZED VIEW mv_cse FULL");
                drainWalAndMatViewQueues();
            } finally {
                sqlExecutionContext.setQueryEngine(prev);
            }
            TestUtils.assertEquals(
                    expectedMv.toString(),
                    rows(QueryEngine.BATCH, "SELECT ts, sum((a + b) * 2) AS s1, avg((a + b) * 2) AS a1 FROM t_wal SAMPLE BY 1h ORDER BY ts")
            );
            TestUtils.assertEquals(expectedMv.toString(), rows(QueryEngine.BATCH, "SELECT * FROM mv_cse ORDER BY ts"));
        });
    }

    private static CompactDecimalRow[] buildCompactDecimalRows(boolean includeBig) throws Exception {
        final int total = includeBig ? 3003 : 3000;
        final CompactDecimalRow[] rows = new CompactDecimalRow[total];
        for (int x = 1; x <= 3000; x++) {
            // SQL evaluates `(x * 13 % 5000 / 100.0 - 20)::DECIMAL(15, 2)` via Numbers.doubleToDecimal(..., lossy = true),
            // which truncates the shortest (Ryu) decimal representation of the IEEE-754 double to scale 2.
            final BigDecimal price = (x % 5 == 4 || x % 11 == 0) ? null
                    : new BigDecimal(Double.toString((x * 13L % 5000L) / 100.0 - 20.0)).setScale(2, RoundingMode.DOWN);
            final BigDecimal disc = x % 13 == 0 ? null : BigDecimal.valueOf(x % 11L, 2);
            final BigDecimal tax = x % 17 == 0 ? null : BigDecimal.valueOf(x % 9L, 2);
            rows[x - 1] = new CompactDecimalRow("g" + (x % 5), price, disc, tax, x * 60_000_000L);
        }
        if (includeBig) {
            final long base = MicrosFormatUtils.parseTimestamp("1970-01-04T00:00:00.000000Z");
            rows[3000] = new CompactDecimalRow("big", new BigDecimal("9999999999999.99"), new BigDecimal("0.01"), new BigDecimal("9999999999999.99"), base);
            rows[3001] = new CompactDecimalRow("big", new BigDecimal("-9999999999999.99"), new BigDecimal("9999999999999.99"), new BigDecimal("0.02"), base + 1_000_000L);
            rows[3002] = new CompactDecimalRow("big", new BigDecimal("0.03"), new BigDecimal("0.01"), new BigDecimal("0.02"), base + 2_000_000L);
        }
        return rows;
    }

    private static String expectedCompactFirstByGrp(CompactDecimalRow[] rows) {
        final TreeMap<String, CompactGroupAcc> groups = new TreeMap<>();
        for (CompactDecimalRow r : rows) {
            groups.computeIfAbsent(r.grp, k -> new CompactGroupAcc()).add(r);
        }
        final StringSink sink = new StringSink();
        sink.put("grp\tf\ts1\ts2\n");
        for (Map.Entry<String, CompactGroupAcc> e : groups.entrySet()) {
            final CompactGroupAcc acc = e.getValue();
            sink.put(e.getKey()).put('\t')
                    .put(acc.firstPrice == null ? "" : acc.firstPrice.toPlainString()).put('\t')
                    .put(acc.s1 == null ? "" : acc.s1.toPlainString()).put('\t')
                    .put(acc.s2 == null ? "" : acc.s2.toPlainString()).put('\n');
        }
        return sink.toString();
    }

    private static String expectedCompactGroupByKey(CompactDecimalRow[] rows) {
        final CompactGroupAcc nullGroup = new CompactGroupAcc();
        boolean hasNullGroup = false;
        final TreeMap<BigDecimal, CompactGroupAcc> groups = new TreeMap<>();
        for (CompactDecimalRow r : rows) {
            final BigDecimal k = r.p1();
            if (k == null) {
                hasNullGroup = true;
                nullGroup.add(r);
            } else {
                groups.computeIfAbsent(k, ignored -> new CompactGroupAcc()).add(r);
            }
        }
        final StringSink sink = new StringSink();
        sink.put("k\ts1\ts2\n");
        if (hasNullGroup) {
            sink.put('\t')
                    .put(nullGroup.s1 == null ? "" : nullGroup.s1.toPlainString()).put('\t')
                    .put(nullGroup.s2 == null ? "" : nullGroup.s2.toPlainString()).put('\n');
        }
        for (Map.Entry<BigDecimal, CompactGroupAcc> e : groups.entrySet()) {
            final CompactGroupAcc acc = e.getValue();
            sink.put(e.getKey().toPlainString()).put('\t')
                    .put(acc.s1 == null ? "" : acc.s1.toPlainString()).put('\t')
                    .put(acc.s2 == null ? "" : acc.s2.toPlainString()).put('\n');
        }
        return sink.toString();
    }

    private static String expectedCompactGroupByTs(CompactDecimalRow[] rows) {
        final StringSink sink = new StringSink();
        sink.put("ts\ts1\ts2\n");
        for (CompactDecimalRow r : rows) {
            final BigDecimal p1 = r.p1();
            final BigDecimal p2 = r.p2(p1);
            MicrosFormatUtils.appendDateTimeUSec(sink, r.ts);
            sink.put('\t').put(p1 == null ? "" : p1.toPlainString())
                    .put('\t').put(p2 == null ? "" : p2.toPlainString()).put('\n');
        }
        return sink.toString();
    }

    private static String expectedCompactGrouped(CompactDecimalRow[] rows) {
        final TreeMap<String, CompactGroupAcc> groups = new TreeMap<>();
        for (CompactDecimalRow r : rows) {
            groups.computeIfAbsent(r.grp, k -> new CompactGroupAcc()).add(r);
        }
        final StringSink sink = new StringSink();
        sink.put("grp\ts1\ta1\ts2\n");
        for (Map.Entry<String, CompactGroupAcc> e : groups.entrySet()) {
            final CompactGroupAcc acc = e.getValue();
            sink.put(e.getKey()).put('\t')
                    .put(acc.s1 == null ? "" : acc.s1.toPlainString()).put('\t')
                    .put(acc.s1 == null ? "" : acc.s1.divide(BigDecimal.valueOf(acc.cnt1), 4, RoundingMode.HALF_EVEN).toPlainString()).put('\t')
                    .put(acc.s2 == null ? "" : acc.s2.toPlainString()).put('\n');
        }
        return sink.toString();
    }

    private static String expectedCompactMaxByGrp(CompactDecimalRow[] rows) {
        final TreeMap<String, CompactGroupAcc> groups = new TreeMap<>();
        for (CompactDecimalRow r : rows) {
            groups.computeIfAbsent(r.grp, k -> new CompactGroupAcc()).add(r);
        }
        final StringSink sink = new StringSink();
        sink.put("grp\tm\ts2\n");
        for (Map.Entry<String, CompactGroupAcc> e : groups.entrySet()) {
            final CompactGroupAcc acc = e.getValue();
            sink.put(e.getKey()).put('\t')
                    .put(acc.max1 == null ? "" : acc.max1.toPlainString()).put('\t')
                    .put(acc.s2 == null ? "" : acc.s2.toPlainString()).put('\n');
        }
        return sink.toString();
    }

    private static String expectedCompactSampleBy(CompactDecimalRow[] rows, boolean fillNull) {
        final long hourMicros = 3_600_000_000L;
        final TreeMap<Long, CompactGroupAcc> buckets = new TreeMap<>();
        for (CompactDecimalRow r : rows) {
            final long bucket = (r.ts / hourMicros) * hourMicros;
            buckets.computeIfAbsent(bucket, k -> new CompactGroupAcc()).add(r);
        }
        final StringSink sink = new StringSink();
        sink.put("ts\ts1\ts2\n");
        if (fillNull) {
            final long first = buckets.firstKey();
            final long last = buckets.lastKey();
            for (long b = first; b <= last; b += hourMicros) {
                final CompactGroupAcc acc = buckets.get(b);
                MicrosFormatUtils.appendDateTimeUSec(sink, b);
                if (acc == null) {
                    sink.put("\t\t\n");
                } else {
                    sink.put('\t').put(acc.s1 == null ? "" : acc.s1.toPlainString())
                            .put('\t').put(acc.s2 == null ? "" : acc.s2.toPlainString()).put('\n');
                }
            }
        } else {
            for (Map.Entry<Long, CompactGroupAcc> e : buckets.entrySet()) {
                final CompactGroupAcc acc = e.getValue();
                MicrosFormatUtils.appendDateTimeUSec(sink, e.getKey());
                sink.put('\t').put(acc.s1 == null ? "" : acc.s1.toPlainString())
                        .put('\t').put(acc.s2 == null ? "" : acc.s2.toPlainString()).put('\n');
            }
        }
        return sink.toString();
    }

    private static String expectedCompactUngrouped(CompactDecimalRow[] rows) {
        final CompactGroupAcc acc = new CompactGroupAcc();
        for (CompactDecimalRow r : rows) {
            acc.add(r);
        }
        return "s1\ts2\n"
                + (acc.s1 == null ? "" : acc.s1.toPlainString()) + '\t'
                + (acc.s2 == null ? "" : acc.s2.toPlainString()) + '\n';
    }

    private static void assertCompactMatches(long raw, Decimal128 d128, Decimal256 d256) {
        if (raw == Numbers.LONG_NULL) {
            Assert.assertTrue(d128.isNull());
            Assert.assertTrue(d256.isNull());
        } else {
            Assert.assertFalse(d128.isNull());
            Assert.assertFalse(d256.isNull());
            final long sign = raw < 0 ? -1L : 0L;
            Assert.assertEquals(sign, d128.getHigh());
            Assert.assertEquals(raw, d128.getLow());
            Assert.assertEquals(sign, d256.getHh());
            Assert.assertEquals(sign, d256.getHl());
            Assert.assertEquals(sign, d256.getLh());
            Assert.assertEquals(raw, d256.getLl());
        }
    }

    /**
     * Asserts the computed columns that the plan of {@code sql} hands on as compact decimals, and the exact result.
     */
    private void assertCompactColumns(String expectedCompact, String expectedRows, String sql) throws Exception {
        final QueryEngine previous = sqlExecutionContext.getQueryEngine();
        sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
        try (SqlCompiler compiler = engine.getSqlCompiler();
             RecordCursorFactory factory = compiler.compile(sql, sqlExecutionContext).getRecordCursorFactory()) {
            TestUtils.assertEquals(sql, expectedCompact, BatchPlannerTestHooks.compactColumns(factory));
        } finally {
            sqlExecutionContext.setQueryEngine(previous);
        }
        TestUtils.assertEquals(sql, expectedRows, rows(QueryEngine.BATCH, sql));
    }

    private static void assertNotHoistedAndDivisionByZero(String sql) throws SqlException {
        final String batchPlan = explain(QueryEngine.BATCH, sql);
        Assert.assertFalse("fallible op must not hoist ahead of earlier error\n" + sql + "\n" + batchPlan, batchPlan.contains("AS cse"));

        final CairoException batchErr = Assert.assertThrows(CairoException.class, () -> rows(QueryEngine.BATCH, sql));
        Assert.assertEquals(sql, 13, batchErr.getPosition());
        TestUtils.assertEquals("'/' operation failed: Division by zero", batchErr.getFlyweightMessage());
    }

    private static String runWith(SqlCompiler compiler, SqlExecutionContext context, QueryEngine engineMode, String sql) throws SqlException {
        final QueryEngine prev = context.getQueryEngine();
        context.setQueryEngine(engineMode);
        try {
            final StringSink sink = new StringSink();
            TestUtils.printSql(compiler, context, sql, sink);
            return sink.toString();
        } finally {
            context.setQueryEngine(prev);
        }
    }

    private record CompactDecimalRow(String grp, BigDecimal price, BigDecimal disc, BigDecimal tax, long ts) {
        BigDecimal p1() {
            return price == null || disc == null ? null : price.multiply(BigDecimal.ONE.subtract(disc));
        }

        BigDecimal p2(BigDecimal p1) {
            return p1 == null || tax == null ? null : p1.multiply(BigDecimal.ONE.add(tax));
        }
    }

    private static final class CompactGroupAcc {
        long cnt1;
        BigDecimal firstPrice;
        boolean hasFirst;
        BigDecimal max1;
        BigDecimal s1;
        BigDecimal s2;

        void add(CompactDecimalRow r) {
            if (!hasFirst) {
                hasFirst = true;
                firstPrice = r.price;
            }
            final BigDecimal p1 = r.p1();
            if (p1 != null) {
                s1 = s1 == null ? p1 : s1.add(p1);
                cnt1++;
                if (max1 == null || p1.compareTo(max1) > 0) {
                    max1 = p1;
                }
                final BigDecimal p2 = r.p2(p1);
                if (p2 != null) {
                    s2 = s2 == null ? p2 : s2.add(p2);
                }
            }
        }
    }

    private static final class HostDecimal128IdentityFactory implements HostFunctionFactory {
        @Override
        public int getResultType(IntList argTypes) {
            return argTypes.getQuick(0);
        }

        @Override
        public String getSignature() {
            return "host_dec128(Ξ)";
        }

        @Override
        public Function newInstance(
                int position,
                ObjList<Function> args,
                IntList argPositions,
                io.questdb.cairo.CairoConfiguration configuration,
                SqlExecutionContext sqlExecutionContext
        ) {
            final Function arg = args.getQuick(0);
            return new HostDecimal128Fn(arg);
        }

        private static final class HostDecimal128Fn extends Decimal128Function implements UnaryFunction {
            private final Function arg;

            private HostDecimal128Fn(Function arg) {
                super(arg.getType());
                this.arg = arg;
            }

            @Override
            public Function getArg() {
                return arg;
            }

            @Override
            public void getDecimal128(Record rec, Decimal128 sink) {
                arg.getDecimal128(rec, sink);
            }
        }
    }

    private static final class HostDecimal256IdentityFactory implements HostFunctionFactory {
        @Override
        public int getResultType(IntList argTypes) {
            return argTypes.getQuick(0);
        }

        @Override
        public String getSignature() {
            return "host_dec256(Ξ)";
        }

        @Override
        public Function newInstance(
                int position,
                ObjList<Function> args,
                IntList argPositions,
                io.questdb.cairo.CairoConfiguration configuration,
                SqlExecutionContext sqlExecutionContext
        ) {
            final Function arg = args.getQuick(0);
            return new HostDecimal256Fn(arg);
        }

        private static final class HostDecimal256Fn extends Decimal256Function implements UnaryFunction {
            private final Function arg;

            private HostDecimal256Fn(Function arg) {
                super(arg.getType());
                this.arg = arg;
            }

            @Override
            public Function getArg() {
                return arg;
            }

            @Override
            public void getDecimal256(Record rec, Decimal256 sink) {
                arg.getDecimal256(rec, sink);
            }
        }
    }
}
