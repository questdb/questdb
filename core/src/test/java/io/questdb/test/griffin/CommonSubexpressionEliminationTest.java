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

import java.util.ArrayList;

/**
 * Tests BATCH-only common subexpression elimination: verifies plan factoring, exact agreement with
 * LEGACY results, strict preservation of LEGACY plans, and safety against hoisting fallible,
 * guarded, or non-deterministic subtrees.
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
            TestUtils.assertEquals(expectedMixed, rows(QueryEngine.LEGACY, mixedSql));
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
            TestUtils.assertEquals(expectedArgCse, rows(QueryEngine.LEGACY, argCseSql));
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
            TestUtils.assertEquals(expectedStandaloneAndIn, rows(QueryEngine.LEGACY, standaloneAndInSql));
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
            TestUtils.assertEquals(expectedSubscript, rows(QueryEngine.LEGACY, subscriptSql));
            TestUtils.assertEquals(expectedSubscript, rows(QueryEngine.BATCH, subscriptSql));

            final String allSql = "SELECT id, 'public' != ALL(current_schemas(b)) AS a1, 'other' != ALL(current_schemas(b)) AS a2 FROM t";
            final String allPlan = explain(QueryEngine.BATCH, allSql);
            Assert.assertFalse("CSE must not hoist ARRAY_STRING / FOLDED in ALL\n" + allPlan, allPlan.contains("AS cse"));
            final String expectedAll = """
                    id\ta1\ta2
                    1\tfalse\ttrue
                    2\tfalse\ttrue
                    """;
            TestUtils.assertEquals(expectedAll, rows(QueryEngine.LEGACY, allSql));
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
            TestUtils.assertEquals(expectedFolded, rows(QueryEngine.LEGACY, foldedSql));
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
                TestUtils.assertEquals(sql, expectedSimplifiable, rows(QueryEngine.LEGACY, sql));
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
            TestUtils.assertEquals(expectedNormal, rows(QueryEngine.LEGACY, normalSql));
            TestUtils.assertEquals(expectedNormal, rows(QueryEngine.BATCH, normalSql));
        });
    }

    @Test
    public void testDoesNotHoistFallibleAheadOfEarlierFallible() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t (id INT, a DECIMAL(10, 2), b DECIMAL(10, 2))");
            execute("INSERT INTO t VALUES (1, 0.00m, 0.00m), (2, 2.00m, 4.00m)");

            // Column 0 (`1.00 / a`) fails at position 7; column 1 & 2 repeat `1.00 / b`.
            // CSE must NOT hoist `1.00 / b` ahead of `1.00 / a`.
            final String sql = "SELECT 1.00m / a AS r0, 1.00m / b AS r1, (1.00m / b) + 1.00m AS r2 FROM t";
            final String batchPlan = explain(QueryEngine.BATCH, sql);
            Assert.assertFalse("fallible CSE must not be hoisted ahead of earlier fallible\n" + batchPlan, batchPlan.contains("AS cse"));

            // Both LEGACY and BATCH must raise the exact same division-by-zero error!
            CairoException legacyErr = null;
            try {
                rows(QueryEngine.LEGACY, sql);
            } catch (CairoException e) {
                legacyErr = e;
            }
            Assert.assertNotNull(legacyErr);

            CairoException batchErr = null;
            try {
                rows(QueryEngine.BATCH, sql);
            } catch (CairoException e) {
                batchErr = e;
            }
            Assert.assertNotNull(batchErr);
            Assert.assertEquals(legacyErr.getPosition(), batchErr.getPosition());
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
            TestUtils.assertEquals(rows(QueryEngine.LEGACY, guardedDivSharedCond), rows(QueryEngine.BATCH, guardedDivSharedCond));

            //    (b) distinct conditions: only the guarded division repeats -> NO CSE at all!
            final String guardedDiv = """
                    SELECT id,
                        CASE WHEN d != 0.00m THEN 10.00m / d ELSE 0.00m END AS c1,
                        CASE WHEN d > 0.00m THEN (10.00m / d) + 1.00m ELSE 0.00m END AS c2
                    FROM t ORDER BY id""";
            Assert.assertFalse(explain(QueryEngine.BATCH, guardedDiv).contains("AS cse"));
            TestUtils.assertEquals(rows(QueryEngine.LEGACY, guardedDiv), rows(QueryEngine.BATCH, guardedDiv));

            // 2. Guarded DECIMAL division in aggregate FILTER (WHERE ...)
            final String guardedFilter = """
                    SELECT
                        sum(10.00m / d) FILTER (WHERE d != 0.00m) AS s1,
                        max(10.00m / d) FILTER (WHERE d > 0.00m) AS s2
                    FROM t""";
            Assert.assertFalse(explain(QueryEngine.BATCH, guardedFilter).contains("AS cse"));
            TestUtils.assertEquals(rows(QueryEngine.LEGACY, guardedFilter), rows(QueryEngine.BATCH, guardedFilter));

            // 3. Guarded negative-length SUBSTRING in CASE WHEN
            final String guardedSubstr = """
                    SELECT id,
                        CASE WHEN len > 0 THEN substring(txt::STRING, 1, len) ELSE '' END AS s1,
                        CASE WHEN len >= 1 THEN length(substring(txt::STRING, 1, len)) ELSE 0 END AS s2
                    FROM t ORDER BY id""";
            Assert.assertFalse(explain(QueryEngine.BATCH, guardedSubstr).contains("AS cse"));
            TestUtils.assertEquals(rows(QueryEngine.LEGACY, guardedSubstr), rows(QueryEngine.BATCH, guardedSubstr));

            // 4. Guarded fallible CAST in CASE WHEN
            final String guardedCast = """
                    SELECT id,
                        CASE WHEN is_num THEN cast(txt AS INT) ELSE 0 END AS n1,
                        CASE WHEN is_num AND id > 0 THEN cast(txt AS INT) + 1 ELSE 0 END AS n2
                    FROM t ORDER BY id""";
            Assert.assertFalse(explain(QueryEngine.BATCH, guardedCast).contains("AS cse"));
            TestUtils.assertEquals(rows(QueryEngine.LEGACY, guardedCast), rows(QueryEngine.BATCH, guardedCast));

            // 5. Short-circuit AND guarding a fallible expression
            final String guardedAnd = """
                    SELECT id,
                        (d != 0.00m AND (10.00m / d) > 1.00m) AS b1,
                        (d > 0.00m AND (10.00m / d) < 10.00m) AS b2
                    FROM t ORDER BY id""";
            Assert.assertFalse(explain(QueryEngine.BATCH, guardedAnd).contains("AS cse"));
            TestUtils.assertEquals(rows(QueryEngine.LEGACY, guardedAnd), rows(QueryEngine.BATCH, guardedAnd));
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
            TestUtils.assertEquals(sorted(rows(QueryEngine.LEGACY, nested)), sorted(rows(QueryEngine.BATCH, nested)));

            // Repeated infallible string transformation is hoisted; fallible regexp_replace is not
            // hoisted across sibling projections so per-column error positions remain exact.
            final String textCse = """
                    SELECT id,
                        lower(txt) AS t1,
                        length(lower(txt)) AS t2
                    FROM t""";
            TestUtils.assertContains(explain(QueryEngine.BATCH, textCse), "AS cse");
            TestUtils.assertEquals(sorted(rows(QueryEngine.LEGACY, textCse)), sorted(rows(QueryEngine.BATCH, textCse)));

            final String regex = """
                    SELECT id,
                        regexp_replace(txt, '_[0-9]+_', '_X_') AS r1,
                        length(regexp_replace(txt, '_[0-9]+_', '_X_')) AS r2
                    FROM t ORDER BY id""";
            Assert.assertFalse("fallible regexp_replace must not hoist across sibling outputs", explain(QueryEngine.BATCH, regex).contains("AS cse"));
            TestUtils.assertEquals(rows(QueryEngine.LEGACY, regex), rows(QueryEngine.BATCH, regex));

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
            TestUtils.assertEquals(rows(QueryEngine.LEGACY, extract), rows(QueryEngine.BATCH, extract));

            // SAMPLE BY with repeated aggregate subexpression preserves designated timestamp
            final String sampleBy = """
                    SELECT ts,
                        sum((a + b) * c) AS s1,
                        avg((a + b) * c) AS s2
                    FROM t
                    SAMPLE BY 1d
                    ORDER BY ts""";
            TestUtils.assertContains(explain(QueryEngine.BATCH, sampleBy), "AS cse");
            TestUtils.assertEquals(rows(QueryEngine.LEGACY, sampleBy), rows(QueryEngine.BATCH, sampleBy));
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
                TestUtils.assertEquals(rows(QueryEngine.LEGACY, q1), rows(QueryEngine.BATCH, q1));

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
                TestUtils.assertEquals(rows(QueryEngine.LEGACY, q14), rows(QueryEngine.BATCH, q14));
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
            TestUtils.assertEquals(rows(QueryEngine.LEGACY, emptySql), rows(QueryEngine.BATCH, emptySql));

            // 2. Single row with NULLs
            execute("INSERT INTO t VALUES (1, 'g0', NULL, 5, NULL, 0.05m, 0.02m, '2024-01-01T00:00:00.000000Z')");
            TestUtils.assertEquals(rows(QueryEngine.LEGACY, emptySql), rows(QueryEngine.BATCH, emptySql));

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
            TestUtils.assertEquals(rows(QueryEngine.LEGACY, cteSql), rows(QueryEngine.BATCH, cteSql));

            // 5. Window function with repeated expression
            final String windowSql = """
                    SELECT id,
                        sum((a + b) * 2) OVER (PARTITION BY grp ORDER BY ts) AS w1,
                        avg((a + b) * 2) OVER (PARTITION BY grp ORDER BY ts) AS w2
                    FROM t
                    ORDER BY id""";
            TestUtils.assertEquals(rows(QueryEngine.LEGACY, windowSql), rows(QueryEngine.BATCH, windowSql));

            // 6. UNION ALL / EXCEPT / INTERSECT
            final String setSql = """
                    (SELECT id, (a + b) * 2 AS v1, (a + b) * 2 + 1 AS v2 FROM t WHERE id <= 30
                     UNION ALL
                     SELECT id, (a + b) * 2 AS v1, (a + b) * 2 + 1 AS v2 FROM t WHERE id > 90)
                    ORDER BY id""";
            TestUtils.assertContains(explain(QueryEngine.BATCH, setSql), "AS cse");
            TestUtils.assertEquals(rows(QueryEngine.LEGACY, setSql), rows(QueryEngine.BATCH, setSql));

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
            TestUtils.assertEquals(rows(QueryEngine.LEGACY, decGroupSql), rows(QueryEngine.BATCH, decGroupSql));

            // 8. Bind variables reused across executions with changing values
            final String bindSql = "SELECT id, (a + $1) * b AS p1, (a + $1) * b + $1 AS p2 FROM t ORDER BY id";
            for (long bindVal : new long[]{0L, 7L, -100L, Long.MIN_VALUE}) {
                bindVariableService.clear();
                bindVariableService.setLong(0, bindVal);
                TestUtils.assertEquals(rows(QueryEngine.LEGACY, bindSql), rows(QueryEngine.BATCH, bindSql));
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

                    for (String sql : queries) {
                        final String legacy = runWith(compiler, context, QueryEngine.LEGACY, sql);
                        final String batch = runWith(compiler, context, QueryEngine.BATCH, sql);
                        TestUtils.assertEquals(sql, legacy, batch);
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

                final String hostSql = """
                        SELECT id,
                            host_dec128(p128 + d128) AS h1,
                            (p128 + d128) + 1.00m AS n1,
                            host_dec256(p256 * (1 - d256)) AS h2,
                            (p256 * (1 - d256)) + 1.00m AS n2
                        FROM t
                        ORDER BY id""";
                TestUtils.assertEquals(
                        runWith(compiler, context, QueryEngine.LEGACY, hostSql),
                        runWith(compiler, context, QueryEngine.BATCH, hostSql)
                );

                final String sampleSql = """
                        SELECT ts,
                            sum(p128 + d128) AS s1,
                            avg(p128 + d128) AS a1,
                            sum(p256 * (1 - d256)) AS s2,
                            avg(p256 * (1 - d256)) AS a2
                        FROM t
                        SAMPLE BY 1h
                        ORDER BY ts""";
                TestUtils.assertEquals(
                        runWith(compiler, context, QueryEngine.LEGACY, sampleSql),
                        runWith(compiler, context, QueryEngine.BATCH, sampleSql)
                );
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
            assertCompactColumns("cse,argument", grouped);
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
            assertCompactColumns("cse,argument", grouped);
            assertCompactColumns("cse,argument", """
                    SELECT sum(price * (1 - disc)) AS s1, sum(price * (1 - disc) * (1 + tax)) AS s2 FROM t""");
            assertCompactColumns("cse,argument", """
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
            assertCompactColumns("cse,argument", grouped);
            assertCompactColumns("argument", """
                    SELECT price * (1 - disc) AS k, sum(price * (1 - disc)) AS s1, sum(price * (1 - disc) * (1 + tax)) AS s2
                    FROM t
                    GROUP BY k
                    ORDER BY k""");
            assertCompactColumns("argument", """
                    SELECT grp, max(price * (1 - disc)) AS m, sum(price * (1 - disc) * (1 + tax)) AS s2
                    FROM t
                    GROUP BY grp
                    ORDER BY grp""");
            // the fill is an operation of its own over the groups, so the SAMPLE BY reads the projection as without one
            assertCompactColumns("cse,argument", """
                    SELECT ts, sum(price * (1 - disc)) AS s1, sum(price * (1 - disc) * (1 + tax)) AS s2
                    FROM t
                    SAMPLE BY 1h FILL(NULL)
                    ORDER BY ts""");
            // groups that end in the order of the timestamp, and a call that parallel plans run on one driver
            assertCompactColumns("cse,argument", """
                    SELECT ts, sum(price * (1 - disc)) AS s1, sum(price * (1 - disc) * (1 + tax)) AS s2
                    FROM t
                    GROUP BY ts
                    ORDER BY ts""");
            assertCompactColumns("cse,argument", """
                    SELECT grp, first(price) AS f, sum(price * (1 - disc)) AS s1, sum(price * (1 - disc) * (1 + tax)) AS s2
                    FROM t
                    GROUP BY grp
                    ORDER BY grp""");
            // the same rows from Parquet, whose pages the projection reads through another layout
            execute("ALTER TABLE t CONVERT PARTITION TO PARQUET WHERE ts < '1970-01-04'");
            assertCompactColumns("cse,argument", grouped);
        });
    }

    /**
     * Gap #11: Fallible bind expressions, ColumnExpression.isCast(), and runtime-fallible batch ops
     * (`FROM_BASE64`, `BASE64`, `MATCH`, `TO_TIMEZONE`, `SPLIT_PART`, `ARRAY_SHIFT`, `CONCAT`) must
     * never be hoisted ahead of earlier errors and must match LEGACY error & position exactly.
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
            assertNotHoistedAndErrorMatches("SELECT 1.00m / a AS r0, x + cast($1 AS LONG) AS r1, (x + cast($1 AS LONG)) + 1 AS r2 FROM t");

            bindVariableService.clear();
            bindVariableService.setDecimal(0, 0L, 0L, 0L, 0L, ColumnType.getDecimalType(10, 2));
            assertNotHoistedAndErrorMatches("SELECT 1.00m / a AS r0, x + (10.00m / $1) AS r1, (x + (10.00m / $1)) + 1.00m AS r2 FROM t");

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
                assertNotHoistedAndErrorMatches(sql);
            }

            // Coarse-time bind variable widened to TIMESTAMP_NS overflows nanosecond range ('2900-01-01')
            bindVariableService.clear();
            bindVariableService.setTimestamp(0, 29_348_006_400_000_000L);
            assertNotHoistedAndErrorMatches("SELECT 1.00m / a AS r0, ts_nano < $1 AS r1, NOT (ts_nano < $1) AS r2 FROM t");
            bindVariableService.clear();

            // Coarse-time literal constant widened to TIMESTAMP_NS in `datediff` overflows nanosecond range;
            // must NOT hoist ahead of `1.00m / a`, so BATCH reports `Division by zero` (not `inconvertible value`).
            final String datediffCoarseToNano = "SELECT 1.00m / a AS r0, datediff('d', '2900-01-01T00:00:00.000000Z'::TIMESTAMP, ts_nano) AS r1, datediff('d', '2900-01-01T00:00:00.000000Z'::TIMESTAMP, ts_nano) + 1 AS r2 FROM t";
            final String datediffPlan = explain(QueryEngine.BATCH, datediffCoarseToNano);
            Assert.assertFalse("coarse-to-nano conversion must not hoist ahead of earlier error\n" + datediffPlan, datediffPlan.contains("AS cse"));
            final CairoException datediffErr = Assert.assertThrows(CairoException.class, () -> rows(QueryEngine.BATCH, datediffCoarseToNano));
            Assert.assertEquals(datediffCoarseToNano, 13, datediffErr.getPosition());
            TestUtils.assertEquals("'/' operation failed: Division by zero", datediffErr.getFlyweightMessage());

            // Runtime-fallible SPLIT_PART with bind index 0 (`SPLIT_PART` requires constant or placeholder index)
            bindVariableService.clear();
            bindVariableService.setInt(0, 0);
            assertNotHoistedAndErrorMatches("SELECT 1.00m / a AS r0, split_part(txt, '_', $1) AS r1, length(split_part(txt, '_', $1)) AS r2 FROM t");

            // Runtime-fallible regex bind pattern (`MATCH` / `NOT_MATCH`): must not hoist
            bindVariableService.clear();
            bindVariableService.setStr(0, "[unclosed");
            assertNotHoistedAndErrorMatches("SELECT 1.00m / a AS r0, txt ~ $1 AS r1, NOT (txt ~ $1) AS r2 FROM t");
            bindVariableService.clear();

            // Also verify MATCH, BASE64, and CONCAT are not hoisted (may hit step/buffer limits)
            Assert.assertFalse(explain(QueryEngine.BATCH, "SELECT txt ~ '42' AS r1, NOT (txt ~ '42') AS r2 FROM t").contains("AS cse"));
            Assert.assertFalse(explain(QueryEngine.BATCH, "SELECT base64(from_base64('YQ=='), 100) AS r1, length(base64(from_base64('YQ=='), 100)) AS r2 FROM t").contains("AS cse"));
            Assert.assertFalse(explain(QueryEngine.BATCH, "SELECT concat(txt, '_x') AS r1, length(concat(txt, '_x')) AS r2 FROM t").contains("AS cse"));
        });
    }

    /**
     * Gap #12: Deeply nested expression stress test (500+ nested ops) verifying linear O(N) compile
     * time, no stack overflow, CSE factoring, and exact agreement with LEGACY.
     */
    @Test
    public void testDeeplyNestedExpressionLinearCompile() throws Exception {
        setProperty(PropertyKey.CAIRO_SQL_EXPRESSION_MAX_DEPTH, 2000);
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t (id INT, a LONG)");
            execute("INSERT INTO t SELECT x::INT, x FROM long_sequence(10)");

            final StringBuilder expr = new StringBuilder("a");
            for (int i = 1; i <= 510; i++) {
                expr.insert(0, '(').append(" + ").append(i & 7).append(')');
            }
            final String deep = expr.toString();
            final String sql = "SELECT id, " + deep + " + 1 AS v1, " + deep + " + 2 AS v2 FROM t";

            final long t0 = System.nanoTime();
            final String batchPlan = explain(QueryEngine.BATCH, sql);
            final long elapsedMs = (System.nanoTime() - t0) / 1_000_000L;
            Assert.assertTrue("deeply nested CSE took too long: " + elapsedMs + " ms", elapsedMs < 5_000L);
            TestUtils.assertContains(batchPlan, "AS cse");
            TestUtils.assertEquals(sorted(rows(QueryEngine.LEGACY, sql)), sorted(rows(QueryEngine.BATCH, sql)));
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
                final String[] queries = {
                        "SELECT * FROM v_folded",
                        "SELECT a + 1 AS c1, (a + 1) * 2 AS c2, (s IN (SELECT b FROM u)) AS m1, (a > 0 AND false AND s IN (SELECT b FROM u)) AS m2 FROM t"
                };
                for (String sql : queries) {
                    TestUtils.assertEquals(sorted(rows(QueryEngine.LEGACY, sql)), sorted(rows(QueryEngine.BATCH, sql)));
                }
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

            // 1. Scan-backed Top-K ORDER BY id LIMIT 10: sortPayload defers projection to 10 rows!
            final String topKScan = "SELECT id, (a + b) * 3 AS x, (a + b) * 3 + 1 AS y FROM t ORDER BY id LIMIT 10";
            final String scanPlan = explain(QueryEngine.BATCH, topKScan);
            TestUtils.assertContains(scanPlan, "computes the rows the sort below it emits");
            Assert.assertFalse("CSE must not run eagerly before Top-K sort\n" + scanPlan, scanPlan.contains("AS cse"));
            TestUtils.assertEquals(rows(QueryEngine.LEGACY, topKScan), rows(QueryEngine.BATCH, topKScan));

            // 2. Join-backed Top-K ORDER BY t.id LIMIT 10: sortPayload defers projection to 10 rows!
            final String topKJoin = """
                    SELECT t.id, (t.a + t.b + u.w) * 3 AS x, (t.a + t.b + u.w) * 3 + 1 AS y
                    FROM t JOIN u ON t.k = u.k
                    ORDER BY t.id
                    LIMIT 10""";
            final String joinPlan = explain(QueryEngine.BATCH, topKJoin);
            TestUtils.assertContains(joinPlan, "computes the rows the sort below it emits");
            Assert.assertFalse("CSE must not defeat join Top-K deferral\n" + joinPlan, joinPlan.contains("AS cse"));
            TestUtils.assertEquals(rows(QueryEngine.LEGACY, topKJoin), rows(QueryEngine.BATCH, topKJoin));

            // 3. Sort on computed key `x`: sortPayload cannot defer -> CSE MUST still fire!
            final String sortComputed = "SELECT id, (a + b) * 3 AS x, (a + b) * 3 + 1 AS y FROM t ORDER BY x, id LIMIT 10";
            TestUtils.assertContains(explain(QueryEngine.BATCH, sortComputed), "AS cse");
            TestUtils.assertEquals(rows(QueryEngine.LEGACY, sortComputed), rows(QueryEngine.BATCH, sortComputed));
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

            // 1. Different DECIMAL(p, s) scales must never collide in value numbering
            final String decScales = """
                    SELECT id,
                        (d2 + 1.00m) AS a1, (d2 + 1.00m) + 2.00m AS a2,
                        (d4 + 1.0000m) AS b1, (d4 + 1.0000m) + 2.0000m AS b2
                    FROM t""";
            TestUtils.assertContains(explain(QueryEngine.BATCH, decScales), "AS cse");
            TestUtils.assertEquals(sorted(rows(QueryEngine.LEGACY, decScales)), sorted(rows(QueryEngine.BATCH, decScales)));

            // 2. TIMESTAMP vs TIMESTAMP_NS must never collide
            final String tsPrecision = """
                    SELECT id,
                        date_trunc('hour', ts) AS h_us1,
                        extract(hour FROM date_trunc('hour', ts)) AS h_us2,
                        date_trunc('hour', tns) AS h_ns1,
                        extract(hour FROM date_trunc('hour', tns)) AS h_ns2
                    FROM t""";
            TestUtils.assertContains(explain(QueryEngine.BATCH, tsPrecision), "AS cse");
            TestUtils.assertEquals(sorted(rows(QueryEngine.LEGACY, tsPrecision)), sorted(rows(QueryEngine.BATCH, tsPrecision)));

            // 3. SYMBOL-returning CSE (`CASE` / `coalesce` of symbols)
            final String symCse = """
                    SELECT id,
                        CASE WHEN flag THEN sym1 ELSE sym2 END AS s1,
                        length(CASE WHEN flag THEN sym1 ELSE sym2 END) AS s2
                    FROM t""";
            TestUtils.assertEquals(sorted(rows(QueryEngine.LEGACY, symCse)), sorted(rows(QueryEngine.BATCH, symCse)));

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
            TestUtils.assertEquals(rows(QueryEngine.LEGACY, filterFirstSym), rows(QueryEngine.BATCH, filterFirstSym));

            // 5. JOIN + WINDOW + UNION ALL
            final String joinWindow = """
                    SELECT t.id,
                        sum((t.a + t.b) * dim.mult) OVER (PARTITION BY t.k ORDER BY t.ts) AS w1,
                        max((t.a + t.b) * dim.mult) OVER (PARTITION BY t.k ORDER BY t.ts) AS w2
                    FROM t JOIN dim ON t.k = dim.k
                    ORDER BY t.id""";
            TestUtils.assertEquals(rows(QueryEngine.LEGACY, joinWindow), rows(QueryEngine.BATCH, joinWindow));

            final String unionAll = """
                    SELECT id, (a + b) * 2 AS u1, (a + b) * 2 + 1 AS u2 FROM t WHERE k < 2
                    UNION ALL
                    SELECT id, (a + b) * 3 AS u1, (a + b) * 3 + 1 AS u2 FROM t WHERE k >= 2""";
            TestUtils.assertContains(explain(QueryEngine.BATCH, unionAll), "AS cse");
            TestUtils.assertEquals(sorted(rows(QueryEngine.LEGACY, unionAll)), sorted(rows(QueryEngine.BATCH, unionAll)));

            // 6. Regular VIEW with CSE
            execute("CREATE VIEW v_cse AS (SELECT id, (a + b) * 3 AS x, (a + b) * 3 + 1 AS y FROM t)");
            TestUtils.assertContains(explain(QueryEngine.BATCH, "SELECT * FROM v_cse"), "AS cse");
            TestUtils.assertEquals(
                    sorted(rows(QueryEngine.LEGACY, "SELECT * FROM v_cse")),
                    sorted(rows(QueryEngine.BATCH, "SELECT * FROM v_cse"))
            );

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
                    rows(QueryEngine.LEGACY, "SELECT ts, sum((a + b) * 2) AS s1, avg((a + b) * 2) AS a1 FROM t_wal SAMPLE BY 1h ORDER BY ts"),
                    rows(QueryEngine.BATCH, "SELECT * FROM mv_cse ORDER BY ts")
            );
        });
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
     * Asserts the computed columns that the plan of {@code sql} hands on as compact decimals, and LEGACY's result.
     */
    private void assertCompactColumns(String expected, String sql) throws Exception {
        final QueryEngine previous = sqlExecutionContext.getQueryEngine();
        sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
        try (SqlCompiler compiler = engine.getSqlCompiler();
             RecordCursorFactory factory = compiler.compile(sql, sqlExecutionContext).getRecordCursorFactory()) {
            TestUtils.assertEquals(sql, expected, BatchPlannerTestHooks.compactColumns(factory));
        } finally {
            sqlExecutionContext.setQueryEngine(previous);
        }
        TestUtils.assertEquals(sql, rows(QueryEngine.LEGACY, sql), rows(QueryEngine.BATCH, sql));
    }

    private static void assertNotHoistedAndErrorMatches(String sql) throws SqlException {
        final String batchPlan = explain(QueryEngine.BATCH, sql);
        Assert.assertFalse("fallible op must not hoist ahead of earlier error\n" + sql + "\n" + batchPlan, batchPlan.contains("AS cse"));

        Throwable legacyErr = null;
        try {
            rows(QueryEngine.LEGACY, sql);
        } catch (Throwable e) {
            legacyErr = e;
        }
        Assert.assertNotNull("expected LEGACY to fail: " + sql, legacyErr);

        Throwable batchErr = null;
        try {
            rows(QueryEngine.BATCH, sql);
        } catch (Throwable e) {
            batchErr = e;
        }
        Assert.assertNotNull("expected BATCH to fail: " + sql, batchErr);
        Assert.assertEquals(sql, legacyErr.getClass(), batchErr.getClass());
        if (legacyErr instanceof CairoException lc && batchErr instanceof CairoException bc) {
            Assert.assertEquals(sql, lc.getPosition(), bc.getPosition());
            TestUtils.assertEquals(lc.getFlyweightMessage(), bc.getFlyweightMessage());
        } else if (legacyErr instanceof SqlException ls && batchErr instanceof SqlException bs) {
            Assert.assertEquals(sql, ls.getPosition(), bs.getPosition());
            TestUtils.assertEquals(ls.getFlyweightMessage(), bs.getFlyweightMessage());
        } else {
            Assert.assertEquals(sql, legacyErr.getMessage(), batchErr.getMessage());
        }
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
