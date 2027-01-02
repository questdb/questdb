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
import io.questdb.cairo.CairoEngine;
import io.questdb.cairo.CairoException;
import io.questdb.cairo.CursorPrinter;
import io.questdb.cairo.ImplicitCastException;
import io.questdb.cairo.sql.BindVariableService;
import io.questdb.cairo.sql.Record;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.griffin.QueryEngine;
import io.questdb.griffin.SqlCompiler;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.mp.WorkerPoolMode;
import io.questdb.std.FlyweightMessageContainer;
import io.questdb.std.datetime.microtime.MicrosFormatUtils;
import io.questdb.std.str.StringSink;
import io.questdb.test.AbstractCairoTest;
import io.questdb.test.mp.TestWorkerPool;
import io.questdb.test.tools.TestUtils;
import org.junit.Assert;
import org.junit.Test;

/**
 * Deterministic regression tests for optimiser, column-demand, and batch physical planner fixes.
 */
public class BatchPlannerOptimiserAuditFixTest extends AbstractCairoTest {
    private static final long DAY0_TS = MicrosFormatUtils.parseTimestamp("2024-01-01T00:00:00.000000Z");

    @Test
    public void testBranchPrecisionRewriteYear2000DateTruncMillennium() throws Exception {
        assertOnWorkers(4, (local, compiler, context) -> {
            // Non-designated TIMESTAMP / TIMESTAMP_NS tables test BranchPrecisionRewrite directly with IS NULL / IS NOT NULL.
            local.execute("CREATE TABLE t_micro_nd (id INT, ts TIMESTAMP)", context);
            local.execute("CREATE TABLE t_nano_nd (id INT, ts TIMESTAMP_NS)", context);
            local.execute("CREATE TABLE t_far_nd (id INT, ts TIMESTAMP)", context);
            local.execute("INSERT INTO t_micro_nd VALUES (1, '2000-06-01T12:00:00.000000Z')", context);
            local.execute("INSERT INTO t_nano_nd VALUES (2, '2024-06-01T12:00:00.000000001Z')", context);
            local.execute("INSERT INTO t_far_nd VALUES (3, '3000-01-01T00:00:00.000000Z')", context);

            // Designated TIMESTAMP / TIMESTAMP_NS tables test BranchPrecisionRewrite on both BATCH and LEGACY.
            local.execute("CREATE TABLE t_micro (id INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY", context);
            local.execute("CREATE TABLE t_nano (id INT, ts TIMESTAMP_NS) TIMESTAMP(ts) PARTITION BY DAY", context);
            local.execute("INSERT INTO t_micro VALUES (1, '2000-06-01T12:00:00.000000Z')", context);
            local.execute("INSERT INTO t_nano VALUES (2, '2024-06-01T12:00:00.000000001Z')", context);

            // In TIMESTAMP_NS, date_trunc('millennium', '2000-06-01') underflows to NULL (year 1001 < 1677),
            // whereas in microsecond TIMESTAMP it yields 1001-01-01 (non-NULL). Pushing the predicate into
            // the microsecond branch at microsecond precision would wrongly drop id=1 for IS NULL and keep it for IS NOT NULL.
            final String isNullSql = """
                    SELECT id
                    FROM (SELECT id, ts FROM t_micro_nd UNION ALL SELECT id, ts FROM t_nano_nd)
                    WHERE date_trunc('millennium', ts) IS NULL
                    ORDER BY id""";
            final String isNotNullSql = """
                    SELECT id
                    FROM (SELECT id, ts FROM t_micro_nd UNION ALL SELECT id, ts FROM t_nano_nd)
                    WHERE date_trunc('millennium', ts) IS NOT NULL
                    ORDER BY id""";

            TestUtils.assertEquals("4T IS NULL", "id\n1\n", runSql(compiler, context, QueryEngine.BATCH, isNullSql));
            TestUtils.assertEquals("1T IS NULL", "id\n1\n", runSql(compiler, context, QueryEngine.BATCH, "SELECT /*+ parallel(1) */ * FROM (" + isNullSql + ")"));
            TestUtils.assertEquals("LEGACY IS NULL", "id\n1\n", runSql(compiler, context, QueryEngine.LEGACY, isNullSql));

            TestUtils.assertEquals("4T IS NOT NULL", "id\n2\n", runSql(compiler, context, QueryEngine.BATCH, isNotNullSql));
            TestUtils.assertEquals("1T IS NOT NULL", "id\n2\n", runSql(compiler, context, QueryEngine.BATCH, "SELECT /*+ parallel(1) */ * FROM (" + isNotNullSql + ")"));
            TestUtils.assertEquals("LEGACY IS NOT NULL", "id\n2\n", runSql(compiler, context, QueryEngine.LEGACY, isNotNullSql));

            // On designated TIMESTAMP tables, rewriting date_trunc('millennium', ts) to microsecond precision
            // would compare 1001-01-01 < 2001-01-01 (TRUE) and wrongly include id=1 instead of NULL (< 2001-01-01 is FALSE).
            final String ltSql = """
                    SELECT id
                    FROM (SELECT id, ts FROM t_micro UNION ALL SELECT id, ts FROM t_nano)
                    WHERE date_trunc('millennium', ts) < '2001-01-01T00:00:00.000000Z'
                    ORDER BY id""";
            final String leSql = """
                    SELECT id
                    FROM (SELECT id, ts FROM t_micro UNION ALL SELECT id, ts FROM t_nano)
                    WHERE date_trunc('millennium', ts) <= '2001-01-01T00:00:00.000000Z'
                    ORDER BY id""";

            TestUtils.assertEquals("4T LT 2001", "id\n", runSql(compiler, context, QueryEngine.BATCH, ltSql));
            TestUtils.assertEquals("1T LT 2001", "id\n", runSql(compiler, context, QueryEngine.BATCH, "SELECT /*+ parallel(1) */ * FROM (" + ltSql + ")"));
            TestUtils.assertEquals("LEGACY LT 2001", "id\n", runSql(compiler, context, QueryEngine.LEGACY, ltSql));

            TestUtils.assertEquals("4T LE 2001", "id\n2\n", runSql(compiler, context, QueryEngine.BATCH, leSql));
            TestUtils.assertEquals("1T LE 2001", "id\n2\n", runSql(compiler, context, QueryEngine.BATCH, "SELECT /*+ parallel(1) */ * FROM (" + leSql + ")"));
            TestUtils.assertEquals("LEGACY LE 2001", "id\n2\n", runSql(compiler, context, QueryEngine.LEGACY, leSql));

            // Explicit widening cast ::TIMESTAMP_NS on out-of-range microsecond row must not be rewritten away.
            final String overflowCastSql = """
                    SELECT id, ts
                    FROM (SELECT id, ts FROM t_far_nd UNION ALL SELECT id, ts FROM t_nano_nd)
                    WHERE (ts::TIMESTAMP)::TIMESTAMP_NS IS NOT NULL""";
            assertFails(compiler, context, QueryEngine.BATCH, overflowCastSql, ImplicitCastException.class, "inconvertible value");
            assertFails(compiler, context, QueryEngine.BATCH, "SELECT /*+ parallel(1) */ * FROM (" + overflowCastSql + ")", ImplicitCastException.class, "inconvertible value");
            assertFails(compiler, context, QueryEngine.LEGACY, overflowCastSql, ImplicitCastException.class, "inconvertible value");
        });
    }

    @Test
    public void testBranchPrecisionRewriteTimestampFloorDateTruncAndDateAddWithTimezone() throws Exception {
        assertOnWorkers(4, (local, compiler, context) -> {
            local.execute("CREATE TABLE t_bpr_micro (id INT, ts TIMESTAMP)", context);
            local.execute("CREATE TABLE t_bpr_nano (id INT, ts TIMESTAMP_NS)", context);
            local.execute("""
                    INSERT INTO t_bpr_micro VALUES
                        (1, '1969-06-01T12:00:00.000000Z'),
                        (3, '1677-10-01T00:00:00.000000Z'),
                        (5, '1970-01-01T00:00:00.000000Z')""", context);
            local.execute("INSERT INTO t_bpr_nano VALUES (2, '2024-01-01T00:00:00.000000001Z')", context);

            // timestamp_floor('500y', '1969-06-01') floors to year 1470 (< 1677) -> NULL in TIMESTAMP_NS, non-NULL in TIMESTAMP.
            // Same for '1677-10-01' (floors to 1470). '1970-01-01' and '2024-01-01' floor to 1970 (non-NULL in both).
            final String floorIsNull = """
                    SELECT id
                    FROM (SELECT id, ts FROM t_bpr_micro UNION ALL SELECT id, ts FROM t_bpr_nano)
                    WHERE timestamp_floor('500y', ts) IS NULL
                    ORDER BY id""";
            final String floorIsNotNull = """
                    SELECT id
                    FROM (SELECT id, ts FROM t_bpr_micro UNION ALL SELECT id, ts FROM t_bpr_nano)
                    WHERE timestamp_floor('500y', ts) IS NOT NULL
                    ORDER BY id""";
            TestUtils.assertEquals("4T floor 500y IS NULL", "id\n1\n3\n", runSql(compiler, context, QueryEngine.BATCH, floorIsNull));
            TestUtils.assertEquals("1T floor 500y IS NULL", "id\n1\n3\n", runSql(compiler, context, QueryEngine.BATCH, "SELECT /*+ parallel(1) */ * FROM (" + floorIsNull + ")"));
            TestUtils.assertEquals("LEGACY floor 500y IS NULL", "id\n1\n3\n", runSql(compiler, context, QueryEngine.LEGACY, floorIsNull));

            TestUtils.assertEquals("4T floor 500y IS NOT NULL", "id\n2\n5\n", runSql(compiler, context, QueryEngine.BATCH, floorIsNotNull));
            TestUtils.assertEquals("1T floor 500y IS NOT NULL", "id\n2\n5\n", runSql(compiler, context, QueryEngine.BATCH, "SELECT /*+ parallel(1) */ * FROM (" + floorIsNotNull + ")"));
            TestUtils.assertEquals("LEGACY floor 500y IS NOT NULL", "id\n2\n5\n", runSql(compiler, context, QueryEngine.LEGACY, floorIsNotNull));

            // date_trunc('year', '1677-10-01') floors to 1677-01-01 (< 1677-09-21) -> NULL in TIMESTAMP_NS, non-NULL in TIMESTAMP.
            final String truncYearIsNull = """
                    SELECT id
                    FROM (SELECT id, ts FROM t_bpr_micro UNION ALL SELECT id, ts FROM t_bpr_nano)
                    WHERE date_trunc('year', ts) IS NULL
                    ORDER BY id""";
            TestUtils.assertEquals("4T date_trunc year IS NULL", "id\n3\n", runSql(compiler, context, QueryEngine.BATCH, truncYearIsNull));
            TestUtils.assertEquals("1T date_trunc year IS NULL", "id\n3\n", runSql(compiler, context, QueryEngine.BATCH, "SELECT /*+ parallel(1) */ * FROM (" + truncYearIsNull + ")"));
            TestUtils.assertEquals("LEGACY date_trunc year IS NULL", "id\n3\n", runSql(compiler, context, QueryEngine.LEGACY, truncYearIsNull));

            // dateadd('y', -300, '1970-01-01T00:00:00Z', 'UTC') -> year 1670 (< 1677) -> NULL in TIMESTAMP_NS,
            // non-NULL in TIMESTAMP, while 2024-01-01 -> 1724-01-01 (non-NULL in both).
            final String dateaddTzIsNull = """
                    SELECT id
                    FROM (SELECT id, ts FROM t_bpr_micro WHERE id = 5 UNION ALL SELECT id, ts FROM t_bpr_nano)
                    WHERE dateadd('y', -300, ts, 'UTC') IS NULL
                    ORDER BY id""";
            final String dateaddTzIsNotNull = """
                    SELECT id
                    FROM (SELECT id, ts FROM t_bpr_micro WHERE id = 5 UNION ALL SELECT id, ts FROM t_bpr_nano)
                    WHERE dateadd('y', -300, ts, 'UTC') IS NOT NULL
                    ORDER BY id""";
            TestUtils.assertEquals("4T dateadd tz IS NULL", "id\n5\n", runSql(compiler, context, QueryEngine.BATCH, dateaddTzIsNull));
            TestUtils.assertEquals("1T dateadd tz IS NULL", "id\n5\n", runSql(compiler, context, QueryEngine.BATCH, "SELECT /*+ parallel(1) */ * FROM (" + dateaddTzIsNull + ")"));
            TestUtils.assertEquals("LEGACY dateadd tz IS NULL", "id\n5\n", runSql(compiler, context, QueryEngine.LEGACY, dateaddTzIsNull));

            TestUtils.assertEquals("4T dateadd tz IS NOT NULL", "id\n2\n", runSql(compiler, context, QueryEngine.BATCH, dateaddTzIsNotNull));
            TestUtils.assertEquals("1T dateadd tz IS NOT NULL", "id\n2\n", runSql(compiler, context, QueryEngine.BATCH, "SELECT /*+ parallel(1) */ * FROM (" + dateaddTzIsNotNull + ")"));
            TestUtils.assertEquals("LEGACY dateadd tz IS NOT NULL", "id\n2\n", runSql(compiler, context, QueryEngine.LEGACY, dateaddTzIsNotNull));

            // Control: small-stride dateadd with timezone still evaluates accurately across both branches.
            final String dateaddTzOk = """
                    SELECT id
                    FROM (SELECT id, ts FROM t_bpr_micro WHERE id = 5 UNION ALL SELECT id, ts FROM t_bpr_nano)
                    WHERE dateadd('h', 1, ts, 'UTC') > '2000-01-01T00:00:00.000000Z'
                    ORDER BY id""";
            TestUtils.assertEquals("4T dateadd tz ok", "id\n2\n", runSql(compiler, context, QueryEngine.BATCH, dateaddTzOk));
            TestUtils.assertEquals("LEGACY dateadd tz ok", "id\n2\n", runSql(compiler, context, QueryEngine.LEGACY, dateaddTzOk));
        });
    }

    @Test
    public void testBatchFallibilityIpv4TimestampFloorAndConstantCast() throws Exception {
        assertOnWorkers(4, (local, compiler, context) -> {
            local.execute("""
                    CREATE TABLE t_bf AS (
                        SELECT
                            x::INT k,
                            '1.2.3.4'::IPv4 ip,
                            timestamp_sequence('2024-01-01T00:00:00.000000Z', 1_000_000L) ts,
                            timestamp_sequence_ns('2024-01-01T00:00:00.000000000Z'::TIMESTAMP_NS, 1_000_000_000L) ts_ns
                        FROM long_sequence(20)
                    ) TIMESTAMP(ts_ns) PARTITION BY DAY""", context);

            final BindVariableService binds = context.getBindVariableService();
            try {
                // (a) IPv4 compared against runtime STRING bind variable must not be skipped as infallible.
                binds.clear();
                binds.setStr(0, "not-an-ip");
                final String eqBindSql = "SELECT count() FROM t_bf WHERE ip = $1";
                final String ltBindSql = "SELECT count() FROM t_bf WHERE ip < $1";
                final String asofIpBindSql = "SELECT count() FROM t_bf l ASOF JOIN (SELECT ts_ns, k FROM t_bf WHERE ip = $1) r ON (k)";
                assertFails(compiler, context, QueryEngine.BATCH, eqBindSql, ImplicitCastException.class, "invalid IPv4 format: not-an-ip");
                assertFails(compiler, context, QueryEngine.BATCH, "SELECT /*+ parallel(1) */ * FROM (" + eqBindSql + ")", ImplicitCastException.class, "invalid IPv4 format: not-an-ip");
                assertFails(compiler, context, QueryEngine.LEGACY, eqBindSql, ImplicitCastException.class, "invalid IPv4 format: not-an-ip");
                assertFails(compiler, context, QueryEngine.BATCH, ltBindSql, ImplicitCastException.class, "invalid IPv4 format: not-an-ip");
                assertFails(compiler, context, QueryEngine.BATCH, asofIpBindSql, ImplicitCastException.class, "invalid IPv4 format: not-an-ip");
                assertFails(compiler, context, QueryEngine.BATCH, "SELECT /*+ parallel(1) */ * FROM (" + asofIpBindSql + ")", ImplicitCastException.class, "invalid IPv4 format: not-an-ip");

                // IPv4 math with invalid STRING and SYMBOL constants, plus nullif(IPv4, STRING/SYMBOL).
                final String andStrSql = "SELECT count() FROM t_bf l ASOF JOIN (SELECT ts_ns, k FROM t_bf WHERE (ip & 'not-an-ip') IS NOT NULL) r ON (k)";
                final String orStrSql = "SELECT count() FROM t_bf l ASOF JOIN (SELECT ts_ns, k FROM t_bf WHERE (ip | 'not-an-ip') IS NOT NULL) r ON (k)";
                final String minusStrSql = "SELECT count() FROM t_bf l ASOF JOIN (SELECT ts_ns, k FROM t_bf WHERE (ip - 'not-an-ip') IS NOT NULL) r ON (k)";
                final String andSymSql = "SELECT count() FROM t_bf l ASOF JOIN (SELECT ts_ns, k FROM t_bf WHERE (ip & 'not-an-ip'::SYMBOL) IS NOT NULL) r ON (k)";
                final String nullifStrSql = "SELECT count() FROM t_bf l ASOF JOIN (SELECT ts_ns, k FROM t_bf WHERE nullif(ip, 'not-an-ip') IS NOT NULL) r ON (k)";
                final String nullifSymSql = "SELECT count() FROM t_bf l ASOF JOIN (SELECT ts_ns, k FROM t_bf WHERE nullif(ip, 'not-an-ip'::SYMBOL) IS NOT NULL) r ON (k)";
                assertFails(compiler, context, QueryEngine.BATCH, andStrSql, ImplicitCastException.class, "invalid IPv4 format: not-an-ip");
                assertFails(compiler, context, QueryEngine.BATCH, orStrSql, ImplicitCastException.class, "invalid IPv4 format: not-an-ip");
                assertFails(compiler, context, QueryEngine.BATCH, minusStrSql, ImplicitCastException.class, "invalid IPv4 format: not-an-ip");
                assertFails(compiler, context, QueryEngine.BATCH, andSymSql, ImplicitCastException.class, "invalid IPv4 format: not-an-ip");
                assertFails(compiler, context, QueryEngine.BATCH, nullifStrSql, ImplicitCastException.class, "invalid IPv4 format: not-an-ip");
                assertFails(compiler, context, QueryEngine.BATCH, nullifSymSql, ImplicitCastException.class, "invalid IPv4 format: not-an-ip");

                // Control: valid IPv4 bind succeeds cleanly.
                binds.setStr(0, "1.2.3.4");
                TestUtils.assertEquals("valid IPv4 bind", "count\n20\n", runSql(compiler, context, QueryEngine.BATCH, eqBindSql));

                // (b) TIMESTAMP_FLOOR_OFFSET invalid timezone bind and TIMESTAMP_FLOOR_FROM mixed-precision origin overflow on TIMESTAMP_NS.
                binds.clear();
                binds.setStr(0, "Not/A_Zone");
                final String floorBadTzBindSql = "SELECT count() FROM t_bf l ASOF JOIN (SELECT ts_ns, k FROM t_bf WHERE timestamp_floor('1h', ts_ns, '1970-01-01'::TIMESTAMP_NS, '00:00', $1) IS NOT NULL) r ON (k)";
                final String floorOverflowOriginSql = "SELECT count() FROM t_bf l ASOF JOIN (SELECT ts_ns, k FROM t_bf WHERE timestamp_floor('1h', ts_ns, '3000-01-01'::TIMESTAMP) IS NOT NULL) r ON (k)";
                final String floorOverflowSymOriginSql = "SELECT count() FROM t_bf l ASOF JOIN (SELECT ts_ns, k FROM t_bf WHERE timestamp_floor('1h', ts_ns, '3000-01-01'::SYMBOL) IS NOT NULL) r ON (k)";
                assertFails(compiler, context, QueryEngine.BATCH, floorBadTzBindSql, SqlException.class, "invalid timezone");
                assertFails(compiler, context, QueryEngine.BATCH, "SELECT /*+ parallel(1) */ * FROM (" + floorBadTzBindSql + ")", SqlException.class, "invalid timezone");
                assertFails(compiler, context, QueryEngine.BATCH, floorOverflowOriginSql, ImplicitCastException.class, "inconvertible value");
                assertFails(compiler, context, QueryEngine.BATCH, "SELECT /*+ parallel(1) */ * FROM (" + floorOverflowOriginSql + ")", ImplicitCastException.class, "inconvertible value");
                assertFails(compiler, context, QueryEngine.BATCH, floorOverflowSymOriginSql, ImplicitCastException.class, "inconvertible value");

                // (c) Failing constant implicit conversion (k + 'z'::CHAR) and mixed invalid text + bind in IN_LONG/IN_DOUBLE.
                final String badConstCharSql = "SELECT count() FROM t_bf l ASOF JOIN (SELECT ts_ns, k FROM t_bf WHERE k + 'z'::CHAR > 0) r ON (k)";
                final String badConstCharDirectSql = "SELECT count() FROM t_bf WHERE k + 'z'::CHAR > 0";
                assertFails(compiler, context, QueryEngine.BATCH, badConstCharSql, ImplicitCastException.class, "inconvertible value: z [CHAR -> INT]");
                assertFails(compiler, context, QueryEngine.BATCH, "SELECT /*+ parallel(1) */ * FROM (" + badConstCharSql + ")", ImplicitCastException.class, "inconvertible value: z [CHAR -> INT]");
                assertFails(compiler, context, QueryEngine.BATCH, badConstCharDirectSql, ImplicitCastException.class, "inconvertible value: z [CHAR -> INT]");
                assertFails(compiler, context, QueryEngine.LEGACY, badConstCharDirectSql, ImplicitCastException.class, "inconvertible value: z [CHAR -> INT]");

                binds.clear();
                binds.setLong(0, 1L);
                final String mixedInLongSql = "SELECT count() FROM t_bf l ASOF JOIN (SELECT ts_ns, k FROM t_bf WHERE k::LONG IN ('not-a-num', $1)) r ON (k)";
                assertFails(compiler, context, QueryEngine.BATCH, mixedInLongSql, SqlException.class, "invalid LONG value");
                assertFails(compiler, context, QueryEngine.BATCH, "SELECT /*+ parallel(1) */ * FROM (" + mixedInLongSql + ")", SqlException.class, "invalid LONG value");

                // Control: valid digit CHAR constant, constant EQ_IPV4, and pure numeric IN_LONG stay infallible.
                TestUtils.assertEquals("valid CHAR constant", "count\n20\n",
                        runSql(compiler, context, QueryEngine.BATCH, "SELECT count() FROM t_bf WHERE k + '5'::CHAR > 0"));
                TestUtils.assertEquals("constant EQ_IPV4", "count\n20\n",
                        runSql(compiler, context, QueryEngine.BATCH, "SELECT count() FROM t_bf l ASOF JOIN (SELECT ts_ns, k FROM t_bf WHERE ip = '1.2.3.4') r ON (k)"));
                TestUtils.assertEquals("numeric bind IN_LONG", "count\n20\n",
                        runSql(compiler, context, QueryEngine.BATCH, "SELECT count() FROM t_bf l ASOF JOIN (SELECT ts_ns, k FROM t_bf WHERE k::LONG IN (0L, $1)) r ON (k)"));
                final String constIpv4Plan = runSql(compiler, context, QueryEngine.BATCH,
                        "EXPLAIN SELECT count() FROM t_bf l ASOF JOIN (SELECT ts_ns, k FROM t_bf WHERE ip = '1.2.3.4') r ON (k)");
                Assert.assertTrue("expected single-worker RowCount over Gather for constant EQ_IPV4:\n" + constIpv4Plan,
                        constIpv4Plan.contains("| Group By") && constIpv4Plan.contains("Gather"));
                final String pureNumInPlan = runSql(compiler, context, QueryEngine.BATCH,
                        "EXPLAIN SELECT count() FROM t_bf l ASOF JOIN (SELECT ts_ns, k FROM t_bf WHERE k::LONG IN (0L, $1)) r ON (k)");
                Assert.assertTrue("expected single-worker RowCount over Gather for numeric IN_LONG:\n" + pureNumInPlan,
                        pureNumInPlan.contains("| Group By") && pureNumInPlan.contains("Gather"));
                // Contrast: fallible mixed text+bind IN_LONG must NOT use RowCount over Gather (uses parallel Group By).
                final String mixedInPlan = runSql(compiler, context, QueryEngine.BATCH, "EXPLAIN " + mixedInLongSql);
                Assert.assertFalse("fallible IN_LONG must not use RowCount over Gather:\n" + mixedInPlan,
                        mixedInPlan.contains("Gather"));
            } finally {
                binds.clear();
            }
        });
    }

    @Test
    public void testCountOverFallibleFunctionSources() throws Exception {
        final String savedInputRoot = inputRoot;
        inputRoot = root;
        try {
            assertOnWorkers(4, (local, compiler, context) -> {
                local.execute("""
                        CREATE TABLE t_fs AS (
                            SELECT (x % 4)::INT k, timestamp_sequence('2024-01-01', 1_000_000) ts
                            FROM long_sequence(10)
                        ) TIMESTAMP(ts) PARTITION BY DAY""", context);

                final BindVariableService binds = context.getBindVariableService();
                try {
                    // Compound bind expression in generate_series step (0 + $1) must not be skipped in ASOF/CROSS count().
                    binds.clear();
                    binds.setLong(0, 0L);
                    final String directGenSql = "SELECT count() FROM generate_series(1L, 10L, 0L + $1)";
                    final String crossGenSql = "SELECT count() FROM t_fs CROSS JOIN generate_series(1L, 10L, 0L + $1)";
                    final String asofGenSql = """
                            SELECT count()
                            FROM t_fs l
                            ASOF JOIN (
                                (
                                    SELECT ('2024-01-01'::TIMESTAMP + generate_series * 1_000_000L)::TIMESTAMP ts, (generate_series % 4)::INT k
                                    FROM generate_series(1L, 10L, 0L + $1)
                                ) TIMESTAMP(ts)
                            ) r ON (k)""";
                    final String asofDirectTsGenSql = """
                            SELECT count()
                            FROM t_fs l
                            ASOF JOIN generate_series('2024-01-01'::TIMESTAMP, '2024-01-01T00:00:10'::TIMESTAMP, 0L + $1) r""";
                    assertFails(compiler, context, QueryEngine.BATCH, directGenSql, SqlException.class, "step cannot be zero");
                    assertFails(compiler, context, QueryEngine.BATCH, "SELECT /*+ parallel(1) */ * FROM (" + directGenSql + ")", SqlException.class, "step cannot be zero");
                    assertFails(compiler, context, QueryEngine.LEGACY, directGenSql, SqlException.class, "step cannot be zero");
                    assertFails(compiler, context, QueryEngine.BATCH, crossGenSql, SqlException.class, "step cannot be zero");
                    assertFails(compiler, context, QueryEngine.BATCH, asofGenSql, SqlException.class, "step cannot be zero");
                    assertFails(compiler, context, QueryEngine.BATCH, "SELECT /*+ parallel(1) */ * FROM (" + asofGenSql + ")", SqlException.class, "step cannot be zero");
                    assertFails(compiler, context, QueryEngine.BATCH, asofDirectTsGenSql, SqlException.class, "step cannot be zero");
                    assertFails(compiler, context, QueryEngine.BATCH, "SELECT /*+ parallel(1) */ * FROM (" + asofDirectTsGenSql + ")", SqlException.class, "step cannot be zero");

                    // Control: valid non-zero bind step succeeds cleanly.
                    binds.setLong(0, 2L);
                    TestUtils.assertEquals("valid generate_series step", "count\n5\n", runSql(compiler, context, QueryEngine.BATCH, directGenSql));
                    TestUtils.assertEquals("valid ASOF generate_series", "count\n10\n", runSql(compiler, context, QueryEngine.BATCH, asofGenSql));
                    binds.setLong(0, 2_000_000L);
                    TestUtils.assertEquals("valid ASOF direct ts generate_series", "count\n10\n", runSql(compiler, context, QueryEngine.BATCH, asofDirectTsGenSql));

                    // Missing parquet file table function must surface error even under count() / CROSS JOIN.
                    final String missingPqSql = "SELECT count() FROM read_parquet('missing.parquet')";
                    final String crossMissingPqSql = "SELECT count() FROM t_fs CROSS JOIN read_parquet('missing.parquet')";
                    assertFails(compiler, context, QueryEngine.BATCH, missingPqSql, SqlException.class, "error reading parquet file");
                    assertFails(compiler, context, QueryEngine.BATCH, crossMissingPqSql, SqlException.class, "error reading parquet file");
                    assertFails(compiler, context, QueryEngine.LEGACY, missingPqSql, SqlException.class, "error reading parquet file");
                } finally {
                    binds.clear();
                }
            });
        } finally {
            inputRoot = savedInputRoot;
        }
    }

    @Test
    public void testCountOverFallibleAsofWindowJoinAndSort() throws Exception {
        assertOnWorkers(4, (local, compiler, context) -> {
            local.execute("""
                    CREATE TABLE l AS (
                        SELECT (x % 4)::INT k, timestamp_sequence('2024-01-01', 1_000_000) ts
                        FROM long_sequence(20)
                    ) TIMESTAMP(ts) PARTITION BY DAY""", context);
            local.execute("""
                    CREATE TABLE r AS (
                        SELECT
                            (x % 4)::INT k,
                            CASE WHEN x = 10 THEN 'z'::CHAR ELSE '1'::CHAR END ch,
                            timestamp_sequence('2024-01-01', 1_000_000) ts
                        FROM long_sequence(20)
                    ) TIMESTAMP(ts) PARTITION BY DAY""", context);

            // ASOF right side with fallible residual filter (TableSide) and fallible join key (BuildSide).
            final String asofFilterSql = "SELECT count() FROM l ASOF JOIN (SELECT ts, k FROM r WHERE CAST(ch AS INT) > 0) r2 ON (k)";
            final String asofKeySql = "SELECT count() FROM l ASOF JOIN (SELECT ts, CAST(ch AS INT) k FROM r) r2 ON (k)";
            final String windowJoinSql = """
                    SELECT count()
                    FROM (
                        SELECT l.ts, sum(r2.bad) s
                        FROM l
                        WINDOW JOIN (SELECT ts, k, CAST(ch AS INT) bad FROM r) r2
                            ON l.k = r2.k
                            RANGE BETWEEN 5 SECONDS PRECEDING AND CURRENT ROW
                    )""";
            final String sortSql = "SELECT count() FROM (SELECT k FROM r ORDER BY CAST(ch AS INT))";
            final String nestedCountSql = "SELECT count() FROM (SELECT count() FROM r WHERE CAST(ch AS INT) > 0)";
            final String nestedSumSql = "SELECT count() FROM (SELECT sum(k) s FROM r WHERE CAST(ch AS INT) > 0)";
            final String nestedGroupKeySql = "SELECT count() FROM (SELECT count() c FROM r GROUP BY CAST(ch AS INT))";
            final String nestedUnionCountSql = "SELECT count() FROM ((SELECT count() FROM r WHERE CAST(ch AS INT) > 0) UNION ALL (SELECT 1))";
            final String nestedDistinctCountSql = "SELECT count() FROM (SELECT count() FROM (SELECT DISTINCT k FROM r WHERE CAST(ch AS INT) > 0))";

            assertFails(compiler, context, QueryEngine.BATCH, asofFilterSql, ImplicitCastException.class, "inconvertible value: z [CHAR -> INT]");
            assertFails(compiler, context, QueryEngine.BATCH, "SELECT /*+ parallel(1) */ * FROM (" + asofFilterSql + ")", ImplicitCastException.class, "inconvertible value: z [CHAR -> INT]");
            assertFails(compiler, context, QueryEngine.BATCH, asofKeySql, ImplicitCastException.class, "inconvertible value: z [CHAR -> INT]");
            assertFails(compiler, context, QueryEngine.BATCH, "SELECT /*+ parallel(1) */ * FROM (" + asofKeySql + ")", ImplicitCastException.class, "inconvertible value: z [CHAR -> INT]");
            assertFails(compiler, context, QueryEngine.BATCH, windowJoinSql, ImplicitCastException.class, "inconvertible value: z [CHAR -> INT]");
            assertFails(compiler, context, QueryEngine.BATCH, "SELECT /*+ parallel(1) */ * FROM (" + windowJoinSql + ")", ImplicitCastException.class, "inconvertible value: z [CHAR -> INT]");
            assertFails(compiler, context, QueryEngine.BATCH, sortSql, ImplicitCastException.class, "inconvertible value: z [CHAR -> INT]");
            assertFails(compiler, context, QueryEngine.BATCH, "SELECT /*+ parallel(1) */ * FROM (" + sortSql + ")", ImplicitCastException.class, "inconvertible value: z [CHAR -> INT]");
            assertFails(compiler, context, QueryEngine.BATCH, nestedCountSql, ImplicitCastException.class, "inconvertible value: z [CHAR -> INT]");
            assertFails(compiler, context, QueryEngine.BATCH, "SELECT /*+ parallel(1) */ * FROM (" + nestedCountSql + ")", ImplicitCastException.class, "inconvertible value: z [CHAR -> INT]");
            assertFails(compiler, context, QueryEngine.BATCH, nestedSumSql, ImplicitCastException.class, "inconvertible value: z [CHAR -> INT]");
            assertFails(compiler, context, QueryEngine.BATCH, "SELECT /*+ parallel(1) */ * FROM (" + nestedSumSql + ")", ImplicitCastException.class, "inconvertible value: z [CHAR -> INT]");
            assertFails(compiler, context, QueryEngine.BATCH, nestedGroupKeySql, ImplicitCastException.class, "inconvertible value: z [CHAR -> INT]");
            assertFails(compiler, context, QueryEngine.BATCH, nestedUnionCountSql, ImplicitCastException.class, "inconvertible value: z [CHAR -> INT]");
            assertFails(compiler, context, QueryEngine.BATCH, nestedDistinctCountSql, ImplicitCastException.class, "inconvertible value: z [CHAR -> INT]");

            // Implicit CHAR -> SHORT conversion inside sum(ch) retained via shared MATERIALIZED CTE, SAMPLE BY FILL,
            // WINDOW JOIN, and WINDOW under count() / count_distinct(sym).
            final String sharedCteImplicitAggSql = """
                    WITH g AS MATERIALIZED (SELECT sum(ch) AS s FROM r)
                    SELECT d.c, m.s
                    FROM (SELECT count() c FROM g) d
                    LEFT JOIN (SELECT s FROM g LIMIT 0) m ON true""";
            assertFails(compiler, context, QueryEngine.BATCH, sharedCteImplicitAggSql, ImplicitCastException.class, "inconvertible value: z [CHAR -> SHORT]");
            final String windowJoinImplicitAggSql = """
                    WITH w AS MATERIALIZED (
                        SELECT l.ts, sum(r.ch) s
                        FROM l
                        WINDOW JOIN r ON l.k = r.k
                            RANGE BETWEEN 5 SECONDS PRECEDING AND CURRENT ROW
                    )
                    SELECT d.c, m.s
                    FROM (SELECT count() c FROM w) d
                    LEFT JOIN (SELECT s FROM w LIMIT 0) m ON true""";
            assertFails(compiler, context, QueryEngine.BATCH, windowJoinImplicitAggSql, ImplicitCastException.class, "inconvertible value: z [CHAR -> SHORT]");
            local.execute("""
                    CREATE TABLE t_sb_cds AS (
                        SELECT
                            ('K' || (x % 4))::SYMBOL sym,
                            CASE WHEN x = 6_000 THEN 'z'::CHAR ELSE '1'::CHAR END ch,
                            timestamp_sequence('2024-01-01', 1_000_000L) ts
                        FROM long_sequence(8_000)
                    ) TIMESTAMP(ts) PARTITION BY DAY""", context);
            final String sampleByFillCdsSql = "SELECT count_distinct(sym) FROM (SELECT ts, sym, sum(ch) AS s FROM t_sb_cds SAMPLE BY 1s FILL(0)) WHERE s >= -1_000_000";
            final String sharedCteSampleByCdsSql = """
                    WITH g AS MATERIALIZED (
                        SELECT ts, sym, sum(ch) AS s FROM t_sb_cds SAMPLE BY 1s FILL(0)
                    )
                    SELECT d.cd, m.s
                    FROM (SELECT count_distinct(sym) cd FROM g) d
                    LEFT JOIN (SELECT s FROM g LIMIT 0) m ON true""";
            final String windowImplicitAggCdsSql = """
                    WITH w AS MATERIALIZED (
                        SELECT sym, sum(ch) OVER (ORDER BY ts) s FROM t_sb_cds
                    )
                    SELECT d.cd, m.s
                    FROM (SELECT count_distinct(sym) cd FROM w) d
                    LEFT JOIN (SELECT s FROM w LIMIT 0) m ON true""";
            assertFails(compiler, context, QueryEngine.BATCH, sampleByFillCdsSql, ImplicitCastException.class, "inconvertible value: z [CHAR -> SHORT]");
            assertFails(compiler, context, QueryEngine.BATCH, "SELECT /*+ parallel(1) */ * FROM (" + sampleByFillCdsSql + ")", ImplicitCastException.class, "inconvertible value: z [CHAR -> SHORT]");
            assertFails(compiler, context, QueryEngine.BATCH, sharedCteSampleByCdsSql, ImplicitCastException.class, "inconvertible value: z [CHAR -> SHORT]");
            assertFails(compiler, context, QueryEngine.BATCH, windowImplicitAggCdsSql, ImplicitCastException.class, "inconvertible value: z [CHAR -> DOUBLE]");

            // Window percentile_cont out-of-range constant, lag failing constant default, and streaming SAMPLE BY FILL(LINEAR)
            // with late out-of-order / NULL synthetic designated timestamp must not be bypassed by CountDistinctSymbol early-exit.
            final String windowBadPercentileSql = """
                    SELECT count_distinct(sym)
                    FROM (
                        SELECT sym, percentile_cont(1.0, 1.5) OVER () p FROM t_sb_cds
                    )
                    WHERE p >= -1.0 OR p IS NULL""";
            final String windowBadLagCharDefaultSql = """
                    WITH w AS MATERIALIZED (
                        SELECT sym, lag(1.0, 1, 'z'::CHAR) OVER (ORDER BY ts) lg FROM t_sb_cds
                    )
                    SELECT d.cd, m.lg
                    FROM (SELECT count_distinct(sym) cd FROM w) d
                    LEFT JOIN (SELECT lg FROM w LIMIT 0) m ON true""";
            final String windowBadLagStrDefaultSql = """
                    WITH w AS MATERIALIZED (
                        SELECT sym, lag(1L, 1, 'bad') OVER (ORDER BY ts) lg FROM t_sb_cds
                    )
                    SELECT d.cd, m.lg
                    FROM (SELECT count_distinct(sym) cd FROM w) d
                    LEFT JOIN (SELECT lg FROM w LIMIT 0) m ON true""";
            assertFails(compiler, context, QueryEngine.BATCH, windowBadPercentileSql, CairoException.class, "percentile");
            assertFails(compiler, context, QueryEngine.BATCH, windowBadLagCharDefaultSql, ImplicitCastException.class, "inconvertible value: z [CHAR -> DOUBLE]");
            assertFails(compiler, context, QueryEngine.BATCH, windowBadLagStrDefaultSql, ImplicitCastException.class, "inconvertible value: `bad` [STRING -> LONG]");

            local.execute("""
                    CREATE TABLE t_sb_ooo AS (
                        SELECT
                            ('K' || (x % 4))::SYMBOL sym,
                            x::DOUBLE v,
                            CASE WHEN x = 6_000 THEN NULL::TIMESTAMP ELSE timestamp_sequence('2024-01-01', 1_000_000L) END ts_null
                        FROM long_sequence(8_000)
                    )""", context);
            final String sampleByNullTsCdsSql = """
                    SELECT count_distinct(sym) FROM (
                        SELECT ts_null, sym, avg(v) a
                        FROM (SELECT ts_null, sym, v FROM t_sb_ooo) TIMESTAMP(ts_null)
                        SAMPLE BY 1s FILL(LINEAR)
                    )""";
            final String sampleByUnsupportedLinearSql = """
                    WITH g AS MATERIALIZED (
                        SELECT ts, sym, string_agg(sym, ',') s
                        FROM t_sb_cds
                        SAMPLE BY 1s FILL(LINEAR)
                    )
                    SELECT d.cd, m.s
                    FROM (SELECT count_distinct(sym) cd FROM g) d
                    LEFT JOIN (SELECT s FROM g LIMIT 0) m ON true""";
            assertFails(compiler, context, QueryEngine.BATCH, sampleByNullTsCdsSql, CairoException.class, "SAMPLE BY designated timestamp cannot be NULL");
            assertFails(compiler, context, QueryEngine.BATCH, sampleByUnsupportedLinearSql, SqlException.class, "support for LINEAR fill is not yet implemented");

            // Fast-path preservation: infallible window functions, keyed WINDOW JOIN on matching key types,
            // and infallible ASOF JOIN must keep count() size shortcuts and CountDistinctSymbol early-exit.
            final String okAsofSql = "SELECT count() FROM l ASOF JOIN r ON (k)";
            TestUtils.assertEquals("4T ok ASOF count", "count\n20\n", runSql(compiler, context, QueryEngine.BATCH, okAsofSql));
            TestUtils.assertEquals("1T ok ASOF count", "count\n20\n", runSql(compiler, context, QueryEngine.BATCH, "SELECT /*+ parallel(1) */ count() FROM l ASOF JOIN r ON (k)"));
            TestUtils.assertEquals("4T ok nested count", "count\n1\n", runSql(compiler, context, QueryEngine.BATCH, "SELECT count() FROM (SELECT count() FROM l)"));

            final String okRowNumCountSql = "SELECT count() FROM (SELECT row_number() OVER (ORDER BY ts) rn FROM l)";
            final String okLagColCountSql = "SELECT count() FROM (SELECT lag(k, 1, k) OVER (ORDER BY ts) lg FROM l)";
            final String okSumWindowCountSql = "SELECT count() FROM (SELECT sum(k::DOUBLE) OVER (ORDER BY ts) s FROM l)";
            final String okWindowJoinCountSql = """
                    SELECT count() FROM (
                        SELECT l.ts, sum(r.k) s
                        FROM l
                        WINDOW JOIN r ON l.k = r.k
                            RANGE BETWEEN 5 SECONDS PRECEDING AND CURRENT ROW
                    )""";
            final String okWindowJoinCdsSql = """
                    SELECT count_distinct(sym) FROM (
                        SELECT a.ts, a.sym, sum(b.k) s
                        FROM t_sb_cds a
                        WINDOW JOIN r b ON a.ts = b.ts
                            RANGE BETWEEN 5 SECONDS PRECEDING AND CURRENT ROW
                    )""";
            TestUtils.assertEquals("ok row_number count", "count\n20\n", runSql(compiler, context, QueryEngine.BATCH, okRowNumCountSql));
            TestUtils.assertEquals("ok lag col count", "count\n20\n", runSql(compiler, context, QueryEngine.BATCH, okLagColCountSql));
            TestUtils.assertEquals("ok sum window count", "count\n20\n", runSql(compiler, context, QueryEngine.BATCH, okSumWindowCountSql));
            TestUtils.assertEquals("ok window join count", "count\n20\n", runSql(compiler, context, QueryEngine.BATCH, okWindowJoinCountSql));
            TestUtils.assertEquals("ok window join cds", "count_distinct\n4\n", runSql(compiler, context, QueryEngine.BATCH, okWindowJoinCdsSql));

            // Verify BatchPlanGenerator.canInputFail stays false on normal infallible window and keyed WINDOW JOIN plans
            // even when an outer predicate retains all window / window-join outputs against column pruning.
            final String retainedWindowPlanSql = """
                    SELECT count_distinct(sym) cd
                    FROM (
                        SELECT sym,
                               row_number() OVER (ORDER BY ts) rn,
                               lag(ts, 1, ts) OVER (ORDER BY ts) lg,
                               sum(1.0) OVER (ORDER BY ts) sm
                        FROM t_sb_cds
                    )
                    WHERE rn >= 1 AND (lg IS NULL OR lg >= 0::TIMESTAMP) AND sm >= 0.0""";
            final String retainedWindowJoinPlanSql = """
                    SELECT count_distinct(sym) cd
                    FROM (
                        SELECT a.ts, a.sym, sum(b.k) s
                        FROM t_sb_cds a
                        WINDOW JOIN r b ON a.ts = b.ts
                            RANGE BETWEEN 5 SECONDS PRECEDING AND CURRENT ROW
                    )
                    WHERE s IS NULL OR s >= -1""";
            final String okRowNumPlan = runSql(compiler, context, QueryEngine.BATCH, "EXPLAIN " + okRowNumCountSql);
            final String okLagColPlan = runSql(compiler, context, QueryEngine.BATCH, "EXPLAIN " + okLagColCountSql);
            final String okWindowJoinAnalyze = runSql(compiler, context, QueryEngine.BATCH, "EXPLAIN ANALYZE " + okWindowJoinCountSql);
            final String retainedWindowPlan = runSql(compiler, context, QueryEngine.BATCH, "EXPLAIN " + retainedWindowPlanSql);
            final String retainedWindowJoinPlan = runSql(compiler, context, QueryEngine.BATCH, "EXPLAIN " + retainedWindowJoinPlanSql);
            Assert.assertTrue("expected scan row-count shortcut over row_number():\n" + okRowNumPlan,
                    okRowNumPlan.contains("counts the rows the scan reports"));
            Assert.assertTrue("expected scan row-count shortcut over lag(k, 1, k):\n" + okLagColPlan,
                    okLagColPlan.contains("counts the rows the scan reports"));
            // RowCount over an infallible keyed WINDOW JOIN reads reportedSize() without scanning rows of l/r.
            Assert.assertFalse("expected RowCount shortcut to skip scanning rows of keyed WINDOW JOIN:\n" + okWindowJoinAnalyze,
                    okWindowJoinAnalyze.contains("Window Join") && okWindowJoinAnalyze.contains("| 20 |"));
            Assert.assertTrue("expected retained Window with direct CountDistinctSymbol:\n" + retainedWindowPlan,
                    retainedWindowPlan.contains("Window")
                            && retainedWindowPlan.contains("values: [count_distinct(sym) AS cd]")
                            && !retainedWindowPlan.contains("keys: [sym]"));
            Assert.assertTrue("expected retained Window Join with direct CountDistinctSymbol:\n" + retainedWindowJoinPlan,
                    retainedWindowJoinPlan.contains("Window Join")
                            && retainedWindowJoinPlan.contains("values: [count_distinct(sym) AS cd]")
                            && !retainedWindowJoinPlan.contains("keys: [sym]"));
            // Also verify CountDistinctSymbol early-exits (without scanning all 8_000 rows) over retained infallible
            // window and keyed WINDOW JOIN plans when run single-threaded under EXPLAIN ANALYZE.
            final String retainedWindowAnalyze = runSql(compiler, context, QueryEngine.BATCH,
                    "EXPLAIN ANALYZE SELECT /*+ parallel(1) */ * FROM (" + retainedWindowPlanSql + ")");
            final String retainedWindowJoinAnalyze = runSql(compiler, context, QueryEngine.BATCH,
                    "EXPLAIN ANALYZE SELECT /*+ parallel(1) */ * FROM (" + retainedWindowJoinPlanSql + ")");
            Assert.assertFalse("expected CountDistinctSymbol early-exit over retained infallible window:\n" + retainedWindowAnalyze,
                    retainedWindowAnalyze.contains("8000"));
            Assert.assertFalse("expected CountDistinctSymbol early-exit over retained keyed WINDOW JOIN:\n" + retainedWindowJoinAnalyze,
                    retainedWindowJoinAnalyze.contains("8000"));
            TestUtils.assertEquals("retained infallible window cds", "cd\n4\n",
                    runSql(compiler, context, QueryEngine.BATCH, retainedWindowPlanSql));
            TestUtils.assertEquals("retained keyed window join cds", "cd\n4\n",
                    runSql(compiler, context, QueryEngine.BATCH, retainedWindowJoinPlanSql));
        });
    }

    @Test
    public void testDistinctAggregateRewriteWithSharedCte() throws Exception {
        assertOnWorkers(4, (local, compiler, context) -> {
            local.execute("CREATE TABLE t_a AS (SELECT (x % 5)::INT k, (x % 7)::INT v FROM long_sequence(50))", context);
            local.execute("CREATE TABLE t_b AS (SELECT (x % 5)::INT k, x::LONG w FROM long_sequence(10))", context);

            // Each key k in 0..4 appears 10 times in t_a and 2 times in t_b -> 100 joined rows, 7 distinct v values.
            final String sql = """
                    WITH c AS MATERIALIZED (
                        SELECT a.k, a.v
                        FROM t_a a
                        JOIN t_b b ON a.k = b.k
                    )
                    SELECT d.cd, m.cnt
                    FROM (SELECT count_distinct(v) cd FROM c) d
                    CROSS JOIN (SELECT count() cnt FROM c) m""";
            final String plan = runSql(compiler, context, QueryEngine.BATCH, "EXPLAIN " + sql);
            TestUtils.assertContains(plan, "Shared Result #1");
            TestUtils.assertEquals("4T shared CTE distinct agg", "cd\tcnt\n7\t100\n", runSql(compiler, context, QueryEngine.BATCH, sql));
            TestUtils.assertEquals("1T shared CTE distinct agg", "cd\tcnt\n7\t100\n", runSql(compiler, context, QueryEngine.BATCH, "SELECT /*+ parallel(1) */ * FROM (" + sql + ")"));
            TestUtils.assertEquals("LEGACY shared CTE distinct agg", "cd\tcnt\n7\t100\n", runSql(compiler, context, QueryEngine.LEGACY, sql));

            // MATERIALIZED CTE whose root itself is count_distinct(v) rewritten by DistinctAggregateRewrite:
            // SqlOptimiser.applyWithIsolatedProducers must clear isSharedProducer() on the old wrapped producer.
            final String wrappedProducerSql = """
                    WITH c AS MATERIALIZED (
                        SELECT count_distinct(a.v) cd
                        FROM t_a a
                        JOIN t_b b ON a.k = b.k
                    )
                    SELECT c1.cd AS cd1, c2.cd AS cd2
                    FROM c c1
                    CROSS JOIN c c2""";
            final String wrappedPlan = runSql(compiler, context, QueryEngine.BATCH, "EXPLAIN " + wrappedProducerSql);
            TestUtils.assertContains(wrappedPlan, "Shared Result #1");
            TestUtils.assertEquals("4T wrapped CTE distinct agg", "cd1\tcd2\n7\t7\n", runSql(compiler, context, QueryEngine.BATCH, wrappedProducerSql));
            TestUtils.assertEquals("1T wrapped CTE distinct agg", "cd1\tcd2\n7\t7\n", runSql(compiler, context, QueryEngine.BATCH, "SELECT /*+ parallel(1) */ * FROM (" + wrappedProducerSql + ")"));
            TestUtils.assertEquals("LEGACY wrapped CTE distinct agg", "cd1\tcd2\n7\t7\n", runSql(compiler, context, QueryEngine.LEGACY, wrappedProducerSql));
        });
    }

    @Test
    public void testLatestByNonNativeTimestampColumnReads() throws Exception {
        assertOnWorkers(4, (local, compiler, context) -> {
            local.execute("CREATE TABLE t_lat (k SYMBOL, ts TIMESTAMP, ts2 TIMESTAMP, v INT) TIMESTAMP(ts) PARTITION BY DAY", context);
            local.execute("""
                    INSERT INTO t_lat VALUES
                        ('a', '2024-01-01T00:00:00.000000Z', '2024-01-01T02:00:00.000000Z', 100),
                        ('a', '2024-01-01T01:00:00.000000Z', '2024-01-01T01:00:00.000000Z', 200),
                        ('b', '2024-01-01T00:00:00.000000Z', '2024-01-01T03:00:00.000000Z', 300),
                        ('b', '2024-01-01T01:00:00.000000Z', '2024-01-01T04:00:00.000000Z', 400)""", context);

            // Non-native timestamp ts2 over a filtered scan subquery: ProjectionMerge collapses the inner
            // projection leaving LatestByPlan(ts2) over FilterPlan(ScanPlan(t_lat)); ColumnReads must retain ts2.
            final String nonNativeSql = "SELECT k, v FROM (SELECT * FROM t_lat WHERE v > 0) LATEST ON ts2 PARTITION BY k ORDER BY k";
            final String expectedNonNative = "k\tv\na\t100\nb\t400\n";
            TestUtils.assertEquals("4T LATEST ON non-native ts2", expectedNonNative, runSql(compiler, context, QueryEngine.BATCH, nonNativeSql));
            TestUtils.assertEquals("1T LATEST ON non-native ts2", expectedNonNative, runSql(compiler, context, QueryEngine.BATCH, "SELECT /*+ parallel(1) */ * FROM (" + nonNativeSql + ")"));
            TestUtils.assertEquals("LEGACY LATEST ON non-native ts2", expectedNonNative, runSql(compiler, context, QueryEngine.LEGACY, nonNativeSql));

            // Shared MATERIALIZED CTE under LATEST ON ts: LogicalPlans.latestByScan returns null for shared
            // producers, so ColumnReads must retain ts even when outer SELECT omits it.
            final String sharedSql = """
                    WITH c AS MATERIALIZED (SELECT k, ts, v FROM t_lat WHERE v > 0)
                    SELECT a.k, a.v, b.cnt
                    FROM (SELECT k, v FROM c LATEST ON ts PARTITION BY k) a
                    CROSS JOIN (SELECT count() cnt FROM c) b
                    ORDER BY a.k""";
            final String expectedShared = "k\tv\tcnt\na\t200\t4\nb\t400\t4\n";
            TestUtils.assertEquals("4T LATEST ON shared CTE", expectedShared, runSql(compiler, context, QueryEngine.BATCH, sharedSql));
            TestUtils.assertEquals("1T LATEST ON shared CTE", expectedShared, runSql(compiler, context, QueryEngine.BATCH, "SELECT /*+ parallel(1) */ * FROM (" + sharedSql + ")"));
            TestUtils.assertEquals("LEGACY LATEST ON shared CTE", expectedShared, runSql(compiler, context, QueryEngine.LEGACY, sharedSql));
        });
    }

    @Test
    public void testMatchFusedTopNHugeOffset() throws Exception {
        assertOnWorkers(4, (local, compiler, context) -> {
            local.execute("CREATE TABLE t_topn AS (SELECT (x % 50)::INT k, x::LONG v FROM long_sequence(1_000))", context);

            // Huge offset (hi = 10_000_010 > MAX_FUSED_TOPN_LIMIT) must not fuse into TopN heap.
            final String hugeOffsetSql = """
                    SELECT k, sum(v) s
                    FROM t_topn
                    GROUP BY k
                    ORDER BY s DESC, k ASC
                    LIMIT 10_000_000, 10_000_010""";
            final String plan = runSql(compiler, context, QueryEngine.BATCH, "EXPLAIN " + hugeOffsetSql);
            Assert.assertFalse("huge offset must not fuse into Top-N:\n" + plan,
                    plan.contains("fuses partition merge into top-N"));
            TestUtils.assertEquals("4T huge offset", "k\ts\n", runSql(compiler, context, QueryEngine.BATCH, hugeOffsetSql));
            TestUtils.assertEquals("1T huge offset", "k\ts\n", runSql(compiler, context, QueryEngine.BATCH, "SELECT /*+ parallel(1) */ * FROM (" + hugeOffsetSql + ")"));

            // Control: small offset LIMIT 2, 5 returns rows at rank 2, 3, 4 (0-indexed).
            final long[] sums = new long[50];
            for (int x = 1; x <= 1_000; x++) {
                sums[x % 50] += x;
            }
            final int[] keys = new int[50];
            for (int i = 0; i < 50; i++) {
                keys[i] = i;
            }
            for (int i = 1; i < 50; i++) {
                final int key = keys[i];
                int j = i - 1;
                while (j >= 0 && (sums[keys[j]] < sums[key] || sums[keys[j]] == sums[key] && keys[j] > key)) {
                    keys[j + 1] = keys[j];
                    j--;
                }
                keys[j + 1] = key;
            }
            final StringSink expectedSmall = new StringSink();
            expectedSmall.put("k\ts\n");
            for (int i = 2; i < 5; i++) {
                expectedSmall.put(keys[i]).put('\t').put(sums[keys[i]]).put('\n');
            }
            final String smallOffsetSql = """
                    SELECT k, sum(v) s
                    FROM t_topn
                    GROUP BY k
                    ORDER BY s DESC, k ASC
                    LIMIT 2, 5""";
            TestUtils.assertEquals("4T small offset", expectedSmall.toString(), runSql(compiler, context, QueryEngine.BATCH, smallOffsetSql));
            TestUtils.assertEquals("1T small offset", expectedSmall.toString(), runSql(compiler, context, QueryEngine.BATCH, "SELECT /*+ parallel(1) */ * FROM (" + smallOffsetSql + ")"));
        });
    }

    @Test
    public void testMaterializedAndNotMaterializedCtePreservation() throws Exception {
        assertOnWorkers(4, (local, compiler, context) -> {
            local.execute("""
                    CREATE TABLE t1 AS (
                        SELECT (x % 5)::INT k, x::LONG v, timestamp_sequence('2024-01-01', 600_000_000) ts
                        FROM long_sequence(20)
                    ) TIMESTAMP(ts) PARTITION BY DAY""", context);
            local.execute("CREATE TABLE t2 AS (SELECT (x % 5 + 3)::INT k, x::LONG v FROM long_sequence(10))", context);

            // 1. MATERIALIZED CTE over DISTINCT (also under outer DISTINCT)
            final String distinctCteSql = """
                    WITH c AS MATERIALIZED (SELECT DISTINCT k FROM t1)
                    SELECT count() FROM c a JOIN c b ON a.k = b.k""";
            final String distinctPlan = runSql(compiler, context, QueryEngine.BATCH, "EXPLAIN " + distinctCteSql);
            TestUtils.assertContains(distinctPlan, "Shared Result #1");
            TestUtils.assertEquals("MATERIALIZED DISTINCT CTE", "count\n5\n", runSql(compiler, context, QueryEngine.BATCH, distinctCteSql));

            // 2. MATERIALIZED CTE over UNION
            final String unionMatSql = """
                    WITH c AS MATERIALIZED (SELECT k FROM t1 UNION SELECT k FROM t2)
                    SELECT count() FROM c a JOIN c b ON a.k = b.k""";
            final String unionMatPlan = runSql(compiler, context, QueryEngine.BATCH, "EXPLAIN " + unionMatSql);
            TestUtils.assertContains(unionMatPlan, "Shared Result #1");
            TestUtils.assertEquals("MATERIALIZED UNION CTE", "count\n8\n", runSql(compiler, context, QueryEngine.BATCH, unionMatSql));

            // 3. NOT MATERIALIZED CTE over UNION must stay unshared
            final String unionNotMatSql = """
                    WITH c AS NOT MATERIALIZED (SELECT k FROM t1 UNION SELECT k FROM t2)
                    SELECT count() FROM c a JOIN c b ON a.k = b.k""";
            final String unionNotMatPlan = runSql(compiler, context, QueryEngine.BATCH, "EXPLAIN " + unionNotMatSql);
            Assert.assertFalse("NOT MATERIALIZED UNION CTE must not be shared:\n" + unionNotMatPlan,
                    unionNotMatPlan.contains("Shared Result"));
            TestUtils.assertEquals("NOT MATERIALIZED UNION CTE", "count\n8\n", runSql(compiler, context, QueryEngine.BATCH, unionNotMatSql));

            // 4. MATERIALIZED CTE over SAMPLE BY
            final String sampleMatSql = """
                    WITH c AS MATERIALIZED (SELECT ts, count() cnt FROM t1 SAMPLE BY 1h)
                    SELECT sum(a.cnt) s FROM c a JOIN c b ON a.ts = b.ts""";
            final String sampleMatPlan = runSql(compiler, context, QueryEngine.BATCH, "EXPLAIN " + sampleMatSql);
            TestUtils.assertContains(sampleMatPlan, "Shared Result #1");
            TestUtils.assertEquals("MATERIALIZED SAMPLE BY CTE", "s\n20\n", runSql(compiler, context, QueryEngine.BATCH, sampleMatSql));

            // 5. MATERIALIZED CTE over derived GROUP BY + ORDER BY + LIMIT (ProjectionMerge limitBelowProjection & computing merge)
            final String groupMatSql = """
                    WITH c AS MATERIALIZED (SELECT k, sum(v) s FROM t1 GROUP BY k ORDER BY k LIMIT 3)
                    SELECT a.k, a.s + 1 AS s1, b.s AS s2
                    FROM c a
                    JOIN c b ON a.k = b.k
                    ORDER BY a.k""";
            final String groupMatPlan = runSql(compiler, context, QueryEngine.BATCH, "EXPLAIN " + groupMatSql);
            TestUtils.assertContains(groupMatPlan, "Shared Result #1");
            final String expectedGroupMat = """
                    k\ts1\ts2
                    0\t51\t50
                    1\t35\t34
                    2\t39\t38
                    """;
            TestUtils.assertEquals("MATERIALIZED GROUP BY CTE", expectedGroupMat, runSql(compiler, context, QueryEngine.BATCH, groupMatSql));
        });
    }

    @Test
    public void testNegativeLimitReversalByteAndShortMinValue() throws Exception {
        assertOnWorkers(4, (local, compiler, context) -> {
            local.execute("CREATE TABLE t_byte AS (SELECT x::INT id FROM long_sequence(200))", context);
            local.execute("CREATE TABLE t_short AS (SELECT x::INT id FROM long_sequence(35_000))", context);

            final BindVariableService binds = context.getBindVariableService();
            final String byteSql = "SELECT id FROM t_byte ORDER BY id ASC LIMIT -$1";

            // -(byte)-128 wraps to -128 in QuestDB, which selects the LAST 128 rows (73..200).
            binds.clear();
            binds.setByte(0, Byte.MIN_VALUE);
            final StringSink expectedByteMin = new StringSink();
            expectedByteMin.put("id\n");
            for (int id = 73; id <= 200; id++) {
                expectedByteMin.put(id).put('\n');
            }
            TestUtils.assertEquals("4T BYTE.MIN_VALUE", expectedByteMin.toString(), runSql(compiler, context, QueryEngine.BATCH, byteSql));
            TestUtils.assertEquals("1T BYTE.MIN_VALUE", expectedByteMin.toString(), runSql(compiler, context, QueryEngine.BATCH, "SELECT /*+ parallel(1) */ id FROM t_byte ORDER BY id ASC LIMIT -$1"));
            TestUtils.assertEquals("LEGACY BYTE.MIN_VALUE", expectedByteMin.toString(), runSql(compiler, context, QueryEngine.LEGACY, byteSql));

            // Positive BYTE (5 -> -5 -> last 5 rows: 196..200) and negative BYTE (-5 -> 5 -> first 5 rows: 1..5).
            binds.clear();
            binds.setByte(0, (byte) 5);
            TestUtils.assertEquals("BYTE 5", "id\n196\n197\n198\n199\n200\n", runSql(compiler, context, QueryEngine.BATCH, byteSql));
            binds.clear();
            binds.setByte(0, (byte) -5);
            TestUtils.assertEquals("BYTE -5", "id\n1\n2\n3\n4\n5\n", runSql(compiler, context, QueryEngine.BATCH, byteSql));

            // -(short)-32768 wraps to -32768, which selects the LAST 32_768 rows (2_233..35_000).
            final String shortSql = "SELECT id FROM t_short ORDER BY id ASC LIMIT -$1";
            binds.clear();
            binds.setShort(0, Short.MIN_VALUE);
            assertIntRangeResult(compiler, context, QueryEngine.BATCH, shortSql, 2_233, 35_000);
            assertIntRangeResult(compiler, context, QueryEngine.LEGACY, shortSql, 2_233, 35_000);

            binds.clear();
            binds.setShort(0, (short) 4);
            TestUtils.assertEquals("SHORT 4", "id\n34997\n34998\n34999\n35000\n", runSql(compiler, context, QueryEngine.BATCH, shortSql));
        });
    }

    @Test
    public void testOrderPlanningPreservesFallibleHiddenSortKey() throws Exception {
        assertOnWorkers(4, (local, compiler, context) -> {
            local.execute("CREATE TABLE t_bad (id INT, ch CHAR)", context);
            local.execute("INSERT INTO t_bad VALUES (1, '1'), (2, 'z')", context);
            local.execute("CREATE TABLE t_ok (id INT, ch CHAR)", context);
            local.execute("INSERT INTO t_ok VALUES (1, '2'), (2, '1')", context);

            final String badSql = "SELECT id FROM (SELECT id FROM t_bad ORDER BY CAST(ch AS INT)) ORDER BY id";
            assertFails(compiler, context, QueryEngine.BATCH, badSql, ImplicitCastException.class, "inconvertible value: z [CHAR -> INT]");
            assertFails(compiler, context, QueryEngine.BATCH, "SELECT /*+ parallel(1) */ * FROM (" + badSql + ")", ImplicitCastException.class, "inconvertible value: z [CHAR -> INT]");
            assertFails(compiler, context, QueryEngine.LEGACY, badSql, ImplicitCastException.class, "inconvertible value: z [CHAR -> INT]");

            final String chainedBadSql = "SELECT id FROM (SELECT id FROM (SELECT id, CAST(ch AS INT) c FROM t_bad) ORDER BY c + 1) ORDER BY id";
            assertFails(compiler, context, QueryEngine.BATCH, chainedBadSql, ImplicitCastException.class, "inconvertible value: z [CHAR -> INT]");
            assertFails(compiler, context, QueryEngine.BATCH, "SELECT /*+ parallel(1) */ * FROM (" + chainedBadSql + ")", ImplicitCastException.class, "inconvertible value: z [CHAR -> INT]");
            assertFails(compiler, context, QueryEngine.LEGACY, chainedBadSql, ImplicitCastException.class, "inconvertible value: z [CHAR -> INT]");

            // Column-free fallible sort key (CAST($1 AS INT)) must not be dropped by OrderPlanning or AggregateInputOrder.
            final BindVariableService binds = context.getBindVariableService();
            try {
                binds.clear();
                binds.setChar(0, 'z');
                final String bindOrderSql = "SELECT id FROM (SELECT id FROM t_ok ORDER BY CAST($1 AS INT)) ORDER BY id";
                final String bindAggOrderSql = "SELECT count() FROM (SELECT id FROM t_ok ORDER BY CAST($1 AS INT))";
                assertFails(compiler, context, QueryEngine.BATCH, bindOrderSql, ImplicitCastException.class, "inconvertible value: z [CHAR -> INT]");
                assertFails(compiler, context, QueryEngine.BATCH, "SELECT /*+ parallel(1) */ * FROM (" + bindOrderSql + ")", ImplicitCastException.class, "inconvertible value: z [CHAR -> INT]");
                assertFails(compiler, context, QueryEngine.LEGACY, bindOrderSql, ImplicitCastException.class, "inconvertible value: z [CHAR -> INT]");
                assertFails(compiler, context, QueryEngine.BATCH, bindAggOrderSql, ImplicitCastException.class, "inconvertible value: z [CHAR -> INT]");
                assertFails(compiler, context, QueryEngine.BATCH, "SELECT /*+ parallel(1) */ * FROM (" + bindAggOrderSql + ")", ImplicitCastException.class, "inconvertible value: z [CHAR -> INT]");

                binds.setChar(0, '3');
                TestUtils.assertEquals("4T ok bind hidden sort key", "id\n1\n2\n", runSql(compiler, context, QueryEngine.BATCH, bindOrderSql));
                TestUtils.assertEquals("4T ok bind agg sort key", "count\n2\n", runSql(compiler, context, QueryEngine.BATCH, bindAggOrderSql));
            } finally {
                binds.clear();
            }

            final String okSql = "SELECT id FROM (SELECT id FROM t_ok ORDER BY CAST(ch AS INT)) ORDER BY id";
            TestUtils.assertEquals("4T ok hidden sort key", "id\n1\n2\n", runSql(compiler, context, QueryEngine.BATCH, okSql));
            TestUtils.assertEquals("LEGACY ok hidden sort key", "id\n1\n2\n", runSql(compiler, context, QueryEngine.LEGACY, okSql));
        });
    }

    @Test
    public void testParallelProjectionIntraProjectionAliasSpliceJoin() throws Exception {
        assertOnWorkers(4, (local, compiler, context) -> {
            local.execute("""
                    CREATE TABLE sa AS (
                        SELECT (x % 4)::INT k, x::LONG v, timestamp_sequence('2024-01-01', 1_000_000) ts
                        FROM long_sequence(100)
                    ) TIMESTAMP(ts) PARTITION BY DAY""", context);
            local.execute("""
                    CREATE TABLE sb AS (
                        SELECT (x % 4)::INT k, (x * 10)::LONG w, timestamp_sequence('2024-01-01', 1_000_000) ts
                        FROM long_sequence(100)
                    ) TIMESTAMP(ts) PARTITION BY DAY""", context);

            final String sql = """
                    SELECT
                        coalesce(a.ts, b.ts) AS ts,
                        coalesce(a.v, 0) + coalesce(b.w, 0) AS s1,
                        s1 * 2 + 1 AS s2,
                        s2 + coalesce(a.v, 0) AS s3,
                        concat(s1::VARCHAR, '_', s2::VARCHAR, '_', s3::VARCHAR) AS tag
                    FROM sa a
                    SPLICE JOIN sb b ON (k)
                    ORDER BY ts, s1""";

            final StringSink expected = new StringSink();
            expected.put("ts\ts1\ts2\ts3\ttag\n");
            for (int x = 1; x <= 100; x++) {
                final long s1 = x + 10L * x;
                final long s2 = s1 * 2L + 1L;
                final long s3 = s2 + x;
                MicrosFormatUtils.appendDateTimeUSec(expected, DAY0_TS + (x - 1L) * 1_000_000L);
                expected.put('\t').put(s1).put('\t').put(s2).put('\t').put(s3)
                        .put('\t').put(s1).put('_').put(s2).put('_').put(s3).put('\n');
            }

            TestUtils.assertEquals("4T parallelProjection SPLICE alias", expected.toString(), runSql(compiler, context, QueryEngine.BATCH, sql));
            TestUtils.assertEquals("1T parallelProjection SPLICE alias", expected.toString(), runSql(compiler, context, QueryEngine.BATCH, "SELECT /*+ parallel(1) */ * FROM (" + sql + ")"));
            TestUtils.assertEquals("LEGACY SPLICE alias", expected.toString(), runSql(compiler, context, QueryEngine.LEGACY, sql));
        });
    }

    @Test
    public void testProjectionMergeFallibleComputingProjectOverSortJoin() throws Exception {
        assertOnWorkers(4, (local, compiler, context) -> {
            local.execute("CREATE TABLE jl (a INT, k INT)", context);
            local.execute("CREATE TABLE jr (k INT, ch CHAR)", context);
            local.execute("INSERT INTO jl VALUES (1, 10), (2, 20)", context);
            local.execute("INSERT INTO jr VALUES (10, '7'), (20, 'z')", context);

            // Fallible CAST(ch AS INT) must not be pushed below SortPlan -> JoinPlan: row 1 (a=1) is valid,
            // while row 2 (a=2) fails, so LIMIT 1 must return (1, 7) and LIMIT 2 must fail.
            final String limit1Sql = """
                    SELECT a, CAST(ch AS INT) AS parsed
                    FROM (SELECT l.a, r.ch FROM jl l JOIN jr r ON l.k = r.k ORDER BY l.a ASC)
                    LIMIT 1""";
            TestUtils.assertEquals("4T LIMIT 1", "a\tparsed\n1\t7\n", runSql(compiler, context, QueryEngine.BATCH, limit1Sql));
            TestUtils.assertEquals("1T LIMIT 1", "a\tparsed\n1\t7\n", runSql(compiler, context, QueryEngine.BATCH, "SELECT /*+ parallel(1) */ * FROM (" + limit1Sql + ")"));
            TestUtils.assertEquals("LEGACY LIMIT 1", "a\tparsed\n1\t7\n", runSql(compiler, context, QueryEngine.LEGACY, limit1Sql));

            final String limit2Sql = """
                    SELECT a, CAST(ch AS INT) AS parsed
                    FROM (SELECT l.a, r.ch FROM jl l JOIN jr r ON l.k = r.k ORDER BY l.a ASC)
                    LIMIT 2""";
            assertFails(compiler, context, QueryEngine.BATCH, limit2Sql, ImplicitCastException.class, "inconvertible value: z [CHAR -> INT]");
            assertFails(compiler, context, QueryEngine.LEGACY, limit2Sql, ImplicitCastException.class, "inconvertible value: z [CHAR -> INT]");
        });
    }

    @Test
    public void testProjectionMergeSameTypeCastOverSortAggregate() throws Exception {
        assertOnWorkers(4, (local, compiler, context) -> {
            local.execute("CREATE TABLE t_agg AS (SELECT (x % 5)::INT k, x::LONG v FROM long_sequence(30))", context);

            final String permutedCastSql = "SELECT c, k::INT AS k FROM (SELECT k, count() c FROM t_agg GROUP BY k ORDER BY c DESC, k ASC)";
            final String expectedPermuted = """
                    c\tk
                    6\t0
                    6\t1
                    6\t2
                    6\t3
                    6\t4
                    """;
            TestUtils.assertEquals("4T permuted same-type cast", expectedPermuted, runSql(compiler, context, QueryEngine.BATCH, permutedCastSql));
            TestUtils.assertEquals("1T permuted same-type cast", expectedPermuted, runSql(compiler, context, QueryEngine.BATCH, "SELECT /*+ parallel(1) */ * FROM (" + permutedCastSql + ")"));
            TestUtils.assertEquals("LEGACY permuted same-type cast", expectedPermuted, runSql(compiler, context, QueryEngine.LEGACY, permutedCastSql));

            final String directCastSql = "SELECT k::INT AS k, c FROM (SELECT k, count() c FROM t_agg GROUP BY k ORDER BY k DESC)";
            final String expectedDirect = """
                    k\tc
                    4\t6
                    3\t6
                    2\t6
                    1\t6
                    0\t6
                    """;
            TestUtils.assertEquals("4T direct same-type cast", expectedDirect, runSql(compiler, context, QueryEngine.BATCH, directCastSql));
            TestUtils.assertEquals("LEGACY direct same-type cast", expectedDirect, runSql(compiler, context, QueryEngine.LEGACY, directCastSql));
        });
    }

    @Test
    public void testSortPayloadSharedCteOrderBy() throws Exception {
        assertOnWorkers(4, (local, compiler, context) -> {
            local.execute("CREATE TABLE t_cte AS (SELECT x::INT id, (x * 5)::LONG v FROM long_sequence(50))", context);

            final String sql = """
                    WITH c AS MATERIALIZED (
                        SELECT id, v * 2 + 1 AS w
                        FROM t_cte
                    )
                    SELECT a.id, a.w, b.total
                    FROM (SELECT id, w FROM c ORDER BY id DESC LIMIT 5) a
                    CROSS JOIN (SELECT sum(w) total FROM c) b
                    ORDER BY a.id DESC""";
            // w(x) = 10*x + 1, sum_{1..50} w(x) = 10*1275 + 50 = 12_800.
            final String expected = """
                    id\tw\ttotal
                    50\t501\t12800
                    49\t491\t12800
                    48\t481\t12800
                    47\t471\t12800
                    46\t461\t12800
                    """;
            TestUtils.assertEquals("4T shared CTE ORDER BY", expected, runSql(compiler, context, QueryEngine.BATCH, sql));
            TestUtils.assertEquals("1T shared CTE ORDER BY", expected, runSql(compiler, context, QueryEngine.BATCH, "SELECT /*+ parallel(1) */ * FROM (" + sql + ")"));
            TestUtils.assertEquals("LEGACY shared CTE ORDER BY", expected, runSql(compiler, context, QueryEngine.LEGACY, sql));
        });
    }

    @Test
    public void testSortPayloadWithLevel4RuntimeFilter() throws Exception {
        assertOnWorkers(4, (local, compiler, context) -> {
            local.execute("CREATE TABLE rf_fact AS (SELECT x::INT id, (x % 20)::INT k, (x * 3)::LONG v FROM long_sequence(200))", context);
            local.execute("CREATE TABLE rf_dim (k INT, label STRING)", context);
            local.execute("INSERT INTO rf_dim VALUES (5, 'five')", context);

            final String passKeySql = """
                    SELECT /*+ runtime_filter((d f)) */ f.id, f.w, d.label
                    FROM (SELECT id, k, v * 2 + 1 AS w FROM rf_fact ORDER BY id LIMIT 100) f
                    JOIN rf_dim d ON f.k = d.k
                    ORDER BY f.id""";
            final String expectedPass = """
                    id\tw\tlabel
                    5\t31\tfive
                    25\t151\tfive
                    45\t271\tfive
                    65\t391\tfive
                    85\t511\tfive
                    """;
            TestUtils.assertEquals("4T sortPayload RF pass-through key", expectedPass, runSql(compiler, context, QueryEngine.BATCH, passKeySql));
            TestUtils.assertEquals("1T sortPayload RF pass-through key", expectedPass, runSql(compiler, context, QueryEngine.BATCH, "SELECT /*+ parallel(1) */ * FROM (" + passKeySql + ")"));
            TestUtils.assertEquals("LEGACY sortPayload RF pass-through key", expectedPass, runSql(compiler, context, QueryEngine.LEGACY, passKeySql));

            // Computed join key k2 forces Level-4 RF directly onto the ProjectPlan under SortPlan.
            final String computedKeySql = """
                    SELECT /*+ runtime_filter((d f)) */ f.id, f.w, d.label
                    FROM (SELECT id, (k + 1) AS k2, v * 2 + 1 AS w FROM rf_fact ORDER BY id LIMIT 100) f
                    JOIN rf_dim d ON f.k2 = d.k
                    ORDER BY f.id""";
            final String expectedComputed = """
                    id\tw\tlabel
                    4\t25\tfive
                    24\t145\tfive
                    44\t265\tfive
                    64\t385\tfive
                    84\t505\tfive
                    """;
            TestUtils.assertEquals("4T sortPayload RF computed key", expectedComputed, runSql(compiler, context, QueryEngine.BATCH, computedKeySql));
            TestUtils.assertEquals("1T sortPayload RF computed key", expectedComputed, runSql(compiler, context, QueryEngine.BATCH, "SELECT /*+ parallel(1) */ * FROM (" + computedKeySql + ")"));
            TestUtils.assertEquals("LEGACY sortPayload RF computed key", expectedComputed, runSql(compiler, context, QueryEngine.LEGACY, computedKeySql));
        });
    }

    private static void assertFails(
            SqlCompiler compiler,
            SqlExecutionContext context,
            QueryEngine engineMode,
            String sql,
            Class<? extends Throwable> expectedType,
            String expectedMessageFragment
    ) {
        final QueryEngine prev = context.getQueryEngine();
        context.setQueryEngine(engineMode);
        try (RecordCursorFactory factory = compiler.compile(sql, context).getRecordCursorFactory();
             RecordCursor cursor = factory.getCursor(context)) {
            final StringSink sink = new StringSink();
            CursorPrinter.println(cursor, factory.getMetadata(), sink, true, false);
            Assert.fail("expected error for [" + engineMode + "]: " + sql + ", got:\n" + sink);
        } catch (Throwable actual) {
            if (actual instanceof AssertionError ae) {
                throw ae;
            }
            if (!expectedType.isInstance(actual)) {
                Assert.fail("expected " + expectedType.getSimpleName() + " for [" + engineMode + "]: " + sql
                        + ", got " + actual.getClass().getSimpleName() + ": " + actual.getMessage());
            }
            final CharSequence message = actual instanceof FlyweightMessageContainer fmc
                    ? fmc.getFlyweightMessage()
                    : actual.getMessage();
            TestUtils.assertContains("[" + engineMode + "] " + sql, message, expectedMessageFragment);
        } finally {
            context.setQueryEngine(prev);
        }
    }

    private static void assertIntRangeResult(
            SqlCompiler compiler,
            SqlExecutionContext context,
            QueryEngine engineMode,
            String sql,
            int expectedFirst,
            int expectedLast
    ) throws SqlException {
        final QueryEngine prev = context.getQueryEngine();
        context.setQueryEngine(engineMode);
        try (RecordCursorFactory factory = compiler.compile(sql, context).getRecordCursorFactory();
             RecordCursor cursor = factory.getCursor(context)) {
            final Record record = cursor.getRecord();
            int expected = expectedFirst;
            while (cursor.hasNext()) {
                Assert.assertEquals("row mismatch for [" + engineMode + "]: " + sql, expected, record.getInt(0));
                expected++;
            }
            Assert.assertEquals("row count mismatch for [" + engineMode + "]: " + sql, expectedLast + 1, expected);
        } finally {
            context.setQueryEngine(prev);
        }
    }

    private static void assertOnWorkers(int workers, WorkerAction action) throws Exception {
        assertMemoryLeak(() -> {
            final TestWorkerPool pool = new TestWorkerPool("batch-planner-audit-workers", workers, Metrics.DISABLED, WorkerPoolMode.FIBER_HOST);
            TestUtils.execute(pool, action::run, configuration, LOG);
        });
    }

    private static String runSql(SqlCompiler compiler, SqlExecutionContext context, QueryEngine engineMode, String sql) throws SqlException {
        final QueryEngine prev = context.getQueryEngine();
        context.setQueryEngine(engineMode);
        final StringSink sink = new StringSink();
        try (RecordCursorFactory factory = compiler.compile(sql, context).getRecordCursorFactory();
             RecordCursor cursor = factory.getCursor(context)) {
            CursorPrinter.println(cursor, factory.getMetadata(), sink, true, false);
        } finally {
            context.setQueryEngine(prev);
        }
        return sink.toString();
    }

    @FunctionalInterface
    private interface WorkerAction {
        void run(CairoEngine engine, SqlCompiler compiler, SqlExecutionContext context) throws Exception;
    }
}
