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

package io.questdb.test.griffin.engine.join;

import io.questdb.PropertyKey;
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.SqlJitMode;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.cairo.sql.RecordMetadata;
import io.questdb.griffin.CompiledQuery;
import io.questdb.griffin.SqlCompiler;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.model.ExecutionModel;
import io.questdb.griffin.model.ExpressionNode;
import io.questdb.griffin.model.IQueryModel;
import io.questdb.griffin.model.QueryColumn;
import io.questdb.std.Chars;
import io.questdb.std.ObjList;
import io.questdb.test.AbstractCairoTest;
import io.questdb.test.tools.BindVarTuple;
import org.junit.Assert;
import org.junit.Test;

import java.util.Collections;
import java.util.IdentityHashMap;
import java.util.Set;

/**
 * Regression and plan-invariant tests for coalesced FULL JOIN outer-ref tag columns
 * in {@code LateralJoinRewriter}, {@code SqlOptimiser}, {@code SqlCodeGenerator}, and
 * the native {@code CoalescedTag*JoinRecord} implementations.
 */
public class LateralFullJoinCoalescedTagTest extends AbstractCairoTest {

    @Test
    public void testAllColumnTypesWithMatchedLeftOnlyRightOnlyAndNulls() throws Exception {
        assertMemoryLeak(() -> {
            // Cover fixed-width, floating-point (including -0.0, NaN, +/-Infinity), temporal
            // (pre-1970, far-future, microsecond & nanosecond), string/varchar/symbol (empty,
            // NULL, 4-byte UTF-8), UUID, IPv4, GEOHASH, LONG128, LONG256, DECIMAL widths,
            // INTERVAL, and DOUBLE[].
            execute("""
                    CREATE TABLE o_types (
                        id INT,
                        b_bool BOOLEAN,
                        b_byte BYTE,
                        b_short SHORT,
                        b_char CHAR,
                        b_int INT,
                        b_long LONG,
                        b_float FLOAT,
                        b_double DOUBLE,
                        b_date DATE,
                        b_ts TIMESTAMP,
                        b_ts_ns TIMESTAMP_NS,
                        b_str STRING,
                        b_var VARCHAR,
                        b_sym SYMBOL,
                        b_uuid UUID,
                        b_ipv4 IPv4,
                        b_geo GEOHASH(5c),
                        b_l128 LONG128,
                        b_l256 LONG256,
                        b_dec8 DECIMAL(4, 2),
                        b_dec64 DECIMAL(18, 4),
                        b_dec128 DECIMAL(38, 6),
                        b_arr DOUBLE[]
                    )
                    """);
            execute("""
                    INSERT INTO o_types VALUES
                    (1, true, 1::BYTE, 10::SHORT, 'a', 1, 100L, 1.5f, 1.5,
                     '1965-02-28T00:00:00.000Z'::DATE,
                     '1968-02-29T12:00:00.123456Z'::TIMESTAMP,
                     '2024-02-29T12:00:00.123456789Z'::TIMESTAMP_NS,
                     'alpha', '🚀-utf8', 'SYM_A',
                     '11111111-1111-1111-1111-111111111111'::UUID,
                     '10.0.0.1'::IPv4,
                     'sp052'::GEOHASH(5c),
                     to_long128(1L, 1L),
                     '0x01'::LONG256,
                     12.34m, 123456.7890m, 123456789012345.678901m,
                     ARRAY[1.0, 2.0]),
                    (2, false, 0::BYTE, -32768::SHORT, 'b', -2147483647, -9223372036854775807L, -0.0f, -0.0,
                     '2150-12-31T23:59:59.000Z'::DATE,
                     '2300-01-01T00:00:00.000000Z'::TIMESTAMP,
                     '1970-01-01T00:00:00.000000001Z'::TIMESTAMP_NS,
                     '', '', 'SYM_B',
                     '22222222-2222-2222-2222-222222222222'::UUID,
                     '192.168.1.255'::IPv4,
                     'u4pru'::GEOHASH(5c),
                     to_long128(2L, 2L),
                     '0x02'::LONG256,
                     -99.99m, -999999.9999m, -999999999999999.999999m,
                     ARRAY[3.0, 4.0]),
                    (3, false, 2::BYTE, 32767::SHORT, 'c', 2147483647, 9223372036854775807L, 'Infinity'::FLOAT, 'Infinity'::DOUBLE,
                     null, null, null,
                     null, null, null,
                     null, null, null, null, null, null, null, null, null),
                    (4, true, -128::BYTE, 0::SHORT, 'd', null, null, '-Infinity'::FLOAT, '-Infinity'::DOUBLE,
                     '2024-06-15T00:00:00.000Z'::DATE,
                     '1600-01-01T00:00:00.000000Z'::TIMESTAMP,
                     '2260-12-31T23:59:59.999999999Z'::TIMESTAMP_NS,
                     'only_left', 'only_right', 'SYM_C',
                     '33333333-3333-3333-3333-333333333333'::UUID,
                     '255.255.255.254'::IPv4,
                     'ezs42'::GEOHASH(5c),
                     to_long128(3L, 3L),
                     '0x03'::LONG256,
                     0.00m, 0.0000m, 0.000000m,
                     ARRAY[5.0])
                    """);
            // Create left & right child tables mirroring o_types plus a join key `k` and payload `v`:
            // row 1: matched (k=10) + left-only (k=11) + right-only (k=12)
            // row 2: left-only (k=21) + right-only (k=22)
            // row 3: NULL-keyed outer values (for nullable types) -> matched/unmatched via k
            // row 4: matched (k=40)
            execute("CREATE TABLE l_types AS (SELECT *, 10 AS k, id * 10 AS lv FROM o_types WHERE id IN (1, 4) UNION ALL SELECT *, 11 AS k, id * 10 + 1 AS lv FROM o_types WHERE id IN (1, 2))");
            execute("CREATE TABLE r_types AS (SELECT *, 10 AS k, id * 100 AS rv FROM o_types WHERE id IN (1, 4) UNION ALL SELECT *, 12 AS k, id * 100 + 2 AS rv FROM o_types WHERE id IN (1, 2))");

            final String[] columns = {
                    "b_bool", "b_byte", "b_short", "b_char", "b_int", "b_long",
                    "b_float", "b_double", "b_date", "b_ts", "b_ts_ns",
                    "b_str", "b_var", "b_sym", "b_uuid", "b_ipv4",
                    "b_geo", "b_l128", "b_l256", "b_dec8", "b_dec64", "b_dec128",
                    "b_arr"
            };
            for (String col : columns) {
                final String lateralSql = """
                        SELECT o.id, lat.lk, lat.lv, lat.rk, lat.rv
                        FROM o_types o
                        CROSS JOIN LATERAL (
                            SELECT a.k AS lk, a.lv, b.k AS rk, b.rv
                            FROM (SELECT k, lv FROM l_types WHERE %1$s = o.%1$s) a
                            FULL JOIN (SELECT k, rv FROM r_types WHERE %1$s = o.%1$s) b ON a.k = b.k
                        ) lat
                        ORDER BY o.id, lat.lk, lat.lv, lat.rk, lat.rv
                        """.formatted(col);
                // Independent plain-SQL reference: FULL JOIN scoped by equal outer-key column
                final String refSql = """
                        SELECT o.id, lat.lk, lat.lv, lat.rk, lat.rv
                        FROM o_types o
                        JOIN (
                            SELECT coalesce(a.%1$s, b.%1$s) AS ok, a.k AS lk, a.lv, b.k AS rk, b.rv
                            FROM l_types a
                            FULL JOIN r_types b ON a.%1$s = b.%1$s AND a.k = b.k
                        ) lat ON lat.ok = o.%1$s
                        ORDER BY o.id, lat.lk, lat.lv, lat.rk, lat.rv
                        """.formatted(col);
                if (!col.equals("b_bool") && !col.equals("b_byte") && !col.equals("b_short")
                        && !col.equals("b_char") && !col.equals("b_geo") && !col.equals("b_l128")
                        && !col.equals("b_l256") && !col.equals("b_dec8") && !col.equals("b_dec64")
                        && !col.equals("b_dec128") && !col.equals("b_arr")) {
                    assertSqlCursors(refSql, lateralSql);
                } else {
                    // For types without SQL coalesce() or non-nullable zero defaults, compare
                    // directly against a LEFT JOIN + unmatched-right LEFT JOIN reference oracle.
                    final String unionRefSql = """
                            SELECT o.id, a.k AS lk, a.lv, b.k AS rk, b.rv
                            FROM o_types o
                            JOIN l_types a ON a.%1$s = o.%1$s
                            LEFT JOIN r_types b ON b.%1$s = o.%1$s AND b.k = a.k
                            UNION ALL
                            SELECT o.id, null::INT AS lk, null::INT AS lv, b.k AS rk, b.rv
                            FROM o_types o
                            JOIN r_types b ON b.%1$s = o.%1$s
                            LEFT JOIN l_types a ON a.%1$s = o.%1$s AND a.k = b.k
                            WHERE a.lv IS NULL
                            ORDER BY 1, 2, 3, 4, 5
                            """.formatted(col);
                    assertSqlCursors(unionRefSql, lateralSql);
                }
            }

            // Virtual INTERVAL type (non-persisted; produced via interval() expression)
            assertQuery("""
                    SELECT o.id, lat.lk, lat.lv, lat.rk, lat.rv
                    FROM (
                        SELECT id, interval(b_ts, dateadd('d', 1, b_ts)) AS b_iv
                        FROM o_types
                        WHERE b_ts IS NOT NULL
                    ) o
                    CROSS JOIN LATERAL (
                        SELECT a.k AS lk, a.lv, b.k AS rk, b.rv
                        FROM (SELECT k, lv FROM l_types WHERE interval(b_ts, dateadd('d', 1, b_ts)) = o.b_iv) a
                        FULL JOIN (SELECT k, rv FROM r_types WHERE interval(b_ts, dateadd('d', 1, b_ts)) = o.b_iv) b ON a.k = b.k
                    ) lat
                    ORDER BY o.id, lat.lk, lat.lv, lat.rk, lat.rv
                    """)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            id\tlk\tlv\trk\trv
                            1\tnull\tnull\t12\t102
                            1\t10\t10\t10\t100
                            1\t11\t11\tnull\tnull
                            2\tnull\tnull\t12\t202
                            2\t11\t21\tnull\tnull
                            4\t10\t40\t10\t400
                            """);
        });
    }

    @Test
    public void testB2PlanInvariantsAndLinearAst() throws Exception {
        assertMemoryLeak(() -> {
            final int oSize = 400;
            execute("CREATE TABLE orders AS (SELECT x::INT AS id FROM long_sequence(" + oSize + "))");
            execute("CREATE TABLE trades AS (SELECT ((x - 1) / 2 + 1)::INT AS order_id, ((x - 1) % 2)::INT AS k, x::INT AS v FROM long_sequence(" + (oSize * 2) + "))");
            execute("""
                    CREATE TABLE refunds AS (
                        SELECT x::INT AS order_id, 0::INT AS k, (x * 10)::INT AS v FROM long_sequence(%d)
                        UNION ALL
                        SELECT x::INT AS order_id, 2::INT AS k, (x * 10 + 2)::INT AS v FROM long_sequence(%d) WHERE x %% 3 != 0
                        UNION ALL
                        SELECT x::INT AS order_id, 3::INT AS k, (x * 10 + 3)::INT AS v FROM long_sequence(%d) WHERE x %% 3 != 0
                    )
                    """.formatted(oSize, oSize, oSize));

            // F = 1 correlated subqueries: must use Hash Full Outer Join + Hash Join (never Cross Join)
            // Expected count: (400 / 3) * 2 + (400 - 400 / 3) * 4 = 133 * 2 + 267 * 4 = 266 + 1068 = 1334
            final String f1Cross = """
                    SELECT count()
                    FROM orders o
                    CROSS JOIN LATERAL (
                        SELECT a.v AS av, b.v AS bv
                        FROM (SELECT k, v FROM trades WHERE order_id = o.id) a
                        FULL JOIN (SELECT k, v FROM refunds WHERE order_id = o.id) b ON a.k = b.k
                    ) l
                    """;
            assertQuery(f1Cross)
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .withPlanContaining("Hash Full Outer Join", "Hash Join")
                    .withPlanNotContaining("Cross Join", "Nested Loop Full Join")
                    .returns("""
                            count
                            1334
                            """);

            final String f1Left = """
                    SELECT count()
                    FROM orders o
                    LEFT JOIN LATERAL (
                        SELECT a.v AS av, b.v AS bv
                        FROM (SELECT k, v FROM trades WHERE order_id = o.id) a
                        FULL JOIN (SELECT k, v FROM refunds WHERE order_id = o.id) b ON a.k = b.k
                    ) l ON true
                    """;
            assertQuery(f1Left)
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .withPlanContaining("Hash Full Outer Join", "Hash Left Outer Join")
                    .withPlanNotContaining("Cross Join", "Nested Loop Full Join")
                    .returns("""
                            count
                            1334
                            """);

            // F = 2 chained FULL JOINs (direct correlated ON + coalesce(a.k, b.k) = c.k):
            // must keep Hash Full Outer Join on both joins (never Nested Loop Full Join).
            execute("CREATE TABLE o_small (id INT)");
            execute("INSERT INTO o_small VALUES (1), (2), (3), (4)");
            execute("CREATE TABLE t1 (k INT, v INT)");
            execute("INSERT INTO t1 VALUES (1, 10), (2, 20), (5, 50)");
            execute("CREATE TABLE t2 (k INT, v INT)");
            execute("INSERT INTO t2 VALUES (1, 100), (3, 300), (5, 500)");
            execute("CREATE TABLE t3 (k INT, v INT)");
            execute("INSERT INTO t3 VALUES (1, 1000), (2, 2000), (3, 3000), (4, 4000)");

            final String f2DirectCoalesce = """
                    SELECT o.id, l.av, l.bv, l.cv
                    FROM o_small o
                    CROSS JOIN LATERAL (
                        SELECT a.v AS av, b.v AS bv, c.v AS cv
                        FROM t1 a
                        FULL JOIN t2 b ON a.k = b.k AND a.k = o.id
                        FULL JOIN t3 c ON coalesce(a.k, b.k) = c.k
                    ) l
                    ORDER BY o.id, l.av, l.bv, l.cv
                    """;
            final String f2DirectRef = """
                    SELECT o.id, ab.av, ab.bv, c.v AS cv
                    FROM o_small o
                    JOIN (
                        SELECT oa.oid, oa.ak, oa.av, b.k AS bk, b.v AS bv
                        FROM (SELECT o2.id AS oid, a.k AS ak, a.v AS av FROM o_small o2 CROSS JOIN t1 a) oa
                        LEFT JOIN t2 b ON oa.ak = b.k AND oa.ak = oa.oid
                        UNION ALL
                        SELECT ob.oid, null::INT AS ak, null::INT AS av, ob.bk, ob.bv
                        FROM (SELECT o2.id AS oid, b.k AS bk, b.v AS bv FROM o_small o2 CROSS JOIN t2 b) ob
                        LEFT JOIN t1 a ON a.k = ob.bk AND a.k = ob.oid
                        WHERE a.v IS NULL
                    ) ab ON ab.oid = o.id
                    LEFT JOIN t3 c ON coalesce(ab.ak, ab.bk) = c.k
                    UNION ALL
                    SELECT o.id, null::INT AS av, null::INT AS bv, c.v AS cv
                    FROM o_small o
                    CROSS JOIN t3 c
                    LEFT JOIN t1 a ON a.k = c.k
                    LEFT JOIN t2 b ON b.k = c.k
                    WHERE a.v IS NULL AND b.v IS NULL
                    ORDER BY 1, 2, 3, 4
                    """;
            assertQuery(f2DirectCoalesce)
                    .noLeakCheck()
                    .withPlanContaining("Hash Full Outer Join")
                    .withPlanNotContaining("Nested Loop Full Join")
                    .expectSize()
                    .returns("""
                            id\tav\tbv\tcv
                            1\tnull\tnull\t4000
                            1\tnull\t300\t3000
                            1\tnull\t500\tnull
                            1\t10\t100\t1000
                            1\t20\tnull\t2000
                            1\t50\tnull\tnull
                            2\tnull\tnull\t4000
                            2\tnull\t100\t1000
                            2\tnull\t300\t3000
                            2\tnull\t500\tnull
                            2\t10\tnull\t1000
                            2\t20\tnull\t2000
                            2\t50\tnull\tnull
                            3\tnull\tnull\t4000
                            3\tnull\t100\t1000
                            3\tnull\t300\t3000
                            3\tnull\t500\tnull
                            3\t10\tnull\t1000
                            3\t20\tnull\t2000
                            3\t50\tnull\tnull
                            4\tnull\tnull\t4000
                            4\tnull\t100\t1000
                            4\tnull\t300\t3000
                            4\tnull\t500\tnull
                            4\t10\tnull\t1000
                            4\t20\tnull\t2000
                            4\t50\tnull\tnull
                            """);
            assertSqlCursors(f2DirectRef, f2DirectCoalesce);

            // F = 5 chained correlated FULL JOINs: exercises iterative non-recursive
            // CoalescedTagFullOuterJoinRecord dereferencing across 5 chained FULL JOIN levels.
            execute("CREATE TABLE f_src (oid INT, k INT, v INT)");
            execute("""
                    INSERT INTO f_src VALUES
                    (1, 1, 10), (1, 2, 20),
                    (2, 2, 200), (2, 3, 300),
                    (3, 5, 500)
                    """);
            final String f5Sql = """
                    SELECT o.id, l.v0, l.v1, l.v2, l.v3, l.v4, l.v5
                    FROM o_small o
                    CROSS JOIN LATERAL (
                        SELECT s0.v AS v0, s1.v AS v1, s2.v AS v2, s3.v AS v3, s4.v AS v4, s5.v AS v5
                        FROM (SELECT k, v FROM f_src WHERE oid = o.id AND k = 1) s0
                        FULL JOIN (SELECT k, v FROM f_src WHERE oid = o.id AND k = 2) s1 ON s0.k = s1.k
                        FULL JOIN (SELECT k, v FROM f_src WHERE oid = o.id AND k = 3) s2 ON coalesce(s0.k, s1.k) = s2.k
                        FULL JOIN (SELECT k, v FROM f_src WHERE oid = o.id AND k = 5) s3 ON coalesce(s0.k, s1.k, s2.k) = s3.k
                        FULL JOIN (SELECT k, v FROM f_src WHERE oid = o.id AND k <= 2) s4 ON coalesce(s0.k, s1.k, s2.k, s3.k) = s4.k
                        FULL JOIN (SELECT k, v FROM f_src WHERE oid = o.id AND k >= 2) s5 ON coalesce(s0.k, s1.k, s2.k, s3.k, s4.k) = s5.k
                    ) l
                    ORDER BY o.id, l.v0, l.v1, l.v2, l.v3, l.v4, l.v5
                    """;
            assertQuery(f5Sql)
                    .noLeakCheck()
                    .withPlanContaining("Hash Full Outer Join", "Hash Join")
                    .withPlanNotContaining("Cross Join", "Nested Loop Full Join")
                    .expectSize()
                    .returns("""
                            id\tv0\tv1\tv2\tv3\tv4\tv5
                            1\tnull\t20\tnull\tnull\t20\t20
                            1\t10\tnull\tnull\tnull\t10\tnull
                            2\tnull\tnull\t300\tnull\tnull\t300
                            2\tnull\t200\tnull\tnull\t200\t200
                            3\tnull\tnull\tnull\t500\tnull\t500
                            """);

            // F = 50 chained FULL JOINs: verify compile AST growth stays strictly linear O(F)
            // (was ~198,268 tree AST nodes with cubic OR disjunctions; must remain < 2,000).
            final StringBuilder sqlF50 = new StringBuilder();
            sqlF50.append("SELECT count() FROM orders o CROSS JOIN LATERAL (SELECT s0.v FROM (SELECT k, v FROM trades WHERE order_id = o.id) s0 ");
            for (int i = 1; i <= 50; i++) {
                sqlF50.append("FULL JOIN (SELECT k, v FROM trades WHERE order_id = o.id) s")
                        .append(i)
                        .append(" ON s0.k = s")
                        .append(i)
                        .append(".k ");
            }
            sqlF50.append(") l");
            try (SqlCompiler compiler = engine.getSqlCompiler()) {
                final ExecutionModel em = compiler.generateExecutionModel(sqlF50.toString(), sqlExecutionContext);
                final IQueryModel qm = em.getQueryModel();
                final long uniqueNodes = countModelAstNodes(
                        qm,
                        Collections.newSetFromMap(new IdentityHashMap<>()),
                        Collections.newSetFromMap(new IdentityHashMap<>()),
                        true
                );
                final long treeNodes = countModelAstNodes(
                        qm,
                        Collections.newSetFromMap(new IdentityHashMap<>()),
                        Collections.newSetFromMap(new IdentityHashMap<>()),
                        false
                );
                Assert.assertTrue("Expected linear unique AST nodes (< 2000) for F=50, got " + uniqueNodes, uniqueNodes < 2_000);
                Assert.assertTrue("Expected linear tree AST nodes (< 2000) for F=50, got " + treeNodes, treeNodes < 2_000);
                final CompiledQuery cq = compiler.compile(sqlF50.toString(), sqlExecutionContext);
                try (RecordCursorFactory ignored = cq.getRecordCursorFactory()) {
                    Assert.assertNotNull(ignored);
                }
            }
        });
    }

    @Test
    public void testFlaw1DerivedJoinKeyNotStolenFromCoalescedTag() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE o (id INT)");
            execute("INSERT INTO o VALUES (1), (2), (3)");
            execute("CREATE TABLE a (k INT, y INT, z INT)");
            execute("INSERT INTO a VALUES (10, 1, 5), (20, 2, -1), (30, 3, 7)");
            execute("CREATE TABLE b (k INT, w INT)");
            execute("INSERT INTO b VALUES (10, 100), (20, 200), (40, 400)");
            execute("CREATE TABLE c (x INT, cv INT)");
            execute("INSERT INTO c VALUES (1, 11), (2, 22), (3, 33)");

            // c.x = a.y AND c.x = o.id where o.id rewrites to b.__qdb_full_tag__0:
            // SqlOptimiser.addFilterOrEmitJoin() must NOT treat b.__qdb_full_tag__0 as a derived
            // equi-join key for c on the slave of the FULL JOIN (it would drop rows or fail lookup).
            final String q1 = """
                    SELECT o.id, l.ak, l.bk, l.cv
                    FROM o
                    CROSS JOIN LATERAL (
                        SELECT a.k AS ak, b.k AS bk, c.cv
                        FROM a
                        FULL JOIN b ON a.k = b.k AND a.z > 0
                        JOIN c ON c.x = a.y AND c.x = o.id
                        WHERE b.w > 0 OR b.w IS NULL
                    ) l
                    ORDER BY o.id, l.ak, l.bk, l.cv
                    """;
            final String q1Ref = """
                    SELECT o.id, a.k AS ak, b.k AS bk, c.cv
                    FROM o
                    JOIN c ON c.x = o.id
                    JOIN a ON a.y = c.x
                    LEFT JOIN b ON a.k = b.k AND a.z > 0
                    WHERE b.w > 0 OR b.w IS NULL
                    ORDER BY o.id, ak, bk, c.cv
                    """;
            assertSqlCursors(q1Ref, q1);

            // SELECT DISTINCT inside LATERAL retains outerRefJoinModel with b.__qdb_full_tag__0;
            // combining it with a 3rd join c ON c.x = a.y AND c.x = o.id must still match reference.
            final String q2 = """
                    SELECT o.id, l.ak, l.bk, l.cv
                    FROM o
                    CROSS JOIN LATERAL (
                        SELECT DISTINCT a.k AS ak, b.k AS bk, c.cv
                        FROM a
                        FULL JOIN b ON a.k = b.k AND a.y = o.id
                        LEFT JOIN c ON c.x = a.y AND c.x = o.id
                    ) l
                    ORDER BY o.id, l.ak, l.bk, l.cv
                    """;
            assertQuery(q2)
                    .noLeakCheck()
                    .returns("""
                            id\tak\tbk\tcv
                            1\tnull\t20\tnull
                            1\tnull\t40\tnull
                            1\t10\t10\t11
                            1\t20\tnull\tnull
                            1\t30\tnull\tnull
                            2\tnull\t10\tnull
                            2\tnull\t40\tnull
                            2\t10\tnull\tnull
                            2\t20\t20\t22
                            2\t30\tnull\tnull
                            3\tnull\t10\tnull
                            3\tnull\t20\tnull
                            3\tnull\t40\tnull
                            3\t10\tnull\tnull
                            3\t20\tnull\tnull
                            3\t30\tnull\t33
                            """);
        });
    }

    @Test
    public void testFlaw2CoalescedTagNeverTriggersFalseNullRejection() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE o (id INT)");
            execute("INSERT INTO o VALUES (-1), (0), (1), (2), (null)");
            execute("CREATE TABLE a (k INT, av INT)");
            execute("INSERT INTO a VALUES (1, 10), (2, 20)");
            execute("CREATE TABLE b (k INT, bv INT)");
            execute("INSERT INTO b VALUES (1, 100), (3, 300)");

            // Predicates on o.id rewrite to b.__qdb_full_tag__0 (owned by slave model b).
            // Because b.__qdb_full_tag__0 is non-NULL even when b is NULL-extended (it carries
            // master's tag), SqlOptimiser must NEVER treat b.__qdb_full_tag__0 > 0 or
            // coalesce(b.__qdb_full_tag__0, b.bv) > 0 as rejecting b-NULL rows!
            assertQuery("""
                    SELECT o.id, l.ak, l.av, l.bk, l.bv
                    FROM o
                    CROSS JOIN LATERAL (
                        SELECT a.k AS ak, a.av, b.k AS bk, b.bv
                        FROM a
                        FULL JOIN b ON a.k = b.k AND a.k = o.id
                        WHERE o.id > 0
                    ) l
                    ORDER BY o.id, l.ak, l.av, l.bk, l.bv
                    """)
                    .noLeakCheck()
                    .expectSize()
                    .withPlanContaining("Hash Full Outer Join")
                    .returns("""
                            id\tak\tav\tbk\tbv
                            1\tnull\tnull\t3\t300
                            1\t1\t10\t1\t100
                            1\t2\t20\tnull\tnull
                            2\tnull\tnull\t1\t100
                            2\tnull\tnull\t3\t300
                            2\t1\t10\tnull\tnull
                            2\t2\t20\tnull\tnull
                            """);

            // coalesce(o.id, b.bv) > 0 must keep left-only rows (2, 20, null, null) for o.id = 1, 2
            // AND keep unmatched right rows (null, null, 1, 100) for o.id = -1, 0, null!
            assertQuery("""
                    SELECT o.id, l.ak, l.av, l.bk, l.bv
                    FROM o
                    CROSS JOIN LATERAL (
                        SELECT a.k AS ak, a.av, b.k AS bk, b.bv
                        FROM a
                        FULL JOIN b ON a.k = b.k AND a.k = o.id
                        WHERE coalesce(o.id, b.bv) > 0
                    ) l
                    ORDER BY o.id, l.ak, l.av, l.bk, l.bv
                    """)
                    .noLeakCheck()
                    .returns("""
                            id\tak\tav\tbk\tbv
                            null\tnull\tnull\t1\t100
                            null\tnull\tnull\t3\t300
                            1\tnull\tnull\t3\t300
                            1\t1\t10\t1\t100
                            1\t2\t20\tnull\tnull
                            2\tnull\tnull\t1\t100
                            2\tnull\tnull\t3\t300
                            2\t1\t10\tnull\tnull
                            2\t2\t20\tnull\tnull
                            """);

            // Negative/zero filter on o.id returning 0 rows when o.id > 100: must not emit phantoms.
            assertQuery("""
                    SELECT o.id, l.ak, l.bk
                    FROM o
                    CROSS JOIN LATERAL (
                        SELECT a.k AS ak, b.k AS bk
                        FROM a
                        FULL JOIN b ON a.k = b.k AND a.k = o.id
                        WHERE o.id > 100
                    ) l
                    """)
                    .noLeakCheck()
                    .noRandomAccess()
                    .returns("""
                            id\tak\tbk
                            """);
        });
    }

    @Test
    public void testFlaw3And5MixedTimestampAndStringTypesPreserveExactTypes() throws Exception {
        assertMemoryLeak(() -> {
            // Outer has microsecond TIMESTAMP including dates OUTSIDE nanosecond TIMESTAMP_NS
            // range (1600 and 3000); inner has TIMESTAMP_NS (for a) and TIMESTAMP (for b).
            execute("CREATE TABLE o_ts (id INT, ts TIMESTAMP)");
            execute("""
                    INSERT INTO o_ts VALUES
                    (1, '2024-01-01T00:00:00.000000Z'),
                    (2, '1600-01-01T00:00:00.000000Z'),
                    (3, '3000-01-01T00:00:00.000000Z')
                    """);
            execute("CREATE TABLE a_tsns (ts TIMESTAMP_NS, k INT, av INT)");
            execute("""
                    INSERT INTO a_tsns VALUES
                    ('2024-01-01T00:00:00.000000000Z', 1, 10),
                    ('2024-01-01T00:00:00.000000000Z', 2, 20)
                    """);
            execute("CREATE TABLE b_ts (ts TIMESTAMP, k INT, bv INT)");
            execute("""
                    INSERT INTO b_ts VALUES
                    ('2024-01-01T00:00:00.000000Z', 1, 100),
                    ('2024-01-01T00:00:00.000000Z', 3, 300),
                    ('1600-01-01T00:00:00.000000Z', 4, 400),
                    ('3000-01-01T00:00:00.000000Z', 5, 500)
                    """);

            final String mixedTsQuery = """
                    SELECT o.id, l.ots, l.av, l.bv
                    FROM o_ts o
                    CROSS JOIN LATERAL (
                        SELECT o.ts AS ots, a.av, b.bv
                        FROM (SELECT k, av FROM a_tsns WHERE ts = o.ts) a
                        FULL JOIN (SELECT k, bv FROM b_ts WHERE ts = o.ts) b ON a.k = b.k
                    ) l
                    ORDER BY o.id, l.av, l.bv
                    """;
            try (RecordCursorFactory factory = select(mixedTsQuery)) {
                final RecordMetadata meta = factory.getMetadata();
                Assert.assertEquals(ColumnType.TIMESTAMP_MICRO, meta.getColumnType("ots"));
            }
            assertQuery(mixedTsQuery)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            id\tots\tav\tbv
                            1\t2024-01-01T00:00:00.000000Z\tnull\t300
                            1\t2024-01-01T00:00:00.000000Z\t10\t100
                            1\t2024-01-01T00:00:00.000000Z\t20\tnull
                            2\t1600-01-01T00:00:00.000000Z\tnull\t400
                            3\t3000-01-01T00:00:00.000000Z\tnull\t500
                            """);

            // Reversed: outer TIMESTAMP_NS, inner a TIMESTAMP, inner b TIMESTAMP_NS
            execute("CREATE TABLE o_tsns (id INT, ts TIMESTAMP_NS)");
            execute("""
                    INSERT INTO o_tsns VALUES
                    (1, '2024-01-01T00:00:00.000000000Z'),
                    (2, '2024-01-01T00:00:00.000000123Z')
                    """);
            execute("CREATE TABLE b_tsns (ts TIMESTAMP_NS, k INT, bv INT)");
            execute("""
                    INSERT INTO b_tsns VALUES
                    ('2024-01-01T00:00:00.000000000Z', 1, 100),
                    ('2024-01-01T00:00:00.000000123Z', 2, 200)
                    """);
            final String revTsQuery = """
                    SELECT o.id, l.ots, l.bv
                    FROM o_tsns o
                    CROSS JOIN LATERAL (
                        SELECT o.ts AS ots, b.bv
                        FROM (SELECT k FROM b_ts WHERE ts = o.ts) a
                        FULL JOIN (SELECT k, bv FROM b_tsns WHERE ts = o.ts) b ON a.k = b.k
                    ) l
                    ORDER BY o.id, l.bv
                    """;
            try (RecordCursorFactory factory = select(revTsQuery)) {
                Assert.assertEquals(ColumnType.TIMESTAMP_NANO, factory.getMetadata().getColumnType("ots"));
            }
            assertQuery(revTsQuery)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            id\tots\tbv
                            1\t2024-01-01T00:00:00.000000000Z\tnull
                            1\t2024-01-01T00:00:00.000000000Z\t100
                            2\t2024-01-01T00:00:00.000000123Z\t200
                            """);

            // Mixed STRING / VARCHAR / SYMBOL outer vs inner: output column type and typeof()
            // must preserve outer column's exact type (STRING, VARCHAR, or SYMBOL).
            execute("CREATE TABLE o_str (id INT, s STRING, v VARCHAR, sym SYMBOL)");
            execute("INSERT INTO o_str VALUES (1, 'aa', 'aa', 'aa'), (2, 'bb', 'bb', 'bb')");
            execute("CREATE TABLE a_mixed (v VARCHAR, s STRING, sym SYMBOL, k INT, av INT)");
            execute("INSERT INTO a_mixed VALUES ('aa', 'aa', 'aa', 1, 10), ('aa', 'aa', 'aa', 2, 20)");
            execute("CREATE TABLE b_mixed (sym SYMBOL, v VARCHAR, s STRING, k INT, bv INT)");
            execute("INSERT INTO b_mixed VALUES ('aa', 'aa', 'aa', 1, 100), ('bb', 'bb', 'bb', 3, 300)");

            final String strVsVarcharSym = """
                    SELECT o.id, l.os, l.ty, l.av, l.bv
                    FROM o_str o
                    CROSS JOIN LATERAL (
                        SELECT o.s AS os, typeof(o.s) AS ty, a.av, b.bv
                        FROM (SELECT k, av FROM a_mixed WHERE v = o.s) a
                        FULL JOIN (SELECT k, bv FROM b_mixed WHERE sym = o.s) b ON a.k = b.k
                    ) l
                    ORDER BY o.id, l.av, l.bv
                    """;
            try (RecordCursorFactory factory = select(strVsVarcharSym)) {
                Assert.assertEquals(ColumnType.STRING, factory.getMetadata().getColumnType("os"));
            }
            assertQuery(strVsVarcharSym)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            id\tos\tty\tav\tbv
                            1\taa\tSTRING\t10\t100
                            1\taa\tSTRING\t20\tnull
                            2\tbb\tSTRING\tnull\t300
                            """);

            final String symVsVarcharStr = """
                    SELECT o.id, l.osym, l.ty, l.av, l.bv
                    FROM o_str o
                    CROSS JOIN LATERAL (
                        SELECT o.sym AS osym, typeof(o.sym) AS ty, a.av, b.bv
                        FROM (SELECT k, av FROM a_mixed WHERE v = o.sym) a
                        FULL JOIN (SELECT k, bv FROM b_mixed WHERE s = o.sym) b ON a.k = b.k
                    ) l
                    ORDER BY o.id, l.av, l.bv
                    """;
            try (RecordCursorFactory factory = select(symVsVarcharStr)) {
                Assert.assertEquals(ColumnType.SYMBOL, factory.getMetadata().getColumnType("osym"));
            }
            assertQuery(symVsVarcharStr)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            id\tosym\tty\tav\tbv
                            1\taa\tSYMBOL\t10\t100
                            1\taa\tSYMBOL\t20\tnull
                            2\tbb\tSYMBOL\tnull\t300
                            """);

            // Mixed numeric casts (INT outer compared with LONG inner a and SHORT inner b via cast):
            // output column type and typeof() preserve outer INT.
            execute("CREATE TABLE o_num (id INT, n INT)");
            execute("INSERT INTO o_num VALUES (1, 10), (2, 20)");
            execute("CREATE TABLE a_long (n LONG, k INT, av INT)");
            execute("INSERT INTO a_long VALUES (10L, 1, 100), (10L, 2, 200)");
            execute("CREATE TABLE b_short (n SHORT, k INT, bv INT)");
            execute("INSERT INTO b_short VALUES (10::SHORT, 1, 1000), (20::SHORT, 3, 3000)");
            final String numMixed = """
                    SELECT o.id, l.onum, l.ty, l.av, l.bv
                    FROM o_num o
                    CROSS JOIN LATERAL (
                        SELECT o.n AS onum, typeof(o.n) AS ty, a.av, b.bv
                        FROM (SELECT k, av FROM a_long WHERE n = o.n::LONG) a
                        FULL JOIN (SELECT k, bv FROM b_short WHERE n = o.n::SHORT) b ON a.k = b.k
                    ) l
                    ORDER BY o.id, l.av, l.bv
                    """;
            try (RecordCursorFactory factory = select(numMixed)) {
                Assert.assertEquals(ColumnType.INT, factory.getMetadata().getColumnType("onum"));
            }
            assertQuery(numMixed)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            id\tonum\tty\tav\tbv
                            1\t10\tINT\t100\t1000
                            1\t10\tINT\t200\tnull
                            2\t20\tINT\tnull\t3000
                            """);
        });
    }

    @Test
    public void testFlaw4IntermediateCorrelatedJoinBetweenFullJoins() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE o (id INT, sym SYMBOL, s VARCHAR)");
            execute("INSERT INTO o VALUES (1, 'ALPHA', 'alpha_1'), (2, 'BETA', 'beta_2'), (3, 'GAMMA', null)");
            execute("CREATE TABLE a (k INT, sym VARCHAR, av INT)");
            execute("INSERT INTO a VALUES (1, 'ALPHA', 10), (2, 'BETA', 20)");
            execute("CREATE TABLE b (k INT, sym STRING, bv INT)");
            execute("INSERT INTO b VALUES (1, 'ALPHA', 100), (3, 'GAMMA', 300)");
            execute("CREATE TABLE c (k INT, cv INT)");
            execute("INSERT INTO c VALUES (1, 1000), (2, 2000), (3, 3000)");
            execute("CREATE TABLE d (k INT, dv INT)");
            execute("INSERT INTO d VALUES (1, 10000), (4, 40000)");

            // Intermediate LEFT JOIN between two FULL JOINs with correlated ON reading
            // typeof(o.sym), length_bytes(o.s), starts_with(o.s, 'a'), and o.s IS NOT NULL.
            final String q = """
                    SELECT o.id, l.av, l.bv, l.cv, l.dv
                    FROM o
                    CROSS JOIN LATERAL (
                        SELECT a.av, b.bv, c.cv, d.dv
                        FROM (SELECT k, av FROM a WHERE sym = o.sym) a
                        FULL JOIN (SELECT k, bv FROM b WHERE sym = o.sym) b ON a.k = b.k
                        LEFT JOIN c ON c.k = coalesce(a.k, b.k)
                            AND typeof(o.sym) = 'SYMBOL'
                            AND o.s IS NOT NULL
                            AND length_bytes(o.s) > 0
                            AND starts_with(o.s, 'alpha')
                        FULL JOIN d ON d.k = coalesce(a.k, b.k) AND d.k = o.id
                    ) l
                    ORDER BY o.id, l.av, l.bv, l.cv, l.dv
                    """;
            assertQuery(q)
                    .noLeakCheck()
                    .withPlanContaining("Hash Full Outer Join")
                    .withPlanNotContaining("Nested Loop Full Join")
                    .expectSize()
                    .returns("""
                            id\tav\tbv\tcv\tdv
                            1\tnull\tnull\tnull\t40000
                            1\t10\t100\t1000\t10000
                            2\tnull\tnull\tnull\t10000
                            2\tnull\tnull\tnull\t40000
                            2\t20\tnull\tnull\tnull
                            3\tnull\tnull\tnull\t10000
                            3\tnull\tnull\tnull\t40000
                            3\tnull\t300\tnull\tnull
                            """);
        });
    }

    @Test
    public void testFlaw6ComputedBindVarSlaveExprAndTransitiveFilters() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE o (id INT, ts TIMESTAMP_NS)");
            execute("""
                    INSERT INTO o VALUES
                    (1, '2024-01-01T00:00:00.000000010Z'),
                    (2, '2024-01-01T00:00:00.000000020Z')
                    """);
            execute("CREATE TABLE a (k INT, v INT, ts TIMESTAMP_NS)");
            execute("""
                    INSERT INTO a VALUES
                    (1, 1, '2024-01-01T00:00:00.000000010Z'),
                    (2, 2, '2024-01-01T00:00:00.000000020Z')
                    """);
            execute("CREATE TABLE b (k INT, v INT, ts TIMESTAMP_NS)");
            execute("""
                    INSERT INTO b VALUES
                    (1, 0, '2024-01-01T00:00:00.000000005Z'),
                    (3, 1, '2024-01-01T00:00:00.000000015Z')
                    """);

            // Bind variable in slave filter + re-execution with different bind values
            final String bindSql = """
                    SELECT o.id, l.av, l.bv
                    FROM o
                    CROSS JOIN LATERAL (
                        SELECT a.v AS av, b.v AS bv
                        FROM (SELECT k, v FROM a WHERE ts = o.ts) a
                        FULL JOIN (SELECT k, v FROM b WHERE dateadd('n', $1, ts) = o.ts) b ON a.k = b.k
                    ) l
                    ORDER BY o.id, l.av, l.bv
                    """;
            final ObjList<BindVarTuple> binds = new ObjList<>();
            binds.add(BindVarTuple.ok(
                    "+5ns matches both outer rows",
                    """
                            id\tav\tbv
                            1\t1\t0
                            2\tnull\t1
                            2\t2\tnull
                            """,
                    bvs -> bvs.setInt(0, 5)
            ));
            binds.add(BindVarTuple.ok(
                    "+15ns shifts b row 0 to outer row 2",
                    """
                            id\tav\tbv
                            1\t1\tnull
                            2\tnull\t0
                            2\t2\tnull
                            """,
                    bvs -> bvs.setInt(0, 15)
            ));
            bindVariableService.clear();
            bindVariableService.setInt(0, 5);
            assertQuery(bindSql)
                    .noLeakCheck()
                    .expectSize()
                    .assertBinds(binds);

            // Transitive constant equality WHERE o.id = 1 on FULL JOIN with coalesced tag:
            // addTransitiveFilters() must not push `b.__qdb_full_tag__0 = 1` into `b`'s scan.
            assertQuery("""
                    SELECT o.id, l.ak, l.bk
                    FROM o
                    CROSS JOIN LATERAL (
                        SELECT a.k AS ak, b.k AS bk
                        FROM (SELECT k FROM a WHERE v = o.id) a
                        FULL JOIN (SELECT k FROM b WHERE v = o.id) b ON a.k = b.k
                        WHERE o.id = 1
                    ) l
                    ORDER BY o.id, l.ak, l.bk
                    """)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            id\tak\tbk
                            1\tnull\t3
                            1\t1\tnull
                            """);
        });
    }

    @Test
    public void testFlaw7UpperLayersAboveSelectStarWithOuterRef() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE o (id INT, weight INT)");
            execute("INSERT INTO o VALUES (1, 100), (2, 200), (3, 300)");
            execute("CREATE TABLE a (oid INT, k INT, av INT)");
            execute("INSERT INTO a VALUES (1, 10, 1), (1, 20, 2), (2, 10, 3)");
            execute("CREATE TABLE b (oid INT, k INT, bv INT)");
            execute("INSERT INTO b VALUES (1, 10, 10), (1, 30, 30), (2, 40, 40), (3, 50, 50)");

            // Compound SELECT expression + WHERE + ORDER BY strictly above SELECT * over FULL JOIN
            assertQuery("""
                    SELECT o.id, l.k_eff, l.v_plus
                    FROM o
                    CROSS JOIN LATERAL (
                        SELECT coalesce(ak, bk) AS k_eff, o.id + 10 AS v_plus
                        FROM (
                            SELECT *
                            FROM (SELECT k AS ak, av FROM a WHERE oid = o.id) sa
                            FULL JOIN (SELECT k AS bk, bv FROM b WHERE oid = o.id) sb ON sa.ak = sb.bk
                        ) mid
                        WHERE o.id >= 2
                        ORDER BY o.id DESC, k_eff
                    ) l
                    ORDER BY o.id, l.k_eff
                    """)
                    .noLeakCheck()
                    .returns("""
                            id\tk_eff\tv_plus
                            2\t10\t12
                            2\t40\t12
                            3\t50\t13
                            """);

            // Double SELECT * nesting + GROUP BY o.id + window function PARTITION BY o.id
            assertQuery("""
                    SELECT o.id, l.oid_sum, l.cnt
                    FROM o
                    CROSS JOIN LATERAL (
                        SELECT o.id * 10 AS oid_sum, count() AS cnt
                        FROM (
                            SELECT *
                            FROM (
                                SELECT *
                                FROM (SELECT k AS ak FROM a WHERE oid = o.id) sa
                                FULL JOIN (SELECT k AS bk FROM b WHERE oid = o.id) sb ON sa.ak = sb.bk
                            ) s1
                        ) s2
                        GROUP BY o.id
                    ) l
                    ORDER BY o.id
                    """)
                    .noLeakCheck()
                    .returns("""
                            id\toid_sum\tcnt
                            1\t10\t3
                            2\t20\t2
                            3\t30\t1
                            """);

            assertQuery("""
                    SELECT o.id, l.k_eff, l.rn
                    FROM o
                    CROSS JOIN LATERAL (
                        SELECT
                            coalesce(ak, bk) AS k_eff,
                            row_number() OVER (PARTITION BY o.id ORDER BY ak, bk) AS rn
                        FROM (
                            SELECT *
                            FROM (SELECT k AS ak FROM a WHERE oid = o.id) sa
                            FULL JOIN (SELECT k AS bk FROM b WHERE oid = o.id) sb ON sa.ak = sb.bk
                        ) s1
                    ) l
                    ORDER BY o.id, l.k_eff
                    """)
                    .noLeakCheck()
                    .returns("""
                            id\tk_eff\trn
                            1\t10\t2
                            1\t20\t3
                            1\t30\t1
                            2\t10\t2
                            2\t40\t1
                            3\t50\t1
                            """);
        });
    }

    @Test
    public void testFlaw8NestedLateralSelectStarAndRepeatedCompilation() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE o1 (id INT)");
            execute("INSERT INTO o1 VALUES (1), (2)");
            execute("CREATE TABLE o2 (id INT, p INT)");
            execute("INSERT INTO o2 VALUES (10, 1), (20, 2)");
            execute("CREATE TABLE a (p INT, q INT, k INT, av INT)");
            execute("INSERT INTO a VALUES (1, 10, 1, 100), (2, 20, 2, 200)");
            execute("CREATE TABLE b (p INT, q INT, k INT, bv INT)");
            execute("INSERT INTO b VALUES (1, 10, 1, 1000), (1, 10, 3, 3000), (2, 20, 4, 4000)");

            // 2-level nested LATERAL where inner FULL JOIN has SELECT * and outer level wraps
            // the relation with wrapWithOuterRefCopy() -> moves coalesced tags + adds hidden
            // __qdb_full_tag_pass__ columns that must NOT leak through `*`.
            final String nestedSql = """
                    SELECT o1.id, l1.*
                    FROM o1
                    CROSS JOIN LATERAL (
                        SELECT o2.id AS o2id, l2.*
                        FROM o2
                        CROSS JOIN LATERAL (
                            SELECT *
                            FROM (SELECT k AS ak, av FROM a WHERE p = o1.id AND q = o2.id) sa
                            FULL JOIN (SELECT k AS bk, bv FROM b WHERE p = o1.id AND q = o2.id) sb ON sa.ak = sb.bk
                        ) l2
                        WHERE o2.p = o1.id
                    ) l1
                    ORDER BY o1.id, l1.o2id, l1.ak, l1.bk
                    """;
            try (RecordCursorFactory factory = select(nestedSql)) {
                final RecordMetadata meta = factory.getMetadata();
                for (int i = 0, n = meta.getColumnCount(); i < n; i++) {
                    final String colName = meta.getColumnName(i);
                    Assert.assertFalse("Internal tag column leaked into SELECT *: " + colName,
                            Chars.contains(colName, "__qdb_full_tag"));
                    Assert.assertFalse("Internal outer-ref column leaked into SELECT *: " + colName,
                            Chars.contains(colName, "__qdb_outer_ref"));
                }
            }
            assertQuery(nestedSql)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            id\to2id\tak\tav\tbk\tbv
                            1\t10\tnull\tnull\t3\t3000
                            1\t10\t1\t100\t1\t1000
                            2\t20\tnull\tnull\t4\t4000
                            2\t20\t2\t200\tnull\tnull
                            """);

            // Repeated compilation on a single SqlCompiler (including a syntax error in between)
            // exercises QueryModel pool recycling and ensures coalesced tags never leak across queries.
            final String plainFullJoin = """
                    SELECT a.k AS ak, b.k AS bk
                    FROM a
                    FULL JOIN b ON a.k = b.k
                    ORDER BY 1, 2
                    """;
            try (SqlCompiler compiler = engine.getSqlCompiler()) {
                for (int iter = 0; iter < 5; iter++) {
                    CompiledQuery cq1 = compiler.compile(nestedSql, sqlExecutionContext);
                    try (RecordCursorFactory f = cq1.getRecordCursorFactory();
                         RecordCursor c = f.getCursor(sqlExecutionContext)) {
                        int rows = 0;
                        while (c.hasNext()) {
                            rows++;
                        }
                        Assert.assertEquals(4, rows);
                    }

                    try {
                        compiler.compile("SELECT FROM WHERE", sqlExecutionContext);
                        Assert.fail("Expected SqlException");
                    } catch (SqlException ignored) {
                        // expected
                    }

                    CompiledQuery cq2 = compiler.compile(plainFullJoin, sqlExecutionContext);
                    try (RecordCursorFactory f = cq2.getRecordCursorFactory()) {
                        Assert.assertEquals(2, f.getMetadata().getColumnCount());
                        try (RecordCursor c = f.getCursor(sqlExecutionContext)) {
                            int rows = 0;
                            while (c.hasNext()) {
                                rows++;
                            }
                            Assert.assertEquals(4, rows);
                        }
                    }
                }
            }
        });
    }

    @Test
    public void testFlaw9UnaliasedSubqueriesVanillaMasterAndDottedColumns() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE o (ab INT, id INT)");
            execute("INSERT INTO o VALUES (1, 10), (2, 20)");
            execute("CREATE TABLE t0 (k INT, v INT)");
            execute("INSERT INTO t0 VALUES (1, 100), (2, 200)");
            execute("CREATE TABLE t1 (ab INT, k INT, v INT)");
            execute("INSERT INTO t1 VALUES (1, 1, 1000), (1, 3, 3000)");
            execute("CREATE TABLE t2 (ab INT, k INT, v INT)");
            execute("INSERT INTO t2 VALUES (1, 1, 10000), (2, 2, 20000)");

            // Unaliased FULL JOIN subqueries (jm.getName() == null) + dotted subquery column alias "a.b"
            final String unaliasedDotted = """
                    SELECT o."a.b", l.v1, l.v2
                    FROM (SELECT ab AS "a.b", id FROM o) o
                    CROSS JOIN LATERAL (
                        SELECT v1, v2
                        FROM (SELECT k AS k1, v AS v1 FROM t1 WHERE ab = o."a.b")
                        FULL JOIN (SELECT k AS k2, v AS v2 FROM t2 WHERE ab = o."a.b") ON k1 = k2
                    ) l
                    ORDER BY o."a.b", l.v1, l.v2
                    """;
            try (RecordCursorFactory factory = select(unaliasedDotted)) {
                final RecordMetadata meta = factory.getMetadata();
                for (int i = 0, n = meta.getColumnCount(); i < n; i++) {
                    Assert.assertFalse("Unexpected null. prefix in metadata: " + meta.getColumnName(i),
                            Chars.startsWith(meta.getColumnName(i), "null."));
                }
            }
            assertQuery(unaliasedDotted)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            a.b\tv1\tv2
                            1\t1000\t10000
                            1\t3000\tnull
                            2\tnull\t20000
                            """);

            // i > 1 FULL JOIN (not vanillaMaster): t0 JOIN t1 ON ... FULL JOIN t2 ON ...
            assertQuery("""
                    SELECT o.id, l.v0, l.v1, l.v2
                    FROM o
                    CROSS JOIN LATERAL (
                        SELECT t0.v AS v0, s1.v AS v1, s2.v AS v2
                        FROM t0
                        JOIN (SELECT k, v FROM t1 WHERE ab = o.ab) s1 ON t0.k = s1.k
                        FULL JOIN (SELECT k, v FROM t2 WHERE ab = o.ab) s2 ON t0.k = s2.k
                    ) l
                    ORDER BY o.id, l.v0, l.v1, l.v2
                    """)
                    .noLeakCheck()
                    .withPlanContaining("Hash Full Outer Join", "Hash Join")
                    .withPlanNotContaining("Nested Loop Full Join")
                    .expectSize()
                    .returns("""
                            id\tv0\tv1\tv2
                            10\t100\t1000\t10000
                            20\tnull\tnull\t20000
                            """);
        });
    }

    @Test
    public void testFlaw10And11SymbolTablesSwappedEmptyAndParquetMatView() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE o (id INT, sym SYMBOL)");
            execute("INSERT INTO o VALUES (1, 'AAPL'), (2, 'MSFT'), (3, 'GOOG')");
            execute("CREATE TABLE a (sym SYMBOL, k INT, av INT)");
            execute("INSERT INTO a VALUES ('AAPL', 1, 10), ('AAPL', 2, 20), ('MSFT', 1, 30)");
            execute("CREATE TABLE b (sym SYMBOL, k INT, bv INT)");
            execute("INSERT INTO b VALUES ('AAPL', 1, 100), ('GOOG', 3, 300)");
            execute("CREATE TABLE lookup (sym SYMBOL, label STRING)");
            execute("INSERT INTO lookup VALUES ('AAPL', 'Apple'), ('MSFT', 'Microsoft'), ('GOOG', 'Google')");

            // Static SYMBOL outer-ref key feeding a downstream SYMBOL = SYMBOL hash join
            // (exercises getSymbolTable() and newSymbolTable() through CoalescedTagFullOuterJoinRecord).
            assertQuery("""
                    SELECT o.id, l.label, l.av, l.bv
                    FROM o
                    CROSS JOIN LATERAL (
                        SELECT lk.label, a.av, b.bv
                        FROM (SELECT k, av FROM a WHERE sym = o.sym) a
                        FULL JOIN (SELECT k, bv FROM b WHERE sym = o.sym) b ON a.k = b.k
                        JOIN lookup lk ON lk.sym = o.sym
                    ) l
                    ORDER BY o.id, l.av, l.bv
                    """)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            id\tlabel\tav\tbv
                            1\tApple\t10\t100
                            1\tApple\t20\tnull
                            2\tMicrosoft\t30\tnull
                            3\tGoogle\tnull\t300
                            """);

            // Dynamic SYMBOL outer-ref key (concat(sym, '_X')::SYMBOL)
            execute("CREATE TABLE a_dyn (sym SYMBOL, k INT, av INT)");
            execute("INSERT INTO a_dyn VALUES ('AAPL_X', 1, 10)");
            execute("CREATE TABLE b_dyn (sym SYMBOL, k INT, bv INT)");
            execute("INSERT INTO b_dyn VALUES ('AAPL_X', 1, 100), ('GOOG_X', 2, 200)");
            assertQuery("""
                    SELECT o.id, l.ds, l.av, l.bv
                    FROM (SELECT id, concat(sym, '_X')::SYMBOL AS ds FROM o) o
                    CROSS JOIN LATERAL (
                        SELECT o.ds, a.av, b.bv
                        FROM (SELECT k, av FROM a_dyn WHERE sym = o.ds) a
                        FULL JOIN (SELECT k, bv FROM b_dyn WHERE sym = o.ds) b ON a.k = b.k
                    ) l
                    ORDER BY o.id, l.av, l.bv
                    """)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            id\tds\tav\tbv
                            1\tAAPL_X\t10\t100
                            3\tGOOG_X\tnull\t200
                            """);

            // Empty master (WHERE false) and empty slave (WHERE false) with SYMBOL outer-ref key:
            // AbstractJoinCursor must fall back cleanly to EmptySymbolMapReader.INSTANCE without NPE.
            assertQuery("""
                    SELECT o.id, l.sym, l.av, l.bv
                    FROM o
                    CROSS JOIN LATERAL (
                        SELECT o.sym, a.av, b.bv
                        FROM (SELECT k, av FROM a WHERE sym = o.sym AND false) a
                        FULL JOIN (SELECT k, bv FROM b WHERE sym = o.sym) b ON a.k = b.k
                    ) l
                    ORDER BY o.id, l.bv
                    """)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            id\tsym\tav\tbv
                            1\tAAPL\tnull\t100
                            3\tGOOG\tnull\t300
                            """);

            assertQuery("""
                    SELECT o.id, l.sym, l.av, l.bv
                    FROM o
                    CROSS JOIN LATERAL (
                        SELECT o.sym, a.av, b.bv
                        FROM (SELECT k, av FROM a WHERE sym = o.sym) a
                        FULL JOIN (SELECT k, bv FROM b WHERE sym = o.sym AND false) b ON a.k = b.k
                    ) l
                    ORDER BY o.id, l.av
                    """)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            id\tsym\tav\tbv
                            1\tAAPL\t10\tnull
                            1\tAAPL\t20\tnull
                            2\tMSFT\t30\tnull
                            """);

            // Flaw #11: read_parquet() inside LATERAL FULL JOIN propagates usesExternalDataSource()
            // and is rejected by CREATE MATERIALIZED VIEW's external-source sub-query guard.
            inputRoot = root;
            setProperty(PropertyKey.DEV_MODE_ENABLED, "true");
            execute("CREATE TABLE base_mv (k INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("CREATE TABLE ext_src AS (SELECT 1::INT AS k, 10::INT AS v)");
            encodeTable("ext_src", "lat_full_ext.parquet");
            final String extLateralQuery = """
                    SELECT count()
                    FROM o
                    CROSS JOIN LATERAL (
                        SELECT p.v
                        FROM (SELECT k, v FROM read_parquet('lat_full_ext.parquet') WHERE k = o.id) p
                        FULL JOIN (SELECT k, av FROM a WHERE k = o.id) q ON p.k = q.k
                    ) l
                    """;
            try (RecordCursorFactory factory = select(extLateralQuery)) {
                Assert.assertTrue(factory.usesExternalDataSource());
            }
            assertException(
                    "CREATE MATERIALIZED VIEW mv_lat_full AS SELECT ts, count() AS c FROM base_mv WHERE k > ("
                            + extLateralQuery + ") SAMPLE BY 1h",
                    88,
                    "non-deterministic function cannot be used in materialized view"
            );
        });
    }

    @Test
    public void testFlaw12CrossFullJoinFullFatDowngradeAndConstFalse() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE o (id INT, arr DOUBLE[])");
            execute("INSERT INTO o VALUES (1, ARRAY[1.0, 2.0]), (2, ARRAY[3.0, 4.0]), (3, ARRAY[5.0, 6.0])");
            execute("CREATE TABLE a (id INT, arr DOUBLE[], k INT, av INT)");
            execute("INSERT INTO a VALUES (1, ARRAY[1.0, 2.0], 1, 10), (1, ARRAY[1.0, 2.0], 2, 20), (2, ARRAY[3.0, 4.0], 5, 50)");
            execute("CREATE TABLE b (id INT, arr DOUBLE[], k INT, bv INT)");
            execute("INSERT INTO b VALUES (1, ARRAY[1.0, 2.0], 1, 100), (1, ARRAY[1.0, 2.0], 3, 300), (3, ARRAY[5.0, 6.0], 4, 400)");

            // 1. DOUBLE[] outer-ref key hashes cleanly via Hash Full Outer Join Light (and fullFatJoins)
            final String arrFullSql = """
                    SELECT o.id, l.av, l.bv
                    FROM o
                    CROSS JOIN LATERAL (
                        SELECT a.av, b.bv
                        FROM (SELECT k, av FROM a WHERE arr = o.arr) a
                        FULL JOIN (SELECT k, bv FROM b WHERE arr = o.arr) b ON a.k = b.k
                    ) l
                    ORDER BY o.id, l.av, l.bv
                    """;
            assertQuery(arrFullSql)
                    .noLeakCheck()
                    .expectSize()
                    .withPlanContaining("Hash Full Outer Join")
                    .returns("""
                            id\tav\tbv
                            1\tnull\t300
                            1\t10\t100
                            1\t20\tnull
                            2\t50\tnull
                            3\tnull\t400
                            """);

            // 2. Non-equi ON predicate (a.k < b.k) downgraded to LEFT JOIN via WHERE a.av IS NOT NULL:
            // tag alignment still provides an equi-join key, keeping Hash Outer Join with filter a.k < b.k.
            final String nonEquiDowngradedSql = """
                    SELECT o.id, l.av, l.bv
                    FROM o
                    CROSS JOIN LATERAL (
                        SELECT a.av, b.bv
                        FROM (SELECT k, av FROM a WHERE arr = o.arr) a
                        FULL JOIN (SELECT k, bv FROM b WHERE arr = o.arr) b ON a.k < b.k
                        WHERE a.av IS NOT NULL
                    ) l
                    ORDER BY o.id, l.av, l.bv
                    """;
            assertQuery(nonEquiDowngradedSql)
                    .noLeakCheck()
                    .expectSize()
                    .withPlanContaining("Hash Left Outer Join")
                    .returns("""
                            id\tav\tbv
                            1\t10\t300
                            1\t20\t300
                            2\t50\tnull
                            """);

            // 3. HashOuterJoin* with fullFatJoins = true (non-light) AND filtered hash FULL JOIN
            final String hashFullEqui = """
                    SELECT o.id, l.av, l.bv
                    FROM o
                    CROSS JOIN LATERAL (
                        SELECT a.av, b.bv
                        FROM (SELECT k, av FROM a WHERE id = o.id) a
                        FULL JOIN (SELECT k, bv FROM b WHERE id = o.id) b ON a.k = b.k
                    ) l
                    ORDER BY o.id, l.av, l.bv
                    """;
            final String hashFullExpected = """
                    id\tav\tbv
                    1\tnull\t300
                    1\t10\t100
                    1\t20\tnull
                    2\t50\tnull
                    3\tnull\t400
                    """;
            assertQuery(hashFullEqui)
                    .noLeakCheck()
                    .fullFatJoins()
                    .withPlanContaining("Hash Full Outer Join")
                    .expectSize()
                    .returns(hashFullExpected);

            final String hashFullFiltered = """
                    SELECT o.id, l.av, l.bv
                    FROM o
                    CROSS JOIN LATERAL (
                        SELECT a.av, b.bv
                        FROM (SELECT k, av FROM a WHERE id = o.id) a
                        FULL JOIN (SELECT k, bv FROM b WHERE id = o.id) b ON a.k = b.k AND a.av * 10 = b.bv
                    ) l
                    ORDER BY o.id, l.av, l.bv
                    """;
            assertQuery(hashFullFiltered)
                    .noLeakCheck()
                    .withPlanContaining("Hash Full Outer Join")
                    .expectSize()
                    .returns(hashFullExpected);
            assertQuery(hashFullFiltered)
                    .noLeakCheck()
                    .fullFatJoins()
                    .withPlanContaining("Hash Full Outer Join")
                    .expectSize()
                    .returns(hashFullExpected);

            // 4. Downgraded Hash FULL JOIN -> LEFT JOIN (`downgradedThisJoin = true`, CoalescedTagOuterJoinRecord)
            final String downgradedLeft = """
                    SELECT o.id, l.av, l.bv
                    FROM o
                    CROSS JOIN LATERAL (
                        SELECT a.av, b.bv
                        FROM (SELECT k, av FROM a WHERE id = o.id) a
                        FULL JOIN (SELECT k, bv FROM b WHERE id = o.id) b ON a.k = b.k
                        WHERE a.av > 0
                    ) l
                    ORDER BY o.id, l.av, l.bv
                    """;
            final String downgradedExpected = """
                    id\tav\tbv
                    1\t10\t100
                    1\t20\tnull
                    2\t50\tnull
                    """;
            assertQuery(downgradedLeft)
                    .noLeakCheck()
                    .expectSize()
                    .returns(downgradedExpected);
            assertQuery(downgradedLeft)
                    .noLeakCheck()
                    .fullFatJoins()
                    .expectSize()
                    .returns(downgradedExpected);

            // 5. Const-false ON on FULL JOIN: every master row NULL-extends right, every slave row
            // NULL-extends left, and coalesced tag preserves both sides' outer keys cleanly.
            assertQuery("""
                    SELECT o.id, l.av, l.bv
                    FROM o
                    CROSS JOIN LATERAL (
                        SELECT a.av, b.bv
                        FROM (SELECT k, av FROM a WHERE id = o.id) a
                        FULL JOIN (SELECT k, bv FROM b WHERE id = o.id) b ON a.k = b.k AND false
                    ) l
                    ORDER BY o.id, l.av, l.bv
                    """)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            id\tav\tbv
                            1\tnull\t100
                            1\tnull\t300
                            1\t10\tnull
                            1\t20\tnull
                            2\t50\tnull
                            3\tnull\t400
                            """);
        });
    }

    @Test
    public void testSqlContextsAndExecutionModes() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE o (id INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("""
                    INSERT INTO o VALUES
                    (1, '2024-01-01T00:00:00.000000Z'),
                    (2, '2024-01-02T00:00:00.000000Z'),
                    (3, '2024-01-03T00:00:00.000000Z')
                    """);
            execute("CREATE TABLE a (oid INT, k INT, av INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("""
                    INSERT INTO a VALUES
                    (1, 10, 100, '2024-01-01T00:00:00.000000Z'),
                    (1, 20, 200, '2024-01-01T01:00:00.000000Z'),
                    (2, 10, 300, '2024-01-02T00:00:00.000000Z')
                    """);
            execute("CREATE TABLE b (oid INT, k INT, bv INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("""
                    INSERT INTO b VALUES
                    (1, 10, 1000, '2024-01-01T00:00:00.000000Z'),
                    (3, 30, 3000, '2024-01-03T00:00:00.000000Z')
                    """);

            // 1. CTE + GROUP BY + ORDER BY + LIMIT / negative LIMIT
            assertQuery("""
                    WITH o_cte AS (SELECT id FROM o)
                    SELECT o_cte.id, count() AS cnt, sum(coalesce(l.av, 0)) AS sum_av, sum(coalesce(l.bv, 0)) AS sum_bv
                    FROM o_cte
                    CROSS JOIN LATERAL (
                        SELECT a.av, b.bv
                        FROM (SELECT k, av FROM a WHERE oid = o_cte.id) a
                        FULL JOIN (SELECT k, bv FROM b WHERE oid = o_cte.id) b ON a.k = b.k
                    ) l
                    GROUP BY o_cte.id
                    ORDER BY o_cte.id
                    LIMIT -2
                    """)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            id\tcnt\tsum_av\tsum_bv
                            2\t1\t300\t0
                            3\t1\t0\t3000
                            """);

            // 2. UNION ALL / EXCEPT / INTERSECT
            assertQuery("""
                    SELECT o.id, l.av
                    FROM o
                    CROSS JOIN LATERAL (
                        SELECT a.av
                        FROM (SELECT k, av FROM a WHERE oid = o.id) a
                        FULL JOIN (SELECT k, bv FROM b WHERE oid = o.id) b ON a.k = b.k
                    ) l
                    INTERSECT
                    SELECT 1 AS id, 100 AS av
                    """)
                    .noLeakCheck()
                    .noRandomAccess()
                    .returns("""
                            id\tav
                            1\t100
                            """);

            // 3. JIT ON vs JIT OFF
            final String jitQuery = """
                    SELECT o.id, l.av, l.bv
                    FROM o
                    CROSS JOIN LATERAL (
                        SELECT a.av, b.bv
                        FROM (SELECT k, av FROM a WHERE oid = o.id) a
                        FULL JOIN (SELECT k, bv FROM b WHERE oid = o.id) b ON a.k = b.k
                    ) l
                    ORDER BY o.id, l.av, l.bv
                    """;
            final String jitExpected = """
                    id\tav\tbv
                    1\t100\t1000
                    1\t200\tnull
                    2\t300\tnull
                    3\tnull\t3000
                    """;
            final int prevJit = sqlExecutionContext.getJitMode();
            try {
                sqlExecutionContext.setJitMode(SqlJitMode.JIT_MODE_ENABLED);
                assertQuery(jitQuery).noLeakCheck().expectSize().returns(jitExpected);
                sqlExecutionContext.setJitMode(SqlJitMode.JIT_MODE_DISABLED);
                assertQuery(jitQuery).noLeakCheck().expectSize().returns(jitExpected);
            } finally {
                sqlExecutionContext.setJitMode(prevJit);
            }

            // 4. Cursor reuse (toTop() + second getCursor() after INSERT new partition data)
            try (RecordCursorFactory factory = select(jitQuery)) {
                try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                    assertCursor(jitExpected, cursor, factory.getMetadata(), true);
                    cursor.toTop();
                    assertCursor(jitExpected, cursor, factory.getMetadata(), true);
                }
                execute("INSERT INTO o VALUES (4, '2024-01-04T00:00:00.000000Z')");
                execute("INSERT INTO b VALUES (4, 40, 4000, '2024-01-04T00:00:00.000000Z')");
                try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                    assertCursor("""
                            id\tav\tbv
                            1\t100\t1000
                            1\t200\tnull
                            2\t300\tnull
                            3\tnull\t3000
                            4\tnull\t4000
                            """, cursor, factory.getMetadata(), true);
                }
            }

            // 5. ALTER TABLE ADD COLUMN after data exists (top-up NULL column as outer key)
            execute("ALTER TABLE o ADD COLUMN added_k INT");
            execute("INSERT INTO o VALUES (5, '2024-01-05T00:00:00.000000Z', 55)");
            execute("INSERT INTO b VALUES (55, 50, 5000, '2024-01-05T00:00:00.000000Z')");
            assertQuery("""
                    SELECT o.id, l.av, l.bv
                    FROM o
                    CROSS JOIN LATERAL (
                        SELECT a.av, b.bv
                        FROM (SELECT k, av FROM a WHERE oid = o.added_k) a
                        FULL JOIN (SELECT k, bv FROM b WHERE oid = o.added_k) b ON a.k = b.k
                    ) l
                    ORDER BY o.id, l.av, l.bv
                    """)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            id\tav\tbv
                            5\tnull\t5000
                            """);

            // 6. Empty outer table & all-NULL outer column
            execute("CREATE TABLE o_empty (id INT)");
            assertQuery("""
                    SELECT o.id, l.av, l.bv
                    FROM o_empty o
                    CROSS JOIN LATERAL (
                        SELECT a.av, b.bv
                        FROM (SELECT k, av FROM a WHERE oid = o.id) a
                        FULL JOIN (SELECT k, bv FROM b WHERE oid = o.id) b ON a.k = b.k
                    ) l
                    """)
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .returns("id\tav\tbv\n");

            execute("CREATE TABLE o_all_null (id INT)");
            execute("INSERT INTO o_all_null VALUES (null), (null)");
            assertQuery("""
                    SELECT o.id, l.av, l.bv
                    FROM o_all_null o
                    CROSS JOIN LATERAL (
                        SELECT a.av, b.bv
                        FROM (SELECT k, av FROM a WHERE oid = o.id) a
                        FULL JOIN (SELECT k, bv FROM b WHERE oid = o.id) b ON a.k = b.k
                    ) l
                    """)
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .returns("id\tav\tbv\n");
        });
    }

    @Test
    public void testLevel3NestedLateralCopyWrapperSelectStarFullAndRightJoin() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE o1 (id1 INT)");
            execute("INSERT INTO o1 VALUES (1), (2)");
            execute("CREATE TABLE o2 (id2 INT)");
            execute("INSERT INTO o2 VALUES (10), (20)");
            execute("CREATE TABLE t1 (id1 INT, id2 INT, k INT, v INT)");
            execute("INSERT INTO t1 VALUES (1, 10, 100, 1)");
            execute("CREATE TABLE t2 (id2 INT, k INT, v INT)");
            execute("INSERT INTO t2 VALUES (10, 100, 2), (20, 200, 3)");
            execute("CREATE TABLE t3 (id2 INT, k INT, v INT)");
            execute("INSERT INTO t3 VALUES (10, 100, 4), (20, 300, 5)");

            // Variant A: inner FULL JOIN slave is SELECT * correlated at depth 2, wrapped by depth-1 copy wrapper
            assertQuery("""
                    SELECT o1.id1, lat1.id2, lat1.a_v, lat1.b_v
                    FROM o1
                    CROSS JOIN LATERAL (
                        SELECT o2.id2, lat2.a_v, lat2.b_v
                        FROM o2
                        CROSS JOIN LATERAL (
                            SELECT a.v AS a_v, b.v AS b_v
                            FROM (SELECT k, v FROM t1 WHERE id1 = o1.id1 AND id2 = o2.id2) a
                            FULL JOIN (SELECT * FROM t2 WHERE id2 = o2.id2) b ON a.k = b.k
                        ) lat2
                    ) lat1
                    ORDER BY o1.id1, lat1.id2, lat1.a_v, lat1.b_v
                    """)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            id1\tid2\ta_v\tb_v
                            1\t10\t1\t2
                            1\t20\tnull\t3
                            2\t10\tnull\t2
                            2\t20\tnull\t3
                            """);

            // Variant A2: ON clause correlated at both depths with SELECT * slave
            assertQuery("""
                    SELECT o1.id1, lat1.id2, lat1.a_v, lat1.b_v
                    FROM o1
                    CROSS JOIN LATERAL (
                        SELECT o2.id2, lat2.a_v, lat2.b_v
                        FROM o2
                        CROSS JOIN LATERAL (
                            SELECT a.v AS a_v, b.v AS b_v
                            FROM t1 a
                            FULL JOIN (SELECT * FROM t2 WHERE id2 = o2.id2) b
                                ON a.k = b.k AND a.id1 = o1.id1 AND a.id2 = o2.id2
                        ) lat2
                    ) lat1
                    ORDER BY o1.id1, lat1.id2, lat1.a_v, lat1.b_v
                    """)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            id1\tid2\ta_v\tb_v
                            1\t10\t1\t2
                            1\t20\tnull\t3
                            1\t20\t1\tnull
                            2\t10\tnull\t2
                            2\t10\t1\tnull
                            2\t20\tnull\t3
                            2\t20\t1\tnull
                            """);

            // Variant B: inner RIGHT JOIN (SELECT * ...) feeding downstream FULL JOIN, wrapped by depth-1 copy wrapper
            assertQuery("""
                    SELECT o1.id1, lat1.id2, lat1.a_v, lat1.b_v, lat1.c_v
                    FROM o1
                    CROSS JOIN LATERAL (
                        SELECT o2.id2, lat2.a_v, lat2.b_v, lat2.c_v
                        FROM o2
                        CROSS JOIN LATERAL (
                            SELECT a.v AS a_v, b.v AS b_v, c.v AS c_v
                            FROM (SELECT k, v FROM t1 WHERE id1 = o1.id1) a
                            RIGHT JOIN (SELECT * FROM t2 WHERE id2 = o2.id2) b ON a.k = b.k
                            FULL JOIN (SELECT k, v FROM t3 WHERE id2 = o2.id2) c ON b.k = c.k
                        ) lat2
                    ) lat1
                    ORDER BY o1.id1, lat1.id2, lat1.a_v, lat1.b_v, lat1.c_v
                    """)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            id1\tid2\ta_v\tb_v\tc_v
                            1\t10\t1\t2\t4
                            1\t20\tnull\tnull\t5
                            1\t20\tnull\t3\tnull
                            2\t10\tnull\t2\t4
                            2\t20\tnull\tnull\t5
                            2\t20\tnull\t3\tnull
                            """);
        });
    }

    @Test
    public void testLevel3ResolveColumnTypeShadowingWildcardsAndUnnest() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE o_s (id INT, x INT)");
            execute("INSERT INTO o_s VALUES (1, 10), (2, 20)");
            execute("CREATE TABLE a_s (id INT, k DOUBLE, v INT)");
            execute("INSERT INTO a_s VALUES (10, 1.0, 100)");
            execute("CREATE TABLE b_s (id INT, k INT, v INT)");
            execute("INSERT INTO b_s VALUES (10, 1, 200), (20, 2, 300)");

            // Sibling SELECT alias reference (z::DOUBLE is a sibling alias not on o_s; y reads z)
            // and shadowed alias name (`id::DOUBLE AS x, x AS y` where o_s also has INT column x).
            assertQuery("""
                    SELECT o.id, l.av, l.bv
                    FROM (SELECT id, id::DOUBLE AS z, z AS y FROM o_s) o
                    CROSS JOIN LATERAL (
                        SELECT a.v AS av, b.v AS bv
                        FROM a_s a
                        FULL JOIN (SELECT id, v FROM b_s WHERE k::DOUBLE = o.y) b
                            ON a.id = b.id AND a.k = o.y
                    ) l
                    ORDER BY o.id, l.av, l.bv
                    """)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            id\tav\tbv
                            1\t100\t200
                            2\tnull\t300
                            2\t100\tnull
                            """);

            assertQuery("""
                    SELECT o.id, l.av, l.bv
                    FROM (SELECT id, id::DOUBLE AS x, x AS y FROM o_s) o
                    CROSS JOIN LATERAL (
                        SELECT a.v AS av, b.v AS bv
                        FROM a_s a
                        FULL JOIN (SELECT id, v FROM b_s WHERE k * 10 = o.y) b
                            ON a.id = b.id AND a.k * 10 = o.y
                    ) l
                    ORDER BY o.id, l.av, l.bv
                    """)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            id\tav\tbv
                            1\t100\t200
                            2\tnull\t300
                            2\t100\tnull
                            """);

            // Explicit alias AFTER bare `*` (SELECT *, k_str AS k FROM ...) where `*` claims SYMBOL `k`
            execute("CREATE TABLE o_str (k STRING)");
            execute("INSERT INTO o_str VALUES ('x'), ('y')");
            execute("CREATE TABLE a_w (id INT, k SYMBOL, k_str STRING)");
            execute("INSERT INTO a_w VALUES (10, 'x', 'x'), (11, 'y', 'y')");
            execute("CREATE TABLE b_w (id INT, k STRING)");
            execute("INSERT INTO b_w VALUES (10, 'x'), (12, 'y')");
            assertQuery("""
                    SELECT o.k, l.id1, l.id2
                    FROM o_str o
                    CROSS JOIN LATERAL (
                        SELECT t1.id AS id1, t2.id AS id2
                        FROM (SELECT * FROM (SELECT *, k_str AS k FROM a_w) s WHERE s.k = o.k) t1
                        FULL JOIN (SELECT id FROM b_w WHERE b_w.k = o.k) t2 ON t1.id = t2.id
                    ) l
                    ORDER BY o.k, l.id1, l.id2
                    """)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            k\tid1\tid2
                            x\t10\t10
                            y\tnull\t12
                            y\t11\tnull
                            """);

            // Qualified wildcard with JOIN_UNNEST claiming column name before table wildcard:
            // SELECT u.*, a_u.* FROM a_u CROSS JOIN UNNEST(a_u.payload COLUMNS(k VARCHAR)) u
            // u.k is VARCHAR (from JSON UNNEST) while a_u.k, b_w.k, and o_str.k are STRING:
            // resolveColumnTypeInLayer must NOT skip u.* and mistakenly see a_u.k (STRING == o_str.k).
            execute("CREATE TABLE a_u (id INT, k STRING, payload VARCHAR)");
            execute("INSERT INTO a_u VALUES (10, 'z', '[{\"k\":\"x\"},{\"k\":\"y\"}]')");
            assertQuery("""
                    SELECT o.k, l.id1, l.id2
                    FROM o_str o
                    CROSS JOIN LATERAL (
                        SELECT t1.id AS id1, t2.id AS id2
                        FROM (
                            SELECT *
                            FROM (SELECT u.*, a_u.* FROM a_u CROSS JOIN UNNEST(a_u.payload COLUMNS(k VARCHAR)) u) s
                            WHERE s.k = o.k
                        ) t1
                        FULL JOIN (SELECT id FROM b_w WHERE b_w.k = o.k) t2 ON t1.id = t2.id
                    ) l
                    ORDER BY o.k, l.id1, l.id2
                    """)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            k\tid1\tid2
                            x\t10\t10
                            y\tnull\t12
                            y\t10\tnull
                            """);

            // Nested duplicate qualified wildcards (must compile linearly, never exponentially)
            execute("CREATE TABLE o_dup (k INT)");
            execute("INSERT INTO o_dup VALUES (1)");
            execute("CREATE TABLE a_dup (id INT, k INT)");
            execute("INSERT INTO a_dup VALUES (10, 1)");
            assertQuery("""
                    SELECT o.k, l.id1, l.id2
                    FROM (
                        SELECT a.*, a.*, a.*, a.* FROM (
                            SELECT a.*, a.*, a.*, a.* FROM (
                                SELECT a.*, a.*, a.*, a.* FROM (
                                    SELECT a.*, a.*, a.*, a.* FROM o_dup a
                                ) a
                            ) a
                        ) a
                    ) o
                    CROSS JOIN LATERAL (
                        SELECT t1.id AS id1, t2.id AS id2
                        FROM (SELECT id FROM a_dup WHERE k = o.k) t1
                        FULL JOIN (SELECT id FROM a_dup WHERE k = o.k) t2 ON t1.id = t2.id
                    ) l
                    """)
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .returns("""
                            k\tid1\tid2
                            1\t10\t10
                            """);
        });
    }

    @Test
    public void testLevel3SymbolUnionAndDynamicDictUnification() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE o (id INT, s SYMBOL)");
            execute("INSERT INTO o VALUES (1, 'alpha'), (2, 'beta'), (3, 'gamma')");
            execute("CREATE TABLE t1 (id INT)");
            execute("INSERT INTO t1 VALUES (10)");
            execute("CREATE TABLE t2 (id INT, s SYMBOL)");
            execute("INSERT INTO t2 VALUES (20, 'beta'), (30, 'gamma')");
            execute("CREATE TABLE t3 (id INT, s SYMBOL)");
            execute("INSERT INTO t3 VALUES (40, 'gamma')");

            // 1A: a FULL JOIN (UNION ALL) u with SELECT o.s AS s_inner
            // o's SymbolMapReader: 0='alpha', 1='beta', 2='gamma'; u's UnionSymbolCast dict: 0='beta', 1='gamma'.
            // Coalesced tag must unify both dictionaries so slave-only rows report 'beta'/'gamma', NOT 'alpha'.
            assertQuery("""
                    SELECT o.id, o.s, l.s_inner, l.a_id, l.u_id
                    FROM o
                    CROSS JOIN LATERAL (
                        SELECT o.s AS s_inner, a.id AS a_id, u.id AS u_id
                        FROM t1 a
                        FULL JOIN (
                            SELECT t2.id FROM t2 WHERE t2.s = o.s
                            UNION ALL
                            SELECT t3.id FROM t3 WHERE t3.s = o.s
                        ) u ON a.id = u.id
                    ) l
                    ORDER BY o.id, l.a_id, l.u_id
                    """)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            id\ts\ts_inner\ta_id\tu_id
                            1\talpha\talpha\t10\tnull
                            2\tbeta\tbeta\tnull\t20
                            2\tbeta\tbeta\t10\tnull
                            3\tgamma\tgamma\tnull\t30
                            3\tgamma\tgamma\tnull\t40
                            3\tgamma\tgamma\t10\tnull
                            """);

            // 1B: (UNION ALL) u FULL JOIN a + ORDER BY inside lateral (both non-empty and empty u)
            assertQuery("""
                    SELECT o.id, o.s, l.u_id, l.a_id
                    FROM o
                    CROSS JOIN LATERAL (
                        SELECT u.id AS u_id, a.id AS a_id
                        FROM (
                            SELECT t2.id FROM t2 WHERE t2.s = o.s
                            UNION ALL
                            SELECT t3.id FROM t3 WHERE t3.s = o.s
                        ) u
                        FULL JOIN t1 a ON u.id = a.id
                        ORDER BY a.id, u.id
                    ) l
                    ORDER BY o.id, l.u_id, l.a_id
                    """)
                    .noLeakCheck()
                    .returns("""
                            id\ts\tu_id\ta_id
                            1\talpha\tnull\t10
                            2\tbeta\tnull\t10
                            2\tbeta\t20\tnull
                            3\tgamma\tnull\t10
                            3\tgamma\t30\tnull
                            3\tgamma\t40\tnull
                            """);

            // Empty UNION ALL master -> u's CastToSymbolDictionary is empty, must NOT drop all rows from a!
            execute("CREATE TABLE t_empty (id INT, s SYMBOL)");
            assertQuery("""
                    SELECT o.id, o.s, l.u_id, l.a_id
                    FROM o
                    CROSS JOIN LATERAL (
                        SELECT u.id AS u_id, a.id AS a_id
                        FROM (
                            SELECT id FROM t_empty WHERE s = o.s
                            UNION ALL
                            SELECT id FROM t_empty WHERE s = o.s
                        ) u
                        FULL JOIN t1 a ON u.id = a.id
                        ORDER BY a.id
                    ) l
                    ORDER BY o.id, l.a_id
                    """)
                    .noLeakCheck()
                    .returns("""
                            id\ts\tu_id\ta_id
                            1\talpha\tnull\t10
                            2\tbeta\tnull\t10
                            3\tgamma\tnull\t10
                            """);

            // 1C: (UNION ALL) u FULL JOIN a + LIMIT 1 (WindowRecordCursorFactory partitionBySink must NOT collide keys!)
            assertQuery("""
                    SELECT o.id, o.s, l.u_id, l.a_id
                    FROM o
                    CROSS JOIN LATERAL (
                        SELECT u.id AS u_id, a.id AS a_id
                        FROM (
                            SELECT t2.id FROM t2 WHERE t2.s = o.s
                            UNION ALL
                            SELECT t3.id FROM t3 WHERE t3.s = o.s
                        ) u
                        FULL JOIN t1 a ON u.id = a.id
                        ORDER BY u.id, a.id
                        LIMIT 1
                    ) l
                    ORDER BY o.id
                    """)
                    .noLeakCheck()
                    .returns("""
                            id\ts\tu_id\ta_id
                            1\talpha\tnull\t10
                            2\tbeta\tnull\t10
                            3\tgamma\tnull\t10
                            """);

            // 1D: GROUP BY / count() over FULL JOIN with UNION ALL (MapSymbolColumn must NOT merge 'alpha' & 'beta')
            assertQuery("""
                    SELECT o.s, l.cnt
                    FROM o
                    CROSS JOIN LATERAL (
                        SELECT count() AS cnt
                        FROM (SELECT id FROM t1 WHERE o.s = 'alpha') a
                        FULL JOIN (
                            SELECT t2.id FROM t2 WHERE t2.s = o.s
                            UNION ALL
                            SELECT t3.id FROM t3 WHERE t3.s = o.s
                        ) u ON a.id = u.id
                    ) l
                    ORDER BY o.s
                    """)
                    .noLeakCheck()
                    .returns("""
                            s\tcnt
                            alpha\t1
                            beta\t1
                            gamma\t2
                            """);

            // 1E: Dynamic SYMBOL over GROUP BY ROLLUP (unshared DistinctRecordCursorFactory + empty left table)
            execute("CREATE TABLE raw_o (id INT, k STRING)");
            execute("INSERT INTO raw_o VALUES (1, 'A'), (2, 'B')");
            execute("CREATE TABLE dyn_t1 (s SYMBOL, k INT, v INT)");
            execute("CREATE TABLE dyn_t2 (s SYMBOL, k INT, v INT)");
            execute("INSERT INTO dyn_t2 VALUES ('A', 10, 200), ('B', 20, 300)");
            assertQuery("""
                    SELECT o.id, o.s, lat.tag_s, lat.lv, lat.rv
                    FROM (SELECT id, k::SYMBOL AS s FROM raw_o GROUP BY ROLLUP(id, k)) o
                    CROSS JOIN LATERAL (
                        SELECT o.s AS tag_s, a.v AS lv, b.v AS rv
                        FROM (SELECT k, v FROM dyn_t1 WHERE s = o.s) a
                        FULL JOIN (SELECT k, v FROM dyn_t2 WHERE s = o.s) b ON a.k = b.k
                    ) lat
                    ORDER BY o.id, o.s, lat.rv
                    """)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            id\ts\ttag_s\tlv\trv
                            1\tA\tA\tnull\t200
                            2\tB\tB\tnull\t300
                            """);

            // 1F: Chained FULL JOIN where join 1 is dynamic-SYMBOL (UNION ALL) and join 2 downgrades to LEFT JOIN
            // (exercises CoalescedTagOuterJoinRecord.getInt() delegating to join 1's CastToSymbolDictionary).
            execute("CREATE TABLE t4 (id INT, v INT)");
            execute("INSERT INTO t4 VALUES (10, 1000), (20, 2000)");
            assertQuery("""
                    SELECT o.id, o.s, l.s_inner, l.a_id, l.u_id, l.v4
                    FROM o
                    CROSS JOIN LATERAL (
                        SELECT o.s AS s_inner, a.id AS a_id, u.id AS u_id, c.v AS v4
                        FROM t1 a
                        FULL JOIN (
                            SELECT t2.id FROM t2 WHERE t2.s = o.s
                            UNION ALL
                            SELECT t3.id FROM t3 WHERE t3.s = o.s
                        ) u ON a.id = u.id
                        FULL JOIN t4 c ON coalesce(a.id, u.id) = c.id
                        WHERE coalesce(a.id, u.id) IS NOT NULL
                    ) l
                    ORDER BY o.id, l.a_id, l.u_id
                    """)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            id\ts\ts_inner\ta_id\tu_id\tv4
                            1\talpha\talpha\t10\tnull\t1000
                            2\tbeta\tbeta\tnull\t20\t2000
                            2\tbeta\tbeta\t10\tnull\t1000
                            3\tgamma\tgamma\tnull\t30\tnull
                            3\tgamma\tgamma\tnull\t40\tnull
                            3\tgamma\tgamma\t10\tnull\t1000
                            """);
        });
    }

    @Test
    public void testLevel3VarcharSliceParquetCoalescedTag() throws Exception {
        assertMemoryLeak(() -> {
            inputRoot = root;
            setProperty(PropertyKey.DEV_MODE_ENABLED, "true");
            execute("CREATE TABLE pq_o (id INT, v VARCHAR)");
            execute("INSERT INTO pq_o VALUES (1, 'alpha'), (2, 'beta'), (3, 'gamma')");
            encodeTable("pq_o", "lat_vslice_o.parquet");
            execute("CREATE TABLE t1 (id INT, v VARCHAR)");
            execute("INSERT INTO t1 VALUES (10, 'alpha')");
            execute("CREATE TABLE u (id INT, v VARCHAR, x INT)");
            execute("INSERT INTO u VALUES (10, 'alpha', 5), (20, 'beta', 7)");

            // read_parquet() exposes VARCHAR_SLICE while `SELECT u.id, u.x + 1 AS y` uses
            // SELECT_MODEL_VIRTUAL (exposing VARCHAR). Coalesced tag must accept the VARCHAR/VARCHAR_SLICE pair.
            assertQuery("""
                    SELECT o.v, lat.a_id, lat.y
                    FROM read_parquet('lat_vslice_o.parquet') o
                    CROSS JOIN LATERAL (
                        SELECT a.id AS a_id, b.y
                        FROM (SELECT id FROM t1 WHERE t1.v = o.v) a
                        FULL JOIN (SELECT u.id, u.x + 1 AS y FROM u WHERE u.v = o.v) b ON a.id = b.id
                    ) lat
                    ORDER BY o.v, lat.a_id, lat.y
                    """)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            v\ta_id\ty
                            alpha\t10\t6
                            beta\tnull\t8
                            """);
        });
    }

    @Test
    public void testLevel3WrappedEmptySymbolTableAndBindGate() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE o (id INT, s SYMBOL)");
            execute("INSERT INTO o VALUES (1, 'A'), (2, 'B'), (3, null)");
            execute("CREATE TABLE t1 (s SYMBOL, k INT, v INT)");
            execute("INSERT INTO t1 VALUES ('A', 10, 100)");
            execute("CREATE TABLE t2 (s SYMBOL, k INT, v INT)");
            execute("INSERT INTO t2 VALUES ('A', 10, 200), ('B', 20, 300)");

            // VirtualRecordCursorFactory wrapping EmptyTableRecordCursorFactory (`AND false`):
            // AbstractJoinCursor.getCoalescedTagSymbolTable() must unwrap SymbolColumn -> EmptySymbolMapReader
            // and fall back to slave's live SymbolTable.
            assertQuery("""
                    SELECT o.id, o.s, lat.tag_s, lat.lv, lat.rv
                    FROM o
                    CROSS JOIN LATERAL (
                        SELECT o.s AS tag_s, a.lv, b.rv
                        FROM (SELECT k, v + 1 AS lv FROM t1 WHERE s = o.s AND false) a
                        FULL JOIN (SELECT k, v + 1 AS rv FROM t2 WHERE s = o.s) b ON a.k = b.k
                    ) lat
                    ORDER BY o.id, lat.rv
                    """)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            id\ts\ttag_s\tlv\trv
                            1\tA\tA\tnull\t201
                            2\tB\tB\tnull\t301
                            """);

            assertQuery("""
                    SELECT o.id, o.s, lat.lv, lat.rv
                    FROM o
                    CROSS JOIN LATERAL (
                        SELECT a.lv, b.rv
                        FROM (SELECT k, v + 1 AS lv FROM t1 WHERE s = o.s AND false) a
                        FULL JOIN (SELECT k, v + 1 AS rv FROM t2 WHERE s = o.s) b ON a.k = b.k
                        WHERE o.s = 'A' OR b.rv = 999
                    ) lat
                    ORDER BY o.id, lat.rv
                    """)
                    .noLeakCheck()
                    .returns("""
                            id\ts\tlv\trv
                            1\tA\tnull\t201
                            """);

            // RuntimeConstGateRecordCursorFactory with bind variable $1 switching true -> false
            final String bindGateSql = """
                    SELECT o.id, o.s, lat.tag_s, lat.lv, lat.rv
                    FROM o
                    CROSS JOIN LATERAL (
                        SELECT o.s AS tag_s, a.lv, b.rv
                        FROM (SELECT k, v + 1 AS lv FROM t1 WHERE s = o.s AND $1) a
                        FULL JOIN (SELECT k, v + 1 AS rv FROM t2 WHERE s = o.s) b ON a.k = b.k
                    ) lat
                    ORDER BY o.id, lat.rv
                    """;
            final ObjList<BindVarTuple> gateBinds = new ObjList<>();
            gateBinds.add(BindVarTuple.ok(
                    "$1 = true (master active)",
                    """
                            id\ts\ttag_s\tlv\trv
                            1\tA\tA\t101\t201
                            2\tB\tB\tnull\t301
                            """,
                    bvs -> bvs.setBoolean(0, true)
            ));
            gateBinds.add(BindVarTuple.ok(
                    "$1 = false (master gated to EmptyRecordCursor)",
                    """
                            id\ts\ttag_s\tlv\trv
                            1\tA\tA\tnull\t201
                            2\tB\tB\tnull\t301
                            """,
                    bvs -> bvs.setBoolean(0, false)
            ));
            bindVariableService.clear();
            bindVariableService.setBoolean(0, true);
            assertQuery(bindGateSql)
                    .noLeakCheck()
                    .expectSize()
                    .assertBinds(gateBinds);
        });
    }

    @Test
    public void testLevel3Round2BindLiftedLevelJoinCriteriaMixedLateral() throws Exception {
        assertMemoryLeak(() -> {
            // Regression for Round-2 Bug 2B: an inner lateral join (lat2) in liftBindingJoinModels
            // has BOTH its own qualified lifted ref (`lat2.__qdb_lateral_bind__0 > s.v`) AND an
            // outer-layer unqualified lifted ref (`__qdb_lateral_bind__1 > 0` from `o.k > 0` on
            // sibling `s = SELECT * FROM a WHERE a.k = o.k`).
            execute("CREATE TABLE o_mix (id INT, k INT)");
            execute("INSERT INTO o_mix VALUES (1, -5), (2, 10)");
            execute("CREATE TABLE a_mix (id INT, k INT, v INT)");
            execute("INSERT INTO a_mix VALUES (100, -5, 1), (200, 10, 2)");
            execute("CREATE TABLE b_mix (id INT, v INT)");
            execute("INSERT INTO b_mix VALUES (1, 1), (2, 2), (3, 5)");

            assertQuery("""
                    SELECT o.id, lat1.sid, lat1.bv
                    FROM o_mix o
                    JOIN LATERAL (
                        SELECT s.id AS sid, lat2.v AS bv
                        FROM (SELECT * FROM a_mix WHERE a_mix.k = o.k) s
                        JOIN LATERAL (
                            SELECT b_mix.v FROM b_mix WHERE b_mix.v > s.v
                        ) lat2 ON lat2.v >= s.v AND o.k > 0
                    ) lat1 ON true
                    ORDER BY o.id, lat1.sid, lat1.bv
                    """)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            id\tsid\tbv
                            2\t200\t5
                            """);

            // Non-shared sibling variant so lat2 correlates with m (not s), keeping s unshared:
            // lat2 is in liftBindingJoinModels (`lat2.__qdb_lateral_bind__0 > m.v`) while outer Pass 3
            // on s injects unqualified `__qdb_lateral_bind__1 > 0` directly into lat2.joinCriteria.
            execute("CREATE TABLE m_mix (id INT, v INT)");
            execute("INSERT INTO m_mix VALUES (100, 1), (200, 2)");
            assertQuery("""
                    SELECT o.id, lat1.sid, lat1.bv
                    FROM o_mix o
                    JOIN LATERAL (
                        SELECT s.id AS sid, lat2.v AS bv
                        FROM (SELECT * FROM a_mix WHERE a_mix.k = o.k) s
                        JOIN m_mix m ON s.id = m.id
                        JOIN LATERAL (
                            SELECT b_mix.v FROM b_mix WHERE b_mix.v > m.v
                        ) lat2 ON lat2.v >= m.v AND o.k > 0
                    ) lat1 ON true
                    ORDER BY o.id, lat1.sid, lat1.bv
                    """)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            id\tsid\tbv
                            2\t200\t5
                            """);
        });
    }

    @Test
    public void testLevel3Round2ResolveColumnTypeAutoRenameCollisions() throws Exception {
        assertMemoryLeak(() -> {
            // Regression for Round-2 Bug 2A: QuestDB auto-renames colliding aliases (`k` -> `k1`,
            // `k1` -> `k11`). resolveColumnTypeInLayer() must fail closed across bare `SELECT *`
            // over JOIN, qualified wildcard after an earlier column/wildcard, explicit columns
            // after a wildcard, and duplicate explicit aliases.
            execute("CREATE TABLE t1 (id INT, k INT)");
            execute("INSERT INTO t1 VALUES (1, 100), (2, 200)");
            execute("CREATE TABLE t2 (id INT, k VARCHAR, k1 STRING)");
            execute("INSERT INTO t2 VALUES (1, 'x', 's1'), (2, 'y', 's2')");
            execute("CREATE TABLE r1 (id INT, v STRING)");
            execute("INSERT INTO r1 VALUES (10, 'x'), (11, 'y')");
            execute("CREATE TABLE r2 (id INT, v INT)");
            execute("INSERT INTO r2 VALUES (10, 1), (12, 2)");

            final String expected = """
                    k1\tid1\tid2
                    x\tnull\t12
                    x\t10\t10
                    y\tnull\t10
                    y\tnull\t12
                    y\t11\tnull
                    """;

            final String[] outerProjections = {
                    "SELECT * FROM t1 JOIN t2 ON t1.id = t2.id",
                    "SELECT t1.k, t2.* FROM t1 JOIN t2 ON t1.id = t2.id",
                    "SELECT t1.*, t2.* FROM t1 JOIN t2 ON t1.id = t2.id",
                    "SELECT t1.*, t2.k, t2.k1 FROM t1 JOIN t2 ON t1.id = t2.id",
                    "SELECT t1.k, t2.k, t2.k1 FROM t1 JOIN t2 ON t1.id = t2.id"
            };
            for (String outerProj : outerProjections) {
                assertQuery("""
                        SELECT o.k1, lat.id1, lat.id2
                        FROM (""" + outerProj + """
                        ) o
                        JOIN LATERAL (
                            SELECT a.id AS id1, b.id AS id2
                            FROM (SELECT id, v FROM r1 WHERE r1.v = o.k1) a
                            FULL JOIN r2 b ON a.id = b.id
                        ) lat ON true
                        ORDER BY o.k1, lat.id1, lat.id2
                        """)
                        .noLeakCheck()
                        .expectSize()
                        .returns(expected);
            }

            // Silent SYMBOL corruption guard: both outer and inner subqueries rename SYMBOL over INT
            // (`k` -> `k1`, `v` -> `v1`) with disjoint static symbol vocabularies.
            execute("CREATE TABLE st1 (id INT, k INT)");
            execute("INSERT INTO st1 VALUES (1, 1), (2, 2)");
            execute("CREATE TABLE st2 (id INT, k SYMBOL, k1 INT)");
            execute("INSERT INTO st2 VALUES (1, 'z_only', 1), (2, 'shared', 2)");
            execute("CREATE TABLE sr1a (id INT, v INT)");
            execute("INSERT INTO sr1a VALUES (10, 1), (11, 2)");
            execute("CREATE TABLE sr1b (id INT, v SYMBOL, v1 INT)");
            execute("INSERT INTO sr1b VALUES (10, 'a_only', 1), (11, 'shared', 2)");
            execute("CREATE TABLE sr2 (id INT)");
            execute("INSERT INTO sr2 VALUES (11), (12)");

            assertQuery("""
                    SELECT o.k1, lat.id1, lat.id2, lat.tag_k
                    FROM (SELECT * FROM st1 JOIN st2 ON st1.id = st2.id) o
                    JOIN LATERAL (
                        SELECT a.id AS id1, b.id AS id2, o.k1 AS tag_k
                        FROM (
                            SELECT s.id, s.v1
                            FROM (SELECT * FROM sr1a JOIN sr1b ON sr1a.id = sr1b.id) s
                            WHERE s.v1 = o.k1
                        ) a
                        FULL JOIN sr2 b ON a.id = b.id
                    ) lat ON true
                    ORDER BY o.k1, lat.id1, lat.id2
                    """)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            k1\tid1\tid2\ttag_k
                            shared\tnull\t12\tshared
                            shared\t11\t11\tshared
                            z_only\tnull\t11\tz_only
                            z_only\tnull\t12\tz_only
                            """);
        });
    }

    @Test
    public void testLevel3Round2UnaliasedFullJoinAndRightJoinPerSidePush() throws Exception {
        assertMemoryLeak(() -> {
            // Regression for Round-2 Bug 1A: unaliased FULL JOIN subquery wrapped by
            // wrapWithOuterRefCopy() when `layer` contains an unrelated sibling __qdb_outer_ref__0.
            execute("CREATE TABLE t0 (id INT, b INT)");
            execute("INSERT INTO t0 VALUES (1, 10), (2, 20)");
            execute("CREATE TABLE t1 (id INT, a INT)");
            execute("INSERT INTO t1 VALUES (100, 1), (200, -1)");
            execute("CREATE TABLE t2 (id INT, a INT, b INT)");
            execute("INSERT INTO t2 VALUES (10, 1, 10), (20, 1, 99)");
            execute("CREATE TABLE t3 (id INT, v INT)");
            execute("INSERT INTO t3 VALUES (10, 500), (30, 600)");

            assertQuery("""
                    SELECT t0.id AS id0, lat1.id1, lat1.id2, lat1.v
                    FROM t0
                    JOIN LATERAL (
                        SELECT t1.id AS id1, lat2.id2, lat2.v
                        FROM t1
                        JOIN LATERAL (
                            SELECT t2.id AS id2, v
                            FROM t2
                            FULL JOIN (SELECT id AS id3, v FROM t3)
                                ON t2.id = id3 AND t2.b = t0.b
                            WHERE t1.a > 0
                        ) lat2 ON true
                    ) lat1 ON true
                    ORDER BY id0, lat1.id1, lat1.id2, lat1.v
                    """)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            id0\tid1\tid2\tv
                            1\t100\tnull\t600
                            1\t100\t10\t500
                            1\t100\t20\tnull
                            2\t100\tnull\t500
                            2\t100\tnull\t600
                            2\t100\t10\tnull
                            2\t100\t20\tnull
                            """);

            // Regression for Round-2 Bug 1B: nested lateral RIGHT JOIN (SELECT * FROM tb3 WHERE tb3.a = tb1.a)
            // where only the enclosing SELECT / outer lateral join ON clause references depth-2's
            // __qdb_outer_ref__0_a (both explicit projection and `SELECT *` variants).
            execute("CREATE TABLE tb0 (id INT, b INT)");
            execute("INSERT INTO tb0 VALUES (1, 10), (2, 20)");
            execute("CREATE TABLE tb1 (id INT, a INT)");
            execute("INSERT INTO tb1 VALUES (100, 7), (200, 8)");
            execute("CREATE TABLE tb2 (id INT, b INT)");
            execute("INSERT INTO tb2 VALUES (10, 10), (20, 20)");
            execute("CREATE TABLE tb3 (id INT, a INT)");
            execute("INSERT INTO tb3 VALUES (10, 7), (30, 7), (20, 8)");

            assertQuery("""
                    SELECT tb0.id AS id0, lat1.id1, lat1.id2, lat1.t2id
                    FROM tb0
                    JOIN LATERAL (
                        SELECT tb1.id AS id1, lat2.id2, lat2.t2id
                        FROM tb1
                        JOIN LATERAL (
                            SELECT r.id AS id2, tb2.id AS t2id
                            FROM tb2
                            RIGHT JOIN (SELECT * FROM tb3 WHERE tb3.a = tb1.a) r
                                ON r.id = tb2.id AND tb2.b = tb0.b
                        ) lat2 ON true
                    ) lat1 ON true
                    ORDER BY id0, lat1.id1, lat1.id2, lat1.t2id
                    """)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            id0\tid1\tid2\tt2id
                            1\t100\t10\t10
                            1\t100\t30\tnull
                            1\t200\t20\tnull
                            2\t100\t10\tnull
                            2\t100\t30\tnull
                            2\t200\t20\t20
                            """);

            assertQuery("""
                    SELECT tb0.id AS id0, lat1.id1, lat1.id AS t2id, lat1.id11 AS id2
                    FROM tb0
                    JOIN LATERAL (
                        SELECT tb1.id AS id1, lat2.*
                        FROM tb1
                        JOIN LATERAL (
                            SELECT *
                            FROM tb2
                            RIGHT JOIN (SELECT * FROM tb3 WHERE tb3.a = tb1.a) r
                                ON r.id = tb2.id AND tb2.b = tb0.b
                        ) lat2 ON true
                    ) lat1 ON true
                    ORDER BY id0, lat1.id1, id2, t2id
                    """)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            id0\tid1\tt2id\tid2
                            1\t100\t10\t10
                            1\t100\tnull\t30
                            1\t200\tnull\t20
                            2\t100\tnull\t10
                            2\t100\tnull\t30
                            2\t200\t20\t20
                            """);
        });
    }

    @Test
    public void testLevel3Round3NestedCopyWrapperTagEliminationAndMidLayers() throws Exception {
        assertMemoryLeak(() -> {
            // Regression for Round-3 Bug 1.1: 2-level nested lateral where depth-2 has scalar
            // count(*) FULL JOIN non-equality correlated branch (`t2.v2 > o2.v2`), wrapped by
            // depth-1 wrapWithOuterRefCopy(). Pass 3 must not eliminate the non-equality inner
            // outer-ref join inside wrapper.from (which would drop forwarded columns and lift
            // out-of-scope predicates).
            execute("CREATE TABLE o1 (id INT, k1 INT)");
            execute("INSERT INTO o1 VALUES (1, 10)");
            execute("CREATE TABLE o2 (id INT, k2 INT, v2 INT)");
            execute("INSERT INTO o2 VALUES (100, 1, 5), (200, 2, 10)");
            execute("CREATE TABLE t1 (id INT, k1 INT, k2 INT)");
            execute("INSERT INTO t1 VALUES (1, 10, 1), (2, 10, 1), (3, 10, 2)");
            execute("CREATE TABLE t2 (id LONG, k2 INT, v2 INT)");
            execute("INSERT INTO t2 VALUES (2L, 1, 8), (9L, 1, 3), (1L, 2, 20)");

            assertQuery("""
                    SELECT o1.id, sub1.o2id, sub1.cnt, sub1.rid
                    FROM o1
                    JOIN LATERAL (
                        SELECT o2.id AS o2id, sub2.cnt, sub2.id AS rid
                        FROM o2
                        JOIN LATERAL (
                            SELECT a.cnt, r.id
                            FROM (SELECT count(*) AS cnt FROM t1 WHERE t1.k1 = o1.k1 AND t1.k2 = o2.k2) a
                            FULL JOIN (
                                SELECT * FROM t2 WHERE t2.k2 = o2.k2 AND t2.v2 > o2.v2
                            ) r ON a.cnt = r.id
                        ) sub2 ON true
                    ) sub1 ON true
                    ORDER BY o1.id, sub1.o2id, sub1.cnt, sub1.rid
                    """)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            id\to2id\tcnt\trid
                            1\t100\t2\t2
                            1\t200\t1\t1
                            """);

            // Regression for Round-3 Bug 1.2 (single-level): intervening mid layers (`SELECT *`,
            // `SELECT a.*`, `SELECT a.id`, `SELECT count()`) above `a FULL JOIN t3` where `a`
            // holds an `ensureBaseTagColumn` hidden (`includeIntoWildcard = false`) tag column.
            execute("CREATE TABLE o_m (id INT, k INT)");
            execute("INSERT INTO o_m VALUES (1, 10), (2, 20)");
            execute("CREATE TABLE t2_m (id INT, k INT)");
            execute("INSERT INTO t2_m VALUES (100, 10)");
            execute("CREATE TABLE t3_m (id INT, k INT)");
            execute("INSERT INTO t3_m VALUES (100, 10), (200, 20)");

            assertQuery("""
                    SELECT o.id, sub.id AS aid, sub.id1 AS t3id
                    FROM o_m o
                    JOIN LATERAL (
                        SELECT *
                        FROM (
                            SELECT *
                            FROM (SELECT * FROM t2_m WHERE t2_m.k = o.k) a
                            FULL JOIN t3_m ON a.id = t3_m.id
                        ) mid
                    ) sub ON true
                    ORDER BY o.id, aid, t3id
                    """)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            id\taid\tt3id
                            1\tnull\t200
                            1\t100\t100
                            2\tnull\t100
                            2\tnull\t200
                            """);

            final String[] midProjs = {"SELECT a.*", "SELECT a.id"};
            for (String midProj : midProjs) {
                assertQuery("""
                        SELECT o.id, sub.id AS aid
                        FROM o_m o
                        JOIN LATERAL (
                            SELECT *
                            FROM (
                                """ + midProj + """
                                FROM (SELECT * FROM t2_m WHERE t2_m.k = o.k) a
                                FULL JOIN t3_m ON a.id = t3_m.id
                            ) mid
                        ) sub ON true
                        ORDER BY o.id, aid
                        """)
                        .noLeakCheck()
                        .expectSize()
                        .returns("""
                                id\taid
                                1\tnull
                                1\t100
                                2\tnull
                                2\tnull
                                """);
            }

            assertQuery("""
                    SELECT o.id, sub.c
                    FROM o_m o
                    JOIN LATERAL (
                        SELECT *
                        FROM (
                            SELECT count() AS c
                            FROM (SELECT * FROM t2_m WHERE t2_m.k = o.k) a
                            FULL JOIN t3_m ON a.id = t3_m.id
                        ) mid
                    ) sub ON true
                    ORDER BY o.id
                    """)
                    .noLeakCheck()
                    .returns("""
                            id\tc
                            1\t2
                            2\t2
                            """);

            // Regression for Round-3 Bug 1.2 (2-level nested wrapWithOuterRefCopy + hidden inner
            // ensureBaseTagColumn below mid `SELECT *`):
            execute("CREATE TABLE o1n (id INT, k1 INT)");
            execute("INSERT INTO o1n VALUES (1, 10)");
            execute("CREATE TABLE o2n (id INT, k2 INT)");
            execute("INSERT INTO o2n VALUES (100, 1), (200, 2)");
            execute("CREATE TABLE t1n (id INT, k1 INT)");
            execute("INSERT INTO t1n VALUES (10, 10)");
            execute("CREATE TABLE t2n (id INT, k2 INT)");
            execute("INSERT INTO t2n VALUES (10, 1)");
            execute("CREATE TABLE t3n (id INT, k2 INT)");
            execute("INSERT INTO t3n VALUES (10, 1), (20, 2)");

            assertQuery("""
                    SELECT o1n.id, sub1.o2id, sub1.xid, sub1.rid
                    FROM o1n
                    JOIN LATERAL (
                        SELECT o2n.id AS o2id, sub2.xid, sub2.rid
                        FROM o2n
                        JOIN LATERAL (
                            SELECT x.id AS xid, r.id AS rid
                            FROM (SELECT * FROM t1n WHERE t1n.k1 = o1n.k1) x
                            FULL JOIN (
                                SELECT *
                                FROM (
                                    SELECT *
                                    FROM (SELECT * FROM t2n WHERE t2n.k2 = o2n.k2) a
                                    FULL JOIN t3n ON a.id = t3n.id
                                ) mid
                            ) r ON x.id = r.id
                        ) sub2 ON true
                    ) sub1 ON true
                    ORDER BY o1n.id, sub1.o2id, sub1.xid, sub1.rid
                    """)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            id\to2id\txid\trid
                            1\t100\tnull\tnull
                            1\t100\t10\t10
                            1\t200\tnull\tnull
                            1\t200\tnull\tnull
                            1\t200\t10\tnull
                            """);
        });
    }

    @Test
    public void testLevel3Round3PerSidePushSelectStarWithGroupBy() throws Exception {
        assertMemoryLeak(() -> {
            // Regression for Round-3 Bug 2.1: `SELECT * ... GROUP BY ...` inside a lateral body
            // whose branch is correlated must route through the general path (compensating GROUP BY
            // per outer row) instead of pushDownPerSidePush's bare-wildcard key column injection.
            execute("CREATE TABLE o_gb (id INT, k INT)");
            execute("INSERT INTO o_gb VALUES (1, 5), (2, 15)");
            execute("CREATE TABLE t1_gb (tid INT)");
            execute("INSERT INTO t1_gb VALUES (10), (20)");
            execute("CREATE TABLE t2_gb (rid INT, k INT)");
            execute("INSERT INTO t2_gb VALUES (10, 10), (10, 20), (20, 20)");

            assertQuery("""
                    SELECT o.id AS oid, sub.tid AS t1id, sub.k AS t2k
                    FROM o_gb o
                    JOIN LATERAL (
                        SELECT *
                        FROM t1_gb t1
                        JOIN (SELECT * FROM t2_gb WHERE t2_gb.k > o.k) r ON t1.tid = r.rid
                        GROUP BY t1.tid, r.rid, r.k
                    ) sub ON true
                    ORDER BY oid, t1id, t2k
                    """)
                    .noLeakCheck()
                    .returns("""
                            oid\tt1id\tt2k
                            1\t10\t10
                            1\t10\t20
                            1\t20\t20
                            2\t10\t20
                            2\t20\t20
                            """);

            execute("CREATE TABLE o_gb_eq (id INT, k INT)");
            execute("INSERT INTO o_gb_eq VALUES (1, 10), (2, 20)");
            assertQuery("""
                    SELECT o.id AS oid, sub.tid AS t1id, sub.k AS t2k
                    FROM o_gb_eq o
                    JOIN LATERAL (
                        SELECT *
                        FROM t1_gb t1
                        JOIN (SELECT * FROM t2_gb WHERE t2_gb.k = o.k) r ON t1.tid = r.rid
                        GROUP BY t1.tid, r.rid, r.k
                    ) sub ON true
                    ORDER BY oid, t1id, t2k
                    """)
                    .noLeakCheck()
                    .returns("""
                            oid\tt1id\tt2k
                            1\t10\t10
                            2\t10\t20
                            2\t20\t20
                            """);
        });
    }

    @Test
    public void testLevel3Round3TranslatingModelAndDottedAliasTypeResolution() throws Exception {
        assertMemoryLeak(() -> {
            // Regression for Round-3 Bugs 1a & 1b:
            // (1a) Earlier non-LITERAL expression (`k + 1 AS expr_col`) emits `"k"` into
            //      translatingModel, causing `x AS k` to rename to `k1` and displace `k1` -> `k11`.
            // (1b) Earlier single-quoted dotted aliases (`'x.y'`, `'z.y'`) get dot-stripped by
            //      createColumnAlias() to `y'`, `y'1`, displacing `"y'1"` -> `y'11`.
            execute("CREATE TABLE o_tr (k VARCHAR)");
            execute("INSERT INTO o_tr VALUES ('a'), ('b')");
            execute("CREATE TABLE t_tr (k INT, x STRING, k1 VARCHAR)");
            execute("INSERT INTO t_tr VALUES (1, 'a', 'z1'), (2, 'b', 'z2')");
            execute("CREATE TABLE r_tr (id VARCHAR)");
            execute("INSERT INTO r_tr VALUES ('a'), ('c')");

            final String expected = """
                    k\tak1\trid
                    a\t\tc
                    a\ta\ta
                    b\t\ta
                    b\t\tc
                    b\tb\t
                    """;

            assertQuery("""
                    SELECT o.k, l.ak1, l.rid
                    FROM o_tr o
                    CROSS JOIN LATERAL (
                        SELECT a.k1 AS ak1, r.id AS rid
                        FROM (
                            SELECT s.k1
                            FROM (SELECT k + 1 AS expr_col, x AS k, k1 FROM t_tr) s
                            WHERE s.k1 = o.k
                        ) a
                        FULL JOIN r_tr r ON a.k1 = r.id
                    ) l
                    ORDER BY o.k, l.ak1, l.rid
                    """)
                    .noLeakCheck()
                    .expectSize()
                    .returns(expected);

            execute("CREATE TABLE t_dot (a INT, b STRING, c VARCHAR)");
            execute("INSERT INTO t_dot VALUES (1, 'a', 'z1'), (2, 'b', 'z2')");

            assertQuery("""
                    SELECT o.k, l.ak1, l.rid
                    FROM o_tr o
                    CROSS JOIN LATERAL (
                        SELECT a."y'1" AS ak1, r.id AS rid
                        FROM (
                            SELECT s."y'1"
                            FROM (SELECT a AS 'x.y', b AS 'z.y', c AS "y'1" FROM t_dot) s
                            WHERE s."y'1" = o.k
                        ) a
                        FULL JOIN r_tr r ON a."y'1" = r.id
                    ) l
                    ORDER BY o.k, l.ak1, l.rid
                    """)
                    .noLeakCheck()
                    .expectSize()
                    .returns(expected);
        });
    }

    @Test
    public void testLevel3Round4CorrelatedGroupingSetsInJoinedBranchRejected() throws Exception {
        assertMemoryLeak(() -> {
            // Regression for Round-4 Bug #3: GROUP BY ROLLUP / CUBE / GROUPING SETS whose
            // correlation lives in a joined subquery must be rejected by rejectCorrelatedGroupingSets()
            // instead of silently NULLing out the outer-ref key in GroupingSetsRecordCursorFactory.
            execute("CREATE TABLE o_gs (k INT)");
            execute("INSERT INTO o_gs VALUES (1), (2)");
            execute("CREATE TABLE t1_gs (id INT, a INT)");
            execute("INSERT INTO t1_gs VALUES (10, 100), (20, 200)");
            execute("CREATE TABLE t2_gs (id INT, k INT)");
            execute("INSERT INTO t2_gs VALUES (10, 1), (20, 2)");

            assertException(
                    """
                            SELECT o.k, sub.a, sub.cnt
                            FROM o_gs o
                            JOIN LATERAL (
                                SELECT t1.a, count() AS cnt
                                FROM t1_gs t1
                                JOIN (SELECT * FROM t2_gs WHERE t2_gs.k = o.k) r ON t1.id = r.id
                                GROUP BY ROLLUP(t1.a)
                            ) sub ON true
                            """,
                    177,
                    "correlated GROUPING SETS are not supported with LATERAL"
            );

            // Uncorrelated GROUP BY ROLLUP inside a sibling subquery (correlation lives outside
            // the ROLLUP model) must still succeed.
            assertQuery("""
                    SELECT o.k, sub.a, sub.cnt
                    FROM o_gs o
                    JOIN LATERAL (
                        SELECT u.a, u.cnt
                        FROM (SELECT a, count() AS cnt FROM t1_gs GROUP BY ROLLUP(a)) u
                        JOIN (SELECT * FROM t2_gs WHERE t2_gs.k = o.k) r ON u.a = r.id * 10
                    ) sub ON true
                    ORDER BY o.k, sub.a
                    """)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            k\ta\tcnt
                            1\t100\t1
                            2\t200\t1
                            """);
        });
    }

    @Test
    public void testLevel3Round4ExceptIntersectWidenedSymbolCoalescedTag() throws Exception {
        assertMemoryLeak(() -> {
            // Regression for Round-4 Bug #1: EXCEPT / EXCEPT ALL / INTERSECT / INTERSECT ALL
            // widen SYMBOL + SYMBOL -> STRING whenever another projected column widens (INT vs LONG),
            // producing a SYMBOL vs STRING coalesced tag pair across the FULL JOIN.
            execute("CREATE TABLE t0_ex (sym SYMBOL)");
            execute("INSERT INTO t0_ex VALUES ('alpha'), ('beta')");
            execute("CREATE TABLE a_ex (id INT, v INT)");
            execute("INSERT INTO a_ex VALUES (1, 100), (2, 200)");
            execute("CREATE TABLE b1_ex (id INT, sym SYMBOL, x INT)");
            execute("INSERT INTO b1_ex VALUES (1, 'alpha', 10), (3, 'alpha', 30), (2, 'beta', 20), (4, 'beta', 40)");
            execute("CREATE TABLE b2_ex (id INT, sym SYMBOL, x LONG)");
            execute("INSERT INTO b2_ex VALUES (3, 'alpha', 30L)");

            // Slave side is EXCEPT (STRING) while master side is SYMBOL; includes unmatched right row (id=4).
            assertQuery("""
                    SELECT t0.sym, sub.tag_s, sub.aid, sub.v, sub.sid, sub.x
                    FROM t0_ex t0
                    JOIN LATERAL (
                        SELECT t0.sym AS tag_s, a.id AS aid, a.v, s.id AS sid, s.x
                        FROM a_ex a
                        FULL JOIN (
                            SELECT id, x FROM b1_ex WHERE b1_ex.sym = t0.sym
                            EXCEPT
                            SELECT id, x FROM b2_ex WHERE b2_ex.sym = t0.sym
                        ) s ON a.id = s.id
                    ) sub ON true
                    ORDER BY t0.sym, sub.aid, sub.sid
                    """)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            sym\ttag_s\taid\tv\tsid\tx
                            alpha\talpha\t1\t100\t1\t10
                            alpha\talpha\t2\t200\tnull\tnull
                            beta\tbeta\tnull\tnull\t4\t40
                            beta\tbeta\t1\t100\tnull\tnull
                            beta\tbeta\t2\t200\t2\t20
                            """);

            // Master side is EXCEPT (STRING) while slave side is SYMBOL (tests SIDE_MASTER_STRING).
            assertQuery("""
                    SELECT t0.sym, sub.tag_s, sub.sid, sub.x, sub.aid, sub.v
                    FROM t0_ex t0
                    JOIN LATERAL (
                        SELECT t0.sym AS tag_s, s.id AS sid, s.x, a.id AS aid, a.v
                        FROM (
                            SELECT id, x FROM b1_ex WHERE b1_ex.sym = t0.sym
                            EXCEPT ALL
                            SELECT id, x FROM b2_ex WHERE b2_ex.sym = t0.sym
                        ) s
                        FULL JOIN a_ex a ON s.id = a.id
                    ) sub ON true
                    ORDER BY t0.sym, sub.sid, sub.aid
                    """)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            sym\ttag_s\tsid\tx\taid\tv
                            alpha\talpha\tnull\tnull\t2\t200
                            alpha\talpha\t1\t10\t1\t100
                            beta\tbeta\tnull\tnull\t1\t100
                            beta\tbeta\t2\t20\t2\t200
                            beta\tbeta\t4\t40\tnull\tnull
                            """);

            // Master side is EXCEPT (STRING) and FULL JOIN downgrades to LEFT JOIN via WHERE s.id IS NOT NULL
            // (exercises CoalescedTagOuterJoinRecord + AbstractJoinCursor.hasMasterStringTags()).
            assertQuery("""
                    SELECT t0.sym, sub.tag_s, sub.sid, sub.x, sub.aid, sub.v
                    FROM t0_ex t0
                    JOIN LATERAL (
                        SELECT t0.sym AS tag_s, s.id AS sid, s.x, a.id AS aid, a.v
                        FROM (
                            SELECT id, x FROM b1_ex WHERE b1_ex.sym = t0.sym
                            EXCEPT
                            SELECT id, x FROM b2_ex WHERE b2_ex.sym = t0.sym
                        ) s
                        FULL JOIN a_ex a ON s.id = a.id
                        WHERE s.id IS NOT NULL
                    ) sub ON true
                    ORDER BY t0.sym, sub.sid, sub.aid
                    """)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            sym\ttag_s\tsid\tx\taid\tv
                            alpha\talpha\t1\t10\t1\t100
                            beta\tbeta\t2\t20\t2\t200
                            beta\tbeta\t4\t40\tnull\tnull
                            """);

            // INTERSECT on slave side with INT vs LONG widening.
            execute("CREATE TABLE b3_ex (id INT, sym SYMBOL, x LONG)");
            execute("INSERT INTO b3_ex VALUES (1, 'alpha', 10L), (4, 'beta', 40L)");
            assertQuery("""
                    SELECT t0.sym, sub.tag_s, sub.aid, sub.sid, sub.x
                    FROM t0_ex t0
                    JOIN LATERAL (
                        SELECT t0.sym AS tag_s, a.id AS aid, s.id AS sid, s.x
                        FROM a_ex a
                        FULL JOIN (
                            SELECT id, x FROM b1_ex WHERE b1_ex.sym = t0.sym
                            INTERSECT
                            SELECT id, x FROM b3_ex WHERE b3_ex.sym = t0.sym
                        ) s ON a.id = s.id
                    ) sub ON true
                    ORDER BY t0.sym, sub.aid, sub.sid
                    """)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            sym\ttag_s\taid\tsid\tx
                            alpha\talpha\t1\t1\t10
                            alpha\talpha\t2\tnull\tnull
                            beta\tbeta\tnull\t4\t40
                            beta\tbeta\t1\tnull\tnull
                            beta\tbeta\t2\tnull\tnull
                            """);
        });
    }

    @Test
    public void testLevel3Round4FullAndRightJoinLimitAndNestedSelectStar() throws Exception {
        assertMemoryLeak(() -> {
            // Regression for Round-4 Bug #2: correlated FULL JOIN and RIGHT JOIN branches using
            // `SELECT *` with an intermediate LIMIT or nested `SELECT *` layer must still expose
            // their outer-ref tag column on branchTop when Pass 3 eliminates the clone.
            execute("CREATE TABLE t0_ln (k INT)");
            execute("INSERT INTO t0_ln VALUES (1), (2)");
            execute("CREATE TABLE a_ln (id INT, v INT)");
            execute("INSERT INTO a_ln VALUES (10, 100), (20, 200)");
            execute("CREATE TABLE b_ln (id INT, k INT)");
            execute("INSERT INTO b_ln VALUES (10, 1), (30, 1), (20, 2)");

            final String expectedFull = """
                    k\tv\tbid
                    1\tnull\t30
                    1\t100\t10
                    1\t200\tnull
                    2\t100\tnull
                    2\t200\t20
                    """;
            final String expectedRight = """
                    k\tv\tbid
                    1\tnull\t30
                    1\t100\t10
                    2\t200\t20
                    """;

            // Shape A: FULL JOIN + SELECT * + LIMIT
            assertQuery("""
                    SELECT t0.k, sub.v, sub.bid
                    FROM t0_ln t0
                    JOIN LATERAL (
                        SELECT a.v, s.id AS bid
                        FROM a_ln a
                        FULL JOIN (SELECT * FROM b_ln WHERE b_ln.k = t0.k LIMIT 5) s ON a.id = s.id
                    ) sub ON true
                    ORDER BY t0.k, sub.v, sub.bid
                    """)
                    .noLeakCheck()
                    .expectSize()
                    .returns(expectedFull);

            // Shape A (RIGHT JOIN + SELECT * + LIMIT)
            assertQuery("""
                    SELECT t0.k, sub.v, sub.bid
                    FROM t0_ln t0
                    JOIN LATERAL (
                        SELECT a.v, s.id AS bid
                        FROM a_ln a
                        RIGHT JOIN (SELECT * FROM b_ln WHERE b_ln.k = t0.k LIMIT 5) s ON a.id = s.id
                    ) sub ON true
                    ORDER BY t0.k, sub.v, sub.bid
                    """)
                    .noLeakCheck()
                    .expectSize()
                    .returns(expectedRight);

            // Shape B: FULL JOIN + nested SELECT * (both bare `*` and qualified `inner_b.*`)
            final String[] nestedBodies = {
                    "SELECT * FROM (SELECT * FROM b_ln WHERE b_ln.k = t0.k) inner_b",
                    "SELECT inner_b.* FROM (SELECT * FROM b_ln WHERE b_ln.k = t0.k) inner_b"
            };
            for (String body : nestedBodies) {
                assertQuery("""
                        SELECT t0.k, sub.v, sub.bid
                        FROM t0_ln t0
                        JOIN LATERAL (
                            SELECT a.v, s.id AS bid
                            FROM a_ln a
                            FULL JOIN (""" + body + """
                            ) s ON a.id = s.id
                        ) sub ON true
                        ORDER BY t0.k, sub.v, sub.bid
                        """)
                        .noLeakCheck()
                        .expectSize()
                        .returns(expectedFull);

                assertQuery("""
                        SELECT t0.k, sub.v, sub.bid
                        FROM t0_ln t0
                        JOIN LATERAL (
                            SELECT a.v, s.id AS bid
                            FROM a_ln a
                            RIGHT JOIN (""" + body + """
                            ) s ON a.id = s.id
                        ) sub ON true
                        ORDER BY t0.k, sub.v, sub.bid
                        """)
                        .noLeakCheck()
                        .expectSize()
                        .returns(expectedRight);
            }
        });
    }

    @Test
    public void testLevel3Round4NestedCopyWrapperExplicitProjectionNonEqPass3() throws Exception {
        assertMemoryLeak(() -> {
            // Regression for Round-4 Bug #4: wrapWithOuterRefCopy() on an explicit-projection
            // RIGHT JOIN branch holding a non-equality inner-depth outer-ref join (`t2.v > o2.v`)
            // must still register that inner join in tagSourceOuterRefJoins so Pass 3 does not
            // lift out-of-scope depth-2 outer columns into wrapper.from.
            execute("CREATE TABLE o1_ep (a INT)");
            execute("INSERT INTO o1_ep VALUES (1), (2)");
            execute("CREATE TABLE o2_ep (k INT, v INT)");
            execute("INSERT INTO o2_ep VALUES (10, 5)");
            execute("CREATE TABLE t1_ep (id INT, a INT)");
            execute("INSERT INTO t1_ep VALUES (100, 1), (200, 2)");
            execute("CREATE TABLE t2_ep (id INT, k INT, v INT)");
            execute("INSERT INTO t2_ep VALUES (100, 10, 8), (100, 10, 2), (300, 10, 9)");
            execute("CREATE TABLE t3_ep (id INT, k INT, v INT, out_v INT)");
            execute("INSERT INTO t3_ep VALUES (100, 10, 5, 50), (300, 10, 5, 60)");

            assertQuery("""
                    SELECT o1.a, l1.k, l1.id, l1.v1, l1.v2
                    FROM o1_ep o1
                    JOIN LATERAL (
                        SELECT o2.k, l2.id, l2.v1, l2.v2
                        FROM o2_ep o2
                        JOIN LATERAL (
                            SELECT t1_sub.id, r1.out_v AS v1, r2.v AS v2
                            FROM (SELECT * FROM t1_ep WHERE t1_ep.a = o1.a) t1_sub
                            RIGHT JOIN (
                                SELECT t2_ep.id, t2_ep.v
                                FROM t2_ep
                                WHERE t2_ep.k = o2.k AND t2_ep.v > o2.v
                            ) r2 ON t1_sub.id = r2.id
                            JOIN (
                                SELECT t3_ep.id, t3_ep.out_v
                                FROM t3_ep
                                WHERE t3_ep.k = o2.k AND t3_ep.v = o2.v
                            ) r1 ON r2.id = r1.id
                        ) l2 ON true
                    ) l1 ON true
                    ORDER BY o1.a, l1.k, l1.id, l1.v1, l1.v2
                    """)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            a\tk\tid\tv1\tv2
                            1\t10\tnull\t60\t9
                            1\t10\t100\t50\t8
                            2\t10\tnull\t50\t8
                            2\t10\tnull\t60\t9
                            """);
        });
    }

    @Test
    public void testLevel3Round4QuoteProtectedOperatorAliasCollision() throws Exception {
        assertMemoryLeak(() -> {
            // Regression for Round-4 Bug #5: quote-protected operator-token alias (`AS '"in"'`)
            // collides with bare operator-token alias (`AS "in"`) during SqlUtil.createColumnAlias(),
            // renaming `"in"` -> `in1` and displacing `in1` -> `in11`.
            execute("CREATE TABLE o_q (id INT, k VARCHAR)");
            execute("INSERT INTO o_q VALUES (1, 'x'), (2, 'y')");
            execute("CREATE TABLE a_q (id INT)");
            execute("INSERT INTO a_q VALUES (10), (20)");
            execute("CREATE TABLE b_q (id INT, x INT, z STRING, y VARCHAR)");
            execute("INSERT INTO b_q VALUES (10, 1, 'x', 'z1'), (30, 2, 'y', 'z2')");

            final String expected = """
                    id\taid\trid
                    1\t10\t10
                    1\t20\tnull
                    2\tnull\t30
                    2\t10\tnull
                    2\t20\tnull
                    """;

            final String[] innerSelects = {
                    "SELECT b.id, b.x AS '\"in\"', b.z AS \"in\", b.y AS in1 FROM b_q b",
                    "SELECT b.id, b.x AS \"in\", b.z AS '\"in\"', b.y AS in1 FROM b_q b"
            };
            for (String inner : innerSelects) {
                assertQuery("""
                        SELECT o.id, sub.aid, sub.rid
                        FROM o_q o
                        JOIN LATERAL (
                            SELECT a.id AS aid, r.id AS rid
                            FROM a_q a
                            FULL JOIN (
                                SELECT s.id, s.in1
                                FROM (""" + inner + """
                                ) s
                                WHERE s.in1 = o.k
                            ) r ON a.id = r.id
                        ) sub ON true
                        ORDER BY o.id, sub.aid, sub.rid
                        """)
                        .noLeakCheck()
                        .expectSize()
                        .returns(expected);
            }
        });
    }

    @Test
    public void testLevel3Round5PushDownBranchWildcardExclusionDistinctAndGroupBy() throws Exception {
        assertMemoryLeak(() -> {
            // Regression for Round-5 Bug #2: pushDownOuterRefsForJoinBranch() must exclude
            // generated outer-ref tag columns from wildcards on jmTop so enclosing
            // SELECT DISTINCT s.* / GROUP BY does not split identical rows/groups when Pass 3
            // leaves the clone in place (e.g. non-equality predicate).
            execute("CREATE TABLE o_w (id INT)");
            execute("INSERT INTO o_w VALUES (1)");
            execute("CREATE TABLE ta_w (k INT, x INT)");
            execute("INSERT INTO ta_w VALUES (1, NULL)");
            execute("CREATE TABLE tb_w (y INT)");
            execute("INSERT INTO tb_w VALUES (20)");
            execute("CREATE TABLE a_w (x INT)");
            execute("INSERT INTO a_w VALUES (20)");
            execute("CREATE TABLE tb_w2 (k INT, y INT)");
            execute("INSERT INTO tb_w2 VALUES (1, NULL)");

            // Correlated FROM branch s1 with explicit SELECT list: SELECT DISTINCT s1.*
            assertQuery("""
                    SELECT o.id, lat.*
                    FROM o_w o
                    CROSS JOIN LATERAL (
                        SELECT DISTINCT s1.*
                        FROM (SELECT a.x FROM ta_w a WHERE a.k > o.id - 1) s1
                        FULL JOIN tb_w b ON b.y = s1.x
                    ) lat
                    """)
                    .noLeakCheck()
                    .noRandomAccess()
                    .returns("""
                            id\tx
                            1\tnull
                            """);

            // Correlated FROM branch s1 with explicit SELECT list: GROUP BY s1.x
            assertQuery("""
                    SELECT o.id, lat.*
                    FROM o_w o
                    CROSS JOIN LATERAL (
                        SELECT s1.*, count(*) AS cnt
                        FROM (SELECT a.x FROM ta_w a WHERE a.k > o.id - 1) s1
                        FULL JOIN tb_w b ON b.y = s1.x
                        GROUP BY s1.x
                    ) lat
                    """)
                    .noLeakCheck()
                    .noRandomAccess()
                    .returns("""
                            id\tx\tcnt
                            1\tnull\t2
                            """);

            // Correlated FULL JOIN slave branch s2 with explicit SELECT list: SELECT DISTINCT s2.*
            assertQuery("""
                    SELECT o.id, lat.*
                    FROM o_w o
                    CROSS JOIN LATERAL (
                        SELECT DISTINCT s2.*
                        FROM a_w a
                        FULL JOIN (SELECT b.y FROM tb_w2 b WHERE b.k > o.id - 1) s2 ON a.x = s2.y
                    ) lat
                    """)
                    .noLeakCheck()
                    .noRandomAccess()
                    .returns("""
                            id\ty
                            1\tnull
                            """);

            // Correlated FULL JOIN slave branch s2 with explicit SELECT list: GROUP BY s2.y
            assertQuery("""
                    SELECT o.id, lat.*
                    FROM o_w o
                    CROSS JOIN LATERAL (
                        SELECT s2.*, count(*) AS cnt
                        FROM a_w a
                        FULL JOIN (SELECT b.y FROM tb_w2 b WHERE b.k > o.id - 1) s2 ON a.x = s2.y
                        GROUP BY s2.y
                    ) lat
                    """)
                    .noLeakCheck()
                    .noRandomAccess()
                    .returns("""
                            id\ty\tcnt
                            1\tnull\t2
                            """);

            // Correlated UNION ALL FROM branch s1: SELECT DISTINCT s1.* and GROUP BY s1.x
            assertQuery("""
                    SELECT o.id, lat.*
                    FROM o_w o
                    CROSS JOIN LATERAL (
                        SELECT DISTINCT s1.*
                        FROM (
                            SELECT a.x FROM ta_w a WHERE a.k > o.id - 1
                            UNION ALL
                            SELECT a2.x FROM ta_w a2 WHERE a2.k > o.id - 1
                        ) s1
                        FULL JOIN tb_w b ON b.y = s1.x
                    ) lat
                    """)
                    .noLeakCheck()
                    .noRandomAccess()
                    .returns("""
                            id\tx
                            1\tnull
                            """);

            assertQuery("""
                    SELECT o.id, lat.*
                    FROM o_w o
                    CROSS JOIN LATERAL (
                        SELECT s1.*, count(*) AS cnt
                        FROM (
                            SELECT a.x FROM ta_w a WHERE a.k > o.id - 1
                            UNION ALL
                            SELECT a2.x FROM ta_w a2 WHERE a2.k > o.id - 1
                        ) s1
                        FULL JOIN tb_w b ON b.y = s1.x
                        GROUP BY s1.x
                    ) lat
                    """)
                    .noLeakCheck()
                    .noRandomAccess()
                    .returns("""
                            id\tx\tcnt
                            1\tnull\t3
                            """);
        });
    }

    @Test
    public void testLevel3Round5WildcardBranchTopGroupByAndDistinct() throws Exception {
        assertMemoryLeak(() -> {
            // Regression for Round-5 Bug #1: outerRefVisibilityBelow() must start with
            // crossedWildcard = true when called from a wildcard branchTop, and
            // tryEliminateOuterRefInBranch() must check expandsOuterRefPath() rather than
            // any wildcard (such as sibling b.*).
            execute("CREATE TABLE o_r5 (id INT)");
            execute("INSERT INTO o_r5 VALUES (1), (2)");
            execute("CREATE TABLE ta_r5 (k INT, x INT)");
            execute("INSERT INTO ta_r5 VALUES (1, 10), (1, 10), (2, 30)");
            execute("CREATE TABLE tb_r5 (y INT)");
            execute("INSERT INTO tb_r5 VALUES (10), (20)");

            // Defect 1A: SELECT * over correlated FROM subquery with GROUP BY (Pass 3 eliminates
            // s1's clone; branchTop must not inject s1's hidden tag column into GROUP BY SELECT).
            assertQuery("""
                    SELECT o.id, lat.*
                    FROM o_r5 o
                    CROSS JOIN LATERAL (
                        SELECT *
                        FROM (SELECT * FROM ta_r5 a WHERE a.k = o.id) s1
                        FULL JOIN tb_r5 b ON b.y = s1.x
                        GROUP BY s1.k, s1.x, b.y
                    ) lat
                    ORDER BY o.id, lat.k, lat.x, lat.y
                    """)
                    .noLeakCheck()
                    .returns("""
                            id\tk\tx\ty
                            1\tnull\tnull\t20
                            1\t1\t10\t10
                            2\tnull\tnull\t10
                            2\tnull\tnull\t20
                            2\t2\t30\tnull
                            """);

            // Defect 1B: SELECT DISTINCT b.* and SELECT b.* ... GROUP BY b.y must not inject
            // s1's hidden tag column onto branchTop.
            execute("CREATE TABLE o_r5n (id INT)");
            execute("INSERT INTO o_r5n VALUES (1)");
            execute("CREATE TABLE ta_r5n (k INT, x INT)");
            execute("INSERT INTO ta_r5n VALUES (1, 10)");
            execute("CREATE TABLE tb_r5n (y INT)");
            execute("INSERT INTO tb_r5n VALUES (NULL)");

            assertQuery("""
                    SELECT o.id, lat.*
                    FROM o_r5n o
                    CROSS JOIN LATERAL (
                        SELECT DISTINCT b.*
                        FROM (SELECT a.x FROM ta_r5n a WHERE a.k = o.id) s1
                        FULL JOIN tb_r5n b ON b.y = s1.x
                    ) lat
                    """)
                    .noLeakCheck()
                    .noRandomAccess()
                    .returns("""
                            id\ty
                            1\tnull
                            """);

            assertQuery("""
                    SELECT o.id, lat.*
                    FROM o_r5n o
                    CROSS JOIN LATERAL (
                        SELECT b.*
                        FROM (SELECT a.x FROM ta_r5n a WHERE a.k = o.id) s1
                        FULL JOIN tb_r5n b ON b.y = s1.x
                        GROUP BY b.y
                    ) lat
                    """)
                    .noLeakCheck()
                    .noRandomAccess()
                    .returns("""
                            id\ty
                            1\tnull
                            """);

            // 3-level nested qualified wildcard (`SELECT * FROM (SELECT inner_b.* FROM (SELECT * ...))`)
            // on both FULL JOIN and RIGHT JOIN verifies expandsOuterRefPath() inside outerRefVisibilityBelow().
            execute("CREATE TABLE a_3l (id INT, v INT)");
            execute("INSERT INTO a_3l VALUES (10, 100), (20, 200)");
            execute("CREATE TABLE b_3l (id INT, k INT)");
            execute("INSERT INTO b_3l VALUES (10, 1), (30, 1), (20, 2)");

            assertQuery("""
                    SELECT o.id, sub.v, sub.bid
                    FROM o_r5 o
                    JOIN LATERAL (
                        SELECT a.v, s.id AS bid
                        FROM a_3l a
                        FULL JOIN (
                            SELECT *
                            FROM (
                                SELECT inner_b.*
                                FROM (SELECT * FROM b_3l WHERE b_3l.k = o.id) inner_b
                            ) mid
                        ) s ON a.id = s.id
                    ) sub ON true
                    ORDER BY o.id, sub.v, sub.bid
                    """)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            id\tv\tbid
                            1\tnull\t30
                            1\t100\t10
                            1\t200\tnull
                            2\t100\tnull
                            2\t200\t20
                            """);

            assertQuery("""
                    SELECT o.id, sub.v, sub.bid
                    FROM o_r5 o
                    JOIN LATERAL (
                        SELECT a.v, s.id AS bid
                        FROM a_3l a
                        RIGHT JOIN (
                            SELECT *
                            FROM (
                                SELECT inner_b.*
                                FROM (SELECT * FROM b_3l WHERE b_3l.k = o.id) inner_b
                            ) mid
                        ) s ON a.id = s.id
                    ) sub ON true
                    ORDER BY o.id, sub.v, sub.bid
                    """)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            id\tv\tbid
                            1\tnull\t30
                            1\t100\t10
                            2\t200\t20
                            """);
        });
    }

    @Test
    public void testLevel3Round6DistinctAggregatePass3NoTagLeak() throws Exception {
        assertMemoryLeak(() -> {
            // Regression for Round-6 Bug #1: Pass 3's wildcard re-exported tag column on branchTop
            // must be marked generated so SqlOptimiser.createSelectColumn() keeps it generated on
            // distinctModel under SELECT DISTINCT *, count(*) ... GROUP BY and outer SELECT *
            // does not leak __qdb_outer_ref__*.
            execute("CREATE TABLE o_r6 (id INT)");
            execute("INSERT INTO o_r6 VALUES (1), (2)");
            execute("CREATE TABLE a_r6 (k INT, av INT)");
            execute("INSERT INTO a_r6 VALUES (1, 100), (3, 300)");
            execute("CREATE TABLE b_r6 (k INT, v INT)");
            execute("INSERT INTO b_r6 VALUES (1, 10), (1, 10), (2, 20)");

            // Direct lateral
            assertQuery("""
                    SELECT o.id, s.*
                    FROM o_r6 o
                    CROSS JOIN LATERAL (
                        SELECT DISTINCT *, count(*) AS cnt
                        FROM b_r6 b
                        WHERE b.k = o.id
                        GROUP BY b.k, b.v
                    ) s
                    ORDER BY o.id, s.k, s.v
                    """)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            id\tk\tv\tcnt
                            1\t1\t10\t2
                            2\t2\t20\t1
                            """);

            // FULL JOIN branch where Pass 3 eliminates the clone via canEliminateFullJoinTagSource()
            assertQuery("""
                    SELECT o.id, s.*
                    FROM o_r6 o
                    CROSS JOIN LATERAL (
                        SELECT *
                        FROM a_r6 a
                        FULL JOIN (
                            SELECT DISTINCT *, count(*) AS cnt
                            FROM b_r6 b
                            WHERE b.k = o.id
                            GROUP BY b.k, b.v
                        ) sub ON a.k = sub.k
                    ) s
                    ORDER BY o.id, s.k, s.av, s.k1, s.v, s.cnt
                    """)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            id\tk\tav\tk1\tv\tcnt
                            1\t1\t100\t1\t10\t2
                            1\t3\t300\tnull\tnull\tnull
                            2\tnull\tnull\t2\t20\t1
                            2\t1\t100\tnull\tnull\tnull
                            2\t3\t300\tnull\tnull\tnull
                            """);
        });
    }

    @Test
    public void testLevel3Round6PrefixCopyExcludedFromWildcardDistinctAndGroupBy() throws Exception {
        assertMemoryLeak(() -> {
            // Regression for Round-6 Bug #2: the prefix copy inserted ahead of a FULL JOIN in
            // terminateWithTaggedPrefix0() must be excluded from wildcards so SELECT DISTINCT *
            // and implicit GROUP BY (SELECT *, count(*)) do not split identical rows across
            // unmatched left vs NULL-extended right sides.
            execute("CREATE TABLE o_p6 (id INT)");
            execute("INSERT INTO o_p6 VALUES (1)");
            execute("CREATE TABLE a_p6 (x INT)");
            execute("INSERT INTO a_p6 VALUES (NULL)");
            execute("CREATE TABLE b_p6 (x INT, k INT)");
            execute("INSERT INTO b_p6 VALUES (NULL, 1)");
            execute("CREATE TABLE b_p6_null (x INT, k INT)");
            execute("INSERT INTO b_p6_null VALUES (NULL, NULL)");

            // Correlated FULL JOIN subquery with SELECT DISTINCT *
            assertQuery("""
                    SELECT o.id, s.*
                    FROM o_p6 o
                    CROSS JOIN LATERAL (
                        SELECT DISTINCT *
                        FROM a_p6 a
                        FULL JOIN (SELECT x FROM b_p6 WHERE b_p6.k = o.id) sub ON a.x = sub.x
                    ) s
                    """)
                    .noLeakCheck()
                    .noRandomAccess()
                    .returns("""
                            id\tx\tx1
                            1\tnull\tnull
                            """);

            // Correlated FULL JOIN ON with implicit GROUP BY (SELECT *, count(*))
            assertQuery("""
                    SELECT o.id, s.*
                    FROM o_p6 o
                    CROSS JOIN LATERAL (
                        SELECT *, count(*) AS cnt
                        FROM a_p6 a
                        FULL JOIN b_p6_null b ON a.x = b.x AND b.k = o.id
                    ) s
                    """)
                    .noLeakCheck()
                    .noRandomAccess()
                    .returns("""
                            id\tx\tx1\tk\tcnt
                            1\tnull\tnull\tnull\t2
                            """);

            // Nested lateral: wrapWithOuterRefCopy() wrapping a SELECT * relation that contains
            // an inner-depth wildcard-excluded prefix copy ahead of a FULL JOIN.
            execute("CREATE TABLE o1_p6 (a INT)");
            execute("INSERT INTO o1_p6 VALUES (1), (2)");
            execute("CREATE TABLE o2_p6 (k INT)");
            execute("INSERT INTO o2_p6 VALUES (10)");
            execute("CREATE TABLE t1_p6 (id INT, a INT)");
            execute("INSERT INTO t1_p6 VALUES (1, 1)");
            execute("CREATE TABLE l_p6 (id INT)");
            execute("INSERT INTO l_p6 VALUES (1)");
            execute("CREATE TABLE r_p6 (id INT, k INT)");
            execute("INSERT INTO r_p6 VALUES (2, 10)");

            assertQuery("""
                    SELECT o1.a, l1.k, l1.tid, l1.id, l1.id1
                    FROM o1_p6 o1
                    CROSS JOIN LATERAL (
                        SELECT o2.k, l2.tid, l2.id, l2.id1
                        FROM o2_p6 o2
                        CROSS JOIN LATERAL (
                            SELECT t1_sub.id AS tid, inner_fj.id, inner_fj.id1
                            FROM (SELECT * FROM t1_p6 WHERE t1_p6.a = o1.a) t1_sub
                            RIGHT JOIN (
                                SELECT *
                                FROM l_p6 l
                                FULL JOIN (SELECT id FROM r_p6 WHERE r_p6.k = o2.k) r ON l.id = r.id
                            ) inner_fj ON t1_sub.id = inner_fj.id
                        ) l2
                    ) l1
                    ORDER BY o1.a, l1.k, l1.tid, l1.id, l1.id1
                    """)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            a\tk\ttid\tid\tid1
                            1\t10\tnull\tnull\t2
                            1\t10\t1\t1\tnull
                            2\t10\tnull\tnull\t2
                            2\t10\tnull\t1\tnull
                            """);
        });
    }

    @Test
    public void testLevel3Round7NestedUnionAllWrapWithOuterRefCopy() throws Exception {
        assertMemoryLeak(() -> {
            // Regression for Round-7 Bug #1: 3-level nested LATERAL where a FULL JOIN joins a
            // UNION ALL subquery whose branch 1 is wrapped by wrapUncorrelatedSetOpBranch() at
            // depth 2 (placing branch 1 at j = 1 with a qualified wildcard) and then wrapped by
            // wrapWithOuterRefCopy() at depth 1. forwardExportedInnerTagColumns() must expand
            // the UNION first branch's qualified wildcard across all joinModels.
            execute("CREATE TABLE t0_r7 (x INT)");
            execute("INSERT INTO t0_r7 VALUES (10), (20)");
            execute("CREATE TABLE t1_r7 (k1 INT)");
            execute("INSERT INTO t1_r7 VALUES (100)");
            execute("CREATE TABLE t2_r7 (k2 INT)");
            execute("INSERT INTO t2_r7 VALUES (200)");
            execute("CREATE TABLE a_r7 (id INT, x INT)");
            execute("INSERT INTO a_r7 VALUES (1, 10), (2, 20)");
            execute("CREATE TABLE b_r7 (id INT, k2 INT)");
            execute("INSERT INTO b_r7 VALUES (1, 200), (3, 200)");
            execute("CREATE TABLE c_r7 (id INT, k1 INT)");
            execute("INSERT INTO c_r7 VALUES (2, 100)");

            assertQuery("""
                    SELECT t0.x, lat1.k1, lat1.k2, lat1.id, lat1.x1, lat1.id1
                    FROM t0_r7 t0
                    JOIN LATERAL (
                        SELECT t1.k1, lat2.k2, lat2.id, lat2.x AS x1, lat2.id1
                        FROM t1_r7 t1
                        JOIN LATERAL (
                            SELECT t2.k2, lat3.id, lat3.x, lat3.id1
                            FROM t2_r7 t2
                            JOIN LATERAL (
                                SELECT *
                                FROM a_r7 a
                                FULL JOIN (
                                    SELECT b.id FROM b_r7 b WHERE b.k2 = t2.k2
                                    UNION ALL
                                    SELECT c.id FROM c_r7 c WHERE c.k1 = t1.k1
                                ) sub ON a.id = sub.id AND a.x = t0.x
                            ) lat3 ON true
                        ) lat2 ON true
                    ) lat1 ON true
                    ORDER BY t0.x, lat1.id, lat1.x1, lat1.id1
                    """)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            x\tk1\tk2\tid\tx1\tid1
                            10\t100\t200\tnull\tnull\t2
                            10\t100\t200\tnull\tnull\t3
                            10\t100\t200\t1\t10\t1
                            10\t100\t200\t2\t20\tnull
                            20\t100\t200\tnull\tnull\t1
                            20\t100\t200\tnull\tnull\t3
                            20\t100\t200\t1\t10\tnull
                            20\t100\t200\t2\t20\t2
                            """);
        });
    }

    @Test
    public void testLevel3Round7PerSidePushDistinctAndImplicitGroupBy() throws Exception {
        assertMemoryLeak(() -> {
            // Regression for Round-7 Bug #2: pushDownPerSidePush() must exclude scalarCountDriver
            // and intermediate wrapperKeyLayers keys from wildcards so enclosing SELECT DISTINCT *,
            // SELECT *, count(*), and SELECT DISTINCT mid.* do not throw Duplicate column.
            execute("CREATE TABLE o_ps7 (k INT)");
            execute("INSERT INTO o_ps7 VALUES (1), (2)");
            execute("CREATE TABLE a_ps7 (id INT)");
            execute("INSERT INTO a_ps7 VALUES (10), (10)");
            execute("CREATE TABLE b_ps7 (k INT)");
            execute("INSERT INTO b_ps7 VALUES (1), (1)");

            // Sub-case 2a: scalarCountDriver under SELECT DISTINCT *
            assertQuery("""
                    SELECT *
                    FROM o_ps7 o
                    LEFT JOIN LATERAL (
                        SELECT DISTINCT *
                        FROM a_ps7 a
                        JOIN (SELECT count(*) AS cnt FROM b_ps7 b WHERE b.k = o.k) s ON true
                    ) lat ON true
                    ORDER BY o.k, lat.id, lat.cnt
                    """)
                    .noLeakCheck()
                    .returns("""
                            k\tid\tcnt
                            1\t10\t2
                            2\t10\t0
                            """);

            // Sub-case 2a: scalarCountDriver under implicit GROUP BY (SELECT *, count(*))
            assertQuery("""
                    SELECT *
                    FROM o_ps7 o
                    LEFT JOIN LATERAL (
                        SELECT *, count(*) AS total
                        FROM a_ps7 a
                        JOIN (SELECT count(*) AS cnt FROM b_ps7 b WHERE b.k = o.k) s ON true
                    ) lat ON true
                    ORDER BY o.k, lat.id, lat.cnt, lat.total
                    """)
                    .noLeakCheck()
                    .returns("""
                            k\tid\tcnt\ttotal
                            1\t10\t2\t2
                            2\t10\t0\t2
                            """);

            // Sub-case 2b: intermediate mid layer with explicit SELECT list
            execute("CREATE TABLE b_m7 (id INT, k INT, val INT)");
            execute("INSERT INTO b_m7 VALUES (10, 1, 100), (10, 2, 200)");

            assertQuery("""
                    SELECT *
                    FROM o_ps7 o
                    JOIN LATERAL (
                        SELECT DISTINCT *
                        FROM (
                            SELECT a.id, s.val
                            FROM a_ps7 a
                            JOIN (SELECT b.id, b.val FROM b_m7 b WHERE b.k = o.k) s ON a.id = s.id
                        ) mid
                    ) lat ON true
                    ORDER BY o.k, lat.id, lat.val
                    """)
                    .noLeakCheck()
                    .returns("""
                            k\tid\tval
                            1\t10\t100
                            2\t10\t200
                            """);

            assertQuery("""
                    SELECT *
                    FROM o_ps7 o
                    JOIN LATERAL (
                        SELECT *, count(*) AS total
                        FROM (
                            SELECT a.id, s.val
                            FROM a_ps7 a
                            JOIN (SELECT b.id, b.val FROM b_m7 b WHERE b.k = o.k) s ON a.id = s.id
                        ) mid
                    ) lat ON true
                    ORDER BY o.k, lat.id, lat.val, lat.total
                    """)
                    .noLeakCheck()
                    .returns("""
                            k\tid\tval\ttotal
                            1\t10\t100\t2
                            2\t10\t200\t2
                            """);

            assertQuery("""
                    SELECT *
                    FROM o_ps7 o
                    JOIN LATERAL (
                        SELECT DISTINCT mid.*
                        FROM (
                            SELECT a.id, s.val
                            FROM a_ps7 a
                            JOIN (SELECT b.id, b.val FROM b_m7 b WHERE b.k = o.k) s ON a.id = s.id
                        ) mid
                    ) lat ON true
                    ORDER BY o.k, lat.id, lat.val
                    """)
                    .noLeakCheck()
                    .returns("""
                            k\tid\tval
                            1\t10\t100
                            2\t10\t200
                            """);

            assertQuery("""
                    SELECT *
                    FROM o_ps7 o
                    JOIN LATERAL (
                        SELECT DISTINCT *
                        FROM (
                            SELECT DISTINCT a.id, count(*) AS cnt
                            FROM a_ps7 a
                            JOIN (SELECT b.id, b.val FROM b_m7 b WHERE b.k = o.k) s ON a.id = s.id
                            GROUP BY a.id
                        ) mid
                    ) lat ON true
                    ORDER BY o.k, lat.id, lat.cnt
                    """)
                    .noLeakCheck()
                    .returns("""
                            k\tid\tcnt
                            1\t10\t2
                            2\t10\t2
                            """);

            // Nested depth-2 wildcard propagation through intermediate mid layer must remain intact
            // when depth 1 uses pushDownPerSidePush().
            execute("CREATE TABLE o1_n7 (a INT)");
            execute("INSERT INTO o1_n7 VALUES (1), (2)");
            execute("CREATE TABLE o2_n7 (b INT)");
            execute("INSERT INTO o2_n7 VALUES (10), (20)");
            execute("CREATE TABLE ta_n7 (id INT, b INT)");
            execute("INSERT INTO ta_n7 VALUES (100, 10), (200, 20)");
            execute("CREATE TABLE ts_n7 (id INT, a INT)");
            execute("INSERT INTO ts_n7 VALUES (100, 1), (200, 2)");

            assertQuery("""
                    SELECT o1.a, l1.b, l1.id, l1.b1, l1.id1, l1.a1
                    FROM o1_n7 o1
                    JOIN LATERAL (
                        SELECT o2.b, l2.id, l2.b AS b1, l2.id1, l2.a AS a1
                        FROM o2_n7 o2
                        JOIN LATERAL (
                            SELECT *
                            FROM (
                                SELECT *
                                FROM (SELECT * FROM ta_n7 WHERE ta_n7.b = o2.b) a
                                JOIN (SELECT * FROM ts_n7 WHERE ts_n7.a = o1.a) s ON a.id = s.id
                            ) mid
                        ) l2 ON true
                    ) l1 ON true
                    ORDER BY o1.a, l1.b
                    """)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            a\tb\tid\tb1\tid1\ta1
                            1\t10\t100\t10\t100\t1
                            2\t20\t200\t20\t200\t2
                            """);
        });
    }

    @Test
    public void testCoverageNestedLoopAndFilteredHashJoinPaths() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE o_cv (k INT, sym SYMBOL)");
            execute("INSERT INTO o_cv VALUES (1, 'alpha'), (2, 'beta')");
            execute("CREATE TABLE a_cv (id INT, v INT)");
            execute("INSERT INTO a_cv VALUES (1, 10), (2, 20)");
            execute("CREATE TABLE b_cv (id INT, v INT, k INT, sym SYMBOL)");
            execute("INSERT INTO b_cv VALUES (1, 15, 1, 'alpha'), (2, 15, 1, 'alpha'), (3, 30, 2, 'beta')");
            execute("CREATE TABLE b2_cv (id INT, v LONG, k INT, sym SYMBOL)");
            execute("INSERT INTO b2_cv VALUES (99, 99L, 99, 'zzz')");

            // 1. Non-equi FULL JOIN -> NestedLoopFullJoinRecordCursorFactory with CoalescedTagSpec
            assertQuery("""
                    SELECT o.k, sub.aid, sub.bid
                    FROM o_cv o
                    JOIN LATERAL (
                        SELECT a.id AS aid, b.id AS bid
                        FROM a_cv a
                        FULL JOIN (SELECT id, v FROM b_cv WHERE b_cv.k = o.k) b ON a.id < b.id
                    ) sub ON true
                    ORDER BY o.k, sub.aid, sub.bid
                    """)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            k\taid\tbid
                            1\tnull\t1
                            1\t1\t2
                            1\t2\tnull
                            2\t1\t3
                            2\t2\t3
                            """);

            // 2. Non-equi FULL JOIN downgraded to LEFT JOIN -> NestedLoopLeftJoinRecordCursorFactory with CoalescedTagSpec
            assertQuery("""
                    SELECT o.k, sub.aid, sub.bid
                    FROM o_cv o
                    JOIN LATERAL (
                        SELECT a.id AS aid, b.id AS bid
                        FROM a_cv a
                        FULL JOIN (SELECT id, v FROM b_cv WHERE b_cv.k = o.k) b ON a.id < b.id
                        WHERE a.id IS NOT NULL
                    ) sub ON true
                    ORDER BY o.k, sub.aid, sub.bid
                    """)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            k\taid\tbid
                            1\t1\t2
                            1\t2\tnull
                            2\t1\t3
                            2\t2\t3
                            """);

            // 3. Mixed 2-tag (non-dynamic INT + dynamic SYMBOL via EXCEPT) on NestedLoopFull & NestedLoopLeft
            //    exercises AbstractJoinCursor null dynamicSymbolDict slots alongside active dict slots.
            assertQuery("""
                    SELECT o.k, o.sym, sub.aid, sub.bid
                    FROM o_cv o
                    JOIN LATERAL (
                        SELECT a.id AS aid, s.id AS bid
                        FROM a_cv a
                        FULL JOIN (
                            SELECT id, v FROM b_cv WHERE b_cv.k = o.k AND b_cv.sym = o.sym
                            EXCEPT
                            SELECT id, v FROM b2_cv WHERE b2_cv.k = o.k AND b2_cv.sym = o.sym
                        ) s ON a.id < s.id
                    ) sub ON true
                    ORDER BY o.k, sub.aid, sub.bid
                    """)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            k\tsym\taid\tbid
                            1\talpha\tnull\t1
                            1\talpha\t1\t2
                            1\talpha\t2\tnull
                            2\tbeta\t1\t3
                            2\tbeta\t2\t3
                            """);

            assertQuery("""
                    SELECT o.k, o.sym, sub.aid, sub.bid
                    FROM o_cv o
                    JOIN LATERAL (
                        SELECT a.id AS aid, s.id AS bid
                        FROM a_cv a
                        FULL JOIN (
                            SELECT id, v FROM b_cv WHERE b_cv.k = o.k AND b_cv.sym = o.sym
                            EXCEPT
                            SELECT id, v FROM b2_cv WHERE b2_cv.k = o.k AND b2_cv.sym = o.sym
                        ) s ON a.id < s.id
                        WHERE a.id IS NOT NULL
                    ) sub ON true
                    ORDER BY o.k, sub.aid, sub.bid
                    """)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            k\tsym\taid\tbid
                            1\talpha\t1\t2
                            1\talpha\t2\tnull
                            2\tbeta\t1\t3
                            2\tbeta\t2\t3
                            """);

            // 4. Filtered Light FULL JOIN with SYMBOL tag + downgraded Filtered Light LEFT JOIN
            assertQuery("""
                    SELECT o.k, o.sym, sub.aid, sub.bid
                    FROM o_cv o
                    JOIN LATERAL (
                        SELECT a.id AS aid, b.id AS bid
                        FROM a_cv a
                        FULL JOIN b_cv b ON a.id = b.id AND a.v < b.v AND b.sym = o.sym
                    ) sub ON true
                    ORDER BY o.k, sub.aid, sub.bid
                    """)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            k\tsym\taid\tbid
                            1\talpha\tnull\t2
                            1\talpha\tnull\t3
                            1\talpha\t1\t1
                            1\talpha\t2\tnull
                            2\tbeta\tnull\t1
                            2\tbeta\tnull\t2
                            2\tbeta\tnull\t3
                            2\tbeta\t1\tnull
                            2\tbeta\t2\tnull
                            """);

            assertQuery("""
                    SELECT o.k, o.sym, sub.aid, sub.bid
                    FROM o_cv o
                    JOIN LATERAL (
                        SELECT a.id AS aid, b.id AS bid
                        FROM a_cv a
                        FULL JOIN b_cv b ON a.id = b.id AND a.v < b.v AND b.sym = o.sym
                        WHERE a.id IS NOT NULL
                    ) sub ON true
                    ORDER BY o.k, sub.aid, sub.bid
                    """)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            k\tsym\taid\tbid
                            1\talpha\t1\t1
                            1\talpha\t2\tnull
                            2\tbeta\t1\tnull
                            2\tbeta\t2\tnull
                            """);

            // 5. Equi Light FULL JOIN downgraded to LEFT JOIN (HashOuterJoinLightRecordCursorFactory CoalescedTagOuterJoinRecord)
            assertQuery("""
                    SELECT o.k, sub.aid, sub.bid
                    FROM o_cv o
                    JOIN LATERAL (
                        SELECT a.id AS aid, b.id AS bid
                        FROM a_cv a
                        FULL JOIN b_cv b ON a.id = b.id AND b.k = o.k
                        WHERE a.id IS NOT NULL
                    ) sub ON true
                    ORDER BY o.k, sub.aid, sub.bid
                    """)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            k\taid\tbid
                            1\t1\t1
                            1\t2\t2
                            2\t1\tnull
                            2\t2\tnull
                            """);

            // 6. Constant-false ON filter on LEFT JOIN (JoinRecordMetadata slave) and RIGHT JOIN (JoinRecordMetadata master)
            assertQuery("""
                    SELECT a.id, j.bid
                    FROM a_cv a
                    LEFT JOIN (
                        SELECT b.id AS bid, b2.id AS b2id
                        FROM b_cv b
                        JOIN a_cv b2 ON b.id = b2.id
                    ) j ON a.id = j.bid AND 1 = 0
                    ORDER BY a.id
                    """)
                    .noLeakCheck()
                    .returns("""
                            id\tbid
                            1\tnull
                            2\tnull
                            """);

            assertQuery("""
                    SELECT j.aid, b.id
                    FROM (
                        SELECT a.id AS aid, a2.id AS a2id
                        FROM a_cv a
                        JOIN a_cv a2 ON a.id = a2.id
                    ) j
                    RIGHT JOIN b_cv b ON j.aid = b.id AND 1 = 0
                    ORDER BY b.id
                    """)
                    .noLeakCheck()
                    .returns("""
                            aid\tid
                            null\t1
                            null\t2
                            null\t3
                            """);
        });
    }

    @Test
    public void testCoverageSqlOptimiserAndRewriterBranches() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE o_opt (k INT, v INT)");
            execute("INSERT INTO o_opt VALUES (1, 10), (2, 20)");
            execute("CREATE TABLE a_opt (id INT, v INT)");
            execute("INSERT INTO a_opt VALUES (1, 100), (2, 200)");
            execute("CREATE TABLE b_opt (id INT, k INT, v INT)");
            execute("INSERT INTO b_opt VALUES (1, 1, 10), (3, 1, 30), (2, 2, 20)");
            execute("CREATE TABLE c_opt (id INT, k INT)");
            execute("INSERT INTO c_opt VALUES (1, 1), (2, 2)");

            // 1. WHERE predicates on outer ref after FULL JOIN (IS NOT NULL, >, BETWEEN, =)
            //    verify SqlOptimiser coalesced-tag null-rejection and filter-pushdown guards.
            assertQuery("""
                    SELECT o.k, sub.aid, sub.bid
                    FROM o_opt o
                    JOIN LATERAL (
                        SELECT a.id AS aid, b.id AS bid
                        FROM a_opt a
                        FULL JOIN (SELECT id, v FROM b_opt WHERE b_opt.k = o.k) b ON a.id = b.id
                        WHERE o.k IS NOT NULL AND o.k > 0 AND o.k BETWEEN 1 AND 2
                    ) sub ON true
                    ORDER BY o.k, sub.aid, sub.bid
                    """)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            k\taid\tbid
                            1\tnull\t3
                            1\t1\t1
                            1\t2\tnull
                            2\t1\tnull
                            2\t2\t2
                            """);

            assertQuery("""
                    SELECT o.k, sub.aid, sub.bid
                    FROM o_opt o
                    JOIN LATERAL (
                        SELECT a.id AS aid, b.id AS bid
                        FROM a_opt a
                        FULL JOIN (SELECT id, v FROM b_opt WHERE b_opt.k = o.k) b ON a.id = b.id
                        WHERE o.k = 1
                    ) sub ON true
                    ORDER BY o.k, sub.aid, sub.bid
                    """)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            k\taid\tbid
                            1\tnull\t3
                            1\t1\t1
                            1\t2\tnull
                            """);

            // 2. Subquery wrapping FULL JOIN inside LATERAL (papaModel != null in emitLiteralsTopDown)
            assertQuery("""
                    SELECT o.k, sub.aid, sub.bid
                    FROM o_opt o
                    JOIN LATERAL (
                        SELECT x.aid, x.bid
                        FROM (
                            SELECT a.id AS aid, b.id AS bid
                            FROM a_opt a
                            FULL JOIN (SELECT id FROM b_opt WHERE b_opt.k = o.k) b ON a.id = b.id
                        ) x
                    ) sub ON true
                    ORDER BY o.k, sub.aid, sub.bid
                    """)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            k\taid\tbid
                            1\tnull\t3
                            1\t1\t1
                            1\t2\tnull
                            2\t1\tnull
                            2\t2\t2
                            """);

            // 3. Dotted outer-ref column name ("x.y") via subquery alias in FULL JOIN
            assertQuery("""
                    SELECT o."x.y", sub.aid, sub.bid
                    FROM (SELECT k AS "x.y" FROM o_opt) o
                    JOIN LATERAL (
                        SELECT a.id AS aid, b.id AS bid
                        FROM a_opt a
                        FULL JOIN (SELECT id FROM b_opt WHERE b_opt.k = o."x.y") b ON a.id = b.id
                    ) sub ON true
                    ORDER BY o."x.y", sub.aid, sub.bid
                    """)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            x.y\taid\tbid
                            1\tnull\t3
                            1\t1\t1
                            1\t2\tnull
                            2\t1\tnull
                            2\t2\t2
                            """);

            // 4. Correlated SELECT * UNION ALL inside FULL JOIN (wrapCorrelatedSetOpBranch + resolveColumnTypeInLayer union guard)
            assertQuery("""
                    SELECT o.k, sub.aid, sub.bid
                    FROM o_opt o
                    JOIN LATERAL (
                        SELECT a.id AS aid, u.id AS bid
                        FROM a_opt a
                        FULL JOIN (
                            SELECT * FROM b_opt WHERE b_opt.k = o.k
                            UNION ALL
                            SELECT * FROM b_opt WHERE b_opt.k = o.k AND b_opt.id = 99
                        ) u ON a.id = u.id
                    ) sub ON true
                    ORDER BY o.k, sub.aid, sub.bid
                    """)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            k\taid\tbid
                            1\tnull\t3
                            1\t1\t1
                            1\t2\tnull
                            2\t1\tnull
                            2\t2\t2
                            """);

            // 5. Bare SELECT * over single-table subquery and i==0 qualified wildcard s.* over subquery
            //    in FULL JOIN branch (resolveColumnTypeInLayer single-table star + canResolveColumn path)
            assertQuery("""
                    SELECT o.k, sub.aid, sub.bid
                    FROM o_opt o
                    JOIN LATERAL (
                        SELECT a.id AS aid, r.id AS bid
                        FROM a_opt a
                        FULL JOIN (
                            SELECT s.*
                            FROM (SELECT * FROM (SELECT id, k FROM b_opt) inner_b) s
                            WHERE s.k = o.k
                        ) r ON a.id = r.id
                    ) sub ON true
                    ORDER BY o.k, sub.aid, sub.bid
                    """)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            k\taid\tbid
                            1\tnull\t3
                            1\t1\t1
                            1\t2\tnull
                            2\t1\tnull
                            2\t2\t2
                            """);

            // 6. Duplicate earlier unaliased column and unqualified sibling alias shadow in resolveColumnTypeInLayer()
            execute("CREATE TABLE o_al (id INT, k VARCHAR)");
            execute("INSERT INTO o_al VALUES (1, 'a'), (2, 'b')");
            execute("CREATE TABLE b_al (id INT, x INT, z STRING, y VARCHAR)");
            execute("INSERT INTO b_al VALUES (1, 10, 'a', 'z1'), (3, 20, 'b', 'z2')");

            assertQuery("""
                    SELECT o.id, sub.aid, sub.bid
                    FROM o_al o
                    JOIN LATERAL (
                        SELECT a.id AS aid, r.id AS bid
                        FROM a_opt a
                        FULL JOIN (
                            SELECT s.id, s.z2
                            FROM (SELECT id, z, z, y AS z1 FROM b_al) s
                            WHERE s.z2 = o.k
                        ) r ON a.id = r.id
                    ) sub ON true
                    ORDER BY o.id, sub.aid, sub.bid
                    """)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            id\taid\tbid
                            1\t1\t1
                            1\t2\tnull
                            2\tnull\t3
                            2\t1\tnull
                            2\t2\tnull
                            """);

            assertQuery("""
                    SELECT o.id, sub.aid, sub.bid
                    FROM o_al o
                    JOIN LATERAL (
                        SELECT a.id AS aid, r.id AS bid
                        FROM a_opt a
                        FULL JOIN (
                            SELECT s.id, s.k2
                            FROM (SELECT id, z AS y_alias, y_alias AS k2 FROM b_al) s
                            WHERE s.k2 = o.k
                        ) r ON a.id = r.id
                    ) sub ON true
                    ORDER BY o.id, sub.aid, sub.bid
                    """)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            id\taid\tbid
                            1\t1\t1
                            1\t2\tnull
                            2\tnull\t3
                            2\t1\tnull
                            2\t2\tnull
                            """);

            // 7. Window PARTITION BY / ORDER BY + 3-arg concat + ORDER BY referencing outer ref
            assertQuery("""
                    SELECT o.k, sub.aid, sub.bid, sub.lbl
                    FROM o_opt o
                    JOIN LATERAL (
                        SELECT a.id AS aid, r.id AS bid, r.lbl
                        FROM a_opt a
                        FULL JOIN (
                            SELECT inner_b.id,
                                   concat(inner_b.id, '-', o.k) AS lbl,
                                   row_number() OVER (PARTITION BY o.k ORDER BY inner_b.id, o.k) AS rn
                            FROM (SELECT id, k FROM b_opt WHERE b_opt.k = o.k) inner_b
                            ORDER BY inner_b.id, o.k
                        ) r ON a.id = r.id
                    ) sub ON true
                    ORDER BY o.k, sub.aid, sub.bid
                    """)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            k\taid\tbid\tlbl
                            1\tnull\t3\t3-1
                            1\t1\t1\t1-1
                            1\t2\tnull\t
                            2\t1\tnull\t
                            2\t2\t2\t2-2
                            """);

            // 8. wrapWithOuterRefCopy called twice over a SELECT * layer hiding an inner tag (hiddenInnerTagCols)
            execute("CREATE TABLE o1_h (a INT)");
            execute("INSERT INTO o1_h VALUES (1)");
            execute("CREATE TABLE o2_h (k INT)");
            execute("INSERT INTO o2_h VALUES (1), (2)");

            assertQuery("""
                    SELECT o1.a, l1.k, l1.tid, l1.bid, l1.cid
                    FROM o1_h o1
                    JOIN LATERAL (
                        SELECT o2.k, l2.tid, l2.bid, l2.cid
                        FROM o2_h o2
                        JOIN LATERAL (
                            SELECT t1.id AS tid, r1.id AS bid, r2.id AS cid
                            FROM (SELECT id FROM b_opt WHERE b_opt.k = o1.a) t1
                            FULL JOIN (
                                SELECT *
                                FROM (
                                    SELECT id FROM b_opt WHERE b_opt.k = o2.k
                                ) inner1
                            ) r1 ON t1.id = r1.id
                            FULL JOIN (
                                SELECT *
                                FROM (
                                    SELECT id FROM c_opt WHERE c_opt.k = o2.k
                                ) inner2
                            ) r2 ON r1.id = r2.id
                        ) l2 ON true
                    ) l1 ON true
                    ORDER BY o1.a, l1.k, l1.tid, l1.bid, l1.cid
                    """)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            a\tk\ttid\tbid\tcid
                            1\t1\t1\t1\t1
                            1\t1\t3\t3\tnull
                            1\t2\tnull\t2\t2
                            1\t2\t1\tnull\tnull
                            1\t2\t3\tnull\tnull
                            """);
        });
    }

    @Test
    public void testCoverageCoalescedTagOptimiserAndFactoryPaths() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE o_cov (id INT, k INT, s SYMBOL)");
            execute("INSERT INTO o_cov VALUES (1, 1, 's1'), (2, 2, 's2')");
            execute("CREATE TABLE ta_cov (id INT, k INT, v INT, s SYMBOL)");
            execute("INSERT INTO ta_cov VALUES (10, 1, 1, 's1'), (20, 1, 3, 's1'), (25, 1, 1, 's1'), (30, 2, 1, 's2')");
            execute("CREATE TABLE tb_cov (id INT, k INT, v INT, s SYMBOL)");
            execute("INSERT INTO tb_cov VALUES (10, 1, 2, 's1'), (40, 1, 5, 's1'), (30, 2, 4, 's2')");
            execute("CREATE TABLE tc_cov (id INT, k INT, v INT)");
            execute("INSERT INTO tc_cov VALUES (10, 1, 1), (30, 2, 1), (40, 1, 5)");

            // 1. Coalesced tag pushed from outer WHERE into FULL JOIN level: equality,
            //    binary arithmetic, coalesce() args, cross-table inequality, and BETWEEN
            //    must never trigger bogus FULL -> RIGHT downgrade or scan-filter pushdown.
            final String expectedK1 = """
                    id\taid\tbid
                    1\tnull\t40
                    1\t10\t10
                    1\t20\tnull
                    1\t25\tnull
                    """;
            assertQuery("""
                    SELECT o.id, l.aid, l.bid
                    FROM o_cov o
                    CROSS JOIN LATERAL (
                        SELECT a.id AS aid, b.id AS bid, o.k AS tag_k
                        FROM (SELECT id, k, v FROM ta_cov WHERE k = o.k) a
                        FULL JOIN (SELECT id, k, v FROM tb_cov WHERE k = o.k) b ON a.id = b.id
                    ) l
                    WHERE l.tag_k = 1
                    ORDER BY o.id, l.aid, l.bid
                    """)
                    .noLeakCheck()
                    .expectSize()
                    .returns(expectedK1);

            assertQuery("""
                    SELECT o.id, l.aid, l.bid
                    FROM o_cov o
                    CROSS JOIN LATERAL (
                        SELECT a.id AS aid, b.id AS bid, o.k AS tag_k
                        FROM (SELECT id, k, v FROM ta_cov WHERE k = o.k) a
                        FULL JOIN (SELECT id, k, v FROM tb_cov WHERE k = o.k) b ON a.id = b.id
                    ) l
                    WHERE l.tag_k + 1 = 2 AND coalesce(l.tag_k, -1) = 1
                    ORDER BY o.id, l.aid, l.bid
                    """)
                    .noLeakCheck()
                    .expectSize()
                    .returns(expectedK1);

            assertQuery("""
                    SELECT o.id, l.aid, l.bid
                    FROM o_cov o
                    CROSS JOIN LATERAL (
                        SELECT a.id AS aid, b.id AS bid, a.v AS av, b.v AS bv, o.k AS tag_k
                        FROM (SELECT id, k, v FROM ta_cov WHERE k = o.k) a
                        FULL JOIN (SELECT id, k, v FROM tb_cov WHERE k = o.k) b ON a.id = b.id
                    ) l
                    WHERE l.tag_k < l.bv AND l.tag_k BETWEEN l.av AND 10
                    ORDER BY o.id, l.aid, l.bid
                    """)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            id\taid\tbid
                            1\t10\t10
                            2\t30\t30
                            """);

            // 2. Derived outer-join key eligibility guard: INNER JOIN after FULL JOIN equates
            //    a.v = c.v AND c.v = o.k (coalesced tag); transitive closure must not attach
            //    a.v = b.__qdb_fj_tag_0 onto the FULL JOIN even when a.v IS NOT NULL.
            assertQuery("""
                    SELECT o.id, l.aid, l.bid, l.cid
                    FROM o_cov o
                    CROSS JOIN LATERAL (
                        SELECT a.id AS aid, b.id AS bid, c.id AS cid
                        FROM (SELECT id, k, v FROM ta_cov WHERE k = o.k) a
                        FULL JOIN (SELECT id, k, v FROM tb_cov WHERE k = o.k) b ON a.id = b.id
                        JOIN tc_cov c ON c.v = a.v AND c.v = o.k
                        WHERE a.v IS NOT NULL
                    ) l
                    ORDER BY o.id, l.aid, l.bid, l.cid
                    """)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            id\taid\tbid\tcid
                            1\t10\t10\t10
                            1\t10\t10\t30
                            1\t25\tnull\t10
                            1\t25\tnull\t30
                            """);

            // 3. Downgraded FULL -> LEFT on random-access slave (HashOuterJoinLightRecordCursorFactory
            //    with CoalescedTagOuterJoinRecord) and filtered random-access slave with SYMBOL projection.
            assertQuery("""
                    SELECT o.id, l.aid, l.bid, l.tag_k
                    FROM o_cov o
                    CROSS JOIN LATERAL (
                        SELECT a.id AS aid, b.id AS bid, o.k AS tag_k
                        FROM (SELECT id, k FROM ta_cov WHERE k = o.k) a
                        FULL JOIN (SELECT id, k FROM tb_cov WHERE k = o.k) b ON a.id = b.id
                        WHERE a.id IS NOT NULL
                    ) l
                    ORDER BY o.id, l.aid, l.bid
                    """)
                    .noLeakCheck()
                    .expectSize()
                    .withPlanContaining("Hash Left Outer Join Light")
                    .returns("""
                            id\taid\tbid\ttag_k
                            1\t10\t10\t1
                            1\t20\tnull\t1
                            1\t25\tnull\t1
                            2\t30\t30\t2
                            """);

            assertQuery("""
                    SELECT o.id, l.aid, l.bid, l.sa, l.sb
                    FROM o_cov o
                    CROSS JOIN LATERAL (
                        SELECT a.id AS aid, b.id AS bid, a.s AS sa, b.s AS sb
                        FROM (SELECT id, k, v, s FROM ta_cov WHERE k = o.k) a
                        FULL JOIN (SELECT id, k, v, s FROM tb_cov WHERE k = o.k) b ON a.id = b.id AND a.v < b.v
                    ) l
                    ORDER BY o.id, l.aid, l.bid
                    """)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            id\taid\tbid\tsa\tsb
                            1\tnull\t40\t\ts1
                            1\t10\t10\ts1\ts1
                            1\t20\tnull\ts1\t
                            1\t25\tnull\ts1\t
                            2\t30\t30\ts2\ts2
                            """);

            // 4. Plain NestedLoopFullJoin, NestedLoopLeftJoin, and ImpliedKey HashOuterJoinFiltered
            //    (both light random-access and full-fat non-random-access).
            assertQuery("""
                    SELECT a.id AS aid, b.id AS bid
                    FROM (SELECT id, k FROM ta_cov WHERE k = 2) a
                    FULL JOIN (SELECT id, k FROM tb_cov WHERE k = 2) b ON a.id < b.id
                    ORDER BY aid, bid
                    """)
                    .noLeakCheck()
                    .returns("""
                            aid\tbid
                            null\t30
                            30\tnull
                            """);

            assertQuery("""
                    SELECT a.id AS aid, b.id AS bid
                    FROM (SELECT id, k FROM ta_cov WHERE k = 2) a
                    LEFT JOIN (SELECT id, k FROM tb_cov WHERE k = 2) b ON a.id < b.id
                    ORDER BY aid, bid
                    """)
                    .noLeakCheck()
                    .returns("""
                            aid\tbid
                            30\tnull
                            """);

            assertQuery("""
                    SELECT a.id AS aid, b.id AS bid
                    FROM ta_cov a
                    FULL JOIN tb_cov b ON a.v < b.v
                    WHERE a.k = b.k
                    ORDER BY aid, bid
                    """)
                    .noLeakCheck()
                    .returns("""
                            aid\tbid
                            10\t10
                            10\t40
                            20\t40
                            25\t10
                            25\t40
                            30\t30
                            """);

            assertQuery("""
                    SELECT a.id AS aid, b.id AS bid
                    FROM ta_cov a
                    FULL JOIN (SELECT id, k, max(v) AS v FROM tb_cov GROUP BY id, k) b ON a.v < b.v
                    WHERE a.k = b.k
                    ORDER BY aid, bid
                    """)
                    .noLeakCheck()
                    .returns("""
                            aid\tbid
                            10\t10
                            10\t40
                            20\t40
                            25\t10
                            25\t40
                            30\t30
                            """);

            // 5. Constant-false ON on RIGHT JOIN over a JoinRecordMetadata master (increments refcount)
            //    and LEFT JOIN over a JoinRecordMetadata slave.
            assertQuery("""
                    SELECT a.id AS aid, c.id AS cid
                    FROM ta_cov a
                    JOIN tb_cov b ON a.id = b.id
                    RIGHT JOIN tc_cov c ON a.id = c.id AND 1 = 0
                    ORDER BY cid
                    """)
                    .noLeakCheck()
                    .returns("""
                            aid\tcid
                            null\t10
                            null\t30
                            null\t40
                            """);

            assertQuery("""
                    SELECT a.id AS aid, bc.id AS cid
                    FROM ta_cov a
                    LEFT JOIN (SELECT * FROM tb_cov JOIN tc_cov ON tb_cov.id = tc_cov.id) bc ON a.id = bc.id AND 1 = 0
                    ORDER BY aid
                    """)
                    .noLeakCheck()
                    .returns("""
                            aid\tcid
                            10\tnull
                            20\tnull
                            25\tnull
                            30\tnull
                            """);

            // 6. Quote-protected dotted SYMBOL outer-ref alias resolved on non-splitting metadata
            //    in SqlCodeGenerator.lookupColumnIndex().
            assertQuery("""
                    SELECT o."x.y", l.aid, l.bid
                    FROM (SELECT id, s AS "x.y" FROM o_cov) o
                    CROSS JOIN LATERAL (
                        SELECT a.id AS aid, b.id AS bid
                        FROM (SELECT id, s FROM ta_cov WHERE s = o."x.y") a
                        FULL JOIN (SELECT id, s FROM tb_cov WHERE s = o."x.y") b ON a.id = b.id
                    ) l
                    ORDER BY o."x.y", l.aid, l.bid
                    """)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            x.y\taid\tbid
                            s1\tnull\t40
                            s1\t10\t10
                            s1\t20\tnull
                            s1\t25\tnull
                            s2\t30\t30
                            """);
        });
    }

    @Test
    public void testCoverageRewriterEdgesAndHelpers() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE o_rw (id INT, k INT)");
            execute("INSERT INTO o_rw VALUES (1, 1), (2, 2)");
            execute("CREATE TABLE ta_rw (ts TIMESTAMP, id INT, k INT, v INT) TIMESTAMP(ts)");
            execute("""
                    INSERT INTO ta_rw VALUES
                    ('2024-01-01T00:00:01.000000Z', 10, 1, 5),
                    ('2024-01-01T00:00:02.000000Z', 10, 1, 7),
                    ('2024-01-01T00:00:03.000000Z', 20, 2, 9)
                    """);
            execute("CREATE TABLE tb_rw (id INT, k INT, v INT)");
            execute("INSERT INTO tb_rw VALUES (10, 1, 100), (30, 1, 300), (20, 2, 200)");
            execute("CREATE TABLE tc_rw (k INT)");
            execute("INSERT INTO tc_rw VALUES (1), (2)");

            // 1. Explicit GROUP BY already listing the correlated key column (addGroupByKeyIfExplicit
            //    dedup) + non-bare-literal SELECT expression rewriting outer ref (rewriteOuterRefColumns).
            assertQuery("""
                    SELECT o.id, l.aid, l.bid, l.adj
                    FROM o_rw o
                    CROSS JOIN LATERAL (
                        SELECT a.id AS aid, b.id AS bid, a.adj
                        FROM (
                            SELECT id, k, sum(v) + o.k AS adj
                            FROM ta_rw
                            WHERE k = o.k
                            GROUP BY ta_rw.k, ta_rw.id
                        ) a
                        FULL JOIN (SELECT id, k FROM tb_rw WHERE k = o.k) b ON a.id = b.id
                    ) l
                    ORDER BY o.id, l.aid, l.bid
                    """)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            id\taid\tbid\tadj
                            1\tnull\t30\tnull
                            1\t10\t10\t13
                            2\t20\t20\t11
                            """);

            assertQuery("""
                    SELECT o.id, l.aid, l.bid, l.adj
                    FROM o_rw o
                    CROSS JOIN LATERAL (
                        SELECT a.id AS aid, b.id AS bid, a.adj
                        FROM (SELECT id, v + o.k AS adj FROM ta_rw WHERE k = o.k) a
                        FULL JOIN (SELECT id, k FROM tb_rw WHERE k = o.k) b ON a.id = b.id
                    ) l
                    ORDER BY o.id, l.aid, l.bid, l.adj
                    """)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            id\taid\tbid\tadj
                            1\tnull\t30\tnull
                            1\t10\t10\t6
                            1\t10\t10\t8
                            2\t20\t20\t11
                            """);

            // 2. WindowExpression (both top-level and embedded inside an expression) with
            //    PARTITION BY and ORDER BY referencing outer ref, plus LATEST ON and EXISTS subquery.
            assertQuery("""
                    SELECT o.id, l.aid, l.bid, l.w1, l.w2
                    FROM o_rw o
                    CROSS JOIN LATERAL (
                        SELECT a.id AS aid, b.id AS bid, a.w1, a.w2
                        FROM (
                            SELECT id,
                                   sum(v) OVER (PARTITION BY o.k ORDER BY o.k, id) AS w1,
                                   1 + count() OVER (PARTITION BY o.k ORDER BY o.k, id) AS w2
                            FROM (
                                SELECT ts, id, k, v
                                FROM ta_rw
                                WHERE k = o.k AND k <= (SELECT max(tc_rw.k) FROM tc_rw)
                                LATEST ON ts PARTITION BY id
                            ) latest_a
                        ) a
                        FULL JOIN (SELECT id, k FROM tb_rw WHERE k = o.k) b ON a.id = b.id
                    ) l
                    ORDER BY o.id, l.aid, l.bid
                    """)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            id\taid\tbid\tw1\tw2
                            1\tnull\t30\tnull\tnull
                            1\t10\t10\t7.0\t2
                            2\t20\t20\t9.0\t2
                            """);

            // 3. resolveColumnTypeInLayer() edge paths: UNION ALL in outer & inner sources,
            //    ambiguous unqualified column across joined tables, qualified wildcard over
            //    nested SELECT * subquery, and duplicate earlier explicit alias.
            assertQuery("""
                    SELECT o.id, l.aid, l.bid
                    FROM (SELECT id, k FROM o_rw UNION ALL SELECT id, k FROM o_rw WHERE id = 2) o
                    CROSS JOIN LATERAL (
                        SELECT a.id AS aid, b.id AS bid
                        FROM (
                            SELECT id, k FROM ta_rw WHERE k = o.k
                            UNION ALL
                            SELECT id, k FROM tb_rw WHERE k = o.k AND id = 30
                        ) a
                        FULL JOIN (
                            SELECT s.*
                            FROM (SELECT * FROM tb_rw) s
                            WHERE s.k = o.k
                        ) b ON a.id = b.id
                    ) l
                    ORDER BY o.id, l.aid, l.bid
                    """)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            id\taid\tbid
                            1\t10\t10
                            1\t10\t10
                            1\t30\t30
                            2\t20\t20
                            2\t20\t20
                            """);

            assertQuery("""
                    SELECT o.id, l.aid, l.bid
                    FROM o_rw o
                    CROSS JOIN LATERAL (
                        SELECT a.id AS aid, b.id AS bid
                        FROM (
                            SELECT id, k
                            FROM (SELECT v, v, id, k FROM tb_rw) d
                            WHERE d.k = o.k
                        ) a
                        FULL JOIN (
                            SELECT x.id, x.k
                            FROM tb_rw x
                            JOIN tb_rw y ON x.id = y.id
                            WHERE x.k = o.k
                        ) b ON a.id = b.id
                    ) l
                    ORDER BY o.id, l.aid, l.bid
                    """)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            id\taid\tbid
                            1\t10\t10
                            1\t30\t30
                            2\t20\t20
                            """);

            // 4. Nested FULL JOIN inside an outer FULL JOIN branch (both flat layer forwarding
            //    coalesced tags and SELECT * wildcard hiding inner tags via hiddenInnerTagCols).
            execute("CREATE TABLE o_nest (k INT)");
            execute("INSERT INTO o_nest VALUES (1)");
            assertQuery("""
                    SELECT o1.k AS k1, l1.k2, l1.tid, l1.bid
                    FROM o_nest o1
                    CROSS JOIN LATERAL (
                        SELECT o2.k AS k2, l2.tid, l2.bid
                        FROM o_rw o2
                        CROSS JOIN LATERAL (
                            SELECT t1.id AS tid, r.bid
                            FROM (SELECT id FROM tb_rw WHERE k = o1.k) t1
                            FULL JOIN (
                                SELECT *
                                FROM (
                                    SELECT x.id AS bid
                                    FROM (SELECT id FROM tb_rw WHERE k = o2.k) x
                                    FULL JOIN (SELECT id FROM tb_rw WHERE k = o2.k AND id = 20) y ON x.id = y.id
                                ) inner_fj
                            ) r ON t1.id = r.bid
                        ) l2
                    ) l1
                    ORDER BY k1, l1.k2, l1.tid, l1.bid
                    """)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            k1\tk2\ttid\tbid
                            1\t1\t10\t10
                            1\t1\t30\t30
                            1\t2\tnull\t20
                            1\t2\t10\tnull
                            1\t2\t30\tnull
                            """);
        });
    }

    private static long countExpr(ExpressionNode node, Set<ExpressionNode> visited, boolean unique) {
        return unique ? countExprNodes(node, visited) : countExprNodesTree(node);
    }

    private static long countExprNodes(ExpressionNode node, Set<ExpressionNode> visited) {
        if (node == null || !visited.add(node)) {
            return 0;
        }
        long count = 1;
        count += countExprNodes(node.lhs, visited);
        count += countExprNodes(node.rhs, visited);
        final ObjList<ExpressionNode> args = node.args;
        for (int i = 0, n = args.size(); i < n; i++) {
            count += countExprNodes(args.getQuick(i), visited);
        }
        return count;
    }

    private static long countExprNodesTree(ExpressionNode node) {
        if (node == null) {
            return 0;
        }
        long count = 1;
        count += countExprNodesTree(node.lhs);
        count += countExprNodesTree(node.rhs);
        final ObjList<ExpressionNode> args = node.args;
        for (int i = 0, n = args.size(); i < n; i++) {
            count += countExprNodesTree(args.getQuick(i));
        }
        return count;
    }

    private static long countModelAstNodes(
            IQueryModel model,
            Set<IQueryModel> visitedModels,
            Set<ExpressionNode> visitedExprs,
            boolean uniqueExprs
    ) {
        if (model == null || !visitedModels.add(model)) {
            return 0;
        }
        long count = 0;
        count += countExpr(model.getWhereClause(), visitedExprs, uniqueExprs);
        count += countExpr(model.getPostJoinWhereClause(), visitedExprs, uniqueExprs);
        count += countExpr(model.getOuterJoinExpressionClause(), visitedExprs, uniqueExprs);
        count += countExpr(model.getJoinCriteria(), visitedExprs, uniqueExprs);
        count += countExpr(model.getConstWhereClause(), visitedExprs, uniqueExprs);
        final ObjList<ExpressionNode> parsedWhere = model.getParsedWhere();
        for (int i = 0, n = parsedWhere.size(); i < n; i++) {
            count += countExpr(parsedWhere.getQuick(i), visitedExprs, uniqueExprs);
        }
        final ObjList<QueryColumn> bottomUp = model.getBottomUpColumns();
        for (int i = 0, n = bottomUp.size(); i < n; i++) {
            count += countExpr(bottomUp.getQuick(i).getAst(), visitedExprs, uniqueExprs);
        }
        count += countModelAstNodes(model.getNestedModel(), visitedModels, visitedExprs, uniqueExprs);
        count += countModelAstNodes(model.getUnionModel(), visitedModels, visitedExprs, uniqueExprs);
        final ObjList<IQueryModel> joins = model.getJoinModels();
        for (int i = 1, n = joins.size(); i < n; i++) {
            count += countModelAstNodes(joins.getQuick(i), visitedModels, visitedExprs, uniqueExprs);
        }
        return count;
    }
}
