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

import io.questdb.griffin.SqlCompilerImpl;
import io.questdb.griffin.SqlException;
import io.questdb.std.Misc;
import io.questdb.std.Numbers;
import io.questdb.std.ObjList;
import io.questdb.test.AbstractCairoTest;
import io.questdb.test.tools.BindVarTuple;
import org.junit.Assert;
import org.junit.Test;

/**
 * Verifies that {@code SqlOptimiser} stability and null-rejection probes walk each WHERE AST once in
 * O(AST) time, avoid redundant function parses on non-rejecting comparisons and multi-pass implied-key
 * joins, preserve cheap-vs-expensive null-rejector preference, and safely shrink/reuse scratch state
 * across pooled compiles.
 */
public class RightJoinNullRejectionCompileTest extends AbstractCairoTest {

    @Test
    public void testLateralRightJoinSkipsRedundantOperandProbe() throws Exception {
        assertMemoryLeak(() -> {
            createBaseTables();
            // LATERAL body where an ON clause reads the outer row (a.id) before RIGHT JOIN r:
            // LateralJoinRewriter.isNullRejectingConjunct() calls optimiser.isNullRejectingPredicate().
            final String nonRejectLateral = "SELECT a.id, l.k FROM a CROSS JOIN LATERAL ("
                    + "SELECT r.k FROM b JOIN b b2 ON b2.id = b.id AND b2.id = a.id"
                    + " RIGHT JOIN b r ON r.id = b.id WHERE coalesce(b.k, 1000) > 1"
                    + ") l ORDER BY a.id, l.k";
            assertQuery(nonRejectLateral)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            id\tk
                            1\t10
                            1\t20
                            2\t10
                            2\t20
                            """);

            // Same LATERAL shape with bind variable falls back to hasNullOnNullRowOperand() via
            // isNullRejectingPredicate() when evaluateOnNullRow() returns NULL_ROW_UNKNOWN.
            bindVariableService.clear();
            bindVariableService.setInt(0, 5);
            final String bindRejectLateral = "SELECT a.id, l.k FROM a CROSS JOIN LATERAL ("
                    + "SELECT r.k FROM b JOIN b b2 ON b2.id = b.id AND b2.id = a.id"
                    + " RIGHT JOIN b r ON r.id = b.id WHERE (b.k + 1) > $1"
                    + ") l ORDER BY a.id, l.k";
            assertQuery(bindRejectLateral)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            id\tk
                            1\t10
                            """);

            // Same LATERAL shape reading a column outside [lo, hi] (r.k) hits addNullProbeColumn() == false
            // in probe-only mode (!requireStable -> PROBE_FAILED).
            final String crossModelLateral = "SELECT a.id, l.k FROM a CROSS JOIN LATERAL ("
                    + "SELECT r.k FROM b JOIN b b2 ON b2.id = b.id AND b2.id = a.id"
                    + " RIGHT JOIN b r ON r.id = b.id WHERE b.k + r.k > 10"
                    + ") l ORDER BY a.id, l.k";
            assertQuery(crossModelLateral)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            id\tk
                            1\t10
                            """);
        });
    }

    @Test
    public void testWidePredicateMetadataReuseAndNestedSubqueryPushdownSafety() throws Exception {
        assertMemoryLeak(() -> {
            // 18 distinct columns in one predicate (> NULL_PROBE_METADATA_CAPACITY = 16) exercises
            // clearNullProbeMetadata() replacement, followed by reusing the same compiler for a small query.
            final StringBuilder ddl = new StringBuilder("CREATE TABLE wide (id INT");
            for (int i = 0; i < 18; i++) {
                ddl.append(", c").append(i).append(" INT");
            }
            ddl.append(", ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute(ddl.toString());
            execute("CREATE TABLE r (id INT, k INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("INSERT INTO wide VALUES (1, 1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1, '2024-01-01T00:00:00.000000Z')");
            execute("INSERT INTO r VALUES (1, 10, '2024-01-01T00:00:00.000000Z'), (2, 20, '2024-01-01T01:00:00.000000Z')");

            final StringBuilder widePred = new StringBuilder("wide.c0");
            for (int i = 1; i < 18; i++) {
                widePred.append(" + wide.c").append(i);
            }
            final String wideSql = "SELECT wide.id, r.k FROM wide RIGHT JOIN r ON wide.id = r.id WHERE " + widePred + " = 18";
            final String smallSql = "SELECT wide.id, r.k FROM wide RIGHT JOIN r ON wide.id = r.id WHERE wide.c0 = 1";
            try (SqlCompilerImpl compiler = new SqlCompilerImpl(engine)) {
                Misc.free(compiler.compile(wideSql, sqlExecutionContext).getRecordCursorFactory());
                Misc.free(compiler.compile(smallSql, sqlExecutionContext).getRecordCursorFactory());
            }
            assertQuery(wideSql)
                    .noLeakCheck()
                    .noRandomAccess()
                    .returns("""
                            id\tk
                            1\t10
                            """);
            assertQuery(smallSql)
                    .noLeakCheck()
                    .noRandomAccess()
                    .returns("""
                            id\tk
                            1\t10
                            """);

            // Nested RIGHT JOIN where outer column expression changes nullability (coalesce(wide.c0, 0) AS v):
            // clearing nullRejectionStateByNode at the end of assignFilters ensures moveWhereInsideSubQueries
            // re-evaluates against the inner level's schema after in-place token rewriting.
            final String nestedSql = "SELECT sub.id, r2.k FROM ("
                    + "SELECT wide.id, coalesce(wide.c0, 0) AS v FROM wide RIGHT JOIN r ON wide.id = r.id"
                    + ") sub RIGHT JOIN r r2 ON sub.id = r2.id WHERE sub.v = 0";
            assertQuery(nestedSql)
                    .noLeakCheck()
                    .noRandomAccess()
                    .returns("""
                            id\tk
                            """);
        });
    }

    private static void appendBalancedOr(StringBuilder sb, int lo, int hi) {
        if (hi - lo == 1) {
            sb.append("wa.c").append(lo).append(" = 1");
            return;
        }
        final int mid = (lo + hi) >>> 1;
        sb.append('(');
        appendBalancedOr(sb, lo, mid);
        sb.append(" OR ");
        appendBalancedOr(sb, mid, hi);
        sb.append(')');
    }

    private static void appendBalancedSum(StringBuilder sb, String prefix, int lo, int hi) {
        if (hi - lo == 1) {
            sb.append(prefix).append(lo);
            return;
        }
        final int mid = (lo + hi) >>> 1;
        sb.append('(');
        appendBalancedSum(sb, prefix, lo, mid);
        sb.append(" + ");
        appendBalancedSum(sb, prefix, mid, hi);
        sb.append(')');
    }

    private static void appendWideBRow(StringBuilder sb, int id, int k, int cols, int val, boolean nullFirst, String ts) {
        sb.append('(').append(id).append(", ").append(k);
        for (int i = 0; i < cols; i++) {
            sb.append(", ");
            if (i == 0 && nullFirst) {
                sb.append("null");
            } else {
                sb.append(val);
            }
        }
        sb.append(", '").append(ts).append("')");
    }

    private static void appendWideRow(StringBuilder sb, int id, int cols, int val, boolean nullFirst, String ts) {
        sb.append('(').append(id);
        for (int i = 0; i < cols; i++) {
            sb.append(", ");
            if (i == 0 && nullFirst) {
                sb.append("null");
            } else {
                sb.append(val);
            }
        }
        sb.append(", '").append(ts).append("')");
    }

    private static String buildBalancedSum(String prefix, int lo, int hi) {
        final StringBuilder sb = new StringBuilder();
        appendBalancedSum(sb, prefix, lo, hi);
        return sb.toString();
    }

    private static String buildLeftOrQuery(int depth, boolean nonRejecting) {
        final StringBuilder sb = new StringBuilder(
                "SELECT a.id, b.k FROM a RIGHT JOIN b ON a.id = b.id WHERE "
        );
        if (nonRejecting) {
            sb.append("a.x IS NULL OR ");
        }
        for (int i = 1; i <= depth; i++) {
            if (i > 1) {
                sb.append(" OR ");
            }
            sb.append("a.x = ").append(i);
        }
        return sb.toString();
    }

    private static String buildRightDeepConstOrQuery(int depth, boolean nonRejecting) {
        final StringBuilder sb = new StringBuilder(
                "SELECT a.id, b.k FROM a RIGHT JOIN b ON a.id = b.id WHERE "
        );
        for (int i = 0; i < depth; i++) {
            sb.append("1 = 2 OR (");
        }
        sb.append(nonRejecting ? "a.x IS NULL" : "a.x = 10");
        for (int i = 0; i < depth; i++) {
            sb.append(")");
        }
        return sb.toString();
    }

    private static String buildWideBalancedArithQuery(String joinType, String prefix, int cols, String cmpSuffix) {
        return "SELECT wa.id, wb.k FROM wa " + joinType + " JOIN wb ON wa.id = wb.id WHERE "
                + buildBalancedSum(prefix, 0, cols) + " " + cmpSuffix;
    }

    private static String buildWideBalancedOrQuery(int cols) {
        final StringBuilder sb = new StringBuilder("SELECT wa.id, wb.k FROM wa RIGHT JOIN wb ON wa.id = wb.id WHERE ");
        appendBalancedOr(sb, 0, cols);
        return sb.toString();
    }

    private static String buildWideFlatOrQuery(int cols) {
        final StringBuilder sb = new StringBuilder("SELECT wa.id, wb.k FROM wa RIGHT JOIN wb ON wa.id = wb.id WHERE ");
        for (int i = 0; i < cols; i++) {
            if (i > 0) {
                sb.append(" OR ");
            }
            sb.append("wa.c").append(i).append(" = 1");
        }
        return sb.toString();
    }

    private void assertBindQuery(String sql, boolean expectUnconditionalScanFilter, boolean expectConditionalScanFilter, BindVarTuple... tuples) throws Exception {
        bindVariableService.clear();
        bindVariableService.setInt(0, 5);
        final String plan = planOf(sql);
        final String expectedJoin = expectUnconditionalScanFilter ? "Hash Join Light" : "Hash Right Outer Join";
        final int joinPos = plan.indexOf(expectedJoin);
        Assert.assertTrue(plan, joinPos > 0);
        final String belowJoin = plan.substring(joinPos);
        if (expectUnconditionalScanFilter) {
            Assert.assertTrue(plan, belowJoin.contains("filter:"));
            Assert.assertFalse(plan, belowJoin.contains("Conditional Filter"));
        } else if (expectConditionalScanFilter) {
            Assert.assertTrue(plan, belowJoin.contains("Conditional Filter"));
        } else {
            Assert.assertFalse(plan, belowJoin.contains("filter:"));
        }
        final ObjList<BindVarTuple> list = new ObjList<>(tuples.length);
        for (BindVarTuple tuple : tuples) {
            list.add(tuple);
        }
        assertQuery(sql)
                .noLeakCheck()
                .noRandomAccess()
                .assertBinds(list);
    }

    private void createBaseTables() throws Exception {
        execute("CREATE TABLE a (id INT, x INT, y INT, s VARCHAR, flag BOOLEAN, by BYTE, sh SHORT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
        execute("CREATE TABLE b (id INT, k INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
        execute("""
                INSERT INTO a VALUES
                (1, 10, 20, 'alpha', true, 1, 1, '2024-01-01T00:00:00.000000Z'),
                (2, null, 20, 'beta', true, 2, 2, '2024-01-01T01:00:00.000000Z')
                """);
        execute("""
                INSERT INTO b VALUES
                (1, 10, '2024-01-01T00:00:00.000000Z'),
                (3, 20, '2024-01-01T01:00:00.000000Z')
                """);
    }

    private String planOf(String sql) throws Exception {
        sink.clear();
        printSql("EXPLAIN " + sql);
        return sink.toString();
    }
}
