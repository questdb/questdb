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
import io.questdb.cairo.SqlJitMode;
import io.questdb.cairo.TableReader;
import io.questdb.cairo.sql.Function;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.griffin.SqlCompilerImpl;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.engine.table.ParquetRowGroupFilter;
import io.questdb.griffin.engine.table.VirtualRecordCursorFactory;
import io.questdb.griffin.engine.table.parquet.ParquetCompression;
import io.questdb.griffin.engine.table.parquet.ParquetVersion;
import io.questdb.griffin.engine.table.parquet.PartitionDescriptor;
import io.questdb.griffin.engine.table.parquet.PartitionEncoder;
import io.questdb.jit.JitUtil;
import io.questdb.std.DirectLongList;
import io.questdb.std.Files;
import io.questdb.std.MemoryTag;
import io.questdb.std.Misc;
import io.questdb.std.Numbers;
import io.questdb.std.ObjList;
import io.questdb.std.str.Path;
import io.questdb.test.AbstractCairoTest;
import io.questdb.test.tools.BindVarTuple;
import org.junit.Assert;
import org.junit.Test;

/**
 * Verifies cost- and topology-aware pruning of scan-filter copies before RIGHT and FULL joins:
 * <ul>
 *   <li>DIRECT scans (plain equi RIGHT/FULL, outer loop of NestedLoopFullJoin, keyed INNER prefix):
 *       drop expensive per-row copies (regex, md5/sha, regexp_replace, glob, regex-fallback LIKE,
 *       json_extract, geo_distance), keep cheap siblings (and recover JIT on them), and keep access
 *       paths (interval scans, indexed symbol scans, symbol pattern indexes, Parquet pruning).</li>
 *   <li>RESCANNED inputs (master ahead of NestedLoopRightJoin / JOIN_CROSS_RIGHT, or slave of
 *       JOIN_CROSS before a nulling join): drop all residual per-row copies while still keeping
 *       interval/index/Parquet access paths.</li>
 *   <li>AMPLIFIED inputs (master ahead of CROSS / non-equi INNER / non-equi LEFT / UNNEST / LATERAL
 *       before a nulling join): keep scan-filter copies so O(|other|) row amplification is avoided.</li>
 * </ul>
 */
public class RightJoinScanFilterCopyCostTest extends AbstractCairoTest {
    private static final String EXPECTED_ASYNC_FILTER = JitUtil.isJitSupported() ? "Async JIT Filter" : "Async Filter";

    @Test
    public void testChainedMixedNonEquiAndNestedSubqueryPostJoinElision() throws Exception {
        assertMemoryLeak(() -> {
            createRichTables();
            execute("CREATE TABLE d (k INT)");
            execute("INSERT INTO d VALUES (1), (2), (9), (NULL)");

            // Intermediate non-equi RIGHT JOIN (not downgraded) followed by equi RIGHT JOIN (downgraded):
            // lastNonDowngradedNullingExecPos must keep the post-join filter so NULL-master rows from
            // Nested Loop Right Join b do not leak, even when a has an exact interval scan!
            final String nonEquiThenEquiInterval = "SELECT a.id, b.k bk, d.k dk FROM a RIGHT JOIN b ON a.v > b.v"
                    + " RIGHT JOIN d ON a.id = d.k WHERE a.ts IN '2024-01-05' ORDER BY a.id, bk, dk";
            assertMatchesReference(
                    nonEquiThenEquiInterval,
                    "SELECT a.id, a.bk, a.dk FROM (SELECT a.id, b.k bk, d.k dk, a.ts FROM a RIGHT JOIN b ON a.v > b.v"
                            + " RIGHT JOIN d ON a.id = d.k LIMIT 1_000_000_000) a WHERE a.ts IN '2024-01-05' ORDER BY a.id, a.bk, a.dk"
            );
            assertQuery(nonEquiThenEquiInterval)
                    .noLeakCheck()
                    .assertsPlanContaining(
                            "Nested Loop Right Join",
                            "Interval forward scan on: a",
                            "Filter filter: a.ts in "
                    );

            final String nonEquiThenEquiId = "SELECT a.id, b.k bk, d.k dk FROM a RIGHT JOIN b ON a.v > b.v"
                    + " RIGHT JOIN d ON a.id = d.k WHERE a.id > 0 ORDER BY a.id, bk, dk";
            assertMatchesReference(
                    nonEquiThenEquiId,
                    "SELECT a.id, a.bk, a.dk FROM (SELECT a.id, b.k bk, d.k dk FROM a RIGHT JOIN b ON a.v > b.v"
                            + " RIGHT JOIN d ON a.id = d.k LIMIT 1_000_000_000) a WHERE a.id > 0 ORDER BY a.id, a.bk, a.dk"
            );
            assertQuery(nonEquiThenEquiId)
                    .noLeakCheck()
                    .assertsPlanContaining("Nested Loop Right Join", "Filter filter: 0<a.id");

            // Nested subquery with inner equi RIGHT JOIN inside outer equi RIGHT JOIN:
            // both downgrade to Hash Join Light and 0<id runs once on a's scan (zero post-join Filter).
            final String nestedEqui = "SELECT sub.id, d.k FROM (SELECT a.id, a.s FROM a RIGHT JOIN b ON a.id = b.k) sub"
                    + " RIGHT JOIN d ON sub.id = d.k WHERE sub.id > 0 ORDER BY sub.id, d.k";
            assertMatchesReference(
                    nestedEqui,
                    "SELECT sub.id, sub.k FROM (SELECT sub.id, d.k FROM (SELECT a.id, a.s FROM a RIGHT JOIN b ON a.id = b.k) sub"
                            + " RIGHT JOIN d ON sub.id = d.k LIMIT 1_000_000_000) sub WHERE sub.id > 0 ORDER BY sub.id, sub.k"
            );
            final String nestedEquiPlan = explainPlan(nestedEqui);
            Assert.assertEquals(nestedEquiPlan, 2, countOccurrences(nestedEquiPlan, "Hash Join Light"));
            Assert.assertFalse(nestedEquiPlan, nestedEquiPlan.contains("Hash Right Outer Join"));
            Assert.assertFalse(nestedEquiPlan, nestedEquiPlan.contains("Filter filter:"));
            Assert.assertEquals(nestedEquiPlan, 1, countOccurrences(nestedEquiPlan, "0<id"));

            // Nested subquery with inner non-equi RIGHT JOIN inside outer equi RIGHT JOIN:
            // inner post-join filter enforces 0<a.id and propagates enforcement to outer join, which elides it.
            final String nestedNonEqui = "SELECT sub.id, d.k FROM (SELECT a.id, a.v, a.s FROM a RIGHT JOIN b ON a.v > b.v) sub"
                    + " RIGHT JOIN d ON sub.id = d.k WHERE sub.id > 0 ORDER BY sub.id, d.k";
            assertMatchesReference(
                    nestedNonEqui,
                    "SELECT sub.id, sub.k FROM (SELECT sub.id, d.k FROM (SELECT a.id, a.v, a.s FROM a RIGHT JOIN b ON a.v > b.v) sub"
                            + " RIGHT JOIN d ON sub.id = d.k LIMIT 1_000_000_000) sub WHERE sub.id > 0 ORDER BY sub.id, sub.k"
            );
            final String nestedNonEquiPlan = explainPlan(nestedNonEqui);
            Assert.assertTrue(nestedNonEquiPlan, nestedNonEquiPlan.contains("Nested Loop Right Join"));
            Assert.assertTrue(nestedNonEquiPlan, nestedNonEquiPlan.contains("Hash Join Light"));
            Assert.assertEquals(nestedNonEquiPlan, 1, countOccurrences(nestedNonEquiPlan, "0<a.id"));

            // Same nested non-equi with expensive md5: inner prunes md5, outer keeps md5 once.
            final String nestedNonEquiMd5 = "SELECT sub.id, d.k FROM (SELECT a.id, a.v, a.s FROM a RIGHT JOIN b ON a.v > b.v) sub"
                    + " RIGHT JOIN d ON sub.id = d.k WHERE md5(sub.s) IS NOT NULL ORDER BY sub.id, d.k";
            assertMatchesReference(
                    nestedNonEquiMd5,
                    "SELECT sub.id, sub.k FROM (SELECT sub.id, d.k, sub.s FROM (SELECT a.id, a.v, a.s FROM a RIGHT JOIN b ON a.v > b.v) sub"
                            + " RIGHT JOIN d ON sub.id = d.k LIMIT 1_000_000_000) sub WHERE md5(sub.s) IS NOT NULL ORDER BY sub.id, sub.k"
            );
            final String nestedNonEquiMd5Plan = explainPlan(nestedNonEquiMd5);
            Assert.assertEquals(nestedNonEquiMd5Plan, 1, countOccurrences(nestedNonEquiMd5Plan, "md5("));

            // Partial UNION ALL pushdown (second branch fenced by LIMIT) before RIGHT JOIN:
            final String partialUnion = "SELECT u.id, b.k FROM ("
                    + "SELECT id, ts FROM a UNION ALL SELECT id, ts FROM (SELECT id, ts FROM a LIMIT 100)"
                    + ") u RIGHT JOIN b ON u.id = b.k WHERE u.ts IN '2024-01-05' ORDER BY u.id, b.k";
            assertQuery(partialUnion)
                    .noLeakCheck()
                    .returns("""
                            id\tk
                            1\t1
                            1\t1
                            2\t2
                            2\t2
                            """);
            assertQuery(partialUnion)
                    .noLeakCheck()
                    .assertsPlanContaining("Hash Join Light");
            assertQuery(partialUnion)
                    .noLeakCheck()
                    .assertsPlanNotContaining("Filter filter: u.ts");

            // Keyless LEFT JOIN before RIGHT JOIN (OuterJoinNullCheck interaction):
            final String keylessLeftBeforeRight = "SELECT a.id, t1.k tk, b.k bk FROM a LEFT JOIN t1 ON true"
                    + " RIGHT JOIN b ON a.id = b.k WHERE a.id > 0 ORDER BY a.id, tk, bk";
            assertQuery(keylessLeftBeforeRight)
                    .noLeakCheck()
                    .returns("""
                            id\ttk\tbk
                            1\t1\t1
                            1\t2\t1
                            1\t5\t1
                            2\t1\t2
                            2\t2\t2
                            2\t5\t2
                            """);
            assertQuery(keylessLeftBeforeRight)
                    .noLeakCheck()
                    .assertsPlanContaining("Hash Join Light");
            assertQuery(keylessLeftBeforeRight)
                    .noLeakCheck()
                    .assertsPlanNotContaining("Hash Right Outer Join", "Filter filter: 0<a.id");
        });
    }

    @Test
    public void testDowngradedJoinsOnFiltersBindVariablesAndHeavyArrayFunctions() throws Exception {
        assertMemoryLeak(() -> {
            createRichTables();
            execute("CREATE TABLE d (k INT)");
            execute("INSERT INTO d VALUES (1), (2), (9)");

            // Equi RIGHT JOIN + non-equi ON predicate: downgraded to Hash Join Light + post-join ON filter,
            // with cheap WHERE predicate elided post-join.
            final String rightNonEquiOn = "SELECT a.id, b.k FROM a RIGHT JOIN b ON a.id = b.k AND a.v > b.v WHERE a.id > 0 ORDER BY a.id, b.k";
            assertMatchesReference(
                    rightNonEquiOn,
                    "SELECT a.id, a.k FROM (SELECT a.id, b.k FROM a RIGHT JOIN b ON a.id = b.k AND a.v > b.v LIMIT 1_000_000_000) a"
                            + " WHERE a.id > 0 ORDER BY a.id, a.k"
            );
            assertQuery(rightNonEquiOn)
                    .noLeakCheck()
                    .assertsPlanContaining("Hash Join Light", "Filter filter: b.v<a.v");
            assertQuery(rightNonEquiOn)
                    .noLeakCheck()
                    .assertsPlanNotContaining("0<a.id");

            // Constant-false and constant-true ON predicates on downgraded RIGHT and FULL joins (single & chained)
            for (String[] pair : new String[][]{
                    {
                            "SELECT a.id, b.k FROM a RIGHT JOIN b ON a.id = b.k AND false WHERE a.id > 0 ORDER BY a.id, b.k",
                            "SELECT a.id, a.k FROM (SELECT a.id, b.k FROM a RIGHT JOIN b ON a.id = b.k AND false LIMIT 1_000_000_000) a WHERE a.id > 0 ORDER BY a.id, a.k"
                    },
                    {
                            "SELECT a.id, b.k FROM a RIGHT JOIN b ON a.id = b.k AND true WHERE a.id > 0 ORDER BY a.id, b.k",
                            "SELECT a.id, a.k FROM (SELECT a.id, b.k FROM a RIGHT JOIN b ON a.id = b.k AND true LIMIT 1_000_000_000) a WHERE a.id > 0 ORDER BY a.id, a.k"
                    },
                    {
                            "SELECT a.id, b.k, d.k dk FROM a RIGHT JOIN b ON a.id = b.k AND false RIGHT JOIN d ON b.k = d.k WHERE a.id > 0 ORDER BY a.id, b.k, dk",
                            "SELECT a.id, a.k, a.dk FROM (SELECT a.id, b.k, d.k dk FROM a RIGHT JOIN b ON a.id = b.k AND false RIGHT JOIN d ON b.k = d.k LIMIT 1_000_000_000) a WHERE a.id > 0 ORDER BY a.id, a.k, a.dk"
                    },
                    {
                            "SELECT a.id, b.k FROM a FULL JOIN b ON a.id = b.k AND false WHERE a.id > 0 ORDER BY a.id, b.k",
                            "SELECT a.id, a.k FROM (SELECT a.id, b.k FROM a FULL JOIN b ON a.id = b.k AND false LIMIT 1_000_000_000) a WHERE a.id > 0 ORDER BY a.id, a.k"
                    },
                    {
                            "SELECT a.id, b.k FROM a FULL JOIN b ON a.id = b.k AND true WHERE a.id > 0 ORDER BY a.id, b.k",
                            "SELECT a.id, a.k FROM (SELECT a.id, b.k FROM a FULL JOIN b ON a.id = b.k AND true LIMIT 1_000_000_000) a WHERE a.id > 0 ORDER BY a.id, a.k"
                    },
            }) {
                assertMatchesReference(pair[0], pair[1]);
            }

            // Runtime-constant ON predicate ($1) on downgraded RIGHT and FULL joins, re-executed across true/false/true
            for (String joinType : new String[]{"RIGHT", "FULL"}) {
                final String rtSql = "SELECT a.id, b.k FROM a " + joinType + " JOIN b ON a.id = b.k AND $1 WHERE a.id > 0 ORDER BY a.id, b.k";
                final String expectedTrue = joinType.equals("RIGHT")
                        ? "id\tk\n1\t1\n2\t2\n"
                        : "id\tk\n1\t1\n2\t2\n3\tnull\n4\tnull\n";
                final String expectedFalse = joinType.equals("RIGHT")
                        ? "id\tk\n"
                        : "id\tk\n1\tnull\n2\tnull\n3\tnull\n4\tnull\n";
                assertQuery(rtSql)
                        .noLeakCheck()
                        .assertBinds(cases(
                                BindVarTuple.ok(joinType + " true", expectedTrue, s -> s.setBoolean(0, true)),
                                BindVarTuple.ok(joinType + " false", expectedFalse, s -> s.setBoolean(0, false)),
                                BindVarTuple.ok(joinType + " true again", expectedTrue, s -> s.setBoolean(0, true))
                        ));
            }
            bindVariableService.clear();

            // Mixed cheap + expensive (md5 and replace): cheap elided post-join, expensive kept post-join only
            for (String where : new String[]{
                    "a.id > 0 AND md5(a.s) IS NOT NULL",
                    "a.id > 0 AND replace(a.s, 'a', 'b') > ''",
                    "a.id > 0 AND lower(a.s) > ''",
                    "a.id > 0 AND to_str(a.ts, 'yyyy-MM-dd') > ''",
            }) {
                final String mixedSql = "SELECT a.id, b.k FROM a RIGHT JOIN b ON a.id = b.k WHERE " + where + " ORDER BY a.id, b.k";
                assertMatchesReference(mixedSql, equiRightJoinRef(where, " ORDER BY a.id, a.k"));
                final String plan = explainPlan(mixedSql);
                Assert.assertTrue(plan, plan.contains("Hash Join Light"));
                Assert.assertTrue(plan, plan.contains(EXPECTED_ASYNC_FILTER));
                Assert.assertEquals(plan, 1, countOccurrences(plan, "0<id"));
                Assert.assertFalse(plan, plan.contains("0<a.id"));
            }

            // Mixed cheap + volatile + non-null-rejecting siblings
            final String volatileWhere = "a.id > 0 AND a.c >= rnd_int(-1000000, -100000, 0)";
            final String volatileSql = "SELECT a.id, b.k FROM a RIGHT JOIN b ON a.id = b.k WHERE " + volatileWhere + " ORDER BY a.id, b.k";
            assertMatchesReference(volatileSql, equiRightJoinRef(volatileWhere, " ORDER BY a.id, a.k"));
            assertQuery(volatileSql)
                    .noLeakCheck()
                    .assertsPlanContaining("Hash Join Light", "rnd_int");
            assertQuery(volatileSql)
                    .noLeakCheck()
                    .assertsPlanNotContaining("0<a.id");

            // Downgraded RIGHT/FULL joins must not advertise ascending scan order (e.g., for sparkline)
            for (String sparklineSql : new String[]{
                    "SELECT sparkline(a.lat) FROM a RIGHT JOIN b ON a.id = b.k WHERE a.id > 0",
                    "SELECT sparkline(a.lat) FROM a FULL JOIN b ON a.id = b.k WHERE a.id > 0",
                    "SELECT sparkline(a.lat) FROM a FULL JOIN b ON a.id < b.k WHERE a.id > 0",
            }) {
                assertException(
                        sparklineSql,
                        7,
                        "sparkline() requires the base query to provide ascending designated timestamp order"
                );
            }

            final String nonNullRejWhere = "a.id > 0 AND a.c != 1";
            final String nonNullRejSibling = "SELECT a.id, b.k FROM a RIGHT JOIN b ON a.id = b.k WHERE " + nonNullRejWhere + " ORDER BY a.id, b.k";
            assertMatchesReference(nonNullRejSibling, equiRightJoinRef(nonNullRejWhere, " ORDER BY a.id, a.k"));
            assertQuery(nonNullRejSibling)
                    .noLeakCheck()
                    .assertsPlanContaining("Hash Join Light");
            assertQuery(nonNullRejSibling)
                    .noLeakCheck()
                    .assertsPlanNotContaining("Filter filter:");

            // Heavy array functions (array_sort, matmul): pruned on DIRECT, kept on AMPLIFIED
            execute("CREATE TABLE arr_a (id INT, arr DOUBLE[], m DOUBLE[][])");
            execute("INSERT INTO arr_a VALUES (1, ARRAY[3.0, 1.0, 2.0], ARRAY[[1.0, 2.0]]), (2, ARRAY[5.0, 4.0], ARRAY[[2.0, 1.0]]), (3, NULL, NULL)");
            for (String where : new String[]{
                    "array_sort(arr_a.arr)[1] >= 0",
                    "array_sort(arr_a.arr, true)[1] >= 0",
                    "array_sort(arr_a.arr, true, true)[1] >= 0",
            }) {
                final String directSql = "SELECT arr_a.id, b.k FROM arr_a RIGHT JOIN b ON arr_a.id = b.k WHERE " + where + " ORDER BY arr_a.id, b.k";
                assertQuery(directSql)
                        .noLeakCheck()
                        .returns("id\tk\n1\t1\n2\t2\n");
                final String directBelow = planFrom(directSql, "Hash Join Light");
                Assert.assertFalse(directSql + '\n' + directBelow, directBelow.contains("Filter"));

                final String ampSql = "SELECT arr_a.id, t1.k, b.k FROM arr_a CROSS JOIN t1 RIGHT JOIN b ON b.k = t1.k WHERE " + where + " ORDER BY arr_a.id, t1.k, b.k";
                final String ampBelow = planFrom(ampSql, "Cross Join");
                Assert.assertTrue(ampSql + '\n' + ampBelow, ampBelow.contains("Filter"));
            }
            // matmul paired with null-rejecting arr_a.id > 0: pruned on DIRECT scan (0<id kept), kept on AMPLIFIED scan
            final String matmulDirect = "SELECT arr_a.id, b.k FROM arr_a RIGHT JOIN b ON arr_a.id = b.k WHERE arr_a.id > 0 AND matmul(arr_a.m, ARRAY[[1.0], [1.0]])[1, 1] >= 0 ORDER BY arr_a.id, b.k";
            assertQuery(matmulDirect)
                    .noLeakCheck()
                    .returns("id\tk\n1\t1\n2\t2\n");
            final String matmulDirectBelow = planFrom(matmulDirect, "Hash Join Light");
            Assert.assertTrue(matmulDirectBelow, matmulDirectBelow.contains("0<id"));
            Assert.assertFalse(matmulDirectBelow, matmulDirectBelow.contains("matmul"));
            final String matmulAmp = "SELECT arr_a.id, t1.k, b.k FROM arr_a CROSS JOIN t1 RIGHT JOIN b ON b.k = t1.k WHERE arr_a.id > 0 AND matmul(arr_a.m, ARRAY[[1.0], [1.0]])[1, 1] >= 0 ORDER BY arr_a.id, t1.k, b.k";
            final String matmulAmpBelow = planFrom(matmulAmp, "Cross Join");
            Assert.assertTrue(matmulAmpBelow, matmulAmpBelow.contains("matmul"));
        });
    }

    @Test
    public void testCrossJoinSlaveRescannedVsMasterAmplified() throws Exception {
        assertMemoryLeak(() -> {
            createRichTables();
            // t0 is AMPLIFIED before CROSS JOIN t1 RIGHT JOIN b: keep expensive regex/md5 on t0 scan
            assertPlanAndMatchesReference(
                    "SELECT a.id, t1.k, b.k FROM a CROSS JOIN t1 RIGHT JOIN b ON b.k = t1.k WHERE a.s ~ '^alpha'",
                    "SELECT a.id, a.k, a.k1 FROM (SELECT a.id, t1.k, b.k AS k1, a.s FROM a CROSS JOIN t1 RIGHT JOIN b ON b.k = t1.k LIMIT 1_000_000_000) a WHERE a.s ~ '^alpha'",
                    "Cross Join",
                    true,
                    "s ~ ^alpha"
            );
            assertPlanAndMatchesReference(
                    "SELECT a.id, t1.k, b.k FROM a CROSS JOIN t1 RIGHT JOIN b ON b.k = t1.k WHERE md5(a.s) IS NOT NULL",
                    "SELECT a.id, a.k, a.k1 FROM (SELECT a.id, t1.k, b.k AS k1, a.s FROM a CROSS JOIN t1 RIGHT JOIN b ON b.k = t1.k LIMIT 1_000_000_000) a WHERE md5(a.s) IS NOT NULL",
                    "Cross Join",
                    true,
                    "md5(s) is not null"
            );

            // t1 is the slave of CROSS JOIN before RIGHT JOIN b (DIRECT): drop expensive md5 on t1,
            // while keeping cheap t1.k > 0 so CROSS JOIN does not multiply t0 by rejected t1 rows.
            final String crossSlaveMd5 = "SELECT a.id, t1.k, b.k FROM a CROSS JOIN t1 RIGHT JOIN b ON b.k = t1.k WHERE md5(t1.s) IS NOT NULL";
            assertMatchesReference(
                    crossSlaveMd5,
                    "SELECT t1.id, t1.k, t1.k1 FROM (SELECT a.id, t1.k, b.k AS k1, t1.s FROM a CROSS JOIN t1 RIGHT JOIN b ON b.k = t1.k LIMIT 1_000_000_000) t1 WHERE md5(t1.s) IS NOT NULL"
            );
            final String crossSlaveMd5Below = planFrom(crossSlaveMd5, "Cross Join");
            Assert.assertFalse(crossSlaveMd5Below, crossSlaveMd5Below.contains("md5("));

            final String crossSlaveId = "SELECT a.id, t1.k, b.k FROM a CROSS JOIN t1 RIGHT JOIN b ON b.k = t1.k WHERE t1.k > 0";
            assertMatchesReference(
                    crossSlaveId,
                    "SELECT t1.id, t1.k, t1.k1 FROM (SELECT a.id, t1.k, b.k AS k1 FROM a CROSS JOIN t1 RIGHT JOIN b ON b.k = t1.k LIMIT 1_000_000_000) t1 WHERE t1.k > 0"
            );
            final String crossSlaveIdBelow = planFrom(crossSlaveId, "Cross Join");
            Assert.assertTrue(crossSlaveIdBelow, crossSlaveIdBelow.contains("filter: 0<k"));

            // Interval scan on RESCANNED t1 is still preserved while residual md5 is dropped
            final String crossSlaveIntervalAndMd5 = "SELECT a.id, t1.k, b.k FROM a CROSS JOIN t1 RIGHT JOIN b ON b.k = t1.k"
                    + " WHERE t1.ts IN '2024-01-05' AND md5(t1.s) IS NOT NULL";
            assertMatchesReference(
                    crossSlaveIntervalAndMd5,
                    "SELECT t1.id, t1.k, t1.k1 FROM (SELECT a.id, t1.k, b.k AS k1, t1.s, t1.ts FROM a CROSS JOIN t1 RIGHT JOIN b ON b.k = t1.k LIMIT 1_000_000_000) t1"
                            + " WHERE t1.ts IN '2024-01-05' AND md5(t1.s) IS NOT NULL"
            );
            final String crossSlaveIntervalBelow = planFrom(crossSlaveIntervalAndMd5, "Cross Join");
            Assert.assertTrue(crossSlaveIntervalBelow, crossSlaveIntervalBelow.contains("Interval forward scan on: t1"));
            Assert.assertFalse(crossSlaveIntervalBelow, crossSlaveIntervalBelow.contains("md5("));

            // Non-equi INNER JOIN before RIGHT JOIN homogenizes to JOIN_CROSS: a is AMPLIFIED -> keeps regex
            assertPlanAndMatchesReference(
                    "SELECT a.id, t1.k, b.k FROM a JOIN t1 ON t1.k > a.id RIGHT JOIN b ON b.k = t1.k WHERE a.s ~ '^alpha'",
                    "SELECT a.id, a.k, a.k1 FROM (SELECT a.id, t1.k, b.k AS k1, a.s FROM a JOIN t1 ON t1.k > a.id RIGHT JOIN b ON b.k = t1.k LIMIT 1_000_000_000) a WHERE a.s ~ '^alpha'",
                    "Cross Join",
                    true,
                    "s ~ ^alpha"
            );

            // Keyed INNER JOIN before RIGHT JOIN: a is DIRECT -> drops md5, keeps cheap sibling
            final String keyedPrefix = "SELECT a.id, t1.k, b.k FROM a JOIN t1 ON t1.k = a.id RIGHT JOIN b ON b.k = a.id"
                    + " WHERE a.id > 0 AND md5(a.s) IS NOT NULL";
            assertMatchesReference(
                    keyedPrefix,
                    "SELECT a.id, a.k, a.k1 FROM (SELECT a.id, t1.k, b.k AS k1, a.s FROM a JOIN t1 ON t1.k = a.id RIGHT JOIN b ON b.k = a.id LIMIT 1_000_000_000) a"
                            + " WHERE a.id > 0 AND md5(a.s) IS NOT NULL"
            );
            final String keyedPrefixBelow = planFrom(keyedPrefix, "Hash Join Light");
            Assert.assertFalse(keyedPrefixBelow, keyedPrefixBelow.contains("md5("));
            Assert.assertTrue(keyedPrefixBelow, keyedPrefixBelow.contains("filter: 0<id"));
        });
    }

    @Test
    public void testDirectScanFilterPruningMultipleExpensiveConjunctsAndWorkerFilters() throws Exception {
        assertMemoryLeak(() -> {
            createRichTables();

            // Multiple expensive DIRECT conjuncts alone: all dropped -> no scan filter below RIGHT JOIN
            final String twoExpensiveWhere = "md5(a.s) IS NOT NULL AND a.s ~ '^alpha'";
            final String twoExpensive = "SELECT a.id, b.k FROM a RIGHT JOIN b ON a.id = b.k WHERE " + twoExpensiveWhere + " ORDER BY a.id, b.k";
            assertMatchesReference(twoExpensive, equiRightJoinRef(twoExpensiveWhere, " ORDER BY a.id, a.k"));
            final String twoExpensiveBelow = planFrom(twoExpensive, "Hash Join Light");
            Assert.assertFalse(twoExpensiveBelow, twoExpensiveBelow.contains("Filter") || twoExpensiveBelow.contains("md5(") || twoExpensiveBelow.contains(" ~ "));

            // Non-thread-safe NONE predicate + 1/2/3 cheap DIRECT conjuncts + expensive DIRECT conjunct
            // under parallel filter execution: exercises conjoin() building And/Ternary/Quaternary functions
            // and verifies compileWorkerFiltersConditionally() class identity assertion.
            final boolean origParallel = sqlExecutionContext.isParallelFilterEnabled();
            final int origJit = sqlExecutionContext.getJitMode();
            try {
                sqlExecutionContext.setParallelFilterEnabled(true);
                sqlExecutionContext.setJitMode(SqlJitMode.JIT_MODE_DISABLED);
                final String[] workerQueries = {
                        "SELECT sub.id, b.k FROM (SELECT id, c, v, s FROM a WHERE s ~ '^alpha') sub"
                                + " RIGHT JOIN b ON sub.id = b.k WHERE sub.id > 0 AND md5(sub.s) IS NOT NULL ORDER BY sub.id, b.k",
                        "SELECT sub.id, b.k FROM (SELECT id, c, v, s FROM a WHERE s ~ '^alpha') sub"
                                + " RIGHT JOIN b ON sub.id = b.k WHERE sub.id > 0 AND sub.c = 1 AND md5(sub.s) IS NOT NULL ORDER BY sub.id, b.k",
                        "SELECT sub.id, b.k FROM (SELECT id, c, v, s FROM a WHERE s ~ '^alpha') sub"
                                + " RIGHT JOIN b ON sub.id = b.k WHERE sub.id > 0 AND sub.c = 1 AND sub.v >= 100 AND md5(sub.s) IS NOT NULL ORDER BY sub.id, b.k",
                };
                for (String sql : workerQueries) {
                    assertQuery(sql)
                            .noLeakCheck()
                            .returns("id\tk\n1\t1\n");
                    final String below = planFrom(sql, "Hash Join Light");
                    Assert.assertFalse(below, below.contains("md5("));
                    Assert.assertTrue(below, below.contains("s ~ ^alpha") && below.contains("0<id"));
                }
            } finally {
                sqlExecutionContext.setParallelFilterEnabled(origParallel);
                sqlExecutionContext.setJitMode(origJit);
            }

            // Untyped bind variable ($1, ColumnType.UNDEFINED) inside AND alongside an expensive DIRECT copy:
            // compile before setting $1 (simulating PGWire PREPARE), then bind true/false and execute.
            bindVariableService.clear();
            final String untypedBindSql = "SELECT sub.id, b.k FROM (SELECT id, s FROM a WHERE $1 AND id > 0) sub"
                    + " RIGHT JOIN b ON sub.id = b.k WHERE md5(sub.s) IS NOT NULL ORDER BY sub.id, b.k";
            try (RecordCursorFactory factory = select(untypedBindSql)) {
                bindVariableService.setBoolean(0, true);
                assertFactory(factory)
                        .withContext(sqlExecutionContext)
                        .returns("id\tk\n1\t1\n2\t2\n");

                bindVariableService.setBoolean(0, false);
                assertFactory(factory)
                        .withContext(sqlExecutionContext)
                        .returns("id\tk\n");
            }
            bindVariableService.clear();

            // Error handling & leak safety when splitting AND:
            // 1) rhs DIRECT copy throws after lhs subquery compiled cleanly -> frees lhs without leaking
            execute("CREATE TABLE c_err (k INT, v INT)");
            execute("INSERT INTO c_err VALUES (1, 5), (4, 20)");
            final String rhsThrows = "SELECT sub.id, b.k FROM (SELECT id, s FROM a WHERE id >= (SELECT k FROM c_err WHERE v > 10 LIMIT 1)) sub"
                    + " RIGHT JOIN b ON sub.id = b.k WHERE sub.s ~ '['";
            assertException(rhsThrows, rhsThrows.indexOf("'['") + 1, "Unclosed character class");

            // 2) non-boolean NONE leaf inside split AND throws "boolean expression expected" at the leaf
            final String nonBoolLeaf = "SELECT sub.id, b.k FROM (SELECT id, s FROM a WHERE id) sub"
                    + " RIGHT JOIN b ON sub.id = b.k WHERE md5(sub.s) IS NOT NULL";
            assertException(nonBoolLeaf, nonBoolLeaf.indexOf("WHERE id") + 6, "boolean expression expected");

            // 3) left-to-right error ordering preserved when both inner NONE and outer DIRECT fail
            final String bothBad = "SELECT sub.id, b.k FROM (SELECT id, s FROM a WHERE s ~ '[') sub"
                    + " RIGHT JOIN b ON sub.id = b.k WHERE sub.s ~ '('";
            assertException(bothBad, bothBad.indexOf("'['") + 1, "Unclosed character class");
        });
    }

    @Test
    public void testDirectScanFilterPruningPreservesSiblingSubqueriesAcrossAllCallsites() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE a (id INT, s VARCHAR, sym SYMBOL, idx_sym SYMBOL INDEX, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("""
                    INSERT INTO a VALUES
                    (1, 'a_one',   's1', 's1', '2024-01-05T01:00:00.000000Z'),
                    (2, 'a_two',   's2', 's2', '2024-01-05T02:00:00.000000Z'),
                    (3, 'a_three', 's1', 's1', '2024-01-05T03:00:00.000000Z'),
                    (4, 'a_four',  's2', 's2', '2024-01-05T04:00:00.000000Z')
                    """);
            execute("CREATE TABLE t1 (id INT, v INT, s VARCHAR)");
            execute("INSERT INTO t1 VALUES (1, 1, 't1_one'), (2, 1, 't1_two'), (3, 1, 't1_three'), (4, 1, 't1_four')");
            execute("CREATE TABLE b (k INT)");
            execute("INSERT INTO b VALUES (1), (2), (3), (4), (5)");
            execute("CREATE TABLE c (k INT, v INT, sym SYMBOL, idx_sym SYMBOL INDEX, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("""
                    INSERT INTO c VALUES
                    (1, 5,  's1', 's1', '2024-01-05T01:00:00.000000Z'),
                    (4, 20, 's1', 's1', '2024-01-05T02:00:00.000000Z')
                    """);
            execute("CREATE TABLE c2 (idx_sym SYMBOL INDEX, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("""
                    INSERT INTO c2 VALUES
                    ('s1', '2024-01-05T01:00:00.000000Z'),
                    ('s2', '2024-01-06T01:00:00.000000Z')
                    """);
            execute("CREATE TABLE orders (id INT, sym SYMBOL, note VARCHAR)");
            execute("INSERT INTO orders VALUES (1, 'AAPL', 'BUY 100'), (2, 'DEAD', 'BUY 200'), (3, 'AAPL', 'SELL 50'), (4, 'DEAD', 'BUY 300')");
            execute("CREATE TABLE instruments (sym SYMBOL, active BOOLEAN)");
            execute("INSERT INTO instruments VALUES ('AAPL', true), ('DEAD', false)");
            execute("CREATE TABLE benchmarks (k INT)");
            execute("INSERT INTO benchmarks VALUES (1), (2), (9)");
            execute("""
                    CREATE VIEW active_orders_view AS (
                        SELECT id, sym, note FROM orders
                        WHERE sym IN (SELECT sym FROM instruments WHERE active = true)
                    )
                    """);

            // 1) generateJoins post-join filter callsite: derived LEFT JOIN + scalar WHERE subquery + RIGHT JOIN + md5
            final String postJoinSql = """
                    SELECT sub.id, sub.s, b.k
                    FROM (
                        SELECT a.id, t1.s
                        FROM a LEFT JOIN t1 ON a.id = t1.id
                        WHERE a.id + t1.v > (SELECT k FROM c WHERE c.v > 10 LIMIT 1)
                    ) sub
                    RIGHT JOIN b ON sub.id = b.k
                    WHERE md5(sub.s) IS NOT NULL
                    ORDER BY b.k, sub.id
                    """;
            assertQuery(postJoinSql)
                    .noLeakCheck()
                    .returns("id\ts\tk\n4\tt1_four\t4\n");
            final String postJoinBelow = planFrom(postJoinSql, "Hash Join Light");
            Assert.assertTrue(postJoinBelow, postJoinBelow.contains("10<v"));
            Assert.assertFalse(postJoinBelow, postJoinBelow.contains("md5("));

            // 2) generateFilter0 callsite: idiomatic CTE & VIEW with IN (SELECT ... WHERE ...) + FULL JOIN + ~
            final String cteSql = """
                    WITH active_orders AS (
                        SELECT id, sym, note FROM orders
                        WHERE sym IN (SELECT sym FROM instruments WHERE active = true)
                    )
                    SELECT o.id, b.k
                    FROM active_orders o FULL JOIN benchmarks b ON o.id = b.k
                    WHERE o.note ~ '^BUY'
                    ORDER BY o.id, b.k
                    """;
            assertQuery(cteSql)
                    .noLeakCheck()
                    .returns("id\tk\n1\t1\n");
            final String cteBelow = planFrom(cteSql, "Hash Left Outer Join Light");
            Assert.assertTrue(cteBelow, cteBelow.contains("filter: active"));
            Assert.assertFalse(cteBelow, cteBelow.contains("note ~ ^BUY"));

            final String viewSql = """
                    SELECT o.id, b.k
                    FROM active_orders_view o FULL JOIN benchmarks b ON o.id = b.k
                    WHERE o.note ~ '^BUY'
                    ORDER BY o.id, b.k
                    """;
            assertQuery(viewSql)
                    .noLeakCheck()
                    .returns("id\tk\n1\t1\n");

            // Also verify CTE under JIT=DISABLED and parallelFilter=false
            final int origJit = sqlExecutionContext.getJitMode();
            final boolean origParallel = sqlExecutionContext.isParallelFilterEnabled();
            try {
                sqlExecutionContext.setJitMode(SqlJitMode.JIT_MODE_DISABLED);
                sqlExecutionContext.setParallelFilterEnabled(false);
                assertQuery(cteSql)
                        .noLeakCheck()
                        .returns("id\tk\n1\t1\n");
            } finally {
                sqlExecutionContext.setJitMode(origJit);
                sqlExecutionContext.setParallelFilterEnabled(origParallel);
            }

            // 3) generateFilter0 callsite: scalar LATEST ON subquery (latestBy must not be cleared)
            final String latestOnSubqSql = """
                    SELECT sub.id, sub.s, b.k
                    FROM (
                        SELECT id, s FROM a
                        WHERE id >= (SELECT k FROM c LATEST ON ts PARTITION BY sym LIMIT 1)
                    ) sub
                    RIGHT JOIN b ON sub.id = b.k
                    WHERE md5(sub.s) IS NOT NULL
                    ORDER BY b.k, sub.id
                    """;
            assertQuery(latestOnSubqSql)
                    .noLeakCheck()
                    .returns("id\ts\tk\n4\ta_four\t4\n");
            final String latestOnBelow = planFrom(latestOnSubqSql, "Hash Join Light");
            Assert.assertTrue(latestOnBelow, latestOnBelow.contains("LatestBy"));
            Assert.assertFalse(latestOnBelow, latestOnBelow.contains("md5("));

            // 4) generateFilter0 callsite: scalar LATEST ON + WHERE subquery (both must survive)
            final String latestOnWhereSubqSql = """
                    SELECT sub.id, sub.s, b.k
                    FROM (
                        SELECT id, s FROM a
                        WHERE id >= (SELECT k FROM c WHERE v > 10 LATEST ON ts PARTITION BY sym LIMIT 1)
                    ) sub
                    RIGHT JOIN b ON sub.id = b.k
                    WHERE md5(sub.s) IS NOT NULL
                    ORDER BY b.k, sub.id
                    """;
            assertQuery(latestOnWhereSubqSql)
                    .noLeakCheck()
                    .returns("id\ts\tk\n4\ta_four\t4\n");
            final String latestOnWhereBelow = planFrom(latestOnWhereSubqSql, "Hash Join Light");
            Assert.assertTrue(latestOnWhereBelow, latestOnWhereBelow.contains("LatestBy") && latestOnWhereBelow.contains("10<v"));
            Assert.assertFalse(latestOnWhereBelow, latestOnWhereBelow.contains("md5("));

            // 5) generateFilter0 callsite: subquery with intrinsic timestamp interval (generateSelectChoose)
            final String intervalSubqSql = """
                    SELECT sub.id, sub.s, b.k
                    FROM (
                        SELECT id, s FROM a
                        WHERE id >= (SELECT k FROM c WHERE ts >= '2024-01-05T02:00:00.000000Z' LIMIT 1)
                    ) sub
                    RIGHT JOIN b ON sub.id = b.k
                    WHERE md5(sub.s) IS NOT NULL
                    ORDER BY b.k, sub.id
                    """;
            assertQuery(intervalSubqSql)
                    .noLeakCheck()
                    .returns("id\ts\tk\n4\ta_four\t4\n");
            final String intervalSubqBelow = planFrom(intervalSubqSql, "Hash Join Light");
            Assert.assertTrue(intervalSubqBelow, intervalSubqBelow.contains("Interval forward scan on: c"));
            Assert.assertFalse(intervalSubqBelow, intervalSubqBelow.contains("md5("));

            // 6) generateFilter0 callsite: IN (SELECT DISTINCT idx_sym ... WHERE ts ...)
            final String distinctSubqSql = """
                    SELECT sub.id, sub.sym, b.k
                    FROM (
                        SELECT id, s, sym FROM a
                        WHERE sym IN (SELECT DISTINCT idx_sym FROM c2 WHERE ts >= '2024-01-06T00:00:00.000000Z')
                    ) sub
                    RIGHT JOIN b ON sub.id = b.k
                    WHERE md5(sub.s) IS NOT NULL
                    ORDER BY b.k, sub.id
                    """;
            assertQuery(distinctSubqSql)
                    .noLeakCheck()
                    .returns("id\tsym\tk\n2\ts2\t2\n4\ts2\t4\n");
            final String distinctBelow = planFrom(distinctSubqSql, "Hash Join Light");
            Assert.assertTrue(distinctBelow, distinctBelow.contains("Interval forward scan on: c2"));
            Assert.assertFalse(distinctBelow, distinctBelow.contains("md5("));

            // 7) generateFilter0 callsite: scalar boolean subquery coerced inside split AND
            final String boolSubqFalseSql = """
                    SELECT sub.id, b.k
                    FROM (
                        SELECT id, s FROM a
                        WHERE (SELECT active FROM instruments WHERE sym = 'DEAD' LIMIT 1)
                    ) sub
                    RIGHT JOIN b ON sub.id = b.k
                    WHERE md5(sub.s) IS NOT NULL
                    ORDER BY b.k, sub.id
                    """;
            assertQuery(boolSubqFalseSql)
                    .noLeakCheck()
                    .returns("id\tk\n");

            final String boolSubqTrueSql = """
                    SELECT sub.id, b.k
                    FROM (
                        SELECT id, s FROM a
                        WHERE (SELECT active FROM instruments WHERE sym = 'AAPL' LIMIT 1) AND id = 4
                    ) sub
                    RIGHT JOIN b ON sub.id = b.k
                    WHERE md5(sub.s) IS NOT NULL
                    ORDER BY b.k, sub.id
                    """;
            assertQuery(boolSubqTrueSql)
                    .noLeakCheck()
                    .returns("id\tk\n4\t4\n");

            // 8) Shared CTE referenced in sibling subquery alongside expensive DIRECT copy
            final String sharedCteSql = """
                    WITH shared_c AS (
                        SELECT k, v FROM c WHERE v > 10
                    )
                    SELECT sub.id, b.k
                    FROM (
                        SELECT id, s FROM a
                        WHERE id >= (SELECT k FROM shared_c LIMIT 1)
                          AND id <= (SELECT max(k) FROM shared_c)
                    ) sub
                    RIGHT JOIN b ON sub.id = b.k
                    WHERE md5(sub.s) IS NOT NULL
                    ORDER BY b.k, sub.id
                    """;
            assertQuery(sharedCteSql)
                    .noLeakCheck()
                    .returns("id\tk\n4\t4\n");

            // 9) Nested re-entrant RIGHT JOIN + md5 inside sibling subquery
            final String reentrantSubqSql = """
                    SELECT sub.id, b.k
                    FROM (
                        SELECT id, s FROM a
                        WHERE id >= (
                            SELECT max(x.id) FROM a x RIGHT JOIN b y ON x.id = y.k
                            WHERE x.id < 3 AND md5(x.s) IS NOT NULL
                        )
                    ) sub
                    RIGHT JOIN b ON sub.id = b.k
                    WHERE md5(sub.s) IS NOT NULL
                    ORDER BY b.k, sub.id
                    """;
            assertQuery(reentrantSubqSql)
                    .noLeakCheck()
                    .returns("id\tk\n2\t2\n3\t3\n4\t4\n");
            final String reentrantPlan = explainPlan(reentrantSubqSql);
            Assert.assertEquals(reentrantPlan, 2, countOccurrences(reentrantPlan, "md5("));
            Assert.assertTrue(reentrantPlan, reentrantPlan.contains("id<3"));

            // 10) compileFilter(IntrinsicModel) callsite: indexed symbol lookup + scalar WHERE subquery + md5
            final String intrinsicSql = """
                    SELECT sub.id, sub.s, b.k
                    FROM (
                        SELECT id, s, idx_sym FROM a
                        WHERE idx_sym = 's2' AND id >= (SELECT k FROM c WHERE c.v > 10 LIMIT 1)
                    ) sub
                    RIGHT JOIN b ON sub.id = b.k
                    WHERE md5(sub.s) IS NOT NULL
                    ORDER BY b.k, sub.id
                    """;
            assertQuery(intrinsicSql)
                    .noLeakCheck()
                    .returns("id\ts\tk\n4\ta_four\t4\n");
            final String intrinsicBelow = planFrom(intrinsicSql, "Hash Join Light");
            Assert.assertTrue(intrinsicBelow, intrinsicBelow.contains("Index forward scan on: idx_sym") && intrinsicBelow.contains("10<v"));
            Assert.assertFalse(intrinsicBelow, intrinsicBelow.contains("md5("));

            // 11) tryGenerateSymbolPatternIndex callsite: adaptive symbol pattern + scalar WHERE subquery + md5
            final String adaptiveSql = """
                    SELECT sub.id, sub.s, b.k
                    FROM (
                        SELECT id, s, idx_sym FROM a
                        WHERE idx_sym ~ '^s' AND id >= (SELECT k FROM c WHERE c.v > 10 LIMIT 1)
                    ) sub
                    RIGHT JOIN b ON sub.id = b.k
                    WHERE md5(sub.s) IS NOT NULL
                    ORDER BY b.k, sub.id
                    """;
            assertQuery(adaptiveSql)
                    .noLeakCheck()
                    .returns("id\ts\tk\n4\ta_four\t4\n");
            final String adaptiveBelow = planFrom(adaptiveSql, "Hash Join Light");
            Assert.assertTrue(adaptiveBelow, adaptiveBelow.contains("AdaptiveSymbolPattern") && adaptiveBelow.contains("10<v"));
            Assert.assertFalse(adaptiveBelow, adaptiveBelow.contains("md5("));
        });
    }

    @Test
    public void testEquiRightJoinDropsExpensivePredicatesAlone() throws Exception {
        assertMemoryLeak(() -> {
            createRichTables();

            final String[] predicates = {
                    "md5(a.s) IS NOT NULL",
                    "md5(a.str) IS NOT NULL",
                    "md5(a.bin) IS NOT NULL",
                    "sha1(a.s) IS NOT NULL",
                    "sha1(a.str) IS NOT NULL",
                    "sha1(a.bin) IS NOT NULL",
                    "sha256(a.s) IS NOT NULL",
                    "sha256(a.str) IS NOT NULL",
                    "sha256(a.bin) IS NOT NULL",
                    "a.s ~ '[a-z]+[0-9]+'",
                    "a.str ~ '[a-z]+[0-9]+'",
                    "regexp_replace(a.s, '[0-9]+', 'X') > ''",
                    "regexp_replace(a.str, '[0-9]+', 'X') > ''",
                    "a.s LIKE '%a%1%'",
                    "a.s ILIKE '%A%1%'",
                    "a.str LIKE '%a%1%'",
                    "glob(a.str, '*a*1*')",
                    "json_extract(a.j, '$.k') = 'v1'",
                    "geo_distance_meters(a.lat, a.lon, 0.0, 0.0) < 500000",
                    "replace(a.s, 'a', 'b') > ''",
                    "replace(a.str, 'a', 'b') > ''",
                    "lower(a.s) > ''",
                    "lower(a.str) > ''",
                    "upper(a.s) > ''",
                    "upper(a.str) > ''",
                    "split_part(a.s, 'a', 1) > ''",
                    "split_part(a.str, 'a', 1) > ''",
                    "lpad(a.s, 10) > ''",
                    "lpad(a.s, 10, 'x') > ''",
                    "lpad(a.str, 10) > ''",
                    "lpad(a.str, 10, 'x') > ''",
                    "rpad(a.s, 10) > ''",
                    "rpad(a.s, 10, 'x') > ''",
                    "rpad(a.str, 10) > ''",
                    "rpad(a.str, 10, 'x') > ''",
                    "to_str(a.ts, 'yyyy-MM-dd') > ''",
                    "concat(a.s, a.s) > ''",
                    "concat(a.str, a.str) > ''",
                    "substring(a.s, 1, 3) > ''",
                    "substring(a.str, 1, 3) > ''",
                    "trim(a.s) > ''",
                    "ltrim(a.s) > ''",
                    "rtrim(a.s) > ''",
                    "trim(a.str) > ''",
                    "left(a.s, 3) > ''",
                    "right(a.s, 3) > ''",
                    "quote_ident(a.s) > ''",
                    "base64(a.bin, 16) > ''",
                    "a.c::string = '1'",
                    "a.str::double > 0",
                    "to_timestamp(a.s, 'yyyy-MM-dd') IS NOT NULL",
                    "to_date(a.str, 'yyyy-MM-dd') IS NOT NULL",
                    "strpos(a.s, 'a') > 0",
                    "strpos(a.str, 'a') > 0",
                    "a.s LIKE '%alpha1234%'",
                    "a.str ILIKE '%alpha%'",
                    "geo_within_radius_latlon(a.lat, a.lon, a.lat, a.lon, 100.0)",
            };

            for (String where : predicates) {
                final String sql = "SELECT a.id, b.k FROM a RIGHT JOIN b ON a.id = b.k WHERE " + where;
                assertMatchesReference(sql, equiRightJoinRef(where, ""));
                final String below = planFrom(sql, "Hash Join Light");
                Assert.assertFalse("Expected no scan filter below RIGHT JOIN for: " + sql + '\n' + below,
                        below.contains("Filter"));
            }

            // Bind-variable LIKE compiles to BindLikeStrFunction (regex-backed): dropped when paired with a.id > 0
            bindVariableService.clear();
            bindVariableService.setStr(0, "%a%1%");
            final String bindLikeWhere = "a.id > 0 AND a.s LIKE $1";
            final String bindLikeSql = "SELECT a.id, b.k FROM a RIGHT JOIN b ON a.id = b.k WHERE " + bindLikeWhere;
            assertMatchesReference(bindLikeSql, equiRightJoinRef(bindLikeWhere, ""));
            final String bindLikeBelow = planFrom(bindLikeSql, "Hash Join Light");
            Assert.assertTrue(bindLikeBelow, bindLikeBelow.contains("filter: 0<id"));
            Assert.assertFalse(bindLikeBelow, bindLikeBelow.contains("$1"));
        });
    }

    @Test
    public void testEquiRightJoinKeepsCheapPredicatesAndManyCheapConjuncts() throws Exception {
        assertMemoryLeak(() -> {
            createRichTables();

            // Cheap scalar, VARCHAR equality, SWAR LIKE, length(), static SYMBOL regex, passthroughs,
            // and SYMBOL->STRING cast stay on scan
            final String[][] cheapCases = {
                    {"a.id > 0", "filter: 0<id"},
                    {"a.s = 'alpha1'", "filter: s='alpha1'"},
                    {"a.s LIKE '%alpha%'", "filter: s like %alpha%"},
                    {"length(a.s) > 3", "filter: 3<length(s)"},
                    {"a.sym ~ '^s1'", "filter: sym ~ ^s1"},
                    {"a.sym::string = 's1'", "filter: sym::string='s1'"},
                    {"coalesce(a.s, 'z') = 'alpha1'", "coalesce(s,'z')='alpha1'"},
                    {"nullif(a.s, 'zzz') = 'alpha1'", "nullif(s,'zzz')='alpha1'"},
                    {"CASE WHEN a.id > 0 THEN a.s ELSE 'z' END = 'alpha1'", "case("},
                    {"(a.id::double + a.c::double) * 1.5 > 0", "Filter"},
            };
            for (String[] c : cheapCases) {
                final String sql = "SELECT a.id, b.k FROM a RIGHT JOIN b ON a.id = b.k WHERE " + c[0];
                assertMatchesReference(sql, equiRightJoinRef(c[0], ""));
                final String below = planFrom(sql, "Hash Join Light");
                Assert.assertTrue(sql + '\n' + below, below.contains(c[1]));
            }

            // Folded RuntimeConstFunction (to_timestamp($1, fmt) and strpos($1, 'a') cached once at init)
            // stays cheap on DIRECT scan — both as interval bound and inside scan Filter
            bindVariableService.clear();
            bindVariableService.setStr(0, "2024-01-05");
            final String foldedRtIntervalWhere = "a.id > 0 AND a.ts >= to_timestamp($1, 'yyyy-MM-dd')";
            final String foldedRtIntervalSql = "SELECT a.id, b.k FROM a RIGHT JOIN b ON a.id = b.k WHERE " + foldedRtIntervalWhere;
            assertMatchesReference(foldedRtIntervalSql, equiRightJoinRef(foldedRtIntervalWhere, ""));
            final String foldedRtIntervalBelow = planFrom(foldedRtIntervalSql, "Hash Join Light");
            Assert.assertTrue(foldedRtIntervalBelow, foldedRtIntervalBelow.contains("0<id"));
            Assert.assertTrue(foldedRtIntervalBelow, foldedRtIntervalBelow.contains("Interval forward scan on: a"));

            bindVariableService.clear();
            bindVariableService.setStr(0, "alpha");
            final String foldedRtFilterWhere = "a.id > 0 AND a.c >= strpos($1, 'a')";
            final String foldedRtFilterSql = "SELECT a.id, b.k FROM a RIGHT JOIN b ON a.id = b.k WHERE " + foldedRtFilterWhere;
            assertMatchesReference(foldedRtFilterSql, equiRightJoinRef(foldedRtFilterWhere, ""));
            final String foldedRtFilterBelow = planFrom(foldedRtFilterSql, "Hash Join Light");
            Assert.assertTrue(foldedRtFilterBelow, foldedRtFilterBelow.contains("0<id"));
            Assert.assertTrue(foldedRtFilterBelow, foldedRtFilterBelow.contains("strpos($0::string,'a')"));

            // 35-branch OR of cheap comparisons: additive subtree complexity >= 35 >= COMPLEXITY_GEO,
            // yet per-node own complexity is < COMPLEXITY_STRING_OP, so the OR stays on the DIRECT scan.
            final StringBuilder manyOr = new StringBuilder("(a.c = 1");
            for (int i = 2; i <= 35; i++) {
                manyOr.append(" OR a.c = ").append(i);
            }
            manyOr.append(')');
            final String manyOrWhere = manyOr.toString();
            final String manyOrSql = "SELECT a.id, b.k FROM a RIGHT JOIN b ON a.id = b.k WHERE " + manyOrWhere;
            assertMatchesReference(manyOrSql, equiRightJoinRef(manyOrWhere, ""));
            final String manyOrBelow = planFrom(manyOrSql, "Hash Join Light");
            Assert.assertTrue(manyOrBelow, manyOrBelow.contains("Filter"));
            Assert.assertTrue(manyOrBelow, manyOrBelow.contains("c=35"));

            // 35 cheap AND conjuncts: combined complexity >= 30, but each conjunct < 10, so NONE are dropped
            final StringBuilder manyCheap = new StringBuilder("a.id > 0");
            for (int i = 1; i <= 35; i++) {
                manyCheap.append(" AND a.c != ").append(-i);
            }
            final String manyCheapWhere = manyCheap.toString();
            final String manyCheapSql = "SELECT a.id, b.k FROM a RIGHT JOIN b ON a.id = b.k WHERE " + manyCheapWhere;
            assertMatchesReference(manyCheapSql, equiRightJoinRef(manyCheapWhere, ""));
            final String manyBelow = planFrom(manyCheapSql, "Hash Join Light");
            Assert.assertTrue(manyBelow, manyBelow.contains("Async JIT Filter") || manyBelow.contains("Filter"));
            Assert.assertTrue(manyBelow, manyBelow.contains("c!=-35"));

            // AMPLIFIED (CROSS JOIN prefix) still keeps concat/trim/cast-to-string on the scan to avoid O(|t1|) blowup
            for (String where : new String[]{
                    "concat(a.s, a.s) > ''",
                    "trim(a.s) > ''",
                    "a.c::string = '1'",
            }) {
                final String amplifiedSql = "SELECT a.id, b.k FROM a CROSS JOIN t1 RIGHT JOIN b ON b.k = t1.k WHERE " + where;
                final String amplifiedRef = "SELECT a.id, a.k FROM (SELECT a.id, b.k, a.c, a.s FROM a CROSS JOIN t1 RIGHT JOIN b ON b.k = t1.k LIMIT 1_000_000_000) a WHERE " + where;
                assertMatchesReference(amplifiedSql, amplifiedRef);
                final String ampBelow = planFrom(amplifiedSql, "Cross Join");
                Assert.assertTrue(amplifiedSql + '\n' + ampBelow, ampBelow.contains("Filter"));
            }
        });
    }

    @Test
    public void testEquiRightJoinKeepsCheapSiblingAndRecoversJit() throws Exception {
        assertMemoryLeak(() -> {
            createRichTables();

            final String[] predicates = {
                    "a.id > 0 AND md5(a.s) IS NOT NULL",
                    "md5(a.s) IS NOT NULL AND a.id > 0",
                    "a.id > 0 AND a.s ~ '[a-z]+[0-9]+'",
                    "a.id > 0 AND a.s !~ '^zzz$'",
                    "a.id > 0 AND a.str !~ '^zzz$'",
                    "a.id > 0 AND regexp_replace(a.s, '[0-9]+', 'X') != ''",
                    "a.id > 0 AND sha256(a.s) IS NOT NULL",
                    "a.id > 0 AND json_extract(a.j, '$.k') = 'v1'",
                    "a.id > 0 AND md5(a.s) IS NULL",
                    "a.id > 0 AND (md5(a.s) IS NOT NULL OR a.c = 1)",
                    "a.id > 0 AND concat(a.s, '_x', a.s) != ''",
                    "a.id > 0 AND substring(a.s, 1, 3) != ''",
                    "a.id > 0 AND trim(a.s) != ''",
                    "a.id > 0 AND coalesce(trim(a.s), 'z') > ''",
                    "a.id > 0 AND CASE WHEN a.c > 0 THEN concat(a.s, '_x') ELSE 'z' END > ''",
                    "a.id > 0 AND a.c::string != ''",
                    "a.id > 0 AND strpos(a.s, 'a') > 0",
                    "a.id > 0 AND to_timestamp(a.s, 'yyyy-MM-dd') IS NULL",
            };

            for (String where : predicates) {
                final String sql = "SELECT a.id, b.k FROM a RIGHT JOIN b ON a.id = b.k WHERE " + where;
                assertMatchesReference(sql, equiRightJoinRef(where, ""));
                final String below = planFrom(sql, "Hash Join Light");
                Assert.assertTrue("Expected JIT scan filter on cheap sibling for: " + sql + '\n' + below,
                        below.contains(EXPECTED_ASYNC_FILTER) && below.contains("filter: 0<id"));
                Assert.assertFalse("Expected expensive conjunct dropped from scan for: " + sql + '\n' + below,
                        below.contains("md5(") || below.contains("sha256(") || below.contains("regexp_replace")
                                || below.contains(" ~ ") || below.contains("!~") || below.contains("json_extract")
                                || below.contains("concat(") || below.contains("substring(") || below.contains("trim(")
                                || below.contains("::string") || below.contains("strpos(") || below.contains("to_timestamp("));
            }
        });
    }

    @Test
    public void testEquiRightJoinPreservesAccessPathsWithExpensiveSibling() throws Exception {
        assertMemoryLeak(() -> {
            createRichTables();

            // Timestamp interval scan + md5 -> interval scan kept, md5 dropped from scan
            final String intervalAndMd5Where = "a.ts IN '2024-01-05' AND md5(a.s) IS NOT NULL";
            final String intervalAndMd5 = "SELECT a.id, b.k FROM a RIGHT JOIN b ON a.id = b.k WHERE " + intervalAndMd5Where;
            assertMatchesReference(intervalAndMd5, equiRightJoinRef(intervalAndMd5Where, ""));
            final String intervalBelow = planFrom(intervalAndMd5, "Hash Join Light");
            Assert.assertTrue(intervalBelow, intervalBelow.contains("Interval forward scan on: a"));
            Assert.assertFalse(intervalBelow, intervalBelow.contains("md5("));

            // Indexed SYMBOL equality + md5 -> index scan kept, md5 dropped from residual filter
            final String idxEqAndMd5Where = "a.idx_sym = 's1' AND md5(a.s) IS NOT NULL";
            final String idxEqAndMd5 = "SELECT a.id, b.k FROM a RIGHT JOIN b ON a.id = b.k WHERE " + idxEqAndMd5Where;
            assertMatchesReference(idxEqAndMd5, equiRightJoinRef(idxEqAndMd5Where, ""));
            final String idxEqBelow = planFrom(idxEqAndMd5, "Hash Join Light");
            Assert.assertTrue(idxEqBelow, idxEqBelow.contains("Index forward scan on: idx_sym")
                    || idxEqBelow.contains("Covering Index"));
            Assert.assertFalse(idxEqBelow, idxEqBelow.contains("md5("));

            // Indexed static SYMBOL pattern scan + md5 -> pattern index kept, md5 dropped from residual
            final String idxPatAndMd5Where = "a.idx_sym ~ '^s1' AND md5(a.s) IS NOT NULL";
            final String idxPatAndMd5 = "SELECT a.id, b.k FROM a RIGHT JOIN b ON a.id = b.k WHERE " + idxPatAndMd5Where;
            assertMatchesReference(idxPatAndMd5, equiRightJoinRef(idxPatAndMd5Where, ""));
            final String idxPatBelow = planFrom(idxPatAndMd5, "Hash Join Light");
            Assert.assertTrue(idxPatBelow, idxPatBelow.contains("idx_sym ~ ^s1"));
            Assert.assertFalse(idxPatBelow, idxPatBelow.contains("md5("));
        });
    }

    @Test
    public void testExecutionModesJitOffParallelOffErrorsAndReentrancy() throws Exception {
        assertMemoryLeak(() -> {
            createRichTables();
            final int callerJitMode = sqlExecutionContext.getJitMode();
            try {
                for (int jitMode : new int[]{SqlJitMode.JIT_MODE_DISABLED, SqlJitMode.JIT_MODE_ENABLED}) {
                    for (boolean isParallel : new boolean[]{false, true}) {
                        sqlExecutionContext.setJitMode(jitMode);
                        sqlExecutionContext.setParallelFilterEnabled(isParallel);

                        // DIRECT expensive predicate dropped in ALL (jit, parallel) modes
                        final String directMd5Where = "md5(a.s) IS NOT NULL";
                        final String directMd5 = "SELECT a.id, b.k FROM a RIGHT JOIN b ON a.id = b.k WHERE " + directMd5Where;
                        assertMatchesReference(directMd5, equiRightJoinRef(directMd5Where, ""));
                        final String directMd5Below = planFrom(directMd5, "Hash Join Light");
                        Assert.assertFalse("jit=" + jitMode + ", parallel=" + isParallel + '\n' + directMd5Below,
                                directMd5Below.contains("Filter"));

                        // DIRECT cheap + expensive -> cheap kept, expensive dropped in ALL modes
                        final String directMixedWhere = "a.id > 0 AND md5(a.s) IS NOT NULL";
                        final String directMixed = "SELECT a.id, b.k FROM a RIGHT JOIN b ON a.id = b.k WHERE " + directMixedWhere;
                        assertMatchesReference(directMixed, equiRightJoinRef(directMixedWhere, ""));
                        final String directMixedBelow = planFrom(directMixed, "Hash Join Light");
                        Assert.assertTrue(directMixedBelow, directMixedBelow.contains("filter: 0<id"));
                        Assert.assertFalse(directMixedBelow, directMixedBelow.contains("md5("));

                        // RESCANNED dropped in ALL modes
                        final String nonEquiMd5 = "SELECT a.id, b.k FROM a RIGHT JOIN b ON a.v > b.v WHERE " + directMixedWhere;
                        assertMatchesReference(nonEquiMd5, nonEquiRightJoinRef(directMixedWhere));
                        final String nonEquiBelow = planFrom(nonEquiMd5, "Nested Loop Right Join");
                        Assert.assertFalse(nonEquiBelow, nonEquiBelow.contains("Filter"));
                    }
                }
            } finally {
                sqlExecutionContext.setJitMode(callerJitMode);
                sqlExecutionContext.setParallelFilterEnabled(configuration.isSqlParallelFilterEnabled());
            }

            // Invalid regex errors still surface cleanly at the pattern position for both DIRECT and RESCANNED
            final String badDirect = "SELECT a.id, b.k FROM a RIGHT JOIN b ON a.id = b.k WHERE a.id > 0 AND a.s ~ '['";
            assertException(badDirect, badDirect.indexOf("'['") + 1, "Unclosed character class");

            final String badRescanned = "SELECT a.id, b.k FROM a RIGHT JOIN b ON a.v > b.v WHERE a.id > 0 AND a.s ~ '['";
            assertException(badRescanned, badRescanned.indexOf("'['") + 1, "Unclosed character class");

            // Re-entrancy: a scalar subquery with its own RIGHT JOIN + md5 inside an outer RIGHT JOIN WHERE
            final String reentrant = "SELECT a.id, b.k FROM a RIGHT JOIN b ON a.id = b.k"
                    + " WHERE a.id > (SELECT min(x.id) - 1 FROM a x RIGHT JOIN b y ON x.id = y.k WHERE md5(x.s) IS NOT NULL)"
                    + " AND md5(a.s) IS NOT NULL";
            assertQuery(reentrant)
                    .noLeakCheck()
                    .noRandomAccess()
                    .returns("id\tk\n1\t1\n2\t2\n");
            final String reentrantPlan = explainPlan(reentrant);
            // Neither the outer RIGHT JOIN scan nor the inner RIGHT JOIN scan should run md5 on PageFrame
            final int firstOuterJoin = reentrantPlan.indexOf("Hash Join Light");
            Assert.assertTrue(reentrantPlan, firstOuterJoin > 0);
            // Count occurrences of md5( in the entire plan: should appear ONLY in the two post-join filters (2 times)
            Assert.assertEquals(reentrantPlan, 2, countOccurrences(reentrantPlan, "md5("));
        });
    }

    @Test
    public void testFullJoinEquiAndNonEquiDropsExpensivePredicates() throws Exception {
        assertMemoryLeak(() -> {
            createRichTables();

            // Equi FULL JOIN: drops md5 from scan (eliminates double evaluation), keeps cheap sibling
            final String equiFull = "SELECT a.id, b.k FROM a FULL JOIN b ON a.id = b.k WHERE a.id > 0 AND md5(a.s) IS NOT NULL";
            assertMatchesReference(
                    equiFull,
                    "SELECT a.id, a.k FROM (SELECT a.id, b.k, a.s FROM a FULL JOIN b ON a.id = b.k LIMIT 1_000_000_000) a"
                            + " WHERE a.id > 0 AND md5(a.s) IS NOT NULL"
            );
            final String equiFullBelow = planFrom(equiFull, "Hash Left Outer Join Light");
            Assert.assertTrue(equiFullBelow, equiFullBelow.contains(EXPECTED_ASYNC_FILTER) && equiFullBelow.contains("filter: 0<id"));
            Assert.assertFalse(equiFullBelow, equiFullBelow.contains("md5("));

            // Non-equi FULL JOIN: master is outer loop (DIRECT, scanned once), so keeps cheap sibling and drops md5
            final String nonEquiFullMixed = "SELECT a.id, b.k FROM a FULL JOIN b ON a.v > b.v WHERE a.id > 0 AND md5(a.s) IS NOT NULL";
            assertMatchesReference(
                    nonEquiFullMixed,
                    "SELECT a.id, a.k FROM (SELECT a.id, b.k, a.s FROM a FULL JOIN b ON a.v > b.v LIMIT 1_000_000_000) a"
                            + " WHERE a.id > 0 AND md5(a.s) IS NOT NULL"
            );
            final String nonEquiFullMixedBelow = planFrom(nonEquiFullMixed, "Nested Loop Left Join");
            Assert.assertTrue(nonEquiFullMixedBelow, nonEquiFullMixedBelow.contains("filter: 0<id"));
            Assert.assertFalse(nonEquiFullMixedBelow, nonEquiFullMixedBelow.contains("md5("));

            // Non-equi FULL JOIN with md5 alone -> no scan filter under Nested Loop Full Join
            final String nonEquiFullMd5 = "SELECT a.id, b.k FROM a FULL JOIN b ON a.v > b.v WHERE md5(a.s) IS NOT NULL";
            assertMatchesReference(
                    nonEquiFullMd5,
                    "SELECT a.id, a.k FROM (SELECT a.id, b.k, a.s FROM a FULL JOIN b ON a.v > b.v LIMIT 1_000_000_000) a"
                            + " WHERE md5(a.s) IS NOT NULL"
            );
            final String nonEquiFullMd5Below = planFrom(nonEquiFullMd5, "Nested Loop Left Join");
            Assert.assertFalse(nonEquiFullMd5Below, nonEquiFullMd5Below.contains("Filter"));
        });
    }

    @Test
    public void testFunctionComplexityOverrides() throws Exception {
        assertMemoryLeak(() -> {
            createRichTables();
            // Expensive functions >= COMPLEXITY_GEO (30)
            Assert.assertTrue(exprComplexity("md5(s) IS NOT NULL") >= Function.COMPLEXITY_HASH);
            Assert.assertTrue(exprComplexity("md5(str) IS NOT NULL") >= Function.COMPLEXITY_HASH);
            Assert.assertTrue(exprComplexity("md5(bin) IS NOT NULL") >= Function.COMPLEXITY_HASH);
            Assert.assertTrue(exprComplexity("sha1(s) IS NOT NULL") >= Function.COMPLEXITY_HASH);
            Assert.assertTrue(exprComplexity("sha1(bin) IS NOT NULL") >= Function.COMPLEXITY_HASH);
            Assert.assertTrue(exprComplexity("sha256(s) IS NOT NULL") >= Function.COMPLEXITY_HASH);
            Assert.assertTrue(exprComplexity("sha256(bin) IS NOT NULL") >= Function.COMPLEXITY_HASH);
            Assert.assertTrue(exprComplexity("s ~ '[a-z]+'") >= Function.COMPLEXITY_REGEX);
            Assert.assertTrue(exprComplexity("s !~ '[a-z]+'") >= Function.COMPLEXITY_REGEX);
            Assert.assertTrue(exprComplexity("str !~ '[a-z]+'") >= Function.COMPLEXITY_REGEX);
            Assert.assertTrue(exprComplexity("regexp_replace(s, 'a', 'b') != ''") >= Function.COMPLEXITY_REGEX);
            Assert.assertTrue(exprComplexity("s LIKE '%a%b%'") >= Function.COMPLEXITY_REGEX);
            Assert.assertTrue(exprComplexity("glob(str, '*a*')") >= Function.COMPLEXITY_REGEX);
            Assert.assertTrue(exprComplexity("json_extract(j, '$.k') = 'v1'") >= Function.COMPLEXITY_JSON);
            Assert.assertTrue(exprComplexity("geo_distance_meters(lat, lon, 0.0, 0.0) < 100") >= Function.COMPLEXITY_GEO);
            Assert.assertTrue(exprComplexity("replace(s, 'a', 'b') > ''") >= Function.COMPLEXITY_GEO);
            Assert.assertTrue(exprComplexity("replace(str, 'a', 'b') > ''") >= Function.COMPLEXITY_GEO);
            Assert.assertTrue(exprComplexity("lower(s) > ''") >= Function.COMPLEXITY_GEO);
            Assert.assertTrue(exprComplexity("lower(str) > ''") >= Function.COMPLEXITY_GEO);
            Assert.assertTrue(exprComplexity("upper(s) > ''") >= Function.COMPLEXITY_GEO);
            Assert.assertTrue(exprComplexity("upper(str) > ''") >= Function.COMPLEXITY_GEO);
            Assert.assertTrue(exprComplexity("split_part(s, 'a', 1) > ''") >= Function.COMPLEXITY_GEO);
            Assert.assertTrue(exprComplexity("split_part(str, 'a', 1) > ''") >= Function.COMPLEXITY_GEO);
            Assert.assertTrue(exprComplexity("split_part(str, 'a'::char, 1) > ''") >= Function.COMPLEXITY_GEO);
            Assert.assertTrue(exprComplexity("lpad(s, 10) > ''") >= Function.COMPLEXITY_GEO);
            Assert.assertTrue(exprComplexity("lpad(s, 10, 'x') > ''") >= Function.COMPLEXITY_GEO);
            Assert.assertTrue(exprComplexity("lpad(str, 10) > ''") >= Function.COMPLEXITY_GEO);
            Assert.assertTrue(exprComplexity("lpad(str, 10, 'x') > ''") >= Function.COMPLEXITY_GEO);
            Assert.assertTrue(exprComplexity("rpad(s, 10) > ''") >= Function.COMPLEXITY_GEO);
            Assert.assertTrue(exprComplexity("rpad(s, 10, 'x') > ''") >= Function.COMPLEXITY_GEO);
            Assert.assertTrue(exprComplexity("rpad(str, 10) > ''") >= Function.COMPLEXITY_GEO);
            Assert.assertTrue(exprComplexity("rpad(str, 10, 'x') > ''") >= Function.COMPLEXITY_GEO);
            Assert.assertTrue(exprComplexity("to_str(ts, 'yyyy-MM-dd') > ''") >= Function.COMPLEXITY_GEO);
            Assert.assertTrue(exprComplexity("to_str(ts::date, 'yyyy-MM-dd') > ''") >= Function.COMPLEXITY_GEO);
            Assert.assertTrue(exprComplexity("array_sort(ARRAY[lat, lon])[1] >= 0") >= Function.COMPLEXITY_GEO);
            Assert.assertTrue(exprComplexity("array_sort(ARRAY[lat, lon], true)[1] >= 0") >= Function.COMPLEXITY_GEO);
            Assert.assertTrue(exprComplexity("array_sort(ARRAY[lat, lon], true, true)[1] >= 0") >= Function.COMPLEXITY_GEO);
            Assert.assertTrue(exprComplexity("matmul(ARRAY[[lat, lon]], ARRAY[[lat], [lon]])[1, 1] >= 0") >= Function.COMPLEXITY_GEO);
            Assert.assertTrue(exprComplexity("geo_within_radius_latlon(lat, lon, lat, lon, 100.0)") >= Function.COMPLEXITY_GEO);

            // Variable-length producers, string/date parsers, and non-SWAR scans >= COMPLEXITY_STRING_OP (10)
            Assert.assertTrue(exprComplexity("concat(s, '_x') > ''") >= Function.COMPLEXITY_STRING_OP);
            Assert.assertTrue(exprComplexity("substring(s, 1, 3) > ''") >= Function.COMPLEXITY_STRING_OP);
            Assert.assertTrue(exprComplexity("substring(str, 1, 3) > ''") >= Function.COMPLEXITY_STRING_OP);
            Assert.assertTrue(exprComplexity("trim(s) > ''") >= Function.COMPLEXITY_STRING_OP);
            Assert.assertTrue(exprComplexity("ltrim(s) > ''") >= Function.COMPLEXITY_STRING_OP);
            Assert.assertTrue(exprComplexity("rtrim(s) > ''") >= Function.COMPLEXITY_STRING_OP);
            Assert.assertTrue(exprComplexity("trim(str) > ''") >= Function.COMPLEXITY_STRING_OP);
            Assert.assertTrue(exprComplexity("left(s, 3) > ''") >= Function.COMPLEXITY_STRING_OP);
            Assert.assertTrue(exprComplexity("right(s, 3) > ''") >= Function.COMPLEXITY_STRING_OP);
            Assert.assertTrue(exprComplexity("quote_ident(s) > ''") >= Function.COMPLEXITY_STRING_OP);
            Assert.assertTrue(exprComplexity("base64(bin, 16) > ''") >= Function.COMPLEXITY_STRING_OP);
            Assert.assertTrue(exprComplexity("c::string = '1'") >= Function.COMPLEXITY_STRING_OP);
            Assert.assertTrue(exprComplexity("str::double > 0") >= Function.COMPLEXITY_STRING_OP);
            Assert.assertTrue(exprComplexity("to_timestamp(s, 'yyyy-MM-dd') IS NOT NULL") >= Function.COMPLEXITY_STRING_OP);
            Assert.assertTrue(exprComplexity("to_timestamp(str, 'yyyy-MM-dd') IS NOT NULL") >= Function.COMPLEXITY_STRING_OP);
            Assert.assertTrue(exprComplexity("to_date(s, 'yyyy-MM-dd') IS NOT NULL") >= Function.COMPLEXITY_STRING_OP);
            Assert.assertTrue(exprComplexity("to_date(str, 'yyyy-MM-dd') IS NOT NULL") >= Function.COMPLEXITY_STRING_OP);
            Assert.assertTrue(exprComplexity("to_pg_date(s) IS NOT NULL") >= Function.COMPLEXITY_STRING_OP);
            Assert.assertTrue(exprComplexity("to_pg_date(str) IS NOT NULL") >= Function.COMPLEXITY_STRING_OP);
            Assert.assertTrue(exprComplexity("strpos(s, 'a') > 0") >= Function.COMPLEXITY_STRING_OP);
            Assert.assertTrue(exprComplexity("strpos(str, 'a') > 0") >= Function.COMPLEXITY_STRING_OP);
            Assert.assertTrue(exprComplexity("s LIKE '%alpha1234%'") >= Function.COMPLEXITY_STRING_OP);
            Assert.assertTrue(exprComplexity("str ILIKE '%alpha%'") >= Function.COMPLEXITY_STRING_OP);

            // Real DOUBLE[] column: O(N) reductions and array producers are expensive, while O(1) element/dim access stays cheap
            execute("CREATE TABLE a_arr (id INT, arr DOUBLE[], ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("INSERT INTO a_arr VALUES (1, ARRAY[1.0, 2.0, 3.0], '2024-01-05T01:00:00.000000Z'), (2, ARRAY[4.0, 5.0], '2024-01-05T02:00:00.000000Z')");
            for (String arrExpr : new String[]{
                    "array_sum(arr) > 0",
                    "array_avg(arr) > 0",
                    "array_min(arr) > 0",
                    "array_max(arr) > 0",
                    "array_count(arr) > 0",
                    "array_stddev(arr) >= 0",
                    "dot_product(arr, arr) > 0",
                    "array_position(arr, 1.0) > 0",
            }) {
                Assert.assertTrue(arrExpr, exprComplexityOn("a_arr", arrExpr) >= Function.COMPLEXITY_GEO);
            }
            for (String arrStrOpExpr : new String[]{
                    "insertion_point(arr, 2.0) > 0",
                    "array_cum_sum(arr)[1] > 0",
                    "array_reverse(arr)[1] > 0",
                    "(arr + arr)[1] > 0",
            }) {
                Assert.assertTrue(arrStrOpExpr, exprComplexityOn("a_arr", arrStrOpExpr) >= Function.COMPLEXITY_STRING_OP);
            }
            Assert.assertTrue(exprComplexityOn("a_arr", "arr[1] > 0") < Function.COMPLEXITY_STRING_OP);
            Assert.assertTrue(exprComplexityOn("a_arr", "dim_length(arr, 1) > 0") < Function.COMPLEXITY_STRING_OP);

            // DIRECT RIGHT JOIN over real array column drops array_sum and array_cum_sum while keeping cheap id > 0 on JIT scan
            for (String arrSql : new String[]{
                    "SELECT a.id, b.k FROM a_arr a RIGHT JOIN b ON a.id = b.k WHERE a.id > 0 AND array_sum(a.arr) > 0",
                    "SELECT a.id, b.k FROM a_arr a RIGHT JOIN b ON a.id = b.k WHERE a.id > 0 AND array_cum_sum(a.arr)[1] > 0",
            }) {
                final String arrBelow = planFrom(arrSql, "Hash Join Light");
                Assert.assertTrue(arrSql + '\n' + arrBelow, arrBelow.contains("filter: 0<id"));
                Assert.assertFalse(arrSql + '\n' + arrBelow, arrBelow.contains("array_sum") || arrBelow.contains("array_cum_sum"));
            }

            bindVariableService.clear();
            bindVariableService.setStr(0, "%a%");
            Assert.assertTrue(exprComplexity("s LIKE $1") >= Function.COMPLEXITY_REGEX);

            // Cheap functions < COMPLEXITY_STRING_OP (10)
            Assert.assertTrue(exprComplexity("id > 0") < Function.COMPLEXITY_STRING_OP);
            Assert.assertTrue(exprComplexity("s = 'alpha1'") < Function.COMPLEXITY_STRING_OP);
            Assert.assertTrue(exprComplexity("s LIKE '%alpha%'") < Function.COMPLEXITY_STRING_OP);
            Assert.assertTrue(exprComplexity("length(s) > 3") < Function.COMPLEXITY_STRING_OP);
            Assert.assertTrue(exprComplexity("sym ~ '^s1'") < Function.COMPLEXITY_STRING_OP);
            Assert.assertTrue(exprComplexity("sym::string = 's1'") < Function.COMPLEXITY_STRING_OP);
            Assert.assertTrue(exprComplexity("coalesce(s, 'z') = 'alpha1'") < Function.COMPLEXITY_STRING_OP);
            Assert.assertTrue(exprComplexity("nullif(s, 'z') = 'alpha1'") < Function.COMPLEXITY_STRING_OP);
            Assert.assertTrue(exprComplexity("CASE WHEN id > 0 THEN s ELSE 'z' END = 'alpha1'") < Function.COMPLEXITY_STRING_OP);
            Assert.assertTrue(exprComplexity("trim('  abc  ') = 'abc'") < Function.COMPLEXITY_STRING_OP);
        });
    }

    @Test
    public void testHashJoinGroupByFusedWithExpensiveDirectFilter() throws Exception {
        assertMemoryLeak(() -> {
            createRichTables();
            final String sql = "SELECT b.k, count(*) FROM a RIGHT JOIN b ON a.id = b.k"
                    + " WHERE a.id > 0 AND md5(a.s) IS NOT NULL GROUP BY b.k ORDER BY b.k";
            assertMatchesReference(
                    sql,
                    "SELECT a.k, count(*) FROM (SELECT a.id, b.k, a.s FROM a RIGHT JOIN b ON a.id = b.k LIMIT 1_000_000_000) a"
                            + " WHERE a.id > 0 AND md5(a.s) IS NOT NULL GROUP BY a.k ORDER BY a.k"
            );
            final String plan = explainPlan(sql);
            // md5 must appear only in the post-join filter, never on the scan of a
            Assert.assertEquals(plan, 1, countOccurrences(plan, "md5("));
        });
    }

    @Test
    public void testMultiRightJoinNullExtensionPrefersCheapNullRejector() throws Exception {
        assertMemoryLeak(() -> {
            createRichTables();
            execute("CREATE TABLE d (k INT)");
            execute("INSERT INTO d VALUES (1), (2), (NULL), (NULL)");

            final String multiRefPrefix = "SELECT count(*) FROM (SELECT a.c, a.s FROM a RIGHT JOIN b ON a.id = b.k RIGHT JOIN d ON a.c = d.k LIMIT 1_000_000_000) a WHERE ";

            // md5 is written FIRST, before cheap a.c > 0; both RIGHT JOINs are downgraded to INNER,
            // a's scan keeps 0<c only, neither intermediate nor final post-join filter repeats 0<a.c,
            // and md5 runs only once in the outermost post-join filter.
            final String sql = "SELECT count(*) FROM a RIGHT JOIN b ON a.id = b.k RIGHT JOIN d ON a.c = d.k"
                    + " WHERE md5(a.s) IS NOT NULL AND a.c > 0";
            assertMatchesReference(sql, multiRefPrefix + "md5(a.s) IS NOT NULL AND a.c > 0");
            final String plan = explainPlan(sql);
            Assert.assertEquals(plan, 1, countOccurrences(plan, "md5("));
            Assert.assertEquals(plan, 2, countOccurrences(plan, "Hash Join Light"));
            Assert.assertFalse(plan, plan.contains("Hash Right Outer Join"));
            Assert.assertFalse(plan, plan.contains("0<a.c"));
            Assert.assertTrue(plan, plan.contains("filter: 0<c"));

            // Also verify equality (resolved via isFalseOnNullRow, not hasNullRejectingOperand) beats earlier md5
            final String sqlEq = "SELECT count(*) FROM a RIGHT JOIN b ON a.id = b.k RIGHT JOIN d ON a.c = d.k"
                    + " WHERE md5(a.s) IS NOT NULL AND a.c = 1";
            assertMatchesReference(sqlEq, multiRefPrefix + "md5(a.s) IS NOT NULL AND a.c = 1");
            final String planEq = explainPlan(sqlEq);
            Assert.assertEquals(planEq, 1, countOccurrences(planEq, "md5("));
            Assert.assertEquals(planEq, 2, countOccurrences(planEq, "Hash Join Light"));
            Assert.assertFalse(planEq, planEq.contains("Hash Right Outer Join"));
            Assert.assertFalse(planEq, planEq.contains("a.c=1"));
            Assert.assertTrue(planEq, planEq.contains("filter: c=1"));

            // Also verify null-rejecting concat/trim written BEFORE cheap a.c > 0 still prefer cheap a.c > 0
            final String sqlConcat = "SELECT count(*) FROM a RIGHT JOIN b ON a.id = b.k RIGHT JOIN d ON a.c = d.k"
                    + " WHERE concat(a.s, a.s) > '' AND a.c > 0";
            assertMatchesReference(sqlConcat, multiRefPrefix + "concat(a.s, a.s) > '' AND a.c > 0");
            final String planConcat = explainPlan(sqlConcat);
            Assert.assertEquals(planConcat, 1, countOccurrences(planConcat, "concat("));
            Assert.assertEquals(planConcat, 2, countOccurrences(planConcat, "Hash Join Light"));
            Assert.assertFalse(planConcat, planConcat.contains("Hash Right Outer Join"));
            Assert.assertFalse(planConcat, planConcat.contains("0<a.c"));
            Assert.assertTrue(planConcat, planConcat.contains("filter: 0<c"));
        });
    }

    @Test
    public void testNonEquiRightJoinRescannedDropsPerRowFiltersKeepsIntrinsics() throws Exception {
        assertMemoryLeak(() -> {
            createRichTables();

            // Non-equi RIGHT JOIN: both expensive (md5) and cheap (a.id > 0) per-row scan copies are dropped
            for (String where : new String[]{
                    "md5(a.s) IS NOT NULL",
                    "a.id > 0",
                    "a.id > 0 AND md5(a.s) IS NOT NULL",
                    "a.s ~ '^alpha'",
            }) {
                final String sql = "SELECT a.id, b.k FROM a RIGHT JOIN b ON a.v > b.v WHERE " + where;
                assertMatchesReference(sql, nonEquiRightJoinRef(where));
                final String below = planFrom(sql, "Nested Loop Right Join");
                Assert.assertFalse("Expected no per-row scan filter under Nested Loop Right Join for: " + sql + '\n' + below,
                        below.contains("Filter"));
            }

            // Timestamp interval scan under Nested Loop Right Join IS preserved while residual md5 is dropped
            final String intervalAndMd5Where = "a.ts IN '2024-01-05' AND md5(a.s) IS NOT NULL";
            final String intervalAndMd5 = "SELECT a.id, b.k FROM a RIGHT JOIN b ON a.v > b.v WHERE " + intervalAndMd5Where;
            assertMatchesReference(intervalAndMd5, nonEquiRightJoinRef(intervalAndMd5Where));
            final String intervalBelow = planFrom(intervalAndMd5, "Nested Loop Right Join");
            Assert.assertTrue(intervalBelow, intervalBelow.contains("Interval forward scan on: a"));
            Assert.assertFalse(intervalBelow, intervalBelow.contains("md5("));

            // Indexed SYMBOL scan under Nested Loop Right Join IS preserved while residual md5 is dropped
            final String idxAndMd5Where = "a.idx_sym = 's1' AND md5(a.s) IS NOT NULL";
            final String idxAndMd5 = "SELECT a.id, b.k FROM a RIGHT JOIN b ON a.v > b.v WHERE " + idxAndMd5Where;
            assertMatchesReference(idxAndMd5, nonEquiRightJoinRef(idxAndMd5Where));
            final String idxBelow = planFrom(idxAndMd5, "Nested Loop Right Join");
            Assert.assertTrue(idxBelow, idxBelow.contains("Index forward scan on: idx_sym")
                    || idxBelow.contains("Covering Index"));
            Assert.assertFalse(idxBelow, idxBelow.contains("md5("));

            // Subquery on left of non-equi RIGHT JOIN inherits RESCANNED through moveWhereInsideSubQueries
            final String subqNonEqui = "SELECT s.id, b.k FROM (SELECT id, v, s FROM a) s RIGHT JOIN b ON s.v > b.v"
                    + " WHERE s.id > 0 AND md5(s.s) IS NOT NULL";
            assertMatchesReference(
                    subqNonEqui,
                    "SELECT s.id, s.k FROM (SELECT s.id, b.k, s.s FROM (SELECT id, v, s FROM a) s RIGHT JOIN b ON s.v > b.v LIMIT 1_000_000_000) s"
                            + " WHERE s.id > 0 AND md5(s.s) IS NOT NULL"
            );
            final String subqNonEquiBelow = planFrom(subqNonEqui, "Nested Loop Right Join");
            Assert.assertFalse(subqNonEquiBelow, subqNonEquiBelow.contains("Filter"));

            // Nested AMPLIFIED inner RIGHT JOIN inside a subquery under an outer RESCANNED non-equi RIGHT JOIN:
            // RESCANNED must stay stricter than AMPLIFIED so a's scan does not run md5 per outer row.
            final String nestedMonotonic = "SELECT sub.id, b2.k FROM ("
                    + "SELECT a.id, a.v, a.s FROM a CROSS JOIN t1 RIGHT JOIN b ON b.k = t1.k"
                    + ") sub RIGHT JOIN b b2 ON sub.v > b2.v WHERE md5(sub.s) IS NOT NULL";
            assertMatchesReference(
                    nestedMonotonic,
                    "SELECT sub.id, sub.k FROM (SELECT sub.id, b2.k, sub.s FROM ("
                            + "SELECT a.id, a.v, a.s FROM a CROSS JOIN t1 RIGHT JOIN b ON b.k = t1.k"
                            + ") sub RIGHT JOIN b b2 ON sub.v > b2.v LIMIT 1_000_000_000) sub WHERE md5(sub.s) IS NOT NULL"
            );
            final String nestedMonotonicBelow = planFrom(nestedMonotonic, "Nested Loop Right Join");
            Assert.assertFalse(nestedMonotonicBelow, nestedMonotonicBelow.contains("md5("));
        });
    }

    @Test
    public void testSubqueryCteViewUnionLatestOnAndUserOwnWhere() throws Exception {
        assertMemoryLeak(() -> {
            createRichTables();

            // Outer WHERE over subquery (moveWhereInsideSubQueries path)
            final String outerWhereSubq = "SELECT * FROM (SELECT a.id, a.s, b.k FROM a RIGHT JOIN b ON a.id = b.k)"
                    + " WHERE id > 0 AND md5(s) IS NOT NULL";
            assertMatchesReference(
                    outerWhereSubq,
                    "SELECT * FROM (SELECT a.id, a.s, b.k FROM a RIGHT JOIN b ON a.id = b.k LIMIT 1_000_000_000)"
                            + " WHERE id > 0 AND md5(s) IS NOT NULL"
            );
            final String outerWhereBelow = planFrom(outerWhereSubq, "Hash Join Light");
            Assert.assertTrue(outerWhereBelow, outerWhereBelow.contains(EXPECTED_ASYNC_FILTER) && outerWhereBelow.contains("filter: 0<id"));
            Assert.assertFalse(outerWhereBelow, outerWhereBelow.contains("md5("));

            // CTE wrapping RIGHT JOIN
            final String cteSql = "WITH j AS (SELECT a.id, a.s, b.k FROM a RIGHT JOIN b ON a.id = b.k)"
                    + " SELECT id, k FROM j WHERE md5(s) IS NOT NULL";
            assertMatchesReference(
                    cteSql,
                    "WITH j AS (SELECT a.id, a.s, b.k FROM a RIGHT JOIN b ON a.id = b.k LIMIT 1_000_000_000)"
                            + " SELECT id, k FROM j WHERE md5(s) IS NOT NULL"
            );
            final String cteBelow = planFrom(cteSql, "Hash Join Light");
            Assert.assertFalse(cteBelow, cteBelow.contains("md5("));

            // View wrapping RIGHT JOIN
            execute("CREATE VIEW v_rj AS (SELECT a.id, a.s, b.k FROM a RIGHT JOIN b ON a.id = b.k)");
            final String viewSql = "SELECT id, k FROM v_rj WHERE md5(s) IS NOT NULL";
            assertQuery(viewSql)
                    .noLeakCheck()
                    .noRandomAccess()
                    .returns("id\tk\n1\t1\n2\t2\n");
            final String viewBelow = planFrom(viewSql, "Hash Join Light");
            Assert.assertFalse(viewBelow, viewBelow.contains("md5("));

            // UNION ALL on left of RIGHT JOIN: md5 dropped from both branches
            final String unionSql = "SELECT u.id, b.k FROM (SELECT id, s FROM a UNION ALL SELECT id, s FROM a) u"
                    + " RIGHT JOIN b ON u.id = b.k WHERE u.id > 0 AND md5(u.s) IS NOT NULL";
            assertQuery(unionSql)
                    .noLeakCheck()
                    .noRandomAccess()
                    .returns("id\tk\n1\t1\n2\t2\n1\t1\n2\t2\n");
            final String unionBelow = planFrom(unionSql, "Hash Join Light");
            Assert.assertFalse(unionBelow, unionBelow.contains("md5("));
            Assert.assertTrue(unionBelow, unionBelow.contains("filter: 0<id"));

            // User's OWN WHERE md5(s) IS NOT NULL inside a subquery MUST be preserved (SCAN_FILTER_COPY_NONE)
            final String userOwnWhere = "SELECT sub.id, b.k FROM (SELECT id, s FROM a WHERE md5(s) IS NOT NULL) sub"
                    + " RIGHT JOIN b ON sub.id = b.k WHERE sub.id > 0";
            assertQuery(userOwnWhere)
                    .noLeakCheck()
                    .noRandomAccess()
                    .returns("id\tk\n1\t1\n2\t2\n");
            final String userOwnBelow = planFrom(userOwnWhere, "Hash Join Light");
            Assert.assertTrue(userOwnBelow, userOwnBelow.contains("md5(s) is not null"));

            // Timestamp offset (and_offset) pushdown through subquery + md5 sibling
            final String offsetSql = "SELECT sub.id, b.k FROM (SELECT id, s, dateadd('h', 1, ts) ts2 FROM a) sub"
                    + " RIGHT JOIN b ON sub.id = b.k WHERE sub.ts2 IN '2024-01-05' AND md5(sub.s) IS NOT NULL";
            assertQuery(offsetSql)
                    .noLeakCheck()
                    .noRandomAccess()
                    .returns("id\tk\n1\t1\n2\t2\n");
            final String offsetBelow = planFrom(offsetSql, "Hash Join Light");
            Assert.assertTrue(offsetBelow, offsetBelow.contains("Interval forward scan on: a"));
            Assert.assertFalse(offsetBelow, offsetBelow.contains("md5("));

            // LATEST BY (puts LATEST ON directly on tableModel -> postJoinWhereClause copy) before equi & non-equi RIGHT JOIN
            final String latestByEqui = "SELECT a.id, b.k FROM a LATEST BY sym"
                    + " RIGHT JOIN b ON a.id = b.k WHERE md5(a.s) IS NOT NULL";
            assertQuery(latestByEqui)
                    .noLeakCheck()
                    .noRandomAccess()
                    .returns("id\tk\n2\t2\n");
            final String latestByEquiBelow = planFrom(latestByEqui, "Hash Join Light");
            Assert.assertFalse(latestByEquiBelow, latestByEquiBelow.contains("md5("));

            final String latestByNonEqui = "SELECT a.id, b.k FROM a LATEST BY sym"
                    + " RIGHT JOIN b ON a.v > b.v WHERE a.id > 0 AND md5(a.s) IS NOT NULL";
            assertMatchesReference(
                    latestByNonEqui,
                    "SELECT a.id, a.k FROM (SELECT a.id, b.k, a.s FROM a LATEST BY sym RIGHT JOIN b ON a.v > b.v LIMIT 1_000_000_000) a"
                            + " WHERE a.id > 0 AND md5(a.s) IS NOT NULL"
            );
            final String latestByNonEquiBelow = planFrom(latestByNonEqui, "Nested Loop Right Join");
            Assert.assertFalse(latestByNonEquiBelow, latestByNonEquiBelow.contains("Filter filter:") || latestByNonEquiBelow.contains("md5(") || latestByNonEquiBelow.contains("0<id"));

            // LATEST ON subquery before equi & non-equi RIGHT JOIN
            final String latestOnEqui = "SELECT s.id, b.k FROM (SELECT * FROM a LATEST ON ts PARTITION BY sym) s"
                    + " RIGHT JOIN b ON s.id = b.k WHERE md5(s.s) IS NOT NULL";
            assertQuery(latestOnEqui)
                    .noLeakCheck()
                    .noRandomAccess()
                    .returns("id\tk\n2\t2\n");
            final String latestOnEquiBelow = planFrom(latestOnEqui, "Hash Join Light");
            Assert.assertFalse(latestOnEquiBelow, latestOnEquiBelow.contains("md5("));

            final String latestOnNonEqui = "SELECT s.id, b.k FROM (SELECT * FROM a LATEST ON ts PARTITION BY sym) s"
                    + " RIGHT JOIN b ON s.v > b.v WHERE s.id > 0 AND md5(s.s) IS NOT NULL";
            assertMatchesReference(
                    latestOnNonEqui,
                    "SELECT s.id, s.k FROM (SELECT s.id, b.k, s.s FROM (SELECT * FROM a LATEST ON ts PARTITION BY sym) s"
                            + " RIGHT JOIN b ON s.v > b.v LIMIT 1_000_000_000) s WHERE s.id > 0 AND md5(s.s) IS NOT NULL"
            );
            final String latestOnNonEquiBelow = planFrom(latestOnNonEqui, "Nested Loop Right Join");
            Assert.assertFalse(latestOnNonEquiBelow, latestOnNonEquiBelow.contains("Filter filter:") || latestOnNonEquiBelow.contains("md5(") || latestOnNonEquiBelow.contains("0<id"));
        });
    }

    @Test
    public void testParquetPartitionsWithDirectAndRescannedCopies() throws Exception {
        assertMemoryLeak(() -> {
            createRichTables();
            execute("ALTER TABLE a CONVERT PARTITION TO PARQUET WHERE ts >= 0");

            // Native Parquet partition: DIRECT drops md5 and keeps cheap JIT filter
            final String equiMixedWhere = "a.id > 0 AND md5(a.s) IS NOT NULL";
            final String equiMixed = "SELECT a.id, b.k FROM a RIGHT JOIN b ON a.id = b.k WHERE " + equiMixedWhere;
            assertMatchesReference(equiMixed, equiRightJoinRef(equiMixedWhere, ""));
            final String equiMixedBelow = planFrom(equiMixed, "Hash Join Light");
            Assert.assertTrue(equiMixedBelow, equiMixedBelow.contains("filter: 0<id"));
            Assert.assertFalse(equiMixedBelow, equiMixedBelow.contains("md5("));

            // Native Parquet partition: RESCANNED drops per-row filter but keeps interval scan
            final String nonEquiIntervalMd5Where = "a.ts IN '2024-01-05' AND md5(a.s) IS NOT NULL";
            final String nonEquiIntervalMd5 = "SELECT a.id, b.k FROM a RIGHT JOIN b ON a.v > b.v WHERE " + nonEquiIntervalMd5Where;
            assertMatchesReference(nonEquiIntervalMd5, nonEquiRightJoinRef(nonEquiIntervalMd5Where));
            final String nonEquiBelow = planFrom(nonEquiIntervalMd5, "Nested Loop Right Join");
            Assert.assertTrue(nonEquiBelow, nonEquiBelow.contains("Interval forward scan on: a"));
            Assert.assertFalse(nonEquiBelow, nonEquiBelow.contains("md5("));
        });
    }

    @Test
    public void testReadParquetWithRescannedJoinPushdown() throws Exception {
        assertMemoryLeak(() -> {
            final String savedInputRoot = inputRoot;
            final boolean savedParallel = sqlExecutionContext.isParallelReadParquetEnabled();
            final boolean savedPruning = sqlExecutionContext.isParquetRowGroupPruningEnabled();
            try {
                inputRoot = root;
                // 500 rows encoded into 5 row groups of 100 rows each (RG0: 1..100, ..., RG4: 401..500).
                execute("""
                        CREATE TABLE pq_src AS (
                            SELECT
                                CAST(x AS INT) AS id,
                                CAST(x AS INT) AS v,
                                CAST('str_' || x AS STRING) AS s,
                                CAST('vc_' || x AS VARCHAR) AS vc
                            FROM long_sequence(500)
                        )
                        """);
                execute("CREATE TABLE pq_right (k INT, v INT)");
                execute("INSERT INTO pq_right VALUES (1, 100), (2, 240), (3, 300), (4, NULL)");

                try (
                        Path path = new Path();
                        PartitionDescriptor partitionDescriptor = new PartitionDescriptor();
                        TableReader reader = engine.getReader("pq_src");
                        DirectLongList bloomCols = new DirectLongList(3, MemoryTag.NATIVE_DEFAULT)
                ) {
                    path.of(root).concat("pq_src.parquet");
                    PartitionEncoder.populateFromTableReader(reader, partitionDescriptor, 0);
                    bloomCols.add(0);
                    bloomCols.add(2);
                    bloomCols.add(3);
                    PartitionEncoder.encodeWithOptions(
                            partitionDescriptor,
                            path,
                            ParquetCompression.COMPRESSION_UNCOMPRESSED,
                            true,
                            false,
                            100,
                            0,
                            ParquetVersion.PARQUET_VERSION_V1,
                            bloomCols.getAddress(),
                            (int) bloomCols.size(),
                            0.01,
                            0.0,
                            -1,
                            -1L,
                            -1L
                    );
                    Assert.assertTrue(Files.exists(path.$()));
                }

                final String nativeSql = "SELECT a.id, b.k FROM pq_src a RIGHT JOIN pq_right b ON a.v > b.v WHERE a.id = 250 ORDER BY a.id, b.k";
                sink.clear();
                printSql(nativeSql);
                final String expected = sink.toString();

                for (boolean parallel : new boolean[]{true, false}) {
                    sqlExecutionContext.setParallelReadParquetEnabled(parallel);
                    sqlExecutionContext.setParquetRowGroupPruningEnabled(true);

                    // Pure RESCANNED non-equi RIGHT JOIN: strip per-row scan filter, keep Parquet row-group pruning.
                    final String pqSql = "SELECT p.id, b.k FROM read_parquet('pq_src.parquet') p"
                            + " RIGHT JOIN pq_right b ON p.v > b.v WHERE p.id = 250 ORDER BY p.id, b.k";
                    final String belowJoin = planFrom(pqSql, "Nested Loop Right Join");
                    final String expectedScan = parallel ? "parquet page frame scan" : "parquet file sequential scan";
                    Assert.assertTrue(belowJoin, belowJoin.contains(expectedScan));
                    Assert.assertFalse(belowJoin, belowJoin.contains("Filter filter:"));

                    assertQuery(pqSql)
                            .noLeakCheck()
                            .returns(expected);
                    // 4 skipped row groups * 4 right rows = 16 skipped row groups in a single pass.
                    Assert.assertEquals(16, countRowGroupsSkippedInSinglePass(pqSql));

                    // Non-pushable RESCANNED predicate extracts null pushdown conditions and matches native oracle.
                    final String regexSql = "SELECT p.id, b.k FROM read_parquet('pq_src.parquet') p"
                            + " RIGHT JOIN pq_right b ON p.v > b.v WHERE p.s ~ '^str_250$' ORDER BY p.id, b.k";
                    ParquetRowGroupFilter.resetRowGroupsSkipped();
                    assertQuery(regexSql)
                            .noLeakCheck()
                            .returns(expected);
                    Assert.assertEquals(0, ParquetRowGroupFilter.getRowGroupsSkipped());

                    // Mixed NONE + RESCANNED: RESCANNED extraction runs once and skips non-matching row groups
                    // even though the surviving NONE filter (v > 0) matches all 5 row groups.
                    final String mixedSql = "SELECT sub.id, b.k FROM (SELECT * FROM read_parquet('pq_src.parquet') WHERE v > 0) sub"
                            + " RIGHT JOIN pq_right b ON sub.v > b.v WHERE sub.id = 250 ORDER BY sub.id, b.k";
                    assertQuery(mixedSql)
                            .noLeakCheck()
                            .returns(expected);
                    Assert.assertEquals(parallel ? 4 : 16, countRowGroupsSkippedInSinglePass(mixedSql));

                    // Pruning disabled skips zero row groups and produces identical rows on both pure RESCANNED
                    // and mixed NONE + RESCANNED queries.
                    sqlExecutionContext.setParquetRowGroupPruningEnabled(false);
                    ParquetRowGroupFilter.resetRowGroupsSkipped();
                    assertQuery(pqSql)
                            .noLeakCheck()
                            .returns(expected);
                    assertQuery(mixedSql)
                            .noLeakCheck()
                            .returns(expected);
                    Assert.assertEquals(0, ParquetRowGroupFilter.getRowGroupsSkipped());
                    sqlExecutionContext.setParquetRowGroupPruningEnabled(true);

                    // Nested entity SELECT * with zero-column-ref outer WHERE must neither wipe RESCANNED
                    // Parquet pruning nor overwrite and leak native PushdownFilterCondition functions.
                    final String nestedNonDetSql = "SELECT t.id, b.k FROM ("
                            + "SELECT * FROM (SELECT * FROM read_parquet('pq_src.parquet')) s WHERE rnd_int(0, 10, 0) >= 0"
                            + ") t RIGHT JOIN pq_right b ON t.v > b.v WHERE t.id = 250 ORDER BY t.id, b.k";
                    assertQuery(nestedNonDetSql)
                            .noLeakCheck()
                            .returns(expected);
                    Assert.assertEquals(parallel ? 4 : 16, countRowGroupsSkippedInSinglePass(nestedNonDetSql));

                    bindVariableService.clear();
                    bindVariableService.setStr("j", "{\"k\":\"vc_250\"}");
                    final String nestedJsonSql = "SELECT t.id, b.k FROM ("
                            + "SELECT * FROM (SELECT * FROM read_parquet('pq_src.parquet')) s WHERE rnd_int(0, 10, 0) >= 0"
                            + ") t RIGHT JOIN pq_right b ON t.v > b.v"
                            + " WHERE t.id IS NOT NULL AND t.vc = json_extract(:j, '$.k') ORDER BY t.id, b.k";
                    assertQuery(nestedJsonSql)
                            .noLeakCheck()
                            .returns(expected);
                    Assert.assertTrue(countRowGroupsSkippedInSinglePass(nestedJsonSql) >= (parallel ? 3 : 12));

                    // Compile failure inside RESCANNED pushdown extraction frees factory cleanly with zero leak.
                    final String badSql = "SELECT sub.id, b.k FROM (SELECT * FROM read_parquet('pq_src.parquet') WHERE v = no_such_func(1)) sub"
                            + " RIGHT JOIN pq_right b ON sub.v > b.v WHERE sub.id > 0";
                    try {
                        printSql(badSql);
                        Assert.fail("Expected SqlException");
                    } catch (SqlException e) {
                        Assert.assertTrue(e.getMessage(), e.getMessage().contains("unknown function name"));
                    }
                }
            } finally {
                bindVariableService.clear();
                sqlExecutionContext.setParallelReadParquetEnabled(savedParallel);
                sqlExecutionContext.setParquetRowGroupPruningEnabled(savedPruning);
                inputRoot = savedInputRoot;
            }
        });
    }

    @Test
    public void testRuntimeConstAndBooleanSubQueryWorkerFilterParity() throws Exception {
        assertMemoryLeak(() -> {
            createRichTables();
            execute("CREATE TABLE flags (k INT, active BOOLEAN)");
            execute("INSERT INTO flags VALUES (1, true), (2, false)");

            final boolean origParallel = sqlExecutionContext.isParallelFilterEnabled();
            final int origJit = sqlExecutionContext.getJitMode();
            try {
                sqlExecutionContext.setParallelFilterEnabled(true);
                sqlExecutionContext.setJitMode(SqlJitMode.JIT_MODE_DISABLED);

                // 1) Two runtime-constant conjuncts + non-thread-safe DIRECT LIKE + cheap DIRECT copy:
                // reproduces the QuaternaryAndBooleanFunction vs TernaryAndBooleanFunction mismatch
                // between compileAndPruneDirectScanFilter()/conjoin() and FunctionParser worker clones.
                final String twoRuntimeConstSql = """
                        SELECT sub.id, b.k
                        FROM (
                            SELECT id, sym FROM a
                            WHERE ((id IS NULL AND false) OR $1 > 0)
                              AND ((id IS NULL AND false) OR $2 > 0)
                        ) sub
                        RIGHT JOIN b ON sub.id = b.k
                        WHERE sub.sym LIKE 's%' AND sub.id IS NOT NULL
                        ORDER BY sub.id, b.k
                        """;
                assertQuery(twoRuntimeConstSql)
                        .noLeakCheck()
                        .assertBinds(cases(
                                BindVarTuple.ok("null,null", "id\tk\n", s -> {
                                    s.setInt(0, Numbers.INT_NULL);
                                    s.setInt(1, Numbers.INT_NULL);
                                }),
                                BindVarTuple.ok("1,-1", "id\tk\n", s -> {
                                    s.setInt(0, 1);
                                    s.setInt(1, -1);
                                }),
                                BindVarTuple.ok("1,1", "id\tk\n1\t1\n2\t2\n", s -> {
                                    s.setInt(0, 1);
                                    s.setInt(1, 1);
                                }),
                                BindVarTuple.ok("-1,1", "id\tk\n", s -> {
                                    s.setInt(0, -1);
                                    s.setInt(1, 1);
                                }),
                                BindVarTuple.ok("1,1 again", "id\tk\n1\t1\n2\t2\n", s -> {
                                    s.setInt(0, 1);
                                    s.setInt(1, 1);
                                })
                        ));
                bindVariableService.clear();
                bindVariableService.setInt(0, Numbers.INT_NULL);
                bindVariableService.setInt(1, Numbers.INT_NULL);
                try (RecordCursorFactory factory = select(twoRuntimeConstSql)) {
                    for (int[] bindPair : new int[][]{{Numbers.INT_NULL, Numbers.INT_NULL}, {1, -1}, {1, 1}, {-1, 1}, {1, 1}}) {
                        bindVariableService.setInt(0, bindPair[0]);
                        bindVariableService.setInt(1, bindPair[1]);
                        assertFactoryStateSharedCount(factory, 1, false);
                    }
                }

                // 2) Three runtime-constant conjuncts + non-thread-safe DIRECT LIKE:
                // wraps TernaryAndBooleanFunction at the runtime-constant boundary identically.
                final String threeRuntimeConstSql = """
                        SELECT sub.id, b.k
                        FROM (
                            SELECT id, sym FROM a
                            WHERE ($1 > 0) AND ($2 > 0) AND ($1 + $2 > 1)
                        ) sub
                        RIGHT JOIN b ON sub.id = b.k
                        WHERE sub.sym LIKE 's%' AND sub.id IS NOT NULL
                        ORDER BY sub.id, b.k
                        """;
                bindVariableService.clear();
                bindVariableService.setInt(0, 1);
                bindVariableService.setInt(1, 1);
                assertQuery(threeRuntimeConstSql)
                        .noLeakCheck()
                        .returns("id\tk\n1\t1\n2\t2\n");
                assertStateSharedCount(threeRuntimeConstSql, 1, false);

                // 3) Bare scalar boolean subquery + non-thread-safe DIRECT LIKE:
                // BooleanSubQueryFunction must stay unwrapped during boundary folding so offerStateTo()
                // shares state for BOTH BooleanSubQueryFunction and ConstStartsWithStaticSymbolTableFunction.
                final String singleBoolSubqSql = """
                        SELECT sub.id, b.k
                        FROM (
                            SELECT id, sym FROM a
                            WHERE (SELECT active FROM flags WHERE k = 1 LIMIT 1)
                        ) sub
                        RIGHT JOIN b ON sub.id = b.k
                        WHERE sub.sym LIKE 's%'
                        ORDER BY sub.id, b.k
                        """;
                assertQuery(singleBoolSubqSql)
                        .noLeakCheck()
                        .returns("id\tk\n1\t1\n2\t2\n");
                assertStateSharedCount(singleBoolSubqSql, 2, true);

                // 4) Two runtime constants + bare scalar boolean subquery + non-thread-safe DIRECT LIKE:
                // CursorFunction must remain non-runtime-constant during boundary folding so the inner
                // ($1 > 0 AND $2 > 0) boundary matches FunctionParser and offerStateTo() shares both states.
                final String runtimeConstAndBoolSubqSql = """
                        SELECT sub.id, b.k
                        FROM (
                            SELECT id, sym FROM a
                            WHERE ($1 > 0)
                              AND ($2 > 0)
                              AND (SELECT active FROM flags WHERE k = 1 LIMIT 1)
                        ) sub
                        RIGHT JOIN b ON sub.id = b.k
                        WHERE sub.sym LIKE 's%' AND sub.id IS NOT NULL
                        ORDER BY sub.id, b.k
                        """;
                assertQuery(runtimeConstAndBoolSubqSql)
                        .noLeakCheck()
                        .assertBinds(cases(
                                BindVarTuple.ok("1,1", "id\tk\n1\t1\n2\t2\n", s -> {
                                    s.setInt(0, 1);
                                    s.setInt(1, 1);
                                }),
                                BindVarTuple.ok("0,1", "id\tk\n", s -> {
                                    s.setInt(0, 0);
                                    s.setInt(1, 1);
                                })
                        ));
                bindVariableService.clear();
                bindVariableService.setInt(0, 1);
                bindVariableService.setInt(1, 1);
                assertStateSharedCount(runtimeConstAndBoolSubqSql, 2, true);

                // 5) Two bare scalar boolean subqueries + non-thread-safe DIRECT LIKE:
                // both subqueries and LIKE must share state with worker clones.
                final String twoBoolSubqSql = """
                        SELECT sub.id, b.k
                        FROM (
                            SELECT id, sym FROM a
                            WHERE (SELECT active FROM flags WHERE k = 1 LIMIT 1)
                              AND (SELECT active FROM flags WHERE k = 1 LIMIT 1)
                        ) sub
                        RIGHT JOIN b ON sub.id = b.k
                        WHERE sub.sym LIKE 's%'
                        ORDER BY sub.id, b.k
                        """;
                assertQuery(twoBoolSubqSql)
                        .noLeakCheck()
                        .returns("id\tk\n1\t1\n2\t2\n");
                assertStateSharedCount(twoBoolSubqSql, 3, true);

                // 6) Non-boolean scalar subquery still fails immediately at the leaf before rhs DIRECT error.
                final String nonBoolSubqSql = """
                        SELECT sub.id, b.k
                        FROM (
                            SELECT id, s FROM a
                            WHERE (SELECT k FROM flags WHERE k = 1 LIMIT 1)
                        ) sub
                        RIGHT JOIN b ON sub.id = b.k
                        WHERE sub.s ~ '('
                        """;
                assertException(nonBoolSubqSql, nonBoolSubqSql.indexOf("SELECT k"), "boolean expression expected");
            } finally {
                bindVariableService.clear();
                sqlExecutionContext.setParallelFilterEnabled(origParallel);
                sqlExecutionContext.setJitMode(origJit);
            }
        });
    }

    @Test
    public void testDeepCheapPredicatesAtAndAboveComplexityMaxStayOnDirectScan() throws Exception {
        assertMemoryLeak(() -> {
            createRichTables();

            // 1. Flat 1,000-branch cheap OR of (a.id::double + a.c::double) = i:
            //    each branch has subtree complexity 10 (own <= COMPLEXITY_CAST = 3 < COMPLEXITY_STRING_OP),
            //    so aggregate complexity saturates at COMPLEXITY_MAX (10,000), yet per-node own complexity
            //    stays cheap and the DIRECT scan filter must stay on table `a`'s scan.
            final StringBuilder richOr = new StringBuilder("SELECT a.id, b.k FROM a RIGHT JOIN b ON a.id = b.k WHERE (");
            for (int i = 1; i <= 1_000; i++) {
                if (i > 1) {
                    richOr.append(" OR ");
                }
                richOr.append("(a.id::double + a.c::double) = ").append(i);
            }
            richOr.append(") ORDER BY a.id, b.k");
            final String richOrSql = richOr.toString();
            assertQuery(richOrSql)
                    .noLeakCheck()
                    .returns("id\tk\n1\t1\n2\t2\n");
            final String richOrPlan = explainPlan(richOrSql);
            final int richOrHjIdx = richOrPlan.indexOf("Hash Join Light");
            Assert.assertTrue(richOrPlan, richOrHjIdx >= 0);
            Assert.assertFalse("Expected post-join Filter elided for saturated cheap OR\n" + richOrPlan, richOrPlan.substring(0, richOrHjIdx).contains("Filter"));
            Assert.assertTrue("Expected DIRECT scan Filter kept for saturated cheap OR\n" + richOrPlan, richOrPlan.substring(richOrHjIdx).contains("Filter"));

            // 2. Same 1,000-branch saturated cheap OR plus an expensive leaf inside the OR:
            //    must still be detected as expensive and pruned off the DIRECT scan.
            final String richOrWithMd5Sql = richOrSql.replace(") ORDER BY", " OR md5(a.s) = 'deadbeef') ORDER BY");
            assertQuery(richOrWithMd5Sql)
                    .noLeakCheck()
                    .returns("id\tk\n1\t1\n2\t2\n");
            final String richOrWithMd5Plan = explainPlan(richOrWithMd5Sql);
            final int richOrMd5HjIdx = richOrWithMd5Plan.indexOf("Hash Join Light");
            Assert.assertTrue(richOrWithMd5Plan, richOrMd5HjIdx >= 0);
            Assert.assertTrue(richOrWithMd5Plan, richOrWithMd5Plan.substring(0, richOrMd5HjIdx).contains("Filter"));
            Assert.assertFalse(richOrWithMd5Plan, richOrWithMd5Plan.substring(richOrMd5HjIdx).contains("Filter"));

            // 3. Saturated cheap OR paired with an expensive sibling conjunct (AND md5(...)):
            //    cheap saturated OR stays on the DIRECT scan while md5 stays post-join only.
            final String richOrAndMd5Sql = richOrSql.replace(" ORDER BY", " AND md5(a.s) IS NOT NULL ORDER BY");
            assertQuery(richOrAndMd5Sql)
                    .noLeakCheck()
                    .returns("id\tk\n1\t1\n2\t2\n");
            final String richOrAndMd5Plan = explainPlan(richOrAndMd5Sql);
            final int richOrAndMd5HjIdx = richOrAndMd5Plan.indexOf("Hash Join Light");
            Assert.assertTrue(richOrAndMd5Plan, richOrAndMd5HjIdx >= 0);
            Assert.assertTrue(richOrAndMd5Plan, richOrAndMd5Plan.substring(0, richOrAndMd5HjIdx).contains("md5("));
            Assert.assertTrue(richOrAndMd5Plan, richOrAndMd5Plan.substring(richOrAndMd5HjIdx).contains("Filter"));
            Assert.assertFalse(richOrAndMd5Plan, richOrAndMd5Plan.substring(richOrAndMd5HjIdx).contains("md5("));

            // 4. Balanced 10,000-branch cheap OR of a.c = i (complexity == COMPLEXITY_MAX = 10,000):
            //    must stay on the DIRECT scan and elide the post-join filter.
            final StringBuilder balancedOr = new StringBuilder("SELECT a.id, b.k FROM a RIGHT JOIN b ON a.id = b.k WHERE ");
            appendBalancedOr(balancedOr, 1, Function.COMPLEXITY_MAX);
            balancedOr.append(" ORDER BY a.id, b.k");
            final String balancedOrSql = balancedOr.toString();
            assertQuery(balancedOrSql)
                    .noLeakCheck()
                    .returns("id\tk\n1\t1\n2\t2\n");
            final String balancedOrPlan = explainPlan(balancedOrSql);
            final int balancedOrHjIdx = balancedOrPlan.indexOf("Hash Join Light");
            Assert.assertTrue(balancedOrPlan, balancedOrHjIdx >= 0);
            Assert.assertFalse(balancedOrPlan, balancedOrPlan.substring(0, balancedOrHjIdx).contains("Filter"));
            Assert.assertTrue(balancedOrPlan, balancedOrPlan.substring(balancedOrHjIdx).contains("Filter"));

            // 5. Flat 10,000-arg coalesce(a.id, ..., a.id) = 1 (complexity == COMPLEXITY_MAX):
            //    must stay on the DIRECT scan and elide the post-join filter.
            final StringBuilder flatCoalesce = new StringBuilder("SELECT a.id, b.k FROM a RIGHT JOIN b ON a.id = b.k WHERE coalesce(a.id");
            for (int i = 1; i < Function.COMPLEXITY_MAX; i++) {
                flatCoalesce.append(", a.id");
            }
            flatCoalesce.append(") = 1 ORDER BY a.id, b.k");
            final String flatCoalesceSql = flatCoalesce.toString();
            assertQuery(flatCoalesceSql)
                    .noLeakCheck()
                    .returns("id\tk\n1\t1\n");
            final String flatCoalescePlan = explainPlan(flatCoalesceSql);
            final int flatCoalesceHjIdx = flatCoalescePlan.indexOf("Hash Join Light");
            Assert.assertTrue(flatCoalescePlan, flatCoalesceHjIdx >= 0);
            Assert.assertFalse(flatCoalescePlan, flatCoalescePlan.substring(0, flatCoalesceHjIdx).contains("Filter"));
            Assert.assertTrue(flatCoalescePlan, flatCoalescePlan.substring(flatCoalesceHjIdx).contains("Filter"));

            // 6. Right-deep coalesce(a.id + a.c, ...) crossing COMPLEXITY_MAX at N=2,499 (9,997 < 10,000)
            //    and N=2,500 (10,001 -> COMPLEXITY_MAX), and right-deep (a.id + ...) at N=3,400 (> COMPLEXITY_MAX):
            //    linear compile, kept on DIRECT scan, post-join filter elided, within default -Xss1m stack budget.
            for (int n : new int[]{2_499, 2_500}) {
                final StringBuilder deepCoalesce = new StringBuilder("SELECT a.id, b.k FROM a RIGHT JOIN b ON a.id = b.k WHERE ");
                for (int i = 0; i < n; i++) {
                    deepCoalesce.append("coalesce(a.id + a.c, ");
                }
                deepCoalesce.append("a.id");
                for (int i = 0; i < n; i++) {
                    deepCoalesce.append(')');
                }
                deepCoalesce.append(" = 2 ORDER BY a.id, b.k");
                final String sql = deepCoalesce.toString();
                assertQuery(sql)
                        .noLeakCheck()
                        .returns("id\tk\n1\t1\n");
                final String deepCoalescePlan = explainPlan(sql);
                final int deepCoalesceHjIdx = deepCoalescePlan.indexOf("Hash Join Light");
                Assert.assertTrue(deepCoalescePlan, deepCoalesceHjIdx >= 0);
                Assert.assertFalse(deepCoalescePlan, deepCoalescePlan.substring(0, deepCoalesceHjIdx).contains("Filter"));
                Assert.assertTrue(deepCoalescePlan, deepCoalescePlan.substring(deepCoalesceHjIdx).contains("Filter"));
            }

            final int addDepth = 3_400;
            final StringBuilder deepAdd = new StringBuilder("SELECT a.id, b.k FROM a RIGHT JOIN b ON a.id = b.k WHERE ");
            for (int i = 0; i < addDepth; i++) {
                deepAdd.append("(a.id + ");
            }
            deepAdd.append("a.id");
            for (int i = 0; i < addDepth; i++) {
                deepAdd.append(')');
            }
            deepAdd.append(" > 0 ORDER BY a.id, b.k");
            final String deepAddSql = deepAdd.toString();
            assertQuery(deepAddSql)
                    .noLeakCheck()
                    .returns("id\tk\n1\t1\n2\t2\n");
            final String deepAddPlan = explainPlan(deepAddSql);
            final int deepAddHjIdx = deepAddPlan.indexOf("Hash Join Light");
            Assert.assertTrue(deepAddPlan, deepAddHjIdx >= 0);
            Assert.assertFalse(deepAddPlan, deepAddPlan.substring(0, deepAddHjIdx).contains("Filter"));
            Assert.assertTrue(deepAddPlan, deepAddPlan.substring(deepAddHjIdx).contains("Filter"));
        });
    }

    @Test
    public void testFunctionParserRuntimeConstFastPathPreservesFoldingAndReentrancy() throws Exception {
        assertMemoryLeak(() -> {
            createRichTables();

            // Constant-arg runtime-constant function (today('UTC')) inside an expensive string op
            // (to_str + strpos): FunctionParser must detect runtime-constness on the all-const-args
            // node and fold strpos(...) into RuntimeConstFunction so it stays on the DIRECT scan.
            final String constArgRtWhere = "a.id > 0 AND a.c >= strpos(to_str(interval_start(today('UTC')), 'yyyy-MM-dd'), '-')";
            final String constArgRtSql = "SELECT a.id, b.k FROM a RIGHT JOIN b ON a.id = b.k WHERE " + constArgRtWhere + " ORDER BY a.id, b.k";
            assertMatchesReference(constArgRtSql, equiRightJoinRef(constArgRtWhere, " ORDER BY a.id, a.k"));
            final String constArgRtBelow = planFrom(constArgRtSql, "Hash Join Light");
            Assert.assertTrue(constArgRtBelow, constArgRtBelow.contains("strpos("));

            // 0-arg runtime-constant function (now()) inside expensive to_str + strpos:
            // must also fold into RuntimeConstFunction and stay on the DIRECT scan.
            final String zeroArgRtWhere = "a.id > 0 AND a.c >= strpos(to_str(now(), 'yyyy-MM-dd'), '-')";
            final String zeroArgRtSql = "SELECT a.id, b.k FROM a RIGHT JOIN b ON a.id = b.k WHERE " + zeroArgRtWhere + " ORDER BY a.id, b.k";
            assertMatchesReference(zeroArgRtSql, equiRightJoinRef(zeroArgRtWhere, " ORDER BY a.id, a.k"));
            final String zeroArgRtBelow = planFrom(zeroArgRtSql, "Hash Join Light");
            Assert.assertTrue(zeroArgRtBelow, zeroArgRtBelow.contains("strpos("));

            // Reentrant subquery parse inside a single outer expression containing $1: the nested
            // parseFunction() (which has no runtime-const leaves) must restore outer hasRuntimeConst=true
            // so the outer expression still folds its runtime-constant boundary correctly.
            bindVariableService.clear();
            bindVariableService.setStr(0, "alpha");
            final String reentrantWhere = "a.id > 0 AND (SELECT count() FROM t1) > 0 AND a.c >= strpos($1, 'a')";
            final String reentrantSql = "SELECT a.id, b.k FROM a RIGHT JOIN b ON a.id = b.k WHERE " + reentrantWhere + " ORDER BY a.id, b.k";
            assertMatchesReference(reentrantSql, equiRightJoinRef(reentrantWhere, " ORDER BY a.id, a.k"));
            final String reentrantBelow = planFrom(reentrantSql, "Hash Join Light");
            Assert.assertTrue(reentrantBelow, reentrantBelow.contains("strpos($0::string,'a')"));

            // Nested subquery inside the same parseFunction() call after a bind variable: outer
            // hasRuntimeConst=true must survive the nested parseFunction() and still fold the
            // outer runtime-constant boundary correctly.
            final String sameExprReentrantSql = "SELECT a.id, CASE WHEN (to_timestamp($1, 'yyyy-MM-dd') >= (SELECT min(ts) FROM t1) AND a.c >= strpos($1, '2')) THEN a.c + 1 ELSE a.c END x FROM a ORDER BY a.id";
            assertQuery(sameExprReentrantSql)
                    .noLeakCheck()
                    .expectSize()
                    .assertBinds(cases(BindVarTuple.ok("2024-01-06", """
                            id\tx
                            0\t0
                            1\t2
                            2\t3
                            3\tnull
                            4\t2
                            """, s -> s.setStr(0, "2024-01-06"))));

            // Nested subquery with a bind variable inside an outer expression with no runtime consts:
            // must compile and match reference cleanly after restoring hasRuntimeConst=false.
            bindVariableService.clear();
            bindVariableService.setInt(0, 1);
            final String innerBindWhere = "a.id > 0 AND a.c >= (SELECT count()::int FROM t1 WHERE k >= $1)";
            final String innerBindSql = "SELECT a.id, b.k FROM a RIGHT JOIN b ON a.id = b.k WHERE " + innerBindWhere + " ORDER BY a.id, b.k";
            assertMatchesReference(innerBindSql, equiRightJoinRef(innerBindWhere, " ORDER BY a.id, a.k"));
        });
    }

    @Test
    public void testIContainsAsciiStrLikeAndGeoWrappersScanFilterCost() throws Exception {
        assertMemoryLeak(() -> {
            createRichTables();
            execute("CREATE TABLE a_geo (id INT, c INT, v INT, s VARCHAR, str STRING, j VARCHAR, lat DOUBLE, lon DOUBLE, r DOUBLE, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("""
                    INSERT INTO a_geo VALUES
                    (1, 1, 100, 'AlphaNeedle12345_x', 'alpha_str_1', '{"lat":37.77,"lon":-122.42}', 37.77, -122.42, 10.0, '2024-01-05T01:00:00.000000Z'),
                    (2, 2, 200, 'beta_other_value',   'beta_str_2',  '{"lat":10.0,"lon":10.0}',     10.0,  10.0,   10.0, '2024-01-05T02:00:00.000000Z'),
                    (3, NULL, 300, NULL,               NULL,          NULL,                          NULL,  NULL,   NULL, '2024-01-05T03:00:00.000000Z'),
                    (4, 1, 400, 'prefix_ALPHANEEDLE12345', 'alpha_4', '{"lat":37.78,"lon":-122.41}', 37.78, -122.41, 10.0, '2024-01-06T01:00:00.000000Z')
                    """);

            // 1. Complexity checks: ASCII VARCHAR ILIKE, STRING LIKE, and all 5 geo wrappers over json_extract
            Assert.assertTrue(exprComplexityOn("a_geo", "s ILIKE '%alpha%'") >= Function.COMPLEXITY_STRING_OP);
            Assert.assertTrue(exprComplexityOn("a_geo", "s ILIKE '%alphaneedle12345%'") >= Function.COMPLEXITY_STRING_OP);
            Assert.assertTrue(exprComplexityOn("a_geo", "str LIKE '%alpha%'") >= Function.COMPLEXITY_STRING_OP);
            for (String expensiveGeo : new String[]{
                    "geo_within_radius_latlon(json_extract(j, '$.lat')::double, json_extract(j, '$.lon')::double, 37.77, -122.42, 100000.0)",
                    "within_box(json_extract(j, '$.lat')::double, json_extract(j, '$.lon')::double, 30.0, -130.0, 40.0, -110.0)",
                    "within_box(json_extract(j, '$.lat')::double, json_extract(j, '$.lon')::double, lat - 1.0, lon - 1.0, lat + 1.0, lon + 1.0)",
                    "within_radius(json_extract(j, '$.lat')::double, json_extract(j, '$.lon')::double, 37.77, -122.42, 10.0)",
                    "within_radius(json_extract(j, '$.lat')::double, json_extract(j, '$.lon')::double, lat, lon, r)",
            }) {
                Assert.assertTrue(expensiveGeo, exprComplexityOn("a_geo", expensiveGeo) >= Function.COMPLEXITY_JSON);
            }

            // 2. Equi RIGHT JOIN with cheap sibling a.id > 0: drops expensive predicate and recovers Async JIT Filter
            final String[] expensivePredicates = {
                    "a.s ILIKE '%alpha%'",
                    "a.s ILIKE '%alphaneedle12345%'",
                    "a.str LIKE '%alpha%'",
                    "geo_within_radius_latlon(json_extract(a.j, '$.lat')::double, json_extract(a.j, '$.lon')::double, 37.77, -122.42, 100000.0)",
                    "within_box(json_extract(a.j, '$.lat')::double, json_extract(a.j, '$.lon')::double, 30.0, -130.0, 40.0, -110.0)",
                    "within_box(json_extract(a.j, '$.lat')::double, json_extract(a.j, '$.lon')::double, a.lat - 1.0, a.lon - 1.0, a.lat + 1.0, a.lon + 1.0)",
                    "within_radius(json_extract(a.j, '$.lat')::double, json_extract(a.j, '$.lon')::double, 37.77, -122.42, 10.0)",
                    "within_radius(json_extract(a.j, '$.lat')::double, json_extract(a.j, '$.lon')::double, a.lat, a.lon, a.r)",
            };
            for (String pred : expensivePredicates) {
                final String sql = "SELECT a.id, b.k FROM a_geo a RIGHT JOIN b ON a.id = b.k WHERE a.id > 0 AND " + pred + " ORDER BY a.id, b.k";
                final String refSql = "SELECT a.id, a.k FROM ("
                        + "SELECT a.id, b.k, a.s, a.str, a.j, a.lat, a.lon, a.r FROM a_geo a RIGHT JOIN b ON a.id = b.k LIMIT 1_000_000_000"
                        + ") a WHERE a.id > 0 AND " + pred + " ORDER BY a.id, a.k";
                assertMatchesReference(sql, refSql);

                final String below = planFrom(sql, "Hash Join Light");
                Assert.assertTrue("Expected JIT scan filter on cheap sibling for: " + sql + '\n' + below,
                        below.contains(EXPECTED_ASYNC_FILTER) && below.contains("filter: 0<id"));
                Assert.assertFalse("Expected expensive predicate pruned from scan for: " + sql + '\n' + below,
                        below.contains("ilike") || below.contains("like") || below.contains("json_extract")
                                || below.contains("within_box") || below.contains("within_radius")
                                || below.contains("geo_within_radius_latlon"));
            }

            // 3. Plain-column geo wrappers and cheap arithmetic stay cheap on DIRECT scan (no additive false positive)
            for (String cheapGeo : new String[]{
                    "geo_within_radius_latlon(a.lat, a.lon, 37.77, -122.42, 100000.0)",
                    "within_box(a.lat, a.lon, 30.0, -130.0, 40.0, -110.0)",
                    "within_box(a.lat + 1.0, a.lon + 1.0, a.lat - 1.0, a.lon - 1.0, a.lat + 2.0, a.lon + 2.0)",
                    "within_radius(a.lat, a.lon, 37.77, -122.42, 10.0)",
                    "within_radius(a.lat, a.lon, a.lat, a.lon, a.r)",
            }) {
                final String sql = "SELECT a.id, b.k FROM a_geo a RIGHT JOIN b ON a.id = b.k WHERE " + cheapGeo + " ORDER BY a.id, b.k";
                final String below = planFrom(sql, "Hash Join Light");
                Assert.assertTrue("Expected plain-column geo predicate to stay on scan for: " + sql + '\n' + below,
                        below.contains("Filter"));
            }

            // 4. Conditional Filter: expensive predicate is NOT duplicated onto scan below Hash Right Outer Join
            bindVariableService.clear();
            bindVariableService.setInt(0, 1);
            for (String condPred : new String[]{
                    "NOT (a.s ILIKE '%alphaneedle12345%')",
                    "(geo_within_radius_latlon(json_extract(a.j, '$.lat')::double, json_extract(a.j, '$.lon')::double, 37.77, -122.42, 100000.0) OR a.id IS NULL)",
                    "(within_box(json_extract(a.j, '$.lat')::double, json_extract(a.j, '$.lon')::double, 30.0, -130.0, 40.0, -110.0) OR a.id IS NULL)",
                    "(within_radius(json_extract(a.j, '$.lat')::double, json_extract(a.j, '$.lon')::double, 37.77, -122.42, 10.0) OR a.id IS NULL)",
            }) {
                final String sql = "SELECT a.id, b.k FROM a_geo a RIGHT JOIN b ON a.id = b.k WHERE a.c >= $1 AND " + condPred + " ORDER BY a.id, b.k";
                final String refSql = "SELECT a.id, a.k FROM ("
                        + "SELECT a.id, b.k, a.c, a.s, a.j FROM a_geo a RIGHT JOIN b ON a.id = b.k LIMIT 1_000_000_000"
                        + ") a WHERE a.c >= $1 AND " + condPred + " ORDER BY a.id, a.k";
                assertMatchesReference(sql, refSql);

                final String below = planFrom(sql, "Hash Right Outer Join Light");
                Assert.assertTrue(below, below.contains("Conditional Filter"));
                final int guardLineEnd = below.indexOf('\n', below.indexOf("Conditional Filter"));
                Assert.assertTrue(below, guardLineEnd > 0);
                final String belowConditional = below.substring(guardLineEnd);
                Assert.assertTrue("Expected JIT filter on cheap c>=$0::int below Conditional Filter for: " + sql + '\n' + below,
                        belowConditional.contains(EXPECTED_ASYNC_FILTER) && belowConditional.contains("filter: c>=$0::int"));
                Assert.assertFalse("Expensive predicate leaked into Conditional Filter scan for: " + sql + '\n' + below,
                        belowConditional.contains("ilike") || belowConditional.contains("json_extract")
                                || belowConditional.contains("within_box") || belowConditional.contains("within_radius")
                                || belowConditional.contains("geo_within_radius_latlon"));
            }

            // 5. Chained non-equi + equi RIGHT JOIN: prefers cheap a.id > 0 over earlier expensive null-rejector
            execute("CREATE TABLE d_geo (k INT)");
            execute("INSERT INTO d_geo VALUES (1), (2), (NULL)");
            for (String chainedPred : new String[]{
                    "a.s ILIKE '%alphaneedle12345%'",
                    "geo_within_radius_latlon(json_extract(a.j, '$.lat')::double, json_extract(a.j, '$.lon')::double, 37.77, -122.42, 100000.0)",
                    "within_box(json_extract(a.j, '$.lat')::double, json_extract(a.j, '$.lon')::double, 30.0, -130.0, 40.0, -110.0)",
            }) {
                final String sql = "SELECT a.id, b.k, d.k FROM a_geo a RIGHT JOIN b ON a.v > b.v RIGHT JOIN d_geo d ON a.id = d.k"
                        + " WHERE " + chainedPred + " AND a.id > 0 ORDER BY a.id, b.k, d.k";
                final String refSql = "SELECT a.id, a.k, a.k1 FROM ("
                        + "SELECT a.id, b.k, d.k AS k1, a.s, a.j FROM a_geo a RIGHT JOIN b ON a.v > b.v RIGHT JOIN d_geo d ON a.id = d.k LIMIT 1_000_000_000"
                        + ") a WHERE " + chainedPred + " AND a.id > 0 ORDER BY a.id, a.k, a.k1";
                assertMatchesReference(sql, refSql);

                final String plan = explainPlan(sql);
                final String marker = chainedPred.contains("ILIKE")
                        ? "ilike"
                        : chainedPred.contains("geo_within_radius_latlon")
                          ? "geo_within_radius_latlon"
                          : "within_box";
                Assert.assertEquals("Expected single evaluation in outermost filter for: " + sql + '\n' + plan,
                        1, countOccurrences(plan, marker));
                final String below = slicePlanFrom(plan, sql, "Hash Join Light");
                Assert.assertTrue("Expected cheap 0<a.id chosen for intermediate filter: " + below, below.contains("filter: 0<a.id"));
                Assert.assertFalse("Expected expensive predicate absent below Hash Join Light: " + below,
                        below.contains(marker) || below.contains("json_extract"));
            }
        });
    }

    @Test
    public void testDeepScanFilterCopyAndChainLinearAndIterative() throws Exception {
        assertMemoryLeak(() -> {
            createRichTables();

            // 1. Linear O(K) residual scan-filter walk and bounded scratch retention across K=100, 400, 1_600.
            //    Previously markExtractedScanFilterCopiesSeen() scanned O(K^2) nodes (~1.28M visits at K=1_600)
            //    and IntHashSet retained peak capacity permanently.
            try (SqlCompilerImpl compiler = new SqlCompilerImpl(engine)) {
                for (int k : new int[]{100, 400, 1_600}) {
                    final String sql = "SELECT a.id, b.k FROM a RIGHT JOIN b ON a.id = b.k WHERE "
                            + buildLeftDeepGt("a.v", k) + " ORDER BY a.id, b.k";
                    final long visitsBefore = compiler.getScanFilterCopyResidualWalkVisitsForTesting();
                    try (RecordCursorFactory factory = compiler.compile(sql, sqlExecutionContext).getRecordCursorFactory()) {
                        Assert.assertNotNull(factory);
                        try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                            int rows = 0;
                            while (cursor.hasNext()) {
                                rows++;
                            }
                            Assert.assertEquals("Unexpected row count for K=" + k, 0, rows);
                        }
                    }
                    final long visits = compiler.getScanFilterCopyResidualWalkVisitsForTesting() - visitsBefore;
                    Assert.assertTrue(
                            "Expected linear residual walk visits for K=" + k + ", got " + visits,
                            visits > 0 && visits <= 3L * k
                    );
                    Assert.assertTrue(
                            "Expected bounded scan-filter scratch capacity after K=" + k
                                    + ", got " + compiler.getScanFilterScratchCapacityForTesting(),
                            compiler.getScanFilterScratchCapacityForTesting() <= 256
                    );
                    compiler.clear();
                    Assert.assertEquals(0, compiler.getScratchReferenceCountForTesting());
                }

                // 2. Deep left-deep AND chain (K=3_000, safely under pre-existing optimiseBooleanNot stack ceiling
                //    even under JaCoCo instrumentation with -Xss1m) across DIRECT (RIGHT/FULL/CTE/NOT-OR), AMPLIFIED,
                //    and RESCANNED topologies: runs iteratively, matches expected rows, and shrinks scratch back.
                final int deepK = 3_000;
                final String deepRight = "SELECT a.id, b.k FROM a RIGHT JOIN b ON a.id = b.k WHERE a.v > 0 AND "
                        + buildLeftDeepNeq("a.id", deepK - 1) + " ORDER BY a.id, b.k";
                final String deepFull = "SELECT a.id, b.k FROM a FULL JOIN b ON a.id = b.k WHERE a.v > 0 AND "
                        + buildLeftDeepNeq("a.id", deepK - 1) + " ORDER BY a.id, b.k";
                final String deepCte = "WITH c AS (SELECT id, v FROM a WHERE " + buildLeftDeepNeq("a.id", deepK - 1)
                        + ") SELECT c.id, b.k FROM c RIGHT JOIN b ON c.id = b.k WHERE c.v > 0 ORDER BY c.id, b.k";
                final String deepAmplified = "SELECT a.id, t1.k tk, b.k bk FROM a CROSS JOIN t1 RIGHT JOIN b ON a.id = b.k WHERE a.v > 0 AND "
                        + buildLeftDeepNeq("a.id", deepK - 1) + " ORDER BY a.id, tk, bk";
                final String deepRescanned = "SELECT a.id, b.k FROM a RIGHT JOIN b ON a.v > b.v WHERE a.v > 0 AND "
                        + buildLeftDeepNeq("a.id", deepK - 1) + " ORDER BY a.id, b.k";

                for (String sql : new String[]{deepRight, deepFull, deepCte, deepAmplified, deepRescanned}) {
                    try (RecordCursorFactory factory = compiler.compile(sql, sqlExecutionContext).getRecordCursorFactory()) {
                        Assert.assertNotNull(factory);
                        try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                            int rows = 0;
                            while (cursor.hasNext()) {
                                rows++;
                            }
                            Assert.assertTrue("Expected matching rows for: " + sql.substring(0, 80), rows >= 2);
                        }
                    }
                    Assert.assertTrue(compiler.getScanFilterScratchCapacityForTesting() <= 256);
                    compiler.clear();
                    Assert.assertEquals(0, compiler.getScratchReferenceCountForTesting());
                }

                // 3. Verify deep NOT (a.id = ... OR ...) De Morgan rewrite + VIEW holding K-1 ANDs
                final String deepNotOr = "SELECT a.id, b.k FROM a RIGHT JOIN b ON a.id = b.k WHERE a.v > 0 AND NOT ("
                        + buildLeftDeepEqOr("a.id", 1_000) + ") ORDER BY a.id, b.k";
                assertQuery(deepNotOr)
                        .noLeakCheck()
                        .returns("""
                                id\tk
                                1\t1
                                2\t2
                                """);

                execute("CREATE VIEW v_deep_neq AS (SELECT id, v FROM a WHERE " + buildLeftDeepNeq("a.id", 1_000) + ")");
                assertQuery("SELECT v.id, b.k FROM v_deep_neq v RIGHT JOIN b ON v.id = b.k WHERE v.v > 0 ORDER BY v.id, b.k")
                        .noLeakCheck()
                        .returns("""
                                id\tk
                                1\t1
                                2\t2
                                """);
            }

            // 4. Balanced AND trees and right-deep AND chains across DIRECT (cheap, mixed cheap+expensive,
            //    all-expensive), AMPLIFIED, and RESCANNED (pure + mixed with CTE non-copy predicates) — exercises
            //    the stack-spill branches in hasScanFilterCopy*, collectScanFilterCopyIds*, markScanFilterCopiesSeen,
            //    removeScanFilterCopiesOfKind, elideEnforcedPostJoinFilters, and compileAndPruneDirectScanFilter.
            final String balancedCheap = buildBalancedAnd("a.v > -", 1, 64);
            final String rightDeepCheap = buildRightDeepAnd("a.v > -", 1, 64);
            final String balancedMixed = "(" + buildBalancedAnd("a.v > -", 1, 16)
                    + " AND (md5(a.s) IS NOT NULL AND md5(a.s) != ''))"
                    + " AND ((md5(a.s) IS NOT NULL AND " + buildBalancedAnd("a.id != ", 10_001, 10_016) + "))";
            final String rightDeepMixed = "md5(a.s) IS NOT NULL AND (a.v > 0 AND (md5(a.s) != '' AND (a.id > 0 AND md5(a.s) != 'x')))";
            final String balancedAllExpensive = "(md5(a.s) IS NOT NULL AND md5(a.s) != 'a')"
                    + " AND (md5(a.s) != 'b' AND md5(a.s) != 'c')";

            for (int jitMode : new int[]{SqlJitMode.JIT_MODE_ENABLED, SqlJitMode.JIT_MODE_DISABLED}) {
                sqlExecutionContext.setJitMode(jitMode);
                for (String where : new String[]{balancedCheap, rightDeepCheap, balancedMixed, rightDeepMixed, balancedAllExpensive}) {
                    final String sql = "SELECT a.id, b.k FROM a RIGHT JOIN b ON a.id = b.k WHERE " + where + " ORDER BY a.id, b.k";
                    assertMatchesReference(sql, equiRightJoinRef(where, " ORDER BY a.id, a.k"));
                }

                // Mixed cheap+expensive in balanced tree: md5 pruned from scan (single post-join eval), cheap kept on scan
                final String mixedSql = "SELECT a.id, b.k FROM a RIGHT JOIN b ON a.id = b.k WHERE " + balancedMixed + " ORDER BY a.id, b.k";
                final String mixedPlan = explainPlan(mixedSql);
                Assert.assertEquals(mixedPlan, 3, countOccurrences(mixedPlan, "md5("));
                final String belowMixed = slicePlanFrom(mixedPlan, mixedSql, "Hash Join Light");
                Assert.assertFalse(belowMixed, belowMixed.contains("md5("));

                // All-expensive in balanced tree: entire scan filter pruned, md5 evaluated once post-join
                final String allExpSql = "SELECT a.id, b.k FROM a RIGHT JOIN b ON a.id = b.k WHERE " + balancedAllExpensive + " ORDER BY a.id, b.k";
                final String belowAllExp = slicePlanFrom(explainPlan(allExpSql), allExpSql, "Hash Join Light");
                Assert.assertFalse(belowAllExp, belowAllExp.contains("Filter"));

                // Balanced AMPLIFIED + balanced RESCANNED (pure + mixed with CTE non-copy)
                final String ampSql = "SELECT a.id, t1.k tk, b.k bk FROM a CROSS JOIN t1 RIGHT JOIN b ON a.id = b.k WHERE "
                        + balancedCheap + " ORDER BY a.id, tk, bk";
                assertMatchesReference(
                        ampSql,
                        "SELECT a.id, a.tk, a.bk FROM (SELECT a.id, t1.k tk, b.k bk, a.v FROM a CROSS JOIN t1 RIGHT JOIN b ON a.id = b.k LIMIT 1_000_000_000) a"
                                + " WHERE " + balancedCheap + " ORDER BY a.id, a.tk, a.bk"
                );

                final String rescPureSql = "SELECT a.id, b.k FROM a RIGHT JOIN b ON a.v > b.v WHERE " + balancedCheap + " ORDER BY a.id, b.k";
                assertMatchesReference(rescPureSql, nonEquiRightJoinRef(balancedCheap) + " ORDER BY a.id, a.k");

                final String rescMixedSql = "WITH c AS (SELECT id, v FROM a WHERE " + buildBalancedAnd("a.id != ", 20_001, 20_016) + ")"
                        + " SELECT c.id, b.k FROM c RIGHT JOIN b ON c.v > b.v WHERE " + balancedCheap.replace("a.v", "c.v")
                        + " ORDER BY c.id, b.k";
                assertQuery(rescMixedSql)
                        .noLeakCheck()
                        .returns("""
                                id\tk
                                1\t1
                                2\t1
                                2\t2
                                3\t1
                                3\t2
                                3\t9
                                4\t1
                                4\t2
                                4\t9
                                """);

                // Interval extraction + empty-intrinsic (residualFilter == null) + indexed symbol extraction
                final String intervalSql = "SELECT a.id, b.k FROM a RIGHT JOIN b ON a.id = b.k WHERE a.ts IN '2024-01-05' AND "
                        + balancedCheap + " ORDER BY a.id, b.k";
                assertMatchesReference(intervalSql, equiRightJoinRef("a.ts IN '2024-01-05' AND " + balancedCheap, " ORDER BY a.id, a.k"));

                final String emptyIntrinsicSql = "SELECT a.id, b.k FROM a RIGHT JOIN b ON a.id = b.k WHERE a.ts IN '2024-01-05' AND a.ts IN '2024-01-06' AND "
                        + balancedCheap + " ORDER BY a.id, b.k";
                assertQuery(emptyIntrinsicSql)
                        .noLeakCheck()
                        .returns("id\tk\n");

                final String indexedSymSql = "SELECT a.id, b.k FROM a RIGHT JOIN b ON a.id = b.k WHERE a.idx_sym = 's1' AND "
                        + balancedCheap + " ORDER BY a.id, b.k";
                assertMatchesReference(indexedSymSql, equiRightJoinRef("a.idx_sym = 's1' AND " + balancedCheap, " ORDER BY a.id, a.k"));

                // Indexed symbol exclusion (nKeyExcludedValues > 0) + keySubQuery (a.idx_sym IN (SELECT ...))
                final String excludedSymSql = "SELECT a.id, b.k FROM a RIGHT JOIN b ON a.id = b.k WHERE a.idx_sym != 's0' AND "
                        + balancedCheap + " ORDER BY a.id, b.k";
                assertMatchesReference(excludedSymSql, equiRightJoinRef("a.idx_sym != 's0' AND " + balancedCheap, " ORDER BY a.id, a.k"));

                // CTE carrying indexed-symbol subquery (keySubQuery != null) paired with an outer
                // RIGHT JOIN DIRECT copy so markExtractedScanFilterCopiesSeen() runs on the keySubQuery path.
                final String keySubQuerySql = "WITH c AS (SELECT id, v, idx_sym FROM a WHERE a.idx_sym IN (SELECT a2.idx_sym FROM a a2 WHERE a2.id = 1))"
                        + " SELECT c.id, b.k FROM c RIGHT JOIN b ON c.id = b.k WHERE c.v > 0 ORDER BY c.id, b.k";
                assertQuery(keySubQuerySql)
                        .noLeakCheck()
                        .returns("""
                                id\tk
                                1\t1
                                """);

                // Two-AND-subtree join: when excluded symbol predicates exceed maxSymbolNotEqualsCount,
                // SqlCodeGenerator restores keyExcludedNodes (an AND chain) alongside intrinsicModel.filter
                // (another AND chain), exercising the stack-spill branch in hasScanFilterCopy*,
                // collectScanFilterCopyIdsToBitSet, and markScanFilterCopiesSeen.
                node1.setProperty(PropertyKey.CAIRO_SQL_MAX_SYMBOL_NOT_EQUALS_COUNT, 1);
                try {
                    final String restoredAndSubtrees = "SELECT a.id, b.k FROM a RIGHT JOIN b ON a.id = b.k"
                            + " WHERE a.idx_sym != 's0' AND a.idx_sym != 's9' AND a.v > 0 AND a.id != 99"
                            + " ORDER BY a.id, b.k";
                    assertMatchesReference(
                            restoredAndSubtrees,
                            equiRightJoinRef("a.idx_sym != 's0' AND a.idx_sym != 's9' AND a.v > 0 AND a.id != 99", " ORDER BY a.id, a.k")
                    );
                    // Single non-AND lhs (a.v > 0) joined with restored AND rhs (a.idx_sym != 's0' AND a.idx_sym != 's9'):
                    // exercises the right-spine tail-loop branch (walkLhs=false, walkRhs=true).
                    final String restoredRightSpine = "SELECT a.id, b.k FROM a RIGHT JOIN b ON a.id = b.k"
                            + " WHERE a.idx_sym != 's0' AND a.idx_sym != 's9' AND a.v > 0"
                            + " ORDER BY a.id, b.k";
                    assertMatchesReference(
                            restoredRightSpine,
                            equiRightJoinRef("a.idx_sym != 's0' AND a.idx_sym != 's9' AND a.v > 0", " ORDER BY a.id, a.k")
                    );
                    final String restoredRescanned = "SELECT a.id, b.k FROM a RIGHT JOIN b ON a.v > b.v"
                            + " WHERE a.idx_sym != 's0' AND a.idx_sym != 's9' AND a.v > 0 AND a.id != 99"
                            + " ORDER BY a.id, b.k";
                    assertMatchesReference(
                            restoredRescanned,
                            nonEquiRightJoinRef("a.idx_sym != 's0' AND a.idx_sym != 's9' AND a.v > 0 AND a.id != 99") + " ORDER BY a.id, a.k"
                    );
                    final String restoredAmplified = "SELECT a.id, t1.k tk, b.k bk FROM a CROSS JOIN t1 RIGHT JOIN b ON a.id = b.k"
                            + " WHERE a.idx_sym != 's0' AND a.idx_sym != 's9' AND a.v > 0 AND a.id != 99"
                            + " ORDER BY a.id, tk, bk";
                    assertMatchesReference(
                            restoredAmplified,
                            "SELECT a.id, a.tk, a.bk FROM (SELECT a.id, t1.k tk, b.k bk, a.idx_sym, a.v FROM a CROSS JOIN t1 RIGHT JOIN b ON a.id = b.k LIMIT 1_000_000_000) a"
                                    + " WHERE a.idx_sym != 's0' AND a.idx_sym != 's9' AND a.v > 0 AND a.id != 99 ORDER BY a.id, a.tk, a.bk"
                    );
                } finally {
                    node1.setProperty(PropertyKey.CAIRO_SQL_MAX_SYMBOL_NOT_EQUALS_COUNT, 100);
                }
            }
            sqlExecutionContext.setJitMode(SqlJitMode.JIT_MODE_ENABLED);
        });
    }

    @Test
    public void testDirectScanFilterReentrancyRollbackAndFailureCleanup() throws Exception {
        assertMemoryLeak(() -> {
            createRichTables();

            // 1. Nested subquery re-entrancy into compileAndPruneDirectScanFilter() and preExtractScanFilterCopyIds:
            //    both outer and inner RIGHT JOINs hold >16 DIRECT conjuncts so inner triggers ObjStack growth
            //    while outer's stack segment is live (bottom > 0), verifying inner exit does not truncate outer.
            final String innerWhere = buildLeftDeepAnd("a2.v > -", 1, 24);
            final String outerLeft = buildLeftDeepAnd("a.v > -", 1, 20);
            final String outerRight = buildRightDeepAnd("a.id != ", 30_001, 30_020);
            final String reentrantOk = "SELECT a.id, b.k FROM a RIGHT JOIN b ON a.id = b.k WHERE "
                    + outerLeft
                    + " AND a.sym IN (SELECT a2.sym FROM a a2 RIGHT JOIN b b2 ON a2.id = b2.k WHERE " + innerWhere + ")"
                    + " AND " + outerRight
                    + " ORDER BY a.id, b.k";
            assertQuery(reentrantOk)
                    .noLeakCheck()
                    .returns("""
                            id\tk
                            1\t1
                            2\t2
                            """);

            // 2. Failure paths: inner subquery throws mid-compile; outer right-deep chain throws after inner
            //    subquery compiled (many queued Functions on compileScanFilterFuncStack); compiler remains usable
            //    with zero leaked native memory, zero retained scratch refs, and bounded scratch capacity.
            try (SqlCompilerImpl compiler = new SqlCompilerImpl(engine)) {
                final String innerThrows = "SELECT a.id, b.k FROM a RIGHT JOIN b ON a.id = b.k WHERE "
                        + outerLeft
                        + " AND a.sym IN (SELECT a2.sym FROM a a2 RIGHT JOIN b b2 ON a2.id = b2.k WHERE "
                        + innerWhere + " AND a2.s ~ '[')"
                        + " AND " + outerRight;
                try {
                    Misc.free(compiler.compile(innerThrows, sqlExecutionContext).getRecordCursorFactory());
                    Assert.fail("Expected SqlException from invalid inner regex");
                } catch (SqlException expected) {
                    Assert.assertTrue(expected.getMessage(), expected.getMessage().contains("Unclosed character class"));
                }
                Assert.assertTrue(compiler.getScanFilterScratchCapacityForTesting() <= 256);
                compiler.clear();
                Assert.assertEquals(0, compiler.getScratchReferenceCountForTesting());

                // Right-deep outer chain with both pruned (md5) and kept leaves queued on
                // compileScanFilterFuncStack when the deepest right leaf fails compilation.
                final String outerThrowsRightDeep = "SELECT a.id, b.k FROM a RIGHT JOIN b ON a.id = b.k WHERE "
                        + "a.v > 0 AND (md5(a.s) IS NOT NULL AND (a.sym IN (SELECT a2.sym FROM a a2 RIGHT JOIN b b2 ON a2.id = b2.k WHERE " + innerWhere + ")"
                        + " AND (" + buildRightDeepAnd("a.v > -", 1, 30) + " AND a.s ~ '[')))";
                try {
                    Misc.free(compiler.compile(outerThrowsRightDeep, sqlExecutionContext).getRecordCursorFactory());
                    Assert.fail("Expected SqlException from invalid outer regex");
                } catch (SqlException expected) {
                    Assert.assertTrue(expected.getMessage(), expected.getMessage().contains("Unclosed character class"));
                }
                Assert.assertTrue(compiler.getScanFilterScratchCapacityForTesting() <= 256);
                compiler.clear();
                Assert.assertEquals(0, compiler.getScratchReferenceCountForTesting());

                // Pruned DIRECT leaf (md5) sitting on compileScanFilterFuncStack as PRUNED_SCAN_FILTER_FUNC
                // when its right sibling fails compilation: catch must skip freeing the sentinel.
                final String prunedThenThrows = "SELECT a.id, b.k FROM a RIGHT JOIN b ON a.id = b.k"
                        + " WHERE md5(a.s) IS NOT NULL AND a.s ~ '['";
                try {
                    Misc.free(compiler.compile(prunedThenThrows, sqlExecutionContext).getRecordCursorFactory());
                    Assert.fail("Expected SqlException from invalid regex after pruned md5");
                } catch (SqlException expected) {
                    Assert.assertTrue(expected.getMessage(), expected.getMessage().contains("Unclosed character class"));
                }
                Assert.assertTrue(compiler.getScanFilterScratchCapacityForTesting() <= 256);
                compiler.clear();
                Assert.assertEquals(0, compiler.getScratchReferenceCountForTesting());

                // Verify compiler still produces exact results immediately after repeated compile failures.
                try (RecordCursorFactory factory = compiler.compile(reentrantOk, sqlExecutionContext).getRecordCursorFactory()) {
                    try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                        int rows = 0;
                        while (cursor.hasNext()) {
                            rows++;
                        }
                        Assert.assertEquals(2, rows);
                    }
                }
                compiler.clear();
                Assert.assertEquals(0, compiler.getScratchReferenceCountForTesting());
                Assert.assertTrue(compiler.getScanFilterScratchCapacityForTesting() <= 256);
            }

            // 3. Constant-false folding inside iterative conjoin() frees folded Functions cleanly.
            final String constFalseSql = "SELECT a.id, b.k FROM a RIGHT JOIN b ON a.id = b.k WHERE "
                    + buildBalancedAnd("a.v > -", 1, 16) + " AND false AND " + buildRightDeepAnd("a.id != ", 40_001, 40_016);
            assertQuery(constFalseSql)
                    .noLeakCheck()
                    .returns("id\tk\n");

            // 4. Bare scalar boolean subquery surfacing when all DIRECT siblings are pruned.
            final String scalarCursorSurfaceSql = "WITH c AS (SELECT id, s FROM a WHERE (SELECT true))"
                    + " SELECT c.id, b.k FROM c RIGHT JOIN b ON c.id = b.k"
                    + " WHERE md5(c.s) IS NOT NULL AND md5(c.s) != 'z' ORDER BY c.id, b.k";
            assertQuery(scalarCursorSurfaceSql)
                    .noLeakCheck()
                    .returns("""
                            id\tk
                            1\t1
                            2\t2
                            """);

            // 5. Speculative symbol-pattern index path + rollback (exercises collectAndConjuncts and
            //    BitSet snapshot/restore both when hasScanFilterCopyIds starts false and when it starts true).
            final String symPatternBalanced = "SELECT a.id, b.k FROM a RIGHT JOIN b ON a.id = b.k"
                    + " WHERE a.idx_sym ~ 's[12]' AND " + buildBalancedAnd("a.v > -", 1, 16)
                    + " ORDER BY a.id, b.k";
            assertMatchesReference(
                    symPatternBalanced,
                    equiRightJoinRef("a.idx_sym ~ 's[12]' AND " + buildBalancedAnd("a.v > -", 1, 16), " ORDER BY a.id, a.k")
            );

            // Non-thread-safe residual (subquery IN) triggers speculative bailout in
            // tryGenerateSymbolPatternIndex(), exercising BitSet rollback from both empty and populated states.
            final String symPatternBailout = "SELECT a.id, b.k FROM a RIGHT JOIN b ON a.id = b.k"
                    + " WHERE a.idx_sym ~ 's[12]' AND a.sym IN (SELECT a2.sym FROM a a2 WHERE a2.id > 0) AND "
                    + buildBalancedAnd("a.v > -", 1, 16)
                    + " ORDER BY a.id, b.k";
            assertMatchesReference(
                    symPatternBailout,
                    equiRightJoinRef("a.idx_sym ~ 's[12]' AND a.sym IN (SELECT a2.sym FROM a a2 WHERE a2.id > 0) AND "
                            + buildBalancedAnd("a.v > -", 1, 16), " ORDER BY a.id, a.k")
            );

            // Chained RIGHT JOIN so an earlier table populates seenScanFilterCopyIds before the second
            // table hits symbol-pattern speculative bailout (exercises non-null BitSet snapshot/restore).
            final String symPatternBailoutPopulated = "SELECT a1.id, a2.id id2, b.k FROM a a1"
                    + " RIGHT JOIN b ON a1.id = b.k"
                    + " RIGHT JOIN a a2 ON b.k = a2.id"
                    + " WHERE a1.v > 0 AND a2.idx_sym ~ 's[12]' AND a2.sym IN (SELECT a3.sym FROM a a3 WHERE a3.id > 0)"
                    + " AND " + buildBalancedAnd("a2.v > -", 1, 16)
                    + " ORDER BY a1.id, id2, b.k";
            assertQuery(symPatternBailoutPopulated)
                    .noLeakCheck()
                    .returns("""
                            id\tid2\tk
                            1\t1\t1
                            2\t2\t2
                            """);

            // 6. HashJoinGroupBy fused path + build-retry without scan-filter copies
            //    (restoreHashJoinBuildWithoutScanFilterCopies -> iterative removeScanFilterCopies())
            //    + speculative rollback restoring BitSet snapshots (both empty and populated).
            //    b_big has 6 rows >= a's 5 rows so RIGHT JOIN qualifies to build a and probe b_big.
            execute("CREATE TABLE b_big (k INT, v INT)");
            execute("INSERT INTO b_big VALUES (1, 50), (2, 150), (9, 250), (10, 350), (11, 450), (12, 550)");

            final String hjGbFusedRetry = "SELECT b.k, count(a.id) cnt FROM a RIGHT JOIN b_big b ON a.id = b.k"
                    + " WHERE a.idx_sym = 's1' AND a.v > 0 AND a.id != 99"
                    + " GROUP BY b.k ORDER BY b.k";
            assertQuery(hjGbFusedRetry)
                    .noLeakCheck()
                    .expectSize()
                    .withPlanContaining("Async Hash Join Group By")
                    .returns("""
                            k\tcnt
                            1\t1
                            """);

            // Build side mixes a non-copy CTE predicate with a scan-filter copy so removeScanFilterCopies()
            // rewires the AND tree keeping the CTE predicate while dropping the indexed-symbol copy.
            final String hjGbFusedMixed = "WITH c AS (SELECT id, v, idx_sym FROM a WHERE a.id != 99 AND a.v > -10)"
                    + " SELECT b.k, count(c.id) cnt FROM c RIGHT JOIN b_big b ON c.id = b.k"
                    + " WHERE c.idx_sym = 's1' AND c.v > 0"
                    + " GROUP BY b.k ORDER BY b.k";
            assertQuery(hjGbFusedMixed)
                    .noLeakCheck()
                    .expectSize()
                    .withPlanContaining("Async Hash Join Group By")
                    .returns("""
                            k\tcnt
                            1\t1
                            """);

            // Non-framed probe (LIMIT subquery) causes generateHashJoinGroupBy() to bail out after compiling
            // the build side, exercising BitSet rollback from both empty and >256-bit oversized states.
            final String hjGbBailout = "SELECT b.k, count(a.id) cnt FROM a RIGHT JOIN (SELECT k FROM b_big LIMIT 100) b ON a.id = b.k"
                    + " WHERE " + buildLeftDeepNeq("a.id", 300) + " AND a.v > 0"
                    + " GROUP BY b.k ORDER BY b.k";
            assertQuery(hjGbBailout)
                    .noLeakCheck()
                    .expectSize()
                    .withPlanNotContaining("Async Hash Join Group By")
                    .returns("""
                            k\tcnt
                            1\t1
                            2\t1
                            """);

            // Symbol-pattern bailout when speculative compile grows seenScanFilterCopyIds > 256 bits
            // while saved was empty (exercises restoreBitSet(dst, null) resetCapacity branch).
            final String symPatternLargeBailout = "SELECT a.id, b.k FROM a RIGHT JOIN b ON a.id = b.k"
                    + " WHERE a.idx_sym ~ 's[12]' AND a.sym IN (SELECT a2.sym FROM a a2 WHERE a2.id > 0) AND "
                    + buildLeftDeepNeq("a.id", 300) + " AND a.v > 0"
                    + " ORDER BY a.id, b.k";
            assertQuery(symPatternLargeBailout)
                    .noLeakCheck()
                    .returns("""
                            id\tk
                            1\t1
                            2\t2
                            """);

            // Populated (>0 saved) + speculative growth > 256 bits bailout: both a1 and a2 sit on the
            // master side of RIGHT JOIN b, so a1 populates seenScanFilterCopyIds (capacity 256) before a2
            // grows it past 256 bits inside tryGenerateSymbolPatternIndex() and bails out, exercising
            // restoreBitSet(dst, saved) shrinking dst back to initial capacity.
            final String symPatternPopulatedLargeBailout = "SELECT a1.id, a2.id id2, b.k FROM a a1"
                    + " INNER JOIN a a2 ON a1.id = a2.id"
                    + " RIGHT JOIN b ON a2.id = b.k"
                    + " WHERE a1.v > 0 AND a2.idx_sym ~ 's[12]' AND a2.sym IN (SELECT a3.sym FROM a a3 WHERE a3.id > 0)"
                    + " AND " + buildLeftDeepNeq("a2.id", 300) + " AND a2.v > 0"
                    + " ORDER BY a1.id, id2, b.k";
            assertQuery(symPatternPopulatedLargeBailout)
                    .noLeakCheck()
                    .returns("""
                            id\tid2\tk
                            1\t1\t1
                            2\t2\t2
                            """);

            // Nested build with single non-AND non-copy WHERE on outer subquery + indexed copy on inner table:
            // exercises removeScanFilterCopies() single-leaf return path inside restoreHashJoinBuildWithoutScanFilterCopies().
            final String hjGbNestedSingleLeaf = "WITH inner_a AS (SELECT id, v, idx_sym FROM a)"
                    + " SELECT b.k, count(outer_a.id) cnt"
                    + " FROM (SELECT id, v, idx_sym FROM inner_a WHERE v > -10) outer_a"
                    + " RIGHT JOIN b_big b ON outer_a.id = b.k"
                    + " WHERE outer_a.idx_sym = 's1'"
                    + " GROUP BY b.k ORDER BY b.k";
            assertQuery(hjGbNestedSingleLeaf)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            k\tcnt
                            1\t1
                            """);

            final String hjGbSql = "SELECT a.id, count() cnt FROM a RIGHT JOIN b ON a.id = b.k"
                    + " WHERE " + buildBalancedAnd("a.v > -", 1, 16)
                    + " AND a.sym IN (SELECT a2.sym FROM a a2 WHERE a2.id > 0)"
                    + " GROUP BY a.id ORDER BY a.id";
            assertQuery(hjGbSql)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            id\tcnt
                            1\t1
                            2\t1
                            """);
        });
    }

    private static String buildBalancedAnd(String prefix, int lo, int hi) {
        final StringBuilder sb = new StringBuilder();
        appendBalancedAnd(sb, prefix, lo, hi);
        return sb.toString();
    }

    private static void appendBalancedAnd(StringBuilder sb, String prefix, int lo, int hi) {
        if (lo == hi) {
            sb.append(prefix).append(lo);
            return;
        }
        final int mid = (lo + hi) >>> 1;
        sb.append('(');
        appendBalancedAnd(sb, prefix, lo, mid);
        sb.append(" AND ");
        appendBalancedAnd(sb, prefix, mid + 1, hi);
        sb.append(')');
    }

    private static String buildLeftDeepAnd(String prefix, int lo, int hi) {
        final StringBuilder sb = new StringBuilder();
        for (int i = lo; i <= hi; i++) {
            if (i > lo) {
                sb.append(" AND ");
            }
            sb.append(prefix).append(i);
        }
        return sb.toString();
    }

    private static String buildLeftDeepEqOr(String col, int count) {
        final StringBuilder sb = new StringBuilder(count * 18);
        for (int i = 1; i <= count; i++) {
            if (i > 1) {
                sb.append(" OR ");
            }
            sb.append(col).append(" = ").append(100_000 + i);
        }
        return sb.toString();
    }

    private static String buildLeftDeepGt(String col, int count) {
        final StringBuilder sb = new StringBuilder(count * 16);
        for (int i = 1; i <= count; i++) {
            if (i > 1) {
                sb.append(" AND ");
            }
            sb.append(col).append(" > ").append(500 + i);
        }
        return sb.toString();
    }

    private static String buildLeftDeepNeq(String col, int count) {
        final StringBuilder sb = new StringBuilder(count * 18);
        for (int i = 1; i <= count; i++) {
            if (i > 1) {
                sb.append(" AND ");
            }
            sb.append(col).append(" != ").append(100_000 + i);
        }
        return sb.toString();
    }

    private static String buildRightDeepAnd(String prefix, int lo, int hi) {
        final StringBuilder sb = new StringBuilder();
        for (int i = lo; i < hi; i++) {
            sb.append(prefix).append(i).append(" AND (");
        }
        sb.append(prefix).append(hi);
        for (int i = lo; i < hi; i++) {
            sb.append(')');
        }
        return sb.toString();
    }

    private static void appendBalancedOr(StringBuilder sb, int lo, int hi) {
        if (lo == hi) {
            sb.append("a.c = ").append(lo);
            return;
        }
        final int mid = (lo + hi) >>> 1;
        sb.append('(');
        appendBalancedOr(sb, lo, mid);
        sb.append(" OR ");
        appendBalancedOr(sb, mid + 1, hi);
        sb.append(')');
    }

    private static void assertFactoryStateSharedCount(RecordCursorFactory factory, int expectedCount, boolean isExact) throws SqlException {
        try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
            while (cursor.hasNext()) {
                // drain cursor so worker filter clones populate [state-shared] markers
            }
            planSink.of(factory, sqlExecutionContext);
            final String plan = planSink.getSink().toString();
            final int actual = countOccurrences(plan, "[state-shared]");
            if (isExact) {
                Assert.assertEquals(plan, expectedCount, actual);
            } else {
                Assert.assertTrue(plan, actual >= expectedCount);
            }
        }
    }

    private static void assertReferenceHasPostJoinLimit(String refSql) throws SqlException {
        final String refPlan = explainPlan(refSql);
        Assert.assertFalse("Reference query must not take Conditional Filter path: " + refSql + '\n' + refPlan,
                refPlan.contains("Conditional Filter"));
        final int limitIdx = refPlan.indexOf("Limit value: 1000000000");
        Assert.assertTrue("Reference query must carry post-join LIMIT fence: " + refSql + '\n' + refPlan,
                limitIdx >= 0);
        final int joinIdx = refPlan.indexOf("Join");
        Assert.assertTrue("Reference query LIMIT must sit above the join: " + refSql + '\n' + refPlan,
                joinIdx > limitIdx);
    }

    private static void assertStateSharedCount(String sql, int expectedCount, boolean isExact) throws SqlException {
        try (RecordCursorFactory factory = select(sql)) {
            assertFactoryStateSharedCount(factory, expectedCount, isExact);
        }
    }

    private static ObjList<BindVarTuple> cases(BindVarTuple... cases) {
        final ObjList<BindVarTuple> list = new ObjList<>(cases.length);
        for (BindVarTuple c : cases) {
            list.add(c);
        }
        return list;
    }

    private static int countOccurrences(String haystack, String needle) {
        int count = 0;
        int from = 0;
        while ((from = haystack.indexOf(needle, from)) >= 0) {
            count++;
            from += needle.length();
        }
        return count;
    }

    private static int countRowGroupsSkippedInSinglePass(String sql) throws SqlException {
        ParquetRowGroupFilter.resetRowGroupsSkipped();
        try (
                RecordCursorFactory factory = select(sql);
                RecordCursor cursor = factory.getCursor(sqlExecutionContext)
        ) {
            while (cursor.hasNext()) {
                // drain a single cursor pass to measure exact row-group pruning count
            }
        }
        return ParquetRowGroupFilter.getRowGroupsSkipped();
    }

    private static void createRichTables() throws SqlException {
        execute("""
                CREATE TABLE a (
                    id INT,
                    c INT,
                    v INT,
                    s VARCHAR,
                    str STRING,
                    bin BINARY,
                    j VARCHAR,
                    lat DOUBLE,
                    lon DOUBLE,
                    sym SYMBOL,
                    idx_sym SYMBOL INDEX,
                    ts TIMESTAMP
                ) TIMESTAMP(ts) PARTITION BY DAY
                """);
        execute("""
                INSERT INTO a VALUES
                (1, 1, 100, 'alpha1', 'alpha1', rnd_bin(4, 4, 0), '{"k":"v1"}', 0.1, 0.1, 's1', 's1', '2024-01-05T01:00:00.000000Z'),
                (2, 2, 200, 'beta2',  'beta2',  rnd_bin(4, 4, 0), '{"k":"v2"}', 10.0, 10.0, 's2', 's2', '2024-01-05T02:00:00.000000Z'),
                (3, NULL, 300, NULL,  NULL,     NULL,             NULL,         NULL, NULL, NULL, NULL, '2024-01-05T03:00:00.000000Z'),
                (4, 1, 400, 'alpha4', 'alpha4', rnd_bin(4, 4, 0), '{"k":"v1"}', 0.2, 0.2, 's1', 's1', '2024-01-06T01:00:00.000000Z'),
                (0, 0, 50,  'zero0',  'zero0',  rnd_bin(4, 4, 0), '{"k":"v0"}', 0.0, 0.0, 's0', 's0', '2024-01-06T02:00:00.000000Z')
                """);
        execute("CREATE TABLE t1 (k INT, s VARCHAR, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
        execute("""
                INSERT INTO t1 VALUES
                (1, 't1_a', '2024-01-05T01:00:00.000000Z'),
                (2, 't1_b', '2024-01-05T02:00:00.000000Z'),
                (5, 't1_c', '2024-01-06T01:00:00.000000Z')
                """);
        execute("CREATE TABLE b (k INT, v INT)");
        execute("INSERT INTO b VALUES (1, 50), (2, 150), (9, 250)");
    }

    private static String equiRightJoinRef(String where, String tail) {
        return "SELECT a.id, a.k FROM ("
                + "SELECT a.id, b.k, a.c, a.v, a.s, a.str, a.bin, a.j, a.lat, a.lon, a.sym, a.idx_sym, a.ts"
                + " FROM a RIGHT JOIN b ON a.id = b.k LIMIT 1_000_000_000"
                + ") a WHERE " + where + tail;
    }

    private static String explainPlan(String sql) throws SqlException {
        sink.clear();
        printSql("EXPLAIN " + sql);
        return sink.toString();
    }

    private static String nonEquiRightJoinRef(String where) {
        return "SELECT a.id, a.k FROM ("
                + "SELECT a.id, b.k, a.c, a.v, a.s, a.idx_sym, a.ts"
                + " FROM a RIGHT JOIN b ON a.v > b.v LIMIT 1_000_000_000"
                + ") a WHERE " + where;
    }

    private static String planFrom(String sql, String marker) throws SqlException {
        return slicePlanFrom(explainPlan(sql), sql, marker);
    }

    private static String slicePlanFrom(String plan, String sql, String marker) {
        final int idx = plan.indexOf(marker);
        Assert.assertTrue("Marker '" + marker + "' not found in plan for: " + sql + '\n' + plan, idx >= 0);
        return plan.substring(idx);
    }

    private void assertMatchesReference(String sql, String refSql) throws Exception {
        Assert.assertNotEquals("Reference query must differ from query under test", sql, refSql);
        assertReferenceHasPostJoinLimit(refSql);
        sink.clear();
        printSql(refSql);
        final String expected = sink.toString();

        assertQuery(sql)
                .noLeakCheck()
                .inferRandomAccess()
                .inferTimestamp()
                .sizeMayVary()
                .returns(expected);
    }

    private void assertPlanAndMatchesReference(String sql, String refSql, String marker, boolean expectPresent, String expectedSubstring) throws Exception {
        assertMatchesReference(sql, refSql);
        final String below = planFrom(sql, marker);
        Assert.assertEquals(sql + '\n' + below, expectPresent, below.contains(expectedSubstring));
    }

    private int exprComplexity(String expr) throws SqlException {
        return exprComplexityOn("a", expr);
    }

    private int exprComplexityOn(String table, String expr) throws SqlException {
        try (RecordCursorFactory factory = select("SELECT " + expr + " FROM " + table)) {
            RecordCursorFactory current = factory;
            while (current != null && !(current instanceof VirtualRecordCursorFactory)) {
                current = current.getBaseFactory();
            }
            Assert.assertNotNull("Expected VirtualRecordCursorFactory for: " + expr + " got " + factory.getClass().getSimpleName(), current);
            return ((VirtualRecordCursorFactory) current).getColumnComplexity(0);
        }
    }
}
