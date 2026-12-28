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

import io.questdb.PropertyKey;
import io.questdb.cairo.SqlJitMode;
import io.questdb.std.ObjList;
import io.questdb.test.AbstractCairoTest;
import io.questdb.test.tools.BindVarTuple;
import org.junit.Assert;
import org.junit.Test;

/**
 * A column whose name spells the AND operator, such as "and" or "AND", is a column in the filter of a table
 * scan, not the operator: WhereClauseParser keeps it in the residual filter, next to the intervals and the index
 * keys that it extracts. The tests qualify the column, as tb."and": the unqualified name still fails earlier, in
 * SqlOptimiser, see #8633. RightJoinWhereScanFilterTest covers the copy of such a filter before a RIGHT or FULL
 * join for every column type.
 * <p>
 * tb holds (k 1, and true, s 'a', ts 2024-01-01), (2, false, 'a', 2024-01-02), (3, true, 'b', 2024-01-03) and
 * (4, false, 'b', 2024-01-04); tj holds k 1, 3 and 5. The expected rows follow by hand from the data.
 */
public class ColumnNamedAndFilterTest extends AbstractCairoTest {

    @Test
    public void testBindVariable() throws Exception {
        assertMemoryLeak(() -> {
            createTables();
            final String sql = "SELECT k FROM tb WHERE tb.\"and\" = $1";
            bindVariableService.clear();
            bindVariableService.setBoolean(0, true);
            final ObjList<BindVarTuple> cases = new ObjList<>();
            cases.add(BindVarTuple.ok("true", "k\n1\n3\n", s -> s.setBoolean(0, true)));
            cases.add(BindVarTuple.ok("false", "k\n2\n4\n", s -> s.setBoolean(0, false)));
            assertQuery(sql)
                    .noLeakCheck()
                    .assertBinds(cases);
        });
    }

    @Test
    public void testEmptyTable() throws Exception {
        // every tj row is a NULL row of te, whose BOOLEAN reads false
        assertMemoryLeak(() -> {
            createTables();
            execute("CREATE TABLE te (k INT, \"and\" BOOLEAN)");
            assertQuery("SELECT count(*) FROM te WHERE te.\"and\"")
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .returns("count\n0\n");
            assertQuery("SELECT count(*) FROM te RIGHT JOIN tj ON te.k = tj.k WHERE te.\"and\"")
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .returns("count\n0\n");
        });
    }

    @Test
    public void testExecutionModes() throws Exception {
        assertMemoryLeak(() -> {
            createTables();
            final int callerJitMode = sqlExecutionContext.getJitMode();
            try {
                for (int jitMode : new int[]{SqlJitMode.JIT_MODE_DISABLED, SqlJitMode.JIT_MODE_ENABLED}) {
                    for (boolean isParallel : new boolean[]{false, true}) {
                        sqlExecutionContext.setJitMode(jitMode);
                        sqlExecutionContext.setParallelFilterEnabled(isParallel);
                        final String filterPlan = !isParallel
                                ? "Filter filter: (and and 1<k)"
                                : jitMode == SqlJitMode.JIT_MODE_ENABLED ? "Async JIT Filter" : "Async Filter";
                        assertQuery("SELECT k FROM tb WHERE tb.\"and\" AND tb.k > 1")
                                .noLeakCheck()
                                .withPlanContaining(filterPlan)
                                .withBatchPlanContaining("Table Scan", "filter: and AND k > 1")
                                .returns("k\n3\n");
                        assertQuery("SELECT tb.k, tj.k k1 FROM tb RIGHT JOIN tj ON tb.k = tj.k WHERE tb.\"and\" ORDER BY tj.k")
                                .noLeakCheck()
                                .returns("""
                                        k\tk1
                                        1\t1
                                        3\t3
                                        """);
                    }
                }
            } finally {
                sqlExecutionContext.setJitMode(callerJitMode);
                sqlExecutionContext.setParallelFilterEnabled(configuration.isSqlParallelFilterEnabled());
            }
        });
    }

    @Test
    public void testFilterShapes() throws Exception {
        assertMemoryLeak(() -> {
            createTables();
            assertKeys("tb.\"and\"", "1\n3\n");
            assertKeys("tb.\"AND\"", "1\n3\n");
            assertKeys("NOT tb.\"and\"", "2\n4\n");
            assertKeys("tb.\"and\" = true", "1\n3\n");
            assertKeys("tb.\"and\" != true", "2\n4\n");
            // a column on either side: true = true for k 1, false = false for k 2 and 4
            assertKeys("tb.\"and\" = (tb.k < 2)", "1\n2\n4\n");
            assertKeys("tb.\"and\" AND tb.k > 1", "3\n");
            assertKeys("tb.k > 1 AND tb.\"and\"", "3\n");
            assertKeys("tb.\"and\" AND tb.\"AND\"", "1\n3\n");
            assertKeys("tb.\"and\" OR tb.k > 3", "1\n3\n4\n");
            assertKeys("NOT (tb.\"and\" AND tb.k > 1)", "1\n2\n4\n");
            assertKeys("NOT (tb.\"and\" OR tb.k > 3)", "2\n");
            // a function argument
            assertKeys("CASE WHEN tb.\"and\" THEN tb.k ELSE 0 END > 0", "1\n3\n");
            // next to a sub-query that is a predicate, and has no token
            execute("CREATE TABLE x (b BOOLEAN)");
            execute("INSERT INTO x VALUES (false)");
            assertKeys("tb.\"and\" AND NOT (SELECT b FROM x LIMIT 1)", "1\n3\n");
            assertKeys("tb.\"and\" AND (SELECT b FROM x LIMIT 1)", "");
            assertKeys("tb.\"and\" OR (SELECT b FROM x LIMIT 1)", "1\n3\n");
            assertKeys("(SELECT b FROM x LIMIT 1) OR tb.\"and\" AND tb.k > 1", "3\n");
        });
    }

    @Test
    public void testIntervalsAndIndexKeys() throws Exception {
        assertMemoryLeak(() -> {
            createTables();
            assertQuery("SELECT k FROM tb WHERE tb.ts >= '2024-01-02' AND tb.\"and\"")
                    .noLeakCheck()
                    .withPlanContaining("Interval forward scan on: tb")
                    .withBatchPlanContaining("Interval Scan", "intervals: ts in [2024-01-02, +inf)", "filter: and")
                    .returns("k\n3\n");
            // an OR that is not only intervals stays in the filter whole
            assertQuery("SELECT k FROM tb WHERE tb.ts IN '2024-01-01' OR tb.\"and\"")
                    .noLeakCheck()
                    .returns("k\n1\n3\n");
            assertQuery("SELECT k FROM tb WHERE tb.s = 'b' AND tb.\"and\"")
                    .noLeakCheck()
                    .withPlanContaining("Index forward scan on: s")
                    .withBatchPlanContaining("Frame Scan", "key filter: s = 'b'", "filter: and", "selectivity:")
                    .returns("k\n3\n");

            // the designated timestamp named "and"
            execute("CREATE TABLE tt (\"and\" TIMESTAMP, k INT) TIMESTAMP(\"and\") PARTITION BY DAY");
            execute("INSERT INTO tt VALUES ('2024-01-01', 1), ('2024-01-02', 2), ('2024-01-03', 3)");
            assertQuery("SELECT k FROM tt WHERE tt.\"and\" IN '2024-01-02'")
                    .noLeakCheck()
                    .withPlanContaining("Interval forward scan on: tt")
                    .withBatchPlanContaining("Interval Scan", "intervals: and in [2024-01-02, 2024-01-03)")
                    .returns("k\n2\n");
            assertQuery("SELECT k FROM tt WHERE tt.\"and\" > '2024-01-01' AND tt.k < 3")
                    .noLeakCheck()
                    .withPlanContaining("Interval forward scan on: tt")
                    .withBatchPlanContaining("Interval Scan", "intervals: and in [2024-01-01T00:00:00.000001Z, +inf)", "filter: k < 3")
                    .returns("k\n2\n");
            assertQuery("SELECT k FROM tt WHERE tt.\"and\" IN '2024-01-02' OR tt.k = 3")
                    .noLeakCheck()
                    .returns("k\n2\n3\n");
            assertQuery("SELECT k FROM tt WHERE tt.\"and\"::long > 0")
                    .noLeakCheck()
                    .returns("k\n1\n2\n3\n");

            // an indexed symbol named "and"
            execute("CREATE TABLE ts (\"and\" SYMBOL INDEX, k INT)");
            execute("INSERT INTO ts VALUES ('x', 1), ('y', 2), ('x', 3)");
            assertQuery("SELECT k FROM ts WHERE ts.\"and\" = 'x'")
                    .noLeakCheck()
                    .withPlanContaining("Index forward scan on: and")
                    .withBatchPlanContaining("Frame Scan", "filter: and = 'x'", "selectivity:")
                    .returns("k\n1\n3\n");
            assertQuery("SELECT k FROM ts WHERE ts.\"and\" IN ('x', 'y') AND ts.k > 1")
                    .noLeakCheck()
                    .returns("k\n2\n3\n");
            assertQuery("SELECT k FROM ts WHERE ts.\"and\" != 'x'")
                    .noLeakCheck()
                    .returns("k\n2\n");
        });
    }

    @Test
    public void testJoins() throws Exception {
        assertMemoryLeak(() -> {
            createTables();
            final String bothMatches = """
                    k\tk1
                    1\t1
                    3\t3
                    """;
            assertRows("SELECT tb.k, tj.k k1 FROM tb JOIN tj ON tb.k = tj.k WHERE tb.\"and\" ORDER BY tb.k", bothMatches);
            assertRows("SELECT tb.k, tj.k k1 FROM tb LEFT JOIN tj ON tb.k = tj.k WHERE tb.\"and\" ORDER BY tb.k", bothMatches);
            assertRows("SELECT tj.k, tb.k k1 FROM tj LEFT JOIN tb ON tb.k = tj.k WHERE tb.\"and\" ORDER BY tj.k", bothMatches);
            assertRows("SELECT tb.k, tj.k k1 FROM tb RIGHT JOIN tj ON tb.k = tj.k WHERE tb.\"and\" ORDER BY tj.k", bothMatches);
            assertRows("SELECT tj.k, tb.k k1 FROM tj RIGHT JOIN tb ON tb.k = tj.k WHERE tb.\"and\" ORDER BY tb.k", bothMatches);
            assertRows("SELECT tb.k, tj.k k1 FROM tb FULL JOIN tj ON tb.k = tj.k WHERE tb.\"and\" ORDER BY tb.k", bothMatches);
            assertRows("SELECT tj.k, l.k k1 FROM tj JOIN LATERAL (SELECT k FROM tb WHERE tb.k = tj.k AND tb.\"and\") l ORDER BY tj.k", bothMatches);
            // two tb rows pass, each with the three tj rows
            assertQuery("SELECT count(*) FROM tb CROSS JOIN tj WHERE tb.\"and\"")
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .returns("count\n6\n");

            // ta has "and" true at 2024-01-01T12:00 and false at 2024-01-03T12:00. ASOF matches k 2 and k 3 with the
            // true row and k 4 with the false row; k 1 matches no row, so its "and" reads false.
            execute("CREATE TABLE ta (\"and\" BOOLEAN, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("INSERT INTO ta VALUES (true, '2024-01-01T12:00:00.000000Z'), (false, '2024-01-03T12:00:00.000000Z')");
            assertRows("SELECT tb.k FROM tb ASOF JOIN ta WHERE ta.\"and\"", "k\n2\n3\n");
            assertRows("SELECT tb.k FROM tb ASOF JOIN ta WHERE tb.\"and\"", "k\n1\n3\n");
        });
    }

    @Test
    public void testParquetPartitions() throws Exception {
        assertMemoryLeak(() -> {
            createTables();
            execute("ALTER TABLE tb CONVERT PARTITION TO PARQUET LIST '2024-01-01', '2024-01-02'");
            assertKeys("tb.\"and\"", "1\n3\n");
            assertKeys("tb.\"and\" AND tb.k > 1", "3\n");
            assertRows("SELECT tb.k, tj.k k1 FROM tb RIGHT JOIN tj ON tb.k = tj.k WHERE tb.\"and\" ORDER BY tj.k", """
                    k\tk1
                    1\t1
                    3\t3
                    """);
        });
    }

    @Test
    public void testQueryContexts() throws Exception {
        assertMemoryLeak(() -> {
            createTables();
            assertRows("SELECT k FROM (SELECT * FROM tb WHERE tb.\"and\")", "k\n1\n3\n");
            assertRows("WITH c AS (SELECT * FROM tb WHERE tb.\"and\") SELECT k FROM c", "k\n1\n3\n");
            assertRows("WITH c AS (SELECT * FROM tb) SELECT c.k, tj.k k1 FROM c RIGHT JOIN tj ON c.k = tj.k WHERE c.\"and\" ORDER BY tj.k", """
                    k\tk1
                    1\t1
                    3\t3
                    """);
            assertRows("SELECT k FROM tb WHERE tb.\"and\" UNION ALL SELECT k FROM tb WHERE NOT tb.\"and\"", "k\n1\n3\n2\n4\n");
            assertSizedRows("SELECT s, count() FROM tb WHERE tb.\"and\" GROUP BY s ORDER BY s", """
                    s\tcount
                    a\t1
                    b\t1
                    """);
            assertRows("SELECT ts, count() FROM tb WHERE tb.\"and\" SAMPLE BY 1d", """
                    ts\tcount
                    2024-01-01T00:00:00.000000Z\t1
                    2024-01-03T00:00:00.000000Z\t1
                    """);
            // the latest row of s 'a' that passes is k 1, of s 'b' k 3
            assertSizedRows("SELECT k FROM tb WHERE tb.\"and\" LATEST ON ts PARTITION BY s", "k\n1\n3\n");
            assertSizedRows("SELECT k FROM tb WHERE tb.\"and\" ORDER BY k DESC LIMIT 1", "k\n3\n");
            assertSizedRows("SELECT k FROM tb WHERE tb.\"and\" LIMIT -1", "k\n3\n");
            assertSizedRows("SELECT k, row_number() OVER (ORDER BY k) rn FROM tb WHERE tb.\"and\"", """
                    k\trn
                    1\t1
                    3\t2
                    """);
        });
    }

    @Test
    public void testWithinLatestByOptimisationColumnsNamedAndOrWithin() throws Exception {
        setProperty(PropertyKey.QUERY_WITHIN_LATEST_BY_OPTIMISATION_ENABLED, "true");
        assertMemoryLeak(() -> {
            Assert.assertTrue(configuration.useWithinLatestByOptimisation());
            execute("""
                    CREATE TABLE tw (
                        k INT,
                        "and" BOOLEAN,
                        "or" BOOLEAN,
                        "within" BOOLEAN,
                        g GEOHASH(6c),
                        s SYMBOL INDEX,
                        s_plain SYMBOL,
                        ts TIMESTAMP
                    ) TIMESTAMP(ts) PARTITION BY DAY
                    """);
            execute("""
                    INSERT INTO tw VALUES
                    (1, true,  true,  true,  #u33d8b, 'a', 'a', '2024-01-01T00:00:00.000000Z'),
                    (2, false, false, false, #u33d8b, 'a', 'a', '2024-01-02T00:00:00.000000Z'),
                    (3, true,  true,  true,  #u33d8b, 'b', 'b', '2024-01-03T00:00:00.000000Z'),
                    (4, false, false, false, #46swgj, 'b', 'b', '2024-01-04T00:00:00.000000Z')
                    """);
            execute("""
                    CREATE TABLE ti (
                        k INT,
                        "and" INT,
                        "or" INT,
                        "within" INT,
                        g GEOHASH(6c),
                        s SYMBOL INDEX,
                        s_plain SYMBOL,
                        ts TIMESTAMP
                    ) TIMESTAMP(ts) PARTITION BY DAY
                    """);
            execute("""
                    INSERT INTO ti VALUES
                    (1, 1, 1, 1, #u33d8b, 'a', 'a', '2024-01-01T00:00:00.000000Z'),
                    (2, 2, 2, 2, #u33d8b, 'a', 'a', '2024-01-02T00:00:00.000000Z'),
                    (3, 1, 1, 1, #u33d8b, 'b', 'b', '2024-01-03T00:00:00.000000Z'),
                    (4, 2, 2, 2, #46swgj, 'b', 'b', '2024-01-04T00:00:00.000000Z')
                    """);

            // 1. Bare qualified BOOLEAN columns named "and", "or", "within" (and uppercase variants)
            assertSizedRows("SELECT k FROM tw WHERE tw.\"and\" LATEST ON ts PARTITION BY s", "k\n1\n3\n");
            assertSizedRows("SELECT k FROM tw WHERE tw.\"AND\" LATEST ON ts PARTITION BY s", "k\n1\n3\n");
            assertSizedRows("SELECT k FROM tw WHERE tw.\"or\" LATEST ON ts PARTITION BY s", "k\n1\n3\n");
            assertSizedRows("SELECT k FROM tw WHERE tw.\"OR\" LATEST ON ts PARTITION BY s", "k\n1\n3\n");
            assertSizedRows("SELECT k FROM tw WHERE tw.\"within\" LATEST ON ts PARTITION BY s", "k\n1\n3\n");
            assertSizedRows("SELECT k FROM tw WHERE tw.\"WITHIN\" LATEST ON ts PARTITION BY s", "k\n1\n3\n");
            assertSizedRows("SELECT k FROM tw WHERE \"and\" LATEST ON ts PARTITION BY s", "k\n1\n3\n");
            assertSizedRows("SELECT k FROM tw WHERE \"or\" LATEST ON ts PARTITION BY s", "k\n1\n3\n");
            assertSizedRows("SELECT k FROM tw WHERE \"within\" LATEST ON ts PARTITION BY s", "k\n1\n3\n");
            assertSizedRows("SELECT k FROM tw WHERE \"WITHIN\" LATEST ON ts PARTITION BY s", "k\n1\n3\n");
            assertSizedRows("SELECT k FROM tw WHERE NOT \"within\" LATEST ON ts PARTITION BY s", "k\n2\n4\n");

            // 2. Comparisons on non-BOOLEAN (INT) columns, qualified and unqualified
            assertSizedRows("SELECT k FROM ti WHERE ti.\"and\" = 1 LATEST ON ts PARTITION BY s", "k\n1\n3\n");
            assertSizedRows("SELECT k FROM ti WHERE ti.\"or\" = 1 LATEST ON ts PARTITION BY s", "k\n1\n3\n");
            assertSizedRows("SELECT k FROM ti WHERE ti.\"within\" = 1 LATEST ON ts PARTITION BY s", "k\n1\n3\n");
            assertSizedRows("SELECT k FROM ti WHERE \"and\" = 1 LATEST ON ts PARTITION BY s", "k\n1\n3\n");
            assertSizedRows("SELECT k FROM ti WHERE \"or\" = 1 LATEST ON ts PARTITION BY s", "k\n1\n3\n");
            assertSizedRows("SELECT k FROM ti WHERE \"within\" = 1 LATEST ON ts PARTITION BY s", "k\n1\n3\n");

            // 3. Nested conjunctions/disjunctions that previously dropped the column silently
            assertSizedRows("SELECT k FROM tw WHERE (tw.k > 0 AND tw.\"or\") = true LATEST ON ts PARTITION BY s", "k\n1\n3\n");
            assertSizedRows("SELECT k FROM tw WHERE (tw.k > 0 AND tw.\"and\") = true LATEST ON ts PARTITION BY s", "k\n1\n3\n");
            assertSizedRows("SELECT k FROM tw WHERE (tw.k > 0 AND tw.\"within\") = true LATEST ON ts PARTITION BY s", "k\n1\n3\n");
            assertSizedRows("SELECT k FROM tw WHERE (tw.k = 99 OR tw.\"or\") = true LATEST ON ts PARTITION BY s", "k\n1\n3\n");
            assertSizedRows("SELECT k FROM tw WHERE (tw.k = 99 OR tw.\"and\") = true LATEST ON ts PARTITION BY s", "k\n1\n3\n");
            assertSizedRows("SELECT k FROM tw WHERE (tw.k = 99 OR tw.\"within\") = true LATEST ON ts PARTITION BY s", "k\n1\n3\n");

            // 4. Combined with an actual WITHIN clause (on both sides of AND)
            assertSizedRows("SELECT k FROM tw WHERE g WITHIN (#u33) AND tw.\"or\" LATEST ON ts PARTITION BY s", "k\n1\n3\n");
            assertSizedRows("SELECT k FROM tw WHERE tw.\"or\" AND g WITHIN (#u33) LATEST ON ts PARTITION BY s", "k\n1\n3\n");
            assertSizedRows("SELECT k FROM tw WHERE g WITHIN (#u33) AND tw.\"and\" LATEST ON ts PARTITION BY s", "k\n1\n3\n");
            assertSizedRows("SELECT k FROM tw WHERE g WITHIN (#u33) AND tw.\"within\" LATEST ON ts PARTITION BY s", "k\n1\n3\n");
            assertSizedRows("SELECT k FROM tw WHERE g WITHIN (#u33) AND \"within\" LATEST ON ts PARTITION BY s", "k\n1\n3\n");
            assertSizedRows("SELECT k FROM tw WHERE \"within\" AND g WITHIN (#u33) LATEST ON ts PARTITION BY s", "k\n1\n3\n");
            assertSizedRows("SELECT k FROM ti WHERE g WITHIN (#u33) AND ti.\"or\" = 1 LATEST ON ts PARTITION BY s", "k\n1\n3\n");
            assertSizedRows("SELECT k FROM ti WHERE g WITHIN (#u33) AND ti.\"and\" = 1 LATEST ON ts PARTITION BY s", "k\n1\n3\n");
            assertSizedRows("SELECT k FROM ti WHERE g WITHIN (#u33) AND ti.\"within\" = 1 LATEST ON ts PARTITION BY s", "k\n1\n3\n");
            assertSizedRows("SELECT k FROM tw WHERE g WITHIN (#u33) AND (tw.k > 0 AND tw.\"or\") = true LATEST ON ts PARTITION BY s", "k\n1\n3\n");
            assertSizedRows("SELECT k FROM tw WHERE g WITHIN (#u33) AND (tw.k > 0 AND tw.\"within\") = true LATEST ON ts PARTITION BY s", "k\n1\n3\n");

            // 5. Bare WITHIN (root removed directly) and unextracted NOT (g WITHIN (...))
            //    With query.within.latest.by.optimisation.enabled=true on indexed s:
            //    latest row of 'a' is k=2 (#u33d8b -> matches #u33); latest row of 'b' is k=4 (#46swgj -> does not match #u33).
            assertSizedRows("SELECT k FROM tw WHERE g WITHIN (#u33) LATEST ON ts PARTITION BY s", "k\n2\n");
            //    NOT (g WITHIN (#u33)) is not extracted; only row k=4 (#46swgj) satisfies it.
            assertSizedRows("SELECT k FROM tw WHERE NOT (g WITHIN (#u33)) LATEST ON ts PARTITION BY s", "k\n4\n");
            assertSizedRows("SELECT k FROM tw WHERE g WITHIN (#u33) AND NOT (g WITHIN (#46s)) LATEST ON ts PARTITION BY s", "k\n2\n3\n");

            // 6. Non-indexed and non-SYMBOL LATEST ON with WITHIN + residual must not mutate WHERE in place
            assertSizedRows("SELECT k FROM ti WHERE g WITHIN (#u33) AND ti.k > 0 LATEST ON ts PARTITION BY s_plain", "k\n2\n3\n");
            assertSizedRows("SELECT k FROM tw WHERE g WITHIN (#u33) AND tw.\"or\" LATEST ON ts PARTITION BY k", "k\n1\n3\n");
            assertSizedRows("SELECT k FROM tw WHERE tw.\"or\" LATEST ON ts PARTITION BY s_plain", "k\n1\n3\n");
            assertSizedRows("SELECT k FROM tw WHERE tw.\"within\" LATEST ON ts PARTITION BY s_plain", "k\n1\n3\n");

            // 7. Top-level OR with WITHIN and with columns named "and"/"or", plus tokenless sub-queries
            assertSizedRows("SELECT k FROM tw WHERE tw.\"or\" OR tw.\"and\" LATEST ON ts PARTITION BY s", "k\n1\n3\n");
            //    k=2 lies within #u33 while its "or" is false, so the OR keeps it and it is the latest row of 'a';
            //    k=4 fails both operands, which leaves k=3 for 'b'.
            assertSizedRows("SELECT k FROM tw WHERE g WITHIN (#u33) OR tw.\"or\" LATEST ON ts PARTITION BY s", "k\n2\n3\n");
            assertSizedRows("SELECT k FROM tw WHERE g WITHIN (#u33) AND (tw.k = 99 OR tw.\"or\") LATEST ON ts PARTITION BY s", "k\n1\n3\n");
            assertSizedRows("SELECT k FROM tw WHERE s IN (SELECT s FROM tw WHERE tw.\"within\") LATEST ON ts PARTITION BY s", "k\n2\n4\n");
            assertSizedRows("SELECT k FROM tw WHERE tw.\"or\" AND (SELECT true) LATEST ON ts PARTITION BY s", "k\n1\n3\n");

            // 8. SqlUtil.containsWithin must ignore LITERAL column named "within" (allows key OR normalisation and JIT)
            assertSizedRows("SELECT k FROM tw WHERE (s = 'a' OR s = 'b') AND tw.\"within\" LATEST ON ts PARTITION BY s", "k\n1\n3\n");

            // 8. Bind variables and JIT on/off
            bindVariableService.clear();
            bindVariableService.setInt(0, 1);
            ObjList<BindVarTuple> bindCases = new ObjList<>();
            bindCases.add(BindVarTuple.ok("1", "k\n1\n3\n", s -> s.setInt(0, 1)));
            bindCases.add(BindVarTuple.ok("2", "k\n2\n4\n", s -> s.setInt(0, 2)));
            assertQuery("SELECT k FROM ti WHERE ti.\"or\" = $1 LATEST ON ts PARTITION BY s")
                    .noLeakCheck()
                    .expectSize()
                    .assertBinds(bindCases);

            final int savedJit = sqlExecutionContext.getJitMode();
            try {
                for (int jitMode : new int[]{SqlJitMode.JIT_MODE_DISABLED, SqlJitMode.JIT_MODE_ENABLED}) {
                    sqlExecutionContext.setJitMode(jitMode);
                    assertSizedRows("SELECT k FROM tw WHERE tw.\"or\" AND tw.\"within\" LATEST ON ts PARTITION BY s", "k\n1\n3\n");
                }
            } finally {
                sqlExecutionContext.setJitMode(savedJit);
            }

            // 9. Parquet partitions and empty table
            execute("ALTER TABLE tw CONVERT PARTITION TO PARQUET LIST '2024-01-01', '2024-01-02'");
            assertSizedRows("SELECT k FROM tw WHERE tw.\"or\" LATEST ON ts PARTITION BY s", "k\n1\n3\n");
            assertSizedRows("SELECT k FROM tw WHERE g WITHIN (#u33) AND tw.\"within\" LATEST ON ts PARTITION BY s", "k\n1\n3\n");

            execute("CREATE TABLE tw_empty (k INT, \"and\" BOOLEAN, \"or\" BOOLEAN, \"within\" BOOLEAN, s SYMBOL INDEX, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            assertSizedRows("SELECT k FROM tw_empty WHERE tw_empty.\"or\" LATEST ON ts PARTITION BY s", "k\n");
            assertSizedRows("SELECT k FROM tw_empty WHERE tw_empty.\"within\" LATEST ON ts PARTITION BY s", "k\n");
        });
    }

    private void assertKeys(String filter, String expectedKeys) throws Exception {
        assertQuery("SELECT k FROM tb WHERE " + filter)
                .noLeakCheck()
                .returns("k\n" + expectedKeys);
    }

    private void assertRows(String sql, String expected) throws Exception {
        assertQuery(sql)
                .noLeakCheck()
                .inferRandomAccess()
                .inferTimestamp()
                .returns(expected);
    }

    private void assertSizedRows(String sql, String expected) throws Exception {
        assertQuery(sql)
                .noLeakCheck()
                .expectSize()
                .inferRandomAccess()
                .inferTimestamp()
                .returns(expected);
    }

    private static void createTables() throws Exception {
        execute("CREATE TABLE tb (k INT, \"and\" BOOLEAN, s SYMBOL INDEX, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
        execute("""
                INSERT INTO tb VALUES
                (1, true, 'a', '2024-01-01T00:00:00.000000Z'),
                (2, false, 'a', '2024-01-02T00:00:00.000000Z'),
                (3, true, 'b', '2024-01-03T00:00:00.000000Z'),
                (4, false, 'b', '2024-01-04T00:00:00.000000Z')
                """);
        execute("CREATE TABLE tj (k INT)");
        execute("INSERT INTO tj VALUES (1), (3), (5)");
    }
}
