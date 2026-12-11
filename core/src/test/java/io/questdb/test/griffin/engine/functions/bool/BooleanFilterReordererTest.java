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

package io.questdb.test.griffin.engine.functions.bool;

import io.questdb.cairo.SqlJitMode;
import io.questdb.test.AbstractCairoTest;
import org.junit.Test;

public class BooleanFilterReordererTest extends AbstractCairoTest {

    @Test
    public void testAndReordersCheapBeforeLikeAndPositiveBeforeNotLike() throws Exception {
        assertMemoryLeak(() -> {
            execute(
                    """
                            CREATE TABLE hits (
                                id INT,
                                search_phrase VARCHAR,
                                title VARCHAR,
                                url VARCHAR
                            )
                            """
            );
            execute(
                    """
                            INSERT INTO hits VALUES
                                (1, 'flights', 'Google Search', 'https://example.com/page'),
                                (2, 'flights', 'Google Search', 'https://news.google.com/page'),
                                (3, '', 'Google Search', 'https://example.com/other'),
                                (4, 'news', 'Other Title', 'https://example.com/news'),
                                (5, NULL, 'Google Search', 'https://example.com/null')
                            """
            );

            // ClickBench Q22 shape: cheap varchar <> '' first, positive LIKE second, NOT LIKE last.
            // In QuestDB, NULL <> '' evaluates to true, so both row 1 and row 5 match.
            assertQuery(
                    """
                            SELECT id FROM hits
                            WHERE url NOT LIKE '%.google.%'
                              AND title LIKE '%Google%'
                              AND search_phrase <> ''
                            """
            )
                    .noLeakCheck()
                    .withPlanContaining("filter: (search_phrase!='' and title like %Google% and not (url like %.google.%))")
                    .returns("""
                            id
                            1
                            5
                            """);

            // ClickBench Q21 shape: cheap varchar <> '' moves ahead of LIKE '%google%'.
            assertQuery(
                    """
                            SELECT id FROM hits
                            WHERE url LIKE '%google%'
                              AND search_phrase <> ''
                            """
            )
                    .noLeakCheck()
                    .withPlanContaining("filter: (search_phrase!='' and url like %google%)")
                    .returns("""
                            id
                            2
                            """);

            // IS NOT NULL (complexity 1) moves ahead of varchar equality (complexity 4) and LIKE (complexity 11).
            assertQuery(
                    """
                            SELECT id FROM hits
                            WHERE title LIKE '%Google%'
                              AND url LIKE 'https://%'
                              AND search_phrase IS NOT NULL
                            """
            )
                    .noLeakCheck()
                    .withPlanContaining("filter: (search_phrase is not null and url like https://% and title like %Google%)")
                    .returns("""
                            id
                            1
                            2
                            3
                            """);
        });
    }

    @Test
    public void testAndReordersRegexAndStrLike() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t (id INT, s STRING, v VARCHAR)");
            execute(
                    """
                            INSERT INTO t VALUES
                                (1, 'alpha_beta_gamma', 'hello_world'),
                                (2, 'alpha_delta', 'hello_there'),
                                (3, 'other', 'hello_world')
                            """
            );

            // Regex LIKE (complexity 51) moves behind LIKE '%...%' (11), startsWith (6), and int eq (1).
            assertQuery(
                    """
                            SELECT id FROM t
                            WHERE s LIKE 'alpha%gamma'
                              AND s LIKE '%beta%'
                              AND s LIKE 'alpha%'
                              AND id > 0
                            """
            )
                    .noLeakCheck()
                    .withPlanContaining("filter: (0<id and s like alpha% and s like %beta% and s ~ alpha.*?gamma)")
                    .returns("""
                            id
                            1
                            """);

            // Positive regex ~ moves ahead of negated regex !~ at equal complexity.
            assertQuery(
                    """
                            SELECT id FROM t
                            WHERE v !~ 'there'
                              AND s ~ 'alpha'
                            """
            )
                    .noLeakCheck()
                    .withPlanContaining("filter: (s ~ alpha and v !~ there)")
                    .returns("""
                            id
                            1
                            """);
        });
    }

    @Test
    public void testFiveConjunctsAndNestedNotOr() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t (a INT, b INT, v VARCHAR)");
            execute(
                    """
                            INSERT INTO t VALUES
                                (1, 10, 'abc_def_ghi'),
                                (2, 20, 'abc_xyz'),
                                (3, 30, 'other')
                            """
            );

            // 5-term AND chain (exceeds QuaternaryAndBooleanFunction width of 4).
            assertQuery(
                    """
                            SELECT a FROM t
                            WHERE v LIKE 'abc%ghi'
                              AND v LIKE '%def%'
                              AND v LIKE '%ghi'
                              AND v = 'abc_def_ghi'
                              AND a = 1
                            """
            )
                    .noLeakCheck()
                    .withPlanContaining("filter: ((a=1 and v='abc_def_ghi' and v like %ghi and v like %def%) and v ~ abc.*?ghi)")
                    .returns("""
                            a
                            1
                            """);

            // Nested OR inside AND: cheaper predicate moves first in OR too, and negated before positive in OR.
            assertQuery(
                    """
                            SELECT a FROM t
                            WHERE (v LIKE '%def%' OR a = 2)
                              AND b > 0
                            """
            )
                    .noLeakCheck()
                    .withPlanContaining("filter: (0<b and (a=2 or v like %def%))")
                    .returns("""
                            a
                            1
                            2
                            """);

            // De Morgan rewrites NOT(v LIKE '%xyz%' AND a = 2) into an OR, which reorders cheap `a!=2` first.
            assertQuery(
                    """
                            SELECT a FROM t
                            WHERE NOT (v LIKE '%xyz%' AND a = 2)
                            """
            )
                    .noLeakCheck()
                    .withPlanContaining("filter: (a!=2 or not (v like %xyz%))")
                    .returns("""
                            a
                            1
                            3
                            """);
        });
    }

    @Test
    public void testCheapPredicateWrittenFirstStaysFirst() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t (x INT, s VARCHAR)");
            execute(
                    """
                            INSERT INTO t VALUES
                                (0, NULL),
                                (2, '10'),
                                (5, '20')
                            """
            );

            // AND and OR promise no evaluation order: a query that must not evaluate an expression
            // on some rows guards it with CASE. The stable cost sort moves a predicate only ahead of
            // costlier ones, so each predicate written first here stays first. Neither predicate
            // written second can fail (an INT division by zero and a cast of NULL return NULL), so
            // the rows are the same in either order, and the plans pin the order.

            // `x != 0` (complexity 1) stays ahead of `10 / x > 2` (complexity 3).
            assertQuery("SELECT x FROM t WHERE x != 0 AND 10 / x > 2")
                    .noLeakCheck()
                    .withPlanContaining("filter: (x!=0 and 2<10/x)")
                    .returns("""
                            x
                            2
                            """);

            // `s IS NOT NULL` (complexity 1) stays ahead of `s::INT > 15` (complexity 4).
            assertQuery("SELECT x FROM t WHERE s IS NOT NULL AND s::INT > 15")
                    .noLeakCheck()
                    .withPlanContaining("filter: (s is not null and 15<s::int)")
                    .returns("""
                            x
                            5
                            """);

            // Below COMPLEXITY_STRING_OP the sort ignores the negation of `!=` and `IS NOT NULL`
            // (not that of NOT): `x != 0`, `x != 5` and `x < 5` all cost 1, so each pair ties and
            // keeps its written order. In AND the positive `x < 5` does not move ahead of `x != 0`,
            // and in OR the negated `x != 5` does not move ahead of `x < 5`.
            assertQuery("SELECT x FROM t WHERE x != 0 AND x < 5")
                    .noLeakCheck()
                    .withPlanContaining("filter: (x!=0 and x<5)")
                    .returns("""
                            x
                            2
                            """);
            assertQuery("SELECT x FROM t WHERE x < 5 OR x != 5")
                    .noLeakCheck()
                    .withPlanContaining("filter: (x<5 or x!=5)")
                    .returns("""
                            x
                            0
                            2
                            """);
        });
    }

    @Test
    public void testNegationTieBreakThreshold() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t (x INT)");
            execute("INSERT INTO t VALUES (0), (2), (5)");

            // At equal cost, AND evaluates a positive predicate before a negated one. The sort counts
            // `!=` as negated only from COMPLEXITY_STRING_OP (10) up, and NOT at any cost. A column
            // costs 1, a constant 0, and each INT addition adds COMPLEXITY_ARITHMETIC (2).

            // Both predicates cost 9, one below COMPLEXITY_STRING_OP: the tie keeps its written order.
            assertQuery("SELECT x FROM t WHERE x + x + x + 1 != 0 AND x + x + x + 1 > 0")
                    .noLeakCheck()
                    .withPlanContaining("filter: (x+x+x+1!=0 and 0<x+x+x+1)")
                    .returns("""
                            x
                            0
                            2
                            5
                            """);

            // Both predicates cost 10, COMPLEXITY_STRING_OP itself: the positive one moves first.
            assertQuery("SELECT x FROM t WHERE x + x + x + x != 0 AND x + x + x + x > 0")
                    .noLeakCheck()
                    .withPlanContaining("filter: (0<x+x+x+x and x+x+x+x!=0)")
                    .returns("""
                            x
                            2
                            5
                            """);

            // `x NOT IN (1, 3)` and `x < 5` both cost 1, and NOT counts as negated at that cost too:
            // the positive `x < 5` moves first.
            assertQuery("SELECT x FROM t WHERE x NOT IN (1, 3) AND x < 5")
                    .noLeakCheck()
                    .withPlanContaining("filter: (x<5 and not (x in [1,3]))")
                    .returns("""
                            x
                            0
                            2
                            """);
        });
    }

    @Test
    public void testParallelNonThreadSafeRegexFilterReordersConsistently() throws Exception {
        assertMemoryLeak(() -> {
            execute(
                    """
                            CREATE TABLE t AS (
                                SELECT
                                    x::INT id,
                                    CASE WHEN x % 2 = 0 THEN 'alpha_' || x || '_omega' ELSE 'beta_' || x END::VARCHAR v
                                FROM long_sequence(1000)
                            )
                            """
            );
            sqlExecutionContext.setJitMode(SqlJitMode.JIT_MODE_DISABLED);
            // ConstLikeStrFunction is non-thread-safe, forcing compileWorkerFiltersConditionally().
            assertQuery(
                    """
                            SELECT count() FROM t
                            WHERE v LIKE 'alpha%omega'
                              AND id <= 100
                            """
            )
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .withPlanContaining("filter: (100>=id and v ~ alpha.*?omega)")
                    .returns("""
                            count
                            50
                            """);
        });
    }

    @Test
    public void testStableBindAndPinnedRandomPredicates() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t (id INT, v VARCHAR)");
            execute(
                    """
                            INSERT INTO t VALUES
                                (1, 'hello_world'),
                                (2, 'hello_there'),
                                (3, 'goodbye')
                            """
            );

            // Bind variable equality is stable within execution, so it still moves ahead of LIKE.
            bindVariableService.setInt(0, 1);
            assertQuery("SELECT id FROM t WHERE v LIKE '%hello%' AND id = $1")
                    .noLeakCheck()
                    .withPlanContaining("filter: (id=$0::int and v like %hello%)")
                    .returns("""
                            id
                            1
                            """);

            // Per-row random predicate stays pinned in its slot while deterministic siblings around it reorder.
            assertQuery(
                    """
                            SELECT id FROM t
                            WHERE v LIKE '%hello%'
                              AND id > 0
                              AND rnd_int(0, 1, 0) >= 0
                              AND v LIKE '%world%'
                              AND id < 10
                            """
            )
                    .noLeakCheck()
                    .withPlanContaining("filter: ((0<id and v like %hello% and rnd_int(0,1,0)>=0 and id<10) and v like %world%)")
                    .returns("""
                            id
                            1
                            """);

            // Random predicate at index 0 followed by a single deterministic conjunct (run length 1),
            // and trailing random predicate (exits the non-stable skip loop with runStart == n).
            assertQuery(
                    """
                            SELECT id FROM t
                            WHERE rnd_int(0, 1, 0) >= 0
                              AND id = 1
                              AND rnd_int(0, 1, 0) >= 0
                            """
            )
                    .noLeakCheck()
                    .withPlanContaining("filter: (rnd_int(0,1,0)>=0 and id=1 and rnd_int(0,1,0)>=0)")
                    .returns("""
                            id
                            1
                            """);
        });
    }

    @Test
    public void testAllStringAndLikeComplexityOverrides() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t (id INT, s STRING, v1 VARCHAR, v2 VARCHAR)");
            execute(
                    """
                            INSERT INTO t VALUES
                                (1, 'prefix_middle_suffix', 'abcdefghij_prefix_middle_suffix', 'abcdefghij_prefix_middle_suffix'),
                                (2, 'other', 'foo', 'bar')
                            """
            );

            bindVariableService.setVarchar(0, new io.questdb.std.str.Utf8String("abcdefghij_prefix_middle_suffix"));
            bindVariableService.setStr(1, "%middle%");

            // Every string/LIKE/ILIKE/starts_with function must report higher complexity than `id > 0` and sort after it.
            final String[][] cases = {
                    {"v1 = v2", "filter: (0<id and v1=v2)"},
                    {"v1 = $1", "filter: (0<id and v1=$0::varchar)"},
                    {"s LIKE $2", "filter: (0<id and s ~ $1::string [case-sensitive])"},
                    {"s LIKE '%suffix'", "filter: (0<id and s like %suffix)"},
                    {"s ILIKE '%MIDDLE%'", "filter: (0<id and s ilike %middle%)"},
                    {"s ILIKE '%SUFFIX'", "filter: (0<id and s ilike %suffix)"},
                    {"s ILIKE 'PREFIX%'", "filter: (0<id and s ilike prefix%)"},
                    {"v1 LIKE '%a%'", "filter: (0<id and v1 like %a%)"},
                    {"v1 LIKE '%abcdefghij%'", "filter: (0<id and v1 like %abcdefghij%)"},
                    {"v1 ILIKE '%MIDDLE%'", "filter: (0<id and v1 ilike %middle%)"},
                    {"v1 ILIKE '%SUFFIX'", "filter: (0<id and v1 ilike %suffix)"},
                    {"v1 ILIKE 'ABCDEFGHIJ%'", "filter: (0<id and v1 ilike abcdefghij%)"},
                    {"starts_with(v1, v2)", "filter: (0<id and starts_with(v1, v2))"}
            };

            for (String[] testCase : cases) {
                assertQuery("SELECT id FROM t WHERE " + testCase[0] + " AND id > 0")
                        .noLeakCheck()
                        .withPlanContaining(testCase[1])
                        .returns("""
                                id
                                1
                                """);
            }

            // EqVarcharStrFunctionFactory.Func and EmptyCheckFunc report COMPLEXITY_STRING_EQ:
            // they sort after `id > 0` and before `LIKE '%...%'`.
            assertQuery("SELECT id FROM t WHERE v1 = s AND id > 0")
                    .noLeakCheck()
                    .withPlanContaining("filter: (0<id and s=v1)")
                    .returns("""
                            id
                            """);
            assertQuery("SELECT id FROM t WHERE v1 LIKE '%a%' AND v1 <> '' AND id > 0")
                    .noLeakCheck()
                    .withPlanContaining("filter: (0<id and v1!='' and v1 like %a%)")
                    .returns("""
                            id
                            1
                            """);

            // Expensive NegatableBooleanFunction (complexity >= COMPLEXITY_STRING_OP) puts positive before negated in AND.
            assertQuery(
                    """
                            SELECT id FROM t
                            WHERE replace(s, 'other', 'none') != 'none'
                              AND replace(s, 'prefix', 'start') = 'start_middle_suffix'
                            """
            )
                    .noLeakCheck()
                    .withPlanContaining("filter: (replace(s,'prefix','start')='start_middle_suffix' and replace(s,'other','none')!='none')")
                    .returns("""
                            id
                            1
                            """);

            // JOIN ON NOT(expensive AND cheap) exercises NotFunctionFactory.Func inner reordering without De Morgan.
            assertQuery(
                    """
                            SELECT t1.id FROM t t1
                            JOIN t t2 ON t1.id = t2.id AND NOT (t1.v1 LIKE '%middle%' AND t1.id = 2)
                            """
            )
                    .noLeakCheck()
                    .noRandomAccess()
                    .withPlanContaining("not ((id=2 and v1 like %middle%))")
                    .returns("""
                            id
                            1
                            2
                            """);
        });
    }
}
