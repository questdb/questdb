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

import io.questdb.PropertyKey;
import io.questdb.cairo.SqlJitMode;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.test.AbstractCairoTest;
import org.junit.Test;

public class BooleanFilterReordererTest extends AbstractCairoTest {

    // Each row holds a guarded query, its filter in written order, the same query with the pair
    // spelled as a CASE that evaluates the guarded conjunct only where the guard holds, and the rows.
    // Every guarded conjunct fails on row 2 when it runs there: a DECIMAL cast of '' or of 7288 into
    // DECIMAL(4, 2), a DECIMAL division by 0.00, the array index 0, the CHAR 'x' cast to INT, and
    // the VARCHAR or STRING 'abc' read as a number. The guard written before it is false on row 2, so
    // written order never runs it there. Row 4 holds NULL in every guarded column: NULL fails every
    // regex and LIKE, passes <> '' and !~, and casts to NULL without failing. PostgreSQL and DuckDB
    // leave the evaluation order of AND and OR unspecified, so no sqllogictest pins it: QuestDB keeps
    // the order a user writes for any condition that can fail.
    private static final String[][] GUARDED_CASES = {
            {
                    "SELECT id FROM t WHERE n ~ '^[0-9]+(\\.[0-9]+)?$' AND n::DECIMAL(10, 2) > 5",
                    "filter: (n ~ ^[0-9]+(\\.[0-9]+)?$ and 5.00<n::DECIMAL(10,2))",
                    "SELECT id FROM t WHERE CASE WHEN n ~ '^[0-9]+(\\.[0-9]+)?$' THEN n::DECIMAL(10, 2) > 5 ELSE false END",
                    "id\n1\n"
            },
            {
                    "SELECT id FROM t WHERE n <> '' AND n::DECIMAL(20, 2) > 5",
                    "filter: (n!='' and 5.00<n::DECIMAL(20,2))",
                    "SELECT id FROM t WHERE CASE WHEN n <> '' THEN n::DECIMAL(20, 2) > 5 ELSE false END",
                    "id\n1\n"
            },
            {
                    "SELECT id FROM t WHERE n ~ '^[0-9]+(\\.[0-9]+)?$' AND n::DECIMAL(40, 2) > 5",
                    "filter: (n ~ ^[0-9]+(\\.[0-9]+)?$ and 5.00<n::DECIMAL(40,2))",
                    "SELECT id FROM t WHERE CASE WHEN n ~ '^[0-9]+(\\.[0-9]+)?$' THEN n::DECIMAL(40, 2) > 5 ELSE false END",
                    "id\n1\n"
            },
            {
                    "SELECT id FROM t WHERE tag = 'ok' AND 10.00m / d > 1.00m",
                    "filter: (tag='ok' and 1.0000<10.00/d)",
                    "SELECT id FROM t WHERE CASE WHEN tag = 'ok' THEN 10.00m / d > 1.00m ELSE false END",
                    "id\n1\n"
            },
            {
                    "SELECT id FROM t WHERE tag = 'valid' AND a[idx] > 5",
                    "filter: (tag='valid' and 5<a[idx])",
                    "SELECT id FROM t WHERE CASE WHEN tag = 'valid' THEN a[idx] > 5 ELSE false END",
                    "id\n3\n"
            },
            {
                    "SELECT id FROM t WHERE c::VARCHAR ~ '[0-9]' AND c::INT > 5",
                    "filter: (c::varchar ~ [0-9] and 5<c::int)",
                    "SELECT id FROM t WHERE CASE WHEN c::VARCHAR ~ '[0-9]' THEN c::INT > 5 ELSE false END",
                    "id\n1\n3\n"
            },
            {
                    "SELECT id FROM t WHERE s ~ '^[0-9]+$' AND s = 12",
                    "filter: (s ~ ^[0-9]+$ and s=12)",
                    "SELECT id FROM t WHERE CASE WHEN s ~ '^[0-9]+$' THEN s = 12 ELSE false END",
                    "id\n1\n"
            },
            {
                    "SELECT id FROM t WHERE s ~ '^[0-9]+$' AND s > 5",
                    "filter: (s ~ ^[0-9]+$ and 5<s)",
                    "SELECT id FROM t WHERE CASE WHEN s ~ '^[0-9]+$' THEN s > 5 ELSE false END",
                    "id\n1\n"
            },
            {
                    "SELECT id FROM t WHERE str ~ '^[0-9]+$' AND str = 12",
                    "filter: (str ~ ^[0-9]+$ and str=12)",
                    "SELECT id FROM t WHERE CASE WHEN str ~ '^[0-9]+$' THEN str = 12 ELSE false END",
                    "id\n1\n"
            },
            {
                    "SELECT id FROM t WHERE s ~ '^[0-9]+$' AND s + 1 > 5",
                    "filter: (s ~ ^[0-9]+$ and 5<s+1)",
                    "SELECT id FROM t WHERE CASE WHEN s ~ '^[0-9]+$' THEN s + 1 > 5 ELSE false END",
                    "id\n1\n"
            },
            {
                    "SELECT id FROM t WHERE tag LIKE 'v%' AND x::DECIMAL(4, 2) > 1",
                    "filter: (tag like v% and 1.00<x::DECIMAL(4,2))",
                    "SELECT id FROM t WHERE CASE WHEN tag LIKE 'v%' THEN x::DECIMAL(4, 2) > 1 ELSE false END",
                    "id\n3\n"
            },
            {
                    // OR evaluates the guard first and stops where it holds: 'abc' and NULL never reach s > 5.
                    "SELECT id FROM t WHERE s !~ '^[0-9]+$' OR s > 5",
                    "filter: (s !~ ^[0-9]+$ or 5<s)",
                    "SELECT id FROM t WHERE CASE WHEN s !~ '^[0-9]+$' THEN true ELSE s > 5 END",
                    "id\n1\n2\n4\n"
            },
            {
                    "SELECT t1.id, t2.id FROM t t1 LEFT JOIN t t2 ON t1.id = t2.id AND t2.s ~ '^[0-9]+$' AND t2.s > 5",
                    "filter: (t2.s ~ ^[0-9]+$ and 5<t2.s)",
                    "SELECT t1.id, t2.id FROM t t1 LEFT JOIN t t2 ON t1.id = t2.id AND CASE WHEN t2.s ~ '^[0-9]+$' THEN t2.s > 5 ELSE false END",
                    "id\tid1\n1\t1\n2\tnull\n3\tnull\n4\tnull\n"
            },
            {
                    "SELECT t1.id, t2.id FROM t t1 LEFT JOIN t t2 ON t1.id = t2.id WHERE t2.s ~ '^[0-9]+$' AND t2.s > 5",
                    "filter: (t2.s ~ ^[0-9]+$ and 5<t2.s)",
                    "SELECT t1.id, t2.id FROM t t1 LEFT JOIN t t2 ON t1.id = t2.id WHERE CASE WHEN t2.s ~ '^[0-9]+$' THEN t2.s > 5 ELSE false END",
                    "id\tid1\n1\t1\n"
            }
    };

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
    public void testCheaperInfallibleConjunctMovesAheadOfFallibleOne() throws Exception {
        assertMemoryLeak(() -> {
            createGuardedTable();
            // id = 1 cannot fail, so it moves ahead of the DECIMAL cast written before it. The cast
            // then runs on row 1 alone, where '12' converts. Written order would run the cast on
            // row 2's 'abc' and fail: the reordering can only remove failures.
            assertQuery("SELECT id FROM t WHERE s::DECIMAL(10, 2) > 5 AND id = 1")
                    .noLeakCheck()
                    .withPlanContaining("filter: (id=1 and 5.00<s::DECIMAL(10,2))")
                    .returns("""
                            id
                            1
                            """);
        });
    }

    @Test
    public void testGuardedFactoryReusedAfterChanges() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t (id INT, s VARCHAR, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute(
                    """
                            INSERT INTO t VALUES
                                (1, '12', '2024-01-01T00:00:00.000000Z'),
                                (2, 'abc', '2024-01-01T01:00:00.000000Z'),
                                (3, '3', '2024-01-01T02:00:00.000000Z')
                            """
            );
            // s > 5 reads s as an INT and fails on a value that is not a number; the bound regex
            // written before it guards it.
            bindVariableService.clear();
            bindVariableService.setStr(0, "^[0-9]+$");
            try (RecordCursorFactory factory = select("SELECT id FROM t WHERE s ~ $1 AND s > 5")) {
                assertFactory(factory)
                        .withContext(sqlExecutionContext)
                        .returns("""
                                id
                                1
                                """);

                // New rows the guard rejects, in a new partition.
                execute("INSERT INTO t VALUES (4, 'xyz', '2024-01-02T00:00:00.000000Z'), (5, '40', '2024-01-02T01:00:00.000000Z')");
                assertFactory(factory)
                        .withContext(sqlExecutionContext)
                        .returns("""
                                id
                                1
                                5
                                """);

                // A new guard value: only '40' starts with 4.
                bindVariableService.setStr(0, "^4");
                assertFactory(factory)
                        .withContext(sqlExecutionContext)
                        .returns("""
                                id
                                5
                                """);

                execute("TRUNCATE TABLE t");
                assertFactory(factory)
                        .withContext(sqlExecutionContext)
                        .returns("""
                                id
                                """);
            }

            // A column added after the data exists: the query compiles again and reads a column top.
            execute("INSERT INTO t VALUES (6, 'def', '2024-01-03T00:00:00.000000Z'), (7, '8', '2024-01-03T01:00:00.000000Z')");
            execute("ALTER TABLE t ADD COLUMN k INT");
            execute("INSERT INTO t VALUES (8, 'ghi', '2024-01-03T02:00:00.000000Z', 1), (9, '9', '2024-01-03T03:00:00.000000Z', 2)");
            bindVariableService.setStr(0, "^[0-9]+$");
            assertQuery("SELECT id, k FROM t WHERE s ~ $1 AND s > 5")
                    .noLeakCheck()
                    .withPlanContaining("filter: (s ~ $0::string and 5<s)")
                    .returns("""
                            id\tk
                            7\tnull
                            9\t2
                            """);
        });
    }

    @Test
    public void testGuardedFilterOverManyFrames() throws Exception {
        // Frames of at most 100 rows, over four hourly partitions.
        setProperty(PropertyKey.CAIRO_SQL_PAGE_FRAME_MAX_ROWS, 100);
        assertMemoryLeak(() -> {
            execute(
                    """
                            CREATE TABLE t AS (
                                SELECT
                                    CASE WHEN x % 3 = 0 THEN 'b' ELSE 'g' END::VARCHAR tag,
                                    CASE WHEN x % 3 = 0 THEN 'bad' ELSE x::VARCHAR END::VARCHAR s,
                                    timestamp_sequence('2024-01-01', 1_440_000L) ts
                                FROM long_sequence(10_000)
                            ) TIMESTAMP(ts) PARTITION BY HOUR
                            """
            );
            // Every third row holds 'bad', which s > 5_000 cannot read as a number, and its tag 'b'
            // fails the guard. Of x in 5_001..10_000, 5_000 values, 3_333 - 1_666 = 1_667 are
            // multiples of 3, so 3_333 rows pass.
            for (int jitMode : new int[]{SqlJitMode.JIT_MODE_DISABLED, SqlJitMode.JIT_MODE_ENABLED}) {
                sqlExecutionContext.setJitMode(jitMode);
                assertQuery("SELECT count() c FROM t WHERE tag ~ 'g' AND s > 5_000")
                        .noLeakCheck()
                        .noRandomAccess()
                        .expectSize()
                        .withPlanContaining("filter: (tag ~ g and 5000<s)")
                        .returns("""
                                c
                                3333
                                """);
            }
        });
    }

    @Test
    public void testGuardedPredicatesKeepOrder() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t (x INT, d DECIMAL(10, 2), s VARCHAR, tag VARCHAR)");
            execute(
                    """
                            INSERT INTO t VALUES
                                (0, 0.00m, NULL, 'zero'),
                                (2, 2.00m, '10', 'valid'),
                                (5, 5.00m, '20', 'valid'),
                                (7288, 4.00m, 'abc', 'big')
                            """
            );

            // Guard `x != 0` (complexity 1) stays before arithmetic `10 / x > 2` (complexity 3); an INT
            // division by zero returns NULL, so this pair cannot fail either way.
            assertQuery("SELECT x FROM t WHERE x != 0 AND 10 / x > 2")
                    .noLeakCheck()
                    .returns("""
                            x
                            2
                            """);

            // Guard `s IS NOT NULL` (complexity 1) stays before `cast(s AS INT) > 15` (complexity 4); an
            // explicit cast returns NULL for 'abc', so this pair cannot fail either way.
            assertQuery("SELECT x FROM t WHERE s IS NOT NULL AND s::INT > 15")
                    .noLeakCheck()
                    .returns("""
                            x
                            5
                            """);

            // The guard costs less than the DECIMAL division, which fails on d = 0.00.
            assertQuery("SELECT x FROM t WHERE x != 0 AND 10.00m / d > 1")
                    .noLeakCheck()
                    .withPlanContaining("filter: (x!=0 and 1.0000<10.00/d)")
                    .returns("""
                            x
                            2
                            5
                            7288
                            """);

            // The guard costs as much as the cast, which fails on 7288 (too wide for DECIMAL(4, 2)).
            assertQuery("SELECT x FROM t WHERE tag = 'valid' AND x::DECIMAL(4, 2) > 1")
                    .noLeakCheck()
                    .withPlanContaining("filter: (tag='valid' and 1.00<x::DECIMAL(4,2))")
                    .returns("""
                            x
                            2
                            5
                            """);

            // The guards cost more than the conjuncts they guard: the cast and s read as an INT,
            // which fails on 'abc'. Each stays after its guard.
            assertQuery("SELECT x FROM t WHERE tag LIKE 'val%' AND x::DECIMAL(4, 2) > 1")
                    .noLeakCheck()
                    .withPlanContaining("filter: (tag like val% and 1.00<x::DECIMAL(4,2))")
                    .returns("""
                            x
                            2
                            5
                            """);
            assertQuery("SELECT x FROM t WHERE s <> 'abc' AND s > 15")
                    .noLeakCheck()
                    .withPlanContaining("filter: (s!='abc' and 15<s)")
                    .returns("""
                            x
                            5
                            """);
        });
    }

    @Test
    public void testGuardedThrowerBoundaryValues() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t (id INT, n VARCHAR, s VARCHAR)");
            // DECIMAL(10, 2) holds at most 99999999.99. The guards admit 1 to 8 integer digits with an
            // optional 1 or 2 digit fraction, and 1 to 9 digits for an INT: they reject the values
            // that would not convert, among them 100000000 and 2147483648 one past each type's range.
            execute(
                    """
                            INSERT INTO t VALUES
                                (1, '99999999.99', '999999999'),
                                (2, '0.01', '2147483648'),
                                (3, '100000000', '6'),
                                (4, '1e5', '-7'),
                                (5, '', NULL),
                                (6, NULL, '')
                            """
            );
            assertQuery("SELECT id, n FROM t WHERE n ~ '^[0-9]{1,8}(\\.[0-9]{1,2})?$' AND n::DECIMAL(10, 2) > 0")
                    .noLeakCheck()
                    .withPlanContaining("filter: (n ~ ^[0-9]{1,8}(\\.[0-9]{1,2})?$ and 0.00<n::DECIMAL(10,2))")
                    .returns("""
                            id\tn
                            1\t99999999.99
                            2\t0.01
                            """);
            assertQuery("SELECT id, s FROM t WHERE s ~ '^[0-9]{1,9}$' AND s > 5")
                    .noLeakCheck()
                    .withPlanContaining("filter: (s ~ ^[0-9]{1,9}$ and 5<s)")
                    .returns("""
                            id\ts
                            1\t999999999
                            3\t6
                            """);
        });
    }

    @Test
    public void testGuardedThrowingConjunctsKeepWrittenOrder() throws Exception {
        assertMemoryLeak(() -> {
            createGuardedTable();
            // None of the guarded conjuncts compiles to JIT, so both modes run the Java filter; JIT
            // on checks that the fallback to it keeps the order too.
            for (int jitMode : new int[]{SqlJitMode.JIT_MODE_DISABLED, SqlJitMode.JIT_MODE_ENABLED}) {
                sqlExecutionContext.setJitMode(jitMode);
                for (String[] guardedCase : GUARDED_CASES) {
                    // A filtered scan keeps random access, a join does not.
                    assertQuery(guardedCase[0])
                            .noLeakCheck()
                            .supportsRandomAccess(!guardedCase[0].contains(" JOIN "))
                            .withPlanContaining(guardedCase[1])
                            .returns(guardedCase[3]);
                    assertSqlCursors(guardedCase[2], guardedCase[0]);
                }
            }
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
    public void testThrowerWrittenFirstStillFails() throws Exception {
        assertMemoryLeak(() -> {
            createGuardedTable();
            // The cast is written first, and the regex after it costs more, so the cast runs on
            // row 2's '' and fails as in written order, with the same message, at the cast.
            final String query = "SELECT id FROM t WHERE n::DECIMAL(10, 2) > 5 AND n ~ '^[0-9]+$'";
            assertExceptionNoLeakCheck(
                    query,
                    query.indexOf("n::DECIMAL"),
                    "inconvertible value: `` [VARCHAR -> DECIMAL(10,2)]"
            );
            // The table and the same conjuncts in guarded order still work.
            assertQuery("SELECT id FROM t WHERE n ~ '^[0-9]+$' AND n::DECIMAL(10, 2) > 1")
                    .noLeakCheck()
                    .withPlanContaining("filter: (n ~ ^[0-9]+$ and 1.00<n::DECIMAL(10,2))")
                    .returns("""
                            id
                            3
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

            // replace() can fail ("breached memory limit") on a value past the string buffer limit,
            // so neither comparison over it moves ahead of the one written before it, even though
            // the positive one would sort first. testAndReordersRegexAndStrLike covers that tie-break
            // with ~ and !~, which cannot fail.
            assertQuery(
                    """
                            SELECT id FROM t
                            WHERE replace(s, 'other', 'none') != 'none'
                              AND replace(s, 'prefix', 'start') = 'start_middle_suffix'
                            """
            )
                    .noLeakCheck()
                    .withPlanContaining("filter: (replace(s,'other','none')!='none' and replace(s,'prefix','start')='start_middle_suffix')")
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

    // Row 2 holds the values that fail a guarded conjunct, row 4 NULL in every guarded column.
    private static void createGuardedTable() throws Exception {
        execute(
                """
                        CREATE TABLE t (
                            id INT,
                            s VARCHAR,
                            n VARCHAR,
                            str STRING,
                            sym SYMBOL,
                            tag VARCHAR,
                            d DECIMAL(10, 2),
                            a DOUBLE[],
                            idx INT,
                            x INT,
                            c CHAR,
                            ts TIMESTAMP
                        ) TIMESTAMP(ts) PARTITION BY DAY
                        """
        );
        execute(
                """
                        INSERT INTO t VALUES
                            (1, '12', '12.50', '12', '12', 'ok', 2.00m, ARRAY[1.0, 7.0], 2, 7288, '7', '2024-01-01T00:00:00.000000Z'),
                            (2, 'abc', '', 'abc', 'abc', 'bad', 0.00m, ARRAY[1.0], 0, 1, 'x', '2024-01-01T01:00:00.000000Z'),
                            (3, '3', '3', '3', '3', 'valid', 4.00m, ARRAY[9.0], 1, 50, '9', '2024-01-01T02:00:00.000000Z'),
                            (4, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, '2024-01-01T03:00:00.000000Z')
                        """
        );
    }
}
