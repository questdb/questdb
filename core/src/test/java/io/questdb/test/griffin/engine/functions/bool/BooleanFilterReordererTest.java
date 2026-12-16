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
import io.questdb.cairo.ImplicitCastException;
import io.questdb.cairo.SqlJitMode;
import io.questdb.cairo.security.AllowAllSecurityContext;
import io.questdb.cairo.sql.Function;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.griffin.FunctionParser;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContextImpl;
import io.questdb.griffin.TextPlanSink;
import io.questdb.griffin.engine.PerWorkerLocks;
import io.questdb.griffin.engine.functions.BinaryFunction;
import io.questdb.griffin.engine.functions.MultiArgFunction;
import io.questdb.griffin.engine.functions.QuaternaryFunction;
import io.questdb.griffin.engine.functions.TernaryFunction;
import io.questdb.griffin.engine.functions.UnaryFunction;
import io.questdb.griffin.engine.functions.regex.SymbolKeySetProvider;
import io.questdb.griffin.engine.table.AsyncFilterAtom;
import io.questdb.std.Misc;
import io.questdb.std.ObjList;
import io.questdb.std.Rnd;
import io.questdb.test.AbstractCairoTest;
import io.questdb.test.cairo.sql.async.SlotGatedWorkStealingStrategy;
import io.questdb.test.griffin.fuzz.FuzzConfig;
import io.questdb.test.griffin.fuzz.FuzzSource;
import io.questdb.test.griffin.fuzz.FuzzTable;
import io.questdb.test.griffin.fuzz.FuzzTableFactory;
import io.questdb.test.griffin.fuzz.clauses.SimpleClause;
import io.questdb.test.mp.TestWorkerPool;
import io.questdb.test.tools.TestUtils;
import org.junit.Assert;
import org.junit.Test;

import java.util.concurrent.CountDownLatch;

public class BooleanFilterReordererTest extends AbstractCairoTest {
    private static final int CORPUS_SIZE = 20_000;
    private static final int WORKER_COUNT = 4;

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
    public void testGeneratedQueriesKeepWorkerCopiesInOwnerOrder() throws Exception {
        // The query fuzzer compares rows, which a worker copy in another order than the owner's rarely
        // changes, so this check runs over the fuzzer's single-table queries instead. Each Async Filter
        // whose filter is not thread safe gives every worker a copy of its own, compiled in the owner's
        // order. The counts below hold the corpus to the shapes that make the check worth something.
        assertMemoryLeak(() -> {
            final Rnd rnd = new Rnd(0x5eed, 0x4a05);
            final FuzzConfig config = new FuzzConfig(rnd);
            final FuzzTableFactory tableFactory = new FuzzTableFactory(config);
            final ObjList<FuzzTable> tables = new ObjList<>();
            for (int i = 0; i < config.getNumTables(); i++) {
                tables.add(tableFactory.create(rnd, "fuzz_t" + i, sql -> execute(sql), AbstractCairoTest::drainWalQueue));
            }
            final FunctionParser functionParser = new FunctionParser(configuration, engine.getFunctionFactoryCache());
            int reordered = 0;
            int reorderedSymbolPatterns = 0;
            int reorderedThreeTermChains = 0;
            int reorderedFourTermChains = 0;
            try (SqlExecutionContextImpl context = new SqlExecutionContextImpl(engine, WORKER_COUNT)) {
                context.with(AllowAllSecurityContext.INSTANCE, null, null, -1, null);
                for (int i = 0; i < CORPUS_SIZE; i++) {
                    final FuzzTable table = tables.getQuick(rnd.nextInt(tables.size()));
                    final String sql = SimpleClause.generate(rnd, FuzzSource.direct(table), null, false).sql();
                    final RecordCursorFactory factory;
                    try {
                        factory = engine.select(sql, context);
                    } catch (ImplicitCastException | SqlException e) {
                        // a garbled name or a shape the engine rejects, as QueryRunner accepts
                        continue;
                    }
                    try (factory) {
                        RecordCursorFactory filterFactory = factory;
                        while (filterFactory != null && !(filterFactory.getAtom() instanceof AsyncFilterAtom)) {
                            filterFactory = filterFactory.getBaseFactory();
                        }
                        if (filterFactory == null) {
                            continue;
                        }
                        final AsyncFilterAtom atom = (AsyncFilterAtom) filterFactory.getAtom();
                        final Function owner = atom.getFilter(-1);
                        if (owner.isThreadSafe()) {
                            continue;
                        }
                        assertWorkerCopiesMatchOwner(sql, atom);

                        // The filter as written, compiled from the expression and the metadata the
                        // copies come from, but without the reorder. Where it differs from the owner's,
                        // a copy compiled as written would differ too.
                        final Function asWritten = functionParser.parseFunction(
                                filterFactory.getStealFilterExpr(),
                                filterFactory.getBaseFactory().getMetadata(),
                                context
                        );
                        try {
                            if (!filterPlan(asWritten).equals(filterPlan(owner))) {
                                reordered++;
                                if (hasSymbolPattern(owner)) {
                                    reorderedSymbolPatterns++;
                                }
                                // The reorder rebuilds a chain of three or four conjuncts as one AND node.
                                switch (owner.getClass().getSimpleName()) {
                                    case "TernaryAndBooleanFunction" -> reorderedThreeTermChains++;
                                    case "QuaternaryAndBooleanFunction" -> reorderedFourTermChains++;
                                    default -> {
                                    }
                                }
                            }
                        } finally {
                            Misc.free(asWritten);
                        }
                    }
                }
            }
            // The pinned seed gives 993, 53, 173 and 31 queries; twelve seeds gave at least 657, 30, 108
            // and 14.
            Assert.assertTrue(
                    "the generator produced " + reordered + " reordered Async Filters with worker copies in " + CORPUS_SIZE + " queries",
                    reordered >= 250
            );
            Assert.assertTrue(
                    "the generator produced " + reorderedSymbolPatterns + " reordered Async Filters with worker copies that match a SYMBOL pattern in " + CORPUS_SIZE + " queries",
                    reorderedSymbolPatterns >= 12
            );
            Assert.assertTrue(
                    "the generator produced " + reorderedThreeTermChains + " reordered Async Filters with worker copies over three conjuncts in " + CORPUS_SIZE + " queries",
                    reorderedThreeTermChains >= 40
            );
            Assert.assertTrue(
                    "the generator produced " + reorderedFourTermChains + " reordered Async Filters with worker copies over four conjuncts in " + CORPUS_SIZE + " queries",
                    reorderedFourTermChains >= 5
            );
        });
    }

    @Test
    public void testParallelNonThreadSafeRegexFilterReordersConsistently() throws Exception {
        // 100-row page frames give the workers 10 frames to filter.
        setProperty(PropertyKey.CAIRO_SQL_PAGE_FRAME_MAX_ROWS, 100);
        // Once the latch below is installed, the owner steals no frame until a worker has taken a
        // slot. The frame sequence reads the provider when the query compiles, and the overrides
        // reset it after the test.
        factoryProvider = SlotGatedWorkStealingStrategy.newFactoryProvider();
        assertMemoryLeak(() -> TestUtils.execute(
                new TestWorkerPool(WORKER_COUNT, TestUtils.getWorkerPoolMode(TestUtils.generateRandom(LOG))),
                (engine, compiler, context) -> {
                    engine.execute(
                            """
                                    CREATE TABLE t AS (
                                        SELECT
                                            x::INT id,
                                            CASE WHEN x % 2 = 0 THEN 'alpha_' || x || '_omega' ELSE 'beta_' || x END::VARCHAR v
                                        FROM long_sequence(1000)
                                    )
                                    """,
                            context
                    );
                    context.setJitMode(SqlJitMode.JIT_MODE_DISABLED);
                    // ConstLikeStrFunction is non-thread-safe, forcing compileWorkerFiltersConditionally()
                    // to compile a copy of the filter for each worker. Every multiple of 4 is even and so
                    // holds an alpha value: 25 of the 100 rows of each frame match.
                    final String sql = """
                            SELECT count() FROM t
                            WHERE v LIKE 'alpha%omega'
                              AND id % 4 = 0
                            """;
                    final String expected = """
                            count
                            250
                            """;
                    try (RecordCursorFactory factory = engine.select(sql, context)) {
                        final AsyncFilterAtom atom = (AsyncFilterAtom) TestUtils.findAtom(factory, sql);
                        assertWorkerCopiesMatchOwner(sql, atom);

                        // A worker takes a slot before the owner steals a frame, so a copy filters at
                        // least one frame, and every frame holds matches.
                        final PerWorkerLocks locks = atom.getPerWorkerLocks();
                        final CountDownLatch acquired = new CountDownLatch(1);
                        locks.setTestAcquireLatch(acquired);
                        try {
                            assertFactory(factory)
                                    .withContext(context)
                                    .noRandomAccess()
                                    .expectSize()
                                    .returns(expected);
                        } finally {
                            locks.setTestAcquireLatch(null);
                        }
                        Assert.assertEquals("no worker filtered a frame", 0, acquired.getCount());
                    }

                    // The owner moves the cheap INT predicate ahead of the regex.
                    assertQuery(sql)
                            .withEngine(engine)
                            .withContext(context)
                            .noLeakCheck()
                            .noRandomAccess()
                            .expectSize()
                            .withPlanContaining("Async Filter workers: 4", "filter: (id%4=0 and v ~ alpha.*?omega)")
                            .returns(expected);
                },
                configuration,
                LOG
        ));
    }

    @Test
    public void testParallelSymbolPatternResidualReordersConsistently() throws Exception {
        assertMemoryLeak(() -> TestUtils.execute(
                new TestWorkerPool(WORKER_COUNT, TestUtils.getWorkerPoolMode(TestUtils.generateRandom(LOG))),
                (engine, compiler, context) -> {
                    engine.execute(
                            "CREATE TABLE t (sym SYMBOL INDEX TYPE POSTING INCLUDE (id, txt), id INT, txt STRING, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY",
                            context
                    );
                    engine.execute(
                            """
                                    INSERT INTO t VALUES
                                        ('aa', 4, 'xxaZbyy', 0),
                                        ('ab', 8, 'nomatch', 1),
                                        ('ba', 12, 'xxaZbyy', 2),
                                        ('aa', 6, 'xxaZbyy', 3),
                                        ('aa', 16, null, 4),
                                        (null, 20, 'xxaZbyy', 5),
                                        ('ab', 24, 'a-b', 6),
                                        ('zz', 28, 'aXb', 7)
                                    """,
                            context
                    );
                    engine.execute("INSERT INTO t SELECT 'zz', x::INT, 'nomatch', timestamp_sequence(8, 1) FROM long_sequence(200)", context);

                    // The pattern on the indexed symbol becomes the provider of a prepared filter and the
                    // other conjuncts its residual, which the code generator joins in reverse order:
                    // txt LIKE '%a_b%' AND id % 4 = 0. The LIKE is not thread safe, so each worker gets a
                    // copy of the prepared filter, and the owner offers its state to each copy by position
                    // in the tree.
                    final String sql = "SELECT sym, id, txt FROM t WHERE sym LIKE 'a%' AND id % 4 = 0 AND txt LIKE '%a_b%'";
                    try (RecordCursorFactory factory = engine.select(sql, context)) {
                        assertWorkerCopiesMatchOwner(sql, (AsyncFilterAtom) TestUtils.findAtom(factory, sql));
                    }

                    // The owner moves the INT predicate (complexity 3) of the residual ahead of the
                    // regex (complexity 51). EXPLAIN opens a cursor first, so the pattern shows that it
                    // offered its symbol keys to the copies.
                    assertQuery(sql)
                            .withEngine(engine)
                            .withContext(context)
                            .noLeakCheck()
                            .withPlanContaining(
                                    "Async Filter workers: 4",
                                    "filter: sym like a% [state-shared] and (id%4=0 and txt ~ .*?a.b.*?)",
                                    "AdaptiveSymbolPattern",
                                    "CoveringIndex"
                            )
                            .returns("""
                                    sym\tid\ttxt
                                    aa\t4\txxaZbyy
                                    ab\t24\ta-b
                                    """);
                },
                configuration,
                LOG
        ));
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
            createStringTableAndBinds();

            // Every string/LIKE/ILIKE/starts_with function must cost more than `id = n` and sort after it.
            // `id = n` compares two columns and costs 2, what a function of two columns or bind variables
            // costs without a getComplexity() override of its own: a two-argument function that lost its
            // override ties with it and keeps its written place ahead of it, and so does a one-argument
            // one, which costs 1.
            final String[][] cases = {
                    {"v1 = v2", "filter: (id=n and v1=v2)"},
                    {"v1 = $1", "filter: (id=n and v1=$0::varchar)"},
                    {"s LIKE $2", "filter: (id=n and s ~ $1::string [case-sensitive])"},
                    {"s LIKE '%suffix'", "filter: (id=n and s like %suffix)"},
                    {"s ILIKE '%MIDDLE%'", "filter: (id=n and s ilike %middle%)"},
                    {"s ILIKE '%SUFFIX'", "filter: (id=n and s ilike %suffix)"},
                    {"s ILIKE 'PREFIX%'", "filter: (id=n and s ilike prefix%)"},
                    {"v1 LIKE '%a%'", "filter: (id=n and v1 like %a%)"},
                    {"v1 LIKE '%abcdefghij%'", "filter: (id=n and v1 like %abcdefghij%)"},
                    {"v1 ILIKE '%MIDDLE%'", "filter: (id=n and v1 ilike %middle%)"},
                    {"v1 ILIKE '%SUFFIX'", "filter: (id=n and v1 ilike %suffix)"},
                    {"v1 ILIKE 'ABCDEFGHIJ%'", "filter: (id=n and v1 ilike abcdefghij%)"},
                    {"starts_with(v1, v2)", "filter: (id=n and starts_with(v1, v2))"}
            };

            for (String[] testCase : cases) {
                assertQuery("SELECT id FROM t WHERE " + testCase[0] + " AND id = n")
                        .noLeakCheck()
                        .withPlanContaining(testCase[1])
                        .returns("""
                                id
                                1
                                """);
            }

            // EqVarcharStrFunctionFactory.Func and EmptyCheckFunc report COMPLEXITY_STRING_EQ:
            // they sort after `id = n` and before `LIKE '%...%'`.
            assertQuery("SELECT id FROM t WHERE v1 LIKE '%a%' AND v1 = s AND id = n")
                    .noLeakCheck()
                    .withPlanContaining("filter: (id=n and s=v1 and v1 like %a%)")
                    .returns("""
                            id
                            """);
            assertQuery("SELECT id FROM t WHERE v1 LIKE '%a%' AND v1 <> '' AND id = n")
                    .noLeakCheck()
                    .withPlanContaining("filter: (id=n and v1!='' and v1 like %a%)")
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

    @Test
    public void testBindLikeSortsAfterConstRegexLike() throws Exception {
        assertMemoryLeak(() -> {
            createStringTableAndBinds();

            // BindLikeStrFunction compiles its bound pattern to a regex in init(), so it costs
            // COMPLEXITY_REGEX plus its two arguments (52), one more than ConstLikeStrFunction, which
            // matches a constant pattern by regex (51): written after one, it stays behind it, where a
            // cheaper cost class would move it ahead.
            assertQuery("SELECT id FROM t WHERE s LIKE 'prefix%suffix' AND s LIKE $2 AND id = n")
                    .noLeakCheck()
                    .withPlanContaining("filter: (id=n and s ~ prefix.*?suffix and s ~ $1::string [case-sensitive])")
                    .returns("""
                            id
                            1
                            """);
        });
    }

    @Test
    public void testBinaryVarcharEqAndStartsWithSortBeforeContainsLike() throws Exception {
        assertMemoryLeak(() -> {
            createStringTableAndBinds();

            // EqVarcharFunctionFactory.Func (`v1 = v2`) and HalfRuntimeConstFunc (`v1 = $1`) cost
            // COMPLEXITY_STRING_EQ, and StartsWithVarcharFunctionFactory.Func (`starts_with(v1, v2)`)
            // COMPLEXITY_STRING_AFFIX, plus their two arguments (5, 5 and 7): each sorts after `id = n` (2)
            // and before the `LIKE '%a%'` written ahead of it (COMPLEXITY_STRING_OP plus its argument, 11).
            final String[][] cases = {
                    {"v1 = v2", "filter: (id=n and v1=v2 and v1 like %a%)"},
                    {"v1 = $1", "filter: (id=n and v1=$0::varchar and v1 like %a%)"},
                    {"starts_with(v1, v2)", "filter: (id=n and starts_with(v1, v2) and v1 like %a%)"}
            };

            for (String[] testCase : cases) {
                assertQuery("SELECT id FROM t WHERE v1 LIKE '%a%' AND " + testCase[0] + " AND id = n")
                        .noLeakCheck()
                        .withPlanContaining(testCase[1])
                        .returns("""
                                id
                                1
                                """);
            }
        });
    }

    // Each worker filters through a copy of its own, which must hold the owner's predicates in the
    // owner's order: the owner offers its state to each copy by position in the tree. The plan of the
    // query shows only the owner's filter.
    private static void assertWorkerCopiesMatchOwner(String sql, AsyncFilterAtom atom) {
        final Function owner = atom.getFilter(-1);
        final String ownerPlan = filterPlan(owner);
        for (int slot = 0; slot < WORKER_COUNT; slot++) {
            final Function copy = atom.getFilter(slot);
            Assert.assertNotSame(sql + "\nslot " + slot, owner, copy);
            for (int other = 0; other < slot; other++) {
                Assert.assertNotSame(sql + "\nslot " + slot, atom.getFilter(other), copy);
            }
            Assert.assertEquals(sql + "\nslot " + slot, ownerPlan, filterPlan(copy));
        }
    }

    // Table t and the bind variables of the string and LIKE cost tests. `n` equals `id` on both rows, so
    // `id = n` keeps every row; $1 (VARCHAR) equals row 1's v1 and v2, and $2 (STRING) is a LIKE pattern
    // that matches row 1's s.
    private static void createStringTableAndBinds() throws SqlException {
        execute("CREATE TABLE t (id INT, n INT, s STRING, v1 VARCHAR, v2 VARCHAR)");
        execute(
                """
                        INSERT INTO t VALUES
                            (1, 1, 'prefix_middle_suffix', 'abcdefghij_prefix_middle_suffix', 'abcdefghij_prefix_middle_suffix'),
                            (2, 2, 'other', 'foo', 'bar')
                        """
        );
        bindVariableService.setVarchar(0, new io.questdb.std.str.Utf8String("abcdefghij_prefix_middle_suffix"));
        bindVariableService.setStr(1, "%middle%");
    }

    private static String filterPlan(Function filter) {
        final TextPlanSink planSink = new TextPlanSink();
        planSink.val(filter);
        return planSink.getSink().toString();
    }

    // True when the filter matches a SYMBOL column against a LIKE, ILIKE or regex pattern: such a
    // predicate takes the symbol keys its owner resolved, from the predicate at its own position.
    private static boolean hasSymbolPattern(Function function) {
        if (function instanceof SymbolKeySetProvider) {
            return true;
        }
        if (function instanceof UnaryFunction unary) {
            return hasSymbolPattern(unary.getArg());
        }
        if (function instanceof BinaryFunction binary) {
            return hasSymbolPattern(binary.getLeft()) || hasSymbolPattern(binary.getRight());
        }
        if (function instanceof TernaryFunction ternary) {
            return hasSymbolPattern(ternary.getLeft()) || hasSymbolPattern(ternary.getCenter()) || hasSymbolPattern(ternary.getRight());
        }
        if (function instanceof QuaternaryFunction quaternary) {
            return hasSymbolPattern(quaternary.getFunc0()) || hasSymbolPattern(quaternary.getFunc1())
                    || hasSymbolPattern(quaternary.getFunc2()) || hasSymbolPattern(quaternary.getFunc3());
        }
        if (function instanceof MultiArgFunction multiArg) {
            final ObjList<Function> args = multiArg.args();
            for (int i = 0, n = args.size(); i < n; i++) {
                if (hasSymbolPattern(args.getQuick(i))) {
                    return true;
                }
            }
        }
        return false;
    }
}
