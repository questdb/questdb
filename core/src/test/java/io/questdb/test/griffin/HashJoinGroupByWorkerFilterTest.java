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

import io.questdb.cairo.CairoEngine;
import io.questdb.cairo.CursorPrinter;
import io.questdb.cairo.security.AllowAllSecurityContext;
import io.questdb.cairo.sql.Function;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.griffin.HashJoinGroupByFunctions;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.SqlExecutionContextImpl;
import io.questdb.griffin.TextPlanSink;
import io.questdb.griffin.engine.functions.bool.StaticSymbolKeys;
import io.questdb.griffin.engine.functions.regex.AbstractLikeSymbolFunctionFactory;
import io.questdb.griffin.engine.functions.regex.MatchSymbolFunctionFactory;
import io.questdb.griffin.engine.table.AsyncFilterContext;
import io.questdb.griffin.engine.table.AsyncHashJoinGroupByAtom;
import io.questdb.mp.WorkerPoolMode;
import io.questdb.std.ObjList;
import io.questdb.std.str.StringSink;
import io.questdb.test.AbstractCairoTest;
import io.questdb.test.mp.TestWorkerPool;
import io.questdb.test.tools.TestUtils;
import org.jetbrains.annotations.Nullable;
import org.junit.Assert;
import org.junit.Before;
import org.junit.Test;

import java.lang.reflect.Field;

import static io.questdb.test.griffin.HashJoinGroupByQualificationTest.context;
import static io.questdb.test.griffin.HashJoinGroupByQualificationTest.fused;
import static io.questdb.test.griffin.HashJoinGroupByQualificationTest.ordinary;
import static io.questdb.test.griffin.HashJoinGroupByQualificationTest.plan;
import static io.questdb.test.griffin.HashJoinGroupByQualificationTest.result;

/**
 * A regex holds a {@link java.util.regex.Matcher}, so a build filter that uses one is not thread
 * safe. The planner compiles a copy of such a filter per worker, both the build scan's WHERE filter
 * and an outer join's ON condition on the build alone, and a build in rounds runs each frame through
 * the copy of the slot that took the frame. These tests run that build on real workers, where a
 * shared filter would race, and compare the rows with the ordinary plan's.
 * <p>
 * A WHERE conjunct over the null-extended side of an outer join runs after the join, on the owner's
 * post-join filter or a worker's copy of it. The owner resolves the keys of each SYMBOL predicate
 * once per execution and hands them to each copy position by position, so every copy must hold the
 * same predicates in the same order as the owner. The post-join tests put a predicate that sorts
 * later ahead of two SYMBOL predicates of one class, which a copy ordered differently from the owner
 * would answer with the other predicate's keys.
 */
public class HashJoinGroupByWorkerFilterTest extends AbstractCairoTest {
    // An INNER join builds b, the smaller input, and runs the WHERE regex as its scan's filter, over
    // b's VARCHAR and STRING columns or over its SYMBOL columns cast to those types.
    private static final String[] INNER_QUERIES = {
            "SELECT p.g, count() n, sum(b.w) w, sum(p.v) v FROM p JOIN b ON p.id = b.id WHERE b.name::VARCHAR ~ 'x.*' ORDER BY p.g",
            "SELECT count() n, sum(b.w) w FROM p JOIN b ON p.id = b.id WHERE b.name::VARCHAR ~ 'x.*' AND b.tag::STRING ~ 't[01]'",
            "SELECT p.g, count() n, sum(b.w) w, sum(p.v) v FROM p JOIN b ON p.id = b.id WHERE b.vname ~ 'x.*' ORDER BY p.g",
            "SELECT count() n, sum(b.w) w FROM p JOIN b ON p.id = b.id WHERE b.vname ~ 'x.*' AND b.stag ~ 't[01]'"
    };
    // b's ON condition and its scan's WHERE filter both use a regex, over b's VARCHAR and STRING
    // columns or over its SYMBOL columns cast to those types. The build runs both filters over its
    // page frames, so a variable-size column they read never reaches the row heap. A LEFT join
    // builds b, the input after it, and a RIGHT join, which the planner runs as a LEFT one, builds b too.
    private static final String[] OUTER_QUERIES = {
            """
                    SELECT p.g, count() n, count(b.id) m, sum(b.w) w, sum(p.v) v
                    FROM p LEFT JOIN (SELECT * FROM b WHERE tag::STRING ~ 't[01]') b ON p.id = b.id AND b.name::VARCHAR ~ 'x.*'
                    ORDER BY p.g
                    """,
            """
                    SELECT count() n, count(b.id) m, sum(b.w) w, sum(p.v) v
                    FROM p LEFT JOIN (SELECT * FROM b WHERE tag::STRING ~ 't[01]') b ON p.id = b.id AND b.name::VARCHAR ~ 'x.*'
                    """,
            """
                    SELECT p.g, count() n, count(b.id) m, sum(b.w) w
                    FROM (SELECT * FROM b WHERE tag::STRING ~ 't[01]') b RIGHT JOIN p ON p.id = b.id AND b.name::VARCHAR ~ 'x.*'
                    ORDER BY p.g
                    """,
            // A regex over the SYMBOL column itself keeps per-dictionary state in each copy.
            """
                    SELECT p.g, count() n, count(b.id) m, sum(b.w) w
                    FROM p LEFT JOIN (SELECT * FROM b WHERE tag::STRING ~ 't[01]') b ON p.id = b.id AND b.name ~ 'x.*'
                    ORDER BY p.g
                    """,
            // A composite key stages into the build's map, which partitions per round too.
            """
                    SELECT p.g, count() n, count(b.id) m, sum(b.w) w
                    FROM p LEFT JOIN (SELECT * FROM b WHERE tag::STRING ~ 't[01]') b
                        ON p.id = b.id AND p.g = b.g AND b.name::VARCHAR ~ 'x.*'
                    ORDER BY p.g
                    """,
            """
                    SELECT p.g, count() n, count(b.id) m, sum(b.w) w, sum(p.v) v
                    FROM p LEFT JOIN (SELECT * FROM b WHERE stag ~ 't[01]') b ON p.id = b.id AND b.vname ~ 'x.*'
                    ORDER BY p.g
                    """,
            """
                    SELECT p.g, count() n, count(b.id) m, sum(b.w) w
                    FROM (SELECT * FROM b WHERE stag ~ 't[01]') b RIGHT JOIN p ON p.id = b.id AND b.vname ~ 'x.*'
                    ORDER BY p.g
                    """,
            """
                    SELECT p.g, count() n, count(b.id) m, sum(b.w) w
                    FROM p LEFT JOIN (SELECT * FROM b WHERE stag ~ 't[01]') b
                        ON p.id = b.id AND p.g = b.g AND b.vname ~ 'x.*'
                    ORDER BY p.g
                    """
    };
    // ids 1, 3 and 6 of p pass. QuestDB's NULL NOT IN ('x', 'y') is true, so id 6 does.
    private static final String POST_JOIN_IDS_1_3_6 = """
            g\tn\tv
            0:INT\t400:LONG\t25600.0:DOUBLE
            1:INT\t800:LONG\t4000.0:DOUBLE
            """;
    // r holds 400 rows of each id from 0 to 9, and g is the id's parity, so each expected row counts
    // 400 pairs per p id that passes. r's ids 8 and 9 have no p row, so they join a NULL-extended one.
    // The last three values count what the first execution of a fresh factory resolves: dictionary
    // scans of the LIKE and ILIKE patterns that are bound or other than a plain prefix, suffix or
    // infix, dictionary scans of the regex patterns, and IN list resolutions. The owner resolves
    // each predicate once, and every copy takes the owner's keys.
    private static final PostJoinQuery[] POST_JOIN_QUERIES = {
            // All three conjuncts cost the same, and the negation sorts last.
            new PostJoinQuery("""
                    SELECT r.g, count() n, sum(p.v) v
                    FROM r LEFT JOIN p ON r.id = p.id
                    WHERE p.s0 NOT IN ('x', 'y') AND p.s1 LIKE 'a%' AND p.s2 LIKE 'b%'
                    ORDER BY r.g
                    """, "(p.s1 like a% and p.s2 like b% and not (p.s0 in [x,y]))", POST_JOIN_IDS_1_3_6, 0, 0, 1),
            new PostJoinQuery("""
                    SELECT r.g, count() n, sum(p.v) v
                    FROM r LEFT JOIN p ON r.id = p.id
                    WHERE p.s0 NOT IN ('x', 'y') AND p.s1 IN ('a1', 'a2') AND p.s2 IN ('b1', 'b2')
                    ORDER BY r.g
                    """, null, POST_JOIN_IDS_1_3_6, 0, 0, 3),
            new PostJoinQuery("""
                    SELECT r.g, count() n, sum(p.v) v
                    FROM r LEFT JOIN p ON r.id = p.id
                    WHERE p.s0 NOT IN ('x', 'y') AND p.s1 ~ '^a' AND p.s2 ~ '^b'
                    ORDER BY r.g
                    """, null, POST_JOIN_IDS_1_3_6, 0, 2, 1),
            new PostJoinQuery("""
                    SELECT r.g, count() n, sum(p.v) v
                    FROM r LEFT JOIN p ON r.id = p.id
                    WHERE p.s0 NOT IN ('x', 'y') AND p.s1 ILIKE 'A%' AND p.s2 ILIKE 'B%'
                    ORDER BY r.g
                    """, null, POST_JOIN_IDS_1_3_6, 0, 0, 1),
            // Four conjuncts and no grouping key: only id 3 passes.
            new PostJoinQuery("""
                    SELECT count() n, sum(p.v) v
                    FROM r LEFT JOIN p ON r.id = p.id
                    WHERE p.s0 NOT IN ('x', 'y') AND p.v > 1 AND p.s1 LIKE '%2' AND p.s2 LIKE '%1'
                    """, null, """
                    n\tv
                    400:LONG\t3200.0:DOUBLE
                    """, 0, 0, 1),
            // The planner runs a RIGHT join as a LEFT one with its inputs swapped.
            new PostJoinQuery("""
                    SELECT r.g, count() n, sum(p.v) v
                    FROM p RIGHT JOIN r ON r.id = p.id
                    WHERE p.s0 NOT IN ('x', 'y') AND p.s1 LIKE 'a%' AND p.s2 LIKE 'b%'
                    ORDER BY r.g
                    """, null, POST_JOIN_IDS_1_3_6, 0, 0, 1),
            new PostJoinQuery("""
                    WITH q AS (
                        SELECT r.g, count() n, sum(p.v) v
                        FROM r LEFT JOIN p ON r.id = p.id
                        WHERE p.s0 NOT IN ('x', 'y') AND p.s1 LIKE 'a%' AND p.s2 LIKE 'b%'
                    )
                    SELECT * FROM q ORDER BY g
                    """, null, POST_JOIN_IDS_1_3_6, 0, 0, 1),
            // An OR chain puts the negation first. ids 0, 2, 4, 6 and 5 pass, and so do the NULL-extended
            // rows of ids 8 and 9, whose NULL s0 passes NOT IN.
            new PostJoinQuery("""
                    SELECT r.g, count() n, sum(p.v) v
                    FROM r LEFT JOIN p ON r.id = p.id
                    WHERE p.s1 LIKE 'c%' OR p.s2 LIKE 'd%' OR NOT (p.s0 IN ('z0', 'z1'))
                    GROUP BY r.g
                    ORDER BY r.g
                    """, "((not (p.s0 in [z0,z1]) or p.s1 like c%) or p.s2 like d%)", """
                    g\tn\tv
                    0:INT\t2000:LONG\t34000.0:DOUBLE
                    1:INT\t800:LONG\t12800.0:DOUBLE
                    """, 0, 0, 1),
            // No s2 value starts with q, so the key set of s2 LIKE 'q%' is empty.
            new PostJoinQuery("""
                    SELECT r.g, count() n, sum(p.v) v
                    FROM r LEFT JOIN p ON r.id = p.id
                    WHERE p.s0 NOT IN ('x', 'y') AND p.s1 LIKE 'a%' AND p.s2 LIKE 'q%'
                    ORDER BY r.g
                    """, null, "g\tn\tv\n", 0, 0, 1)
    };
    // p's dictionaries number their keys in row order: s1 holds c1=0, a1=1, c2=2, a2=3 and s2 holds
    // d1=0, b1=1, b2=2, d2=3, so a key set resolved for one column selects other rows of the other.
    private static final String POST_JOIN_ROWS = """
            INSERT INTO p VALUES
                (0, 'z0', 'c1', 'd1', 1.0),
                (1, 'z1', 'a1', 'b1', 2.0),
                (2, 'x', 'c2', 'b2', 4.0),
                (3, 'z0', 'a2', 'b1', 8.0),
                (4, 'y', 'a1', 'b2', 16.0),
                (5, 'z1', 'a2', 'd2', 32.0),
                (6, NULL, 'a1', 'b1', 64.0),
                (7, 'z0', NULL, 'b2', 128.0)
            """;
    private static final int WORKER_COUNT = 4;

    @Override
    @Before
    public void setUp() {
        super.setUp();
        HashJoinBuildMode.PARALLEL.applyProperties(node1.getConfigurationOverrides());
    }

    @Test
    public void testInnerJoinBuildRegexWithFiberWorkers() throws Exception {
        assertWorkerFilters(WorkerPoolMode.FIBER_HOST, INNER_QUERIES, false);
    }

    @Test
    public void testInnerJoinBuildRegexWithLegacyWorkers() throws Exception {
        assertWorkerFilters(WorkerPoolMode.LEGACY, INNER_QUERIES, false);
    }

    @Test
    public void testInnerJoinBuildRegexWithOwnerWorkStealing() throws Exception {
        assertWorkerFilters(null, INNER_QUERIES, false);
    }

    @Test
    public void testOuterJoinBuildRegexWithFiberWorkers() throws Exception {
        assertWorkerFilters(WorkerPoolMode.FIBER_HOST, OUTER_QUERIES, true);
    }

    @Test
    public void testOuterJoinBuildRegexWithLegacyWorkers() throws Exception {
        assertWorkerFilters(WorkerPoolMode.LEGACY, OUTER_QUERIES, true);
    }

    @Test
    public void testOuterJoinBuildRegexWithOwnerWorkStealing() throws Exception {
        assertWorkerFilters(null, OUTER_QUERIES, true);
    }

    @Test
    public void testPostJoinSymbolFilterWithFiberWorkers() throws Exception {
        assertPostJoinSymbolFilters(WorkerPoolMode.FIBER_HOST);
    }

    @Test
    public void testPostJoinSymbolFilterWithLegacyWorkers() throws Exception {
        assertPostJoinSymbolFilters(WorkerPoolMode.LEGACY);
    }

    @Test
    public void testPostJoinSymbolFilterWithOwnerWorkStealing() throws Exception {
        assertPostJoinSymbolFilters(null);
    }

    // Each slot must filter through a function of its own: the owner's and every worker's are
    // distinct objects, none of them thread safe.
    private static void assertDistinctCopies(String label, Function owner, ObjList<Function> copies) {
        Assert.assertNotNull(label, owner);
        Assert.assertFalse(label, owner.isThreadSafe());
        Assert.assertNotNull(label, copies);
        Assert.assertEquals(label, WORKER_COUNT, copies.size());
        for (int i = 0; i < WORKER_COUNT; i++) {
            final Function copy = copies.getQuick(i);
            Assert.assertNotNull(label, copy);
            Assert.assertNotSame(label, owner, copy);
            Assert.assertSame(label, owner.getClass(), copy.getClass());
            for (int j = 0; j < i; j++) {
                Assert.assertNotSame(label, copies.getQuick(j), copy);
            }
        }
    }

    // Executes a fresh fused factory: first counting the SYMBOL key resolutions that the owner makes
    // for itself and its copies, then twice more, which gives a copy that took the wrong keys more
    // frames to show on. Each execution must match the hand count and the ordinary plan.
    private static void assertPostJoinExecutions(
            CairoEngine db,
            PostJoinQuery query,
            RecordCursorFactory factory,
            SqlExecutionContextImpl context
    ) throws Exception {
        Assert.assertEquals(query.sql, query.rows, ordinary(db, query.sql, context));
        final String label = query.sql + '\n' + plan(factory, context);
        Assert.assertTrue(label, label.contains("Hash Join Group By"));
        if (query.postJoinFilter != null) {
            Assert.assertTrue(label, label.contains("postJoinFilter: " + query.postJoinFilter));
        }
        assertPostJoinFilterCopies(label, fused(factory).getAtom().getFunctions());
        Assert.assertEquals(label, query.rows, resultCountingSymbolKeyResolutions(factory, context));
        Assert.assertEquals(label, query.likeScans, AbstractLikeSymbolFunctionFactory.testSymbolKeyScans.get());
        Assert.assertEquals(label, query.regexScans, MatchSymbolFunctionFactory.testSymbolKeyScans.get());
        Assert.assertEquals(label, query.inResolutions, StaticSymbolKeys.testResolutions.get());
        for (int run = 0; run < 2; run++) {
            Assert.assertEquals(label, query.rows, result(factory, context));
        }
        Assert.assertNull(label, context.getMemoryTracker());
    }

    // Every worker filters through a copy of its own, which holds the owner's predicates in the
    // owner's order. Before the first execution no predicate has offered its keys, so the plans
    // compare the trees alone.
    private static void assertPostJoinFilterCopies(String label, HashJoinGroupByFunctions functions) {
        Assert.assertEquals(label, WORKER_COUNT, functions.getWorkerCount());
        final Function owner = functions.getFilter(-1);
        Assert.assertNotNull(label, owner);
        for (int slot = 0; slot < WORKER_COUNT; slot++) {
            final Function copy = functions.getFilter(slot);
            Assert.assertNotSame(label, owner, copy);
            Assert.assertEquals(label + "\nslot " + slot, filterPlan(owner), filterPlan(copy));
        }
    }

    // The atom exposes neither the filter context of the build scan nor the ON filter copies.
    private static void assertWorkerFilterCopies(String label, AsyncHashJoinGroupByAtom atom, boolean isOuter) throws Exception {
        final AsyncFilterContext buildFilterContext = (AsyncFilterContext) field(atom, "buildFilterContext");
        final ObjList<Function> scanCopies = new ObjList<>();
        for (int i = 0; i < WORKER_COUNT; i++) {
            scanCopies.add(buildFilterContext.getFilter(i));
        }
        assertDistinctCopies(label, buildFilterContext.getFilter(-1), scanCopies);
        if (isOuter) {
            @SuppressWarnings("unchecked") final ObjList<Function> onCopies = (ObjList<Function>) field(atom, "workerBuildOnFilters");
            assertDistinctCopies(label, (Function) field(atom, "buildOnFilter"), onCopies);
        } else {
            Assert.assertNull(label, field(atom, "buildOnFilter"));
        }
    }

    // p holds 6_000 rows, b 2_400 over two days. One in three of b's names contains an x, and half of
    // its tags are t0 or t1, so each regex drops a different share of the build's rows. b holds each
    // name and tag twice: as a SYMBOL, and as a VARCHAR name and a STRING tag. One in eight of the
    // VARCHAR and STRING copies is NULL, which no regex matches.
    private static void createTables(CairoEngine db, SqlExecutionContext context) throws Exception {
        db.execute("CREATE TABLE p (id INT, g INT, v DOUBLE, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY", context);
        db.execute("""
                CREATE TABLE b (id INT, g INT, name SYMBOL, tag SYMBOL, vname VARCHAR, stag STRING, w DOUBLE, ts TIMESTAMP)
                TIMESTAMP(ts) PARTITION BY DAY
                """, context);
        db.execute("""
                INSERT INTO p
                SELECT (x % 1_500)::INT, (x % 7)::INT, x * 0.5, timestamp_sequence('2020-01-01', 30_000_000L)
                FROM long_sequence(6_000)
                """, context);
        db.execute("""
                INSERT INTO b
                SELECT id, g, name, tag,
                    CASE WHEN x % 8 = 0 THEN NULL ELSE name END::VARCHAR,
                    CASE WHEN x % 8 = 0 THEN NULL ELSE tag END::STRING,
                    w, ts
                FROM (
                    SELECT x, (x % 1_200)::INT id, (x % 7)::INT g,
                        CASE WHEN x % 3 = 0 THEN 'x' ELSE 'y' END || (x % 11) name,
                        't' || (x % 4) tag, x * 0.25 w, timestamp_sequence('2020-01-01', 72_000_000L) ts
                    FROM long_sequence(2_400)
                )
                """, context);
    }

    private static Object field(Object target, String name) throws Exception {
        final Field field = target.getClass().getDeclaredField(name);
        field.setAccessible(true);
        return field.get(target);
    }

    private static String filterPlan(Function filter) {
        final TextPlanSink sink = new TextPlanSink();
        sink.val(filter);
        return sink.getSink().toString();
    }

    // Executes the factory with the counters of SYMBOL key resolutions reset, and counting.
    private static String resultCountingSymbolKeyResolutions(RecordCursorFactory factory, SqlExecutionContext context) throws Exception {
        AbstractLikeSymbolFunctionFactory.testSymbolKeyScans.set(0);
        MatchSymbolFunctionFactory.testSymbolKeyScans.set(0);
        StaticSymbolKeys.testResolutions.set(0);
        AbstractLikeSymbolFunctionFactory.isSymbolKeyScanCounterEnabled = true;
        MatchSymbolFunctionFactory.isSymbolKeyScanCounterEnabled = true;
        StaticSymbolKeys.isResolutionCounterEnabled = true;
        try {
            return result(factory, context);
        } finally {
            AbstractLikeSymbolFunctionFactory.isSymbolKeyScanCounterEnabled = false;
            MatchSymbolFunctionFactory.isSymbolKeyScanCounterEnabled = false;
            StaticSymbolKeys.isResolutionCounterEnabled = false;
        }
    }

    // A LIKE with a bound pattern resolves its keys when the factory opens a cursor, from the value
    // bound to that execution, so each execution offers the copies the keys of its own values.
    private void assertPostJoinBindVariables(CairoEngine db, SqlExecutionContextImpl context) throws Exception {
        final String sql = """
                SELECT r.g, count() n, sum(p.v) v
                FROM r LEFT JOIN p ON r.id = p.id
                WHERE p.s1 LIKE $1 AND p.s2 LIKE $2 AND p.s0 <> 'x'
                ORDER BY r.g
                """;
        // ids 1, 3, 4 and 6 pass. QuestDB's NULL <> 'x' is true, so id 6 does.
        final PostJoinQuery abQuery = new PostJoinQuery(sql, null, """
                g\tn\tv
                0:INT\t800:LONG\t32000.0:DOUBLE
                1:INT\t800:LONG\t4000.0:DOUBLE
                """, 2, 0, 0);
        bindVariableService.clear();
        bindVariableService.setStr(0, "a%");
        bindVariableService.setStr(1, "b%");
        try (RecordCursorFactory factory = db.select(sql, context)) {
            assertPostJoinExecutions(db, abQuery, factory, context);
            bindVariableService.setStr(0, "c%");
            bindVariableService.setStr(1, "d%");
            // Only id 0 passes.
            final String cdRows = """
                    g\tn\tv
                    0:INT\t400:LONG\t400.0:DOUBLE
                    """;
            Assert.assertEquals(cdRows, ordinary(db, sql, context));
            Assert.assertEquals(cdRows, result(factory, context));
            Assert.assertEquals(cdRows, result(factory, context));
            bindVariableService.setStr(0, "a%");
            bindVariableService.setStr(1, "b%");
            Assert.assertEquals(abQuery.rows, ordinary(db, sql, context));
            Assert.assertEquals(abQuery.rows, result(factory, context));
        } finally {
            bindVariableService.clear();
        }
    }

    private void assertPostJoinSymbolFilters(@Nullable WorkerPoolMode mode) throws Exception {
        assertMemoryLeak(() -> {
            final TestWorkerPool pool = mode == null ? null : new TestWorkerPool(WORKER_COUNT, mode);
            TestUtils.execute(pool, (db, compiler, ignored) -> {
                db.execute("CREATE TABLE r (id INT, g INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY", ignored);
                db.execute("CREATE TABLE p (id INT, s0 SYMBOL, s1 SYMBOL, s2 SYMBOL, v DOUBLE)", ignored);
                db.execute("""
                        INSERT INTO r
                        SELECT (x % 10)::INT, (x % 2)::INT, timestamp_sequence('2020-01-01', 60_000_000L)
                        FROM long_sequence(4_000)
                        """, ignored);
                db.execute(POST_JOIN_ROWS, ignored);
                bindVariableService.clear();
                try (SqlExecutionContextImpl context = new SqlExecutionContextImpl(db, WORKER_COUNT)) {
                    context.with(AllowAllSecurityContext.INSTANCE, bindVariableService, null, -1, null);
                    context.setParallelGroupByEnabled(true);
                    context.setParallelHashJoinGroupByEnabled(true);
                    // Frames of up to 40 rows give r's probe 100 frame tasks.
                    context.changePageFrameSizes(40, 40);
                    final PostJoinQuery first = POST_JOIN_QUERIES[0];
                    try (RecordCursorFactory firstFactory = db.select(first.sql, context)) {
                        assertPostJoinExecutions(db, first, firstFactory, context);
                        for (int i = 1; i < POST_JOIN_QUERIES.length; i++) {
                            final PostJoinQuery query = POST_JOIN_QUERIES[i];
                            try (RecordCursorFactory factory = db.select(query.sql, context)) {
                                assertPostJoinExecutions(db, query, factory, context);
                            }
                        }
                        assertPostJoinBindVariables(db, context);

                        // New dictionary keys between executions of the same factory. Id 8 stops
                        // joining a NULL-extended row, and passes.
                        db.execute("INSERT INTO p VALUES (8, 'z2', 'a3', 'b3', 256.0)", ignored);
                        final String rows = """
                                g\tn\tv
                                0:INT\t800:LONG\t128000.0:DOUBLE
                                1:INT\t800:LONG\t4000.0:DOUBLE
                                """;
                        Assert.assertEquals(rows, ordinary(db, first.sql, context));
                        Assert.assertEquals(rows, result(firstFactory, context));
                        Assert.assertEquals(rows, result(firstFactory, context));
                    }
                }
            }, configuration, LOG);
        });
    }

    private void assertWorkerFilters(@Nullable WorkerPoolMode mode, String[] queries, boolean isOuter) throws Exception {
        assertMemoryLeak(() -> {
            final TestWorkerPool pool = mode == null ? null : new TestWorkerPool(WORKER_COUNT, mode);
            TestUtils.execute(pool, (db, compiler, ignored) -> {
                createTables(db, ignored);
                try (SqlExecutionContextImpl context = context(db, WORKER_COUNT)) {
                    // Frames of up to 40 rows give b's build about 60 frame tasks per round.
                    context.changePageFrameSizes(40, 40);
                    for (String sql : queries) {
                        final String expected = ordinary(db, sql, context);
                        try (RecordCursorFactory factory = db.select(sql, context)) {
                            final String label = sql + '\n' + plan(factory, context);
                            Assert.assertTrue(label, label.contains("Hash Join Group By"));
                            Assert.assertTrue(label, label.contains("buildFilter: "));
                            Assert.assertEquals(label, isOuter, label.contains("buildOnFilter: "));
                            final AsyncHashJoinGroupByAtom atom = fused(factory).getAtom();
                            assertWorkerFilterCopies(label, atom, isOuter);
                            // Repeated executions give a race between the slots more chances to show.
                            for (int run = 0; run < 3; run++) {
                                try (RecordCursor cursor = factory.getCursor(context)) {
                                    final StringSink sink = new StringSink();
                                    CursorPrinter.println(cursor, factory.getMetadata(), sink, true, true);
                                    Assert.assertEquals(label, expected, sink.toString());
                                    Assert.assertTrue(label, atom.isBuiltInRounds());
                                    Assert.assertTrue(label, atom.getBuildPartitionCount() > 1);
                                }
                            }
                        }
                        Assert.assertNull(sql, context.getMemoryTracker());
                    }
                }
            }, configuration, LOG);
        });
    }

    // postJoinFilter is the plan of the fused filter in cost order, or null where the test leaves it out.
    private record PostJoinQuery(
            String sql,
            @Nullable String postJoinFilter,
            String rows,
            long likeScans,
            long regexScans,
            long inResolutions
    ) {
    }
}
