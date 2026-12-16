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

import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.griffin.SqlCompilerImpl;
import io.questdb.griffin.model.ExecutionModel;
import io.questdb.griffin.model.IQueryModel;
import io.questdb.griffin.model.JoinContext;
import io.questdb.std.Misc;
import io.questdb.std.ObjList;
import io.questdb.test.AbstractCairoTest;
import org.junit.Assert;
import org.junit.Test;

import java.util.function.ToLongFunction;

/**
 * Every non-equi RIGHT/FULL OUTER join pins all models before it, so a chain of such joins gives the
 * level a quadratic number of ordering edges. reorderTables asks isJoinedAfter about the INNER joins
 * behind each CROSS join once per CROSS join of the level, and isJoinedAfter used to rescan every
 * ordering edge at every model it visited. Compile time grew as the fifth power of the table count:
 * about 4 s for 160 tables and 2 minutes for 319, and no query timeout could stop it.
 * <p>
 * The tests count the ordering edges that isJoinedAfter reads, which grow as the cube of the chain
 * length: a model at position p has O(p) in-edges, so one search reads O(V^2) edges, and a pass asks
 * about O(V) distinct pairs. Losing the answers memo repeats every search once per CROSS join, and
 * losing the edge index reads all O(V^2) edges at each visited model; either makes the count grow as
 * the fourth power. Doubling the chain multiplies the count by 8 in the first case and by 16 in the
 * second, so the tests require a factor below 12.
 * <p>
 * A time-series join after a chain of INNER joins that reorderTables keys back to the FROM table makes
 * runFromModelFirst place every table of the chain again. It used to look, at every placement, for a key
 * or a deferred edge between each table it had not placed and each table it had placed, scanning every
 * deferred edge of the level for each pair: the work grew as the cube of the chain length, times the
 * number of deferred edges. Compiling took about 6 s for a chain of 1,600 tables, and about 7 s for a
 * chain of 400 tables followed by a RIGHT JOIN and 400 INNER joins that each compare two tables of the
 * chain. The testTimeSeriesJoinAfterKeyMove tests count the links that runFromModelFirst adds and
 * follows, which grow with the number of keys and deferred edges: doubling the chain doubles them, so
 * the tests require a factor below 3.
 * <p>
 * constrainRightAndFullJoinsAfterPrefix pins the models before every RIGHT/FULL OUTER join, with join
 * keys or without, so a chain of equi outer joins has a quadratic number of ordering edges as well.
 * reorderTables orders the level once per CROSS join, and every pass used to apply all ordering edges
 * and walk them in doReorderTables. Compile time grew as the cube of the table count: about 3 s for
 * 1,280 tables with a CROSS join before every FULL join, against 0.2 s before the outer joins pinned
 * their prefixes. A pass that moves no join key would order the graph that the pass before it ordered, so
 * reorderTables skips it. The testCrossJoins tests count the ordering edges in force at each pass that
 * applyModelOnOrderingConstraints prepares, which grow as the square of the chain length when no key moves:
 * doubling the chain multiplies the count by 4, and by 8 when every pass orders the level again, so the tests
 * require a factor below 6.
 * <p>
 * Each of those pins used to take an entry in the join context parents of the outer join, in the dependencies of
 * the pinned model and in the list of recorded ordering edges, which kept arrays of quadratic size in every pooled
 * compiler: some 250 MB for a chain of 2,560 FULL joins. SqlOptimiser keeps the pins in OuterJoinOrderingEdges, a
 * bit per outer join whose whole prefix it pins and a bit per pinned model of the others, so the join contexts,
 * dependencies and lists grow linearly with the chain.
 */
public class JoinReorderCompileTimeTest extends AbstractCairoTest {

    @Test
    public void testCrossJoinsBeforeEquiFullJoins() throws Exception {
        // t0 CROSS JOIN t1 FULL JOIN t2 ON t2.k = t1.k CROSS JOIN t3 FULL JOIN t4 ON t4.k = t3.k ...
        assertOrderingEdgeApplicationsGrowAsSquare(80, 2, "FULL", (sb, a) -> sb
                .append(" CROSS JOIN t").append(a)
                .append(" FULL JOIN t").append(a + 1).append(" ON t").append(a + 1).append(".k = t").append(a).append(".k"));
    }

    @Test
    public void testCrossJoinsBeforeInnerAndEquiRightJoins() throws Exception {
        // t0 CROSS JOIN t1 JOIN t2 ON t2.k = t1.k RIGHT JOIN t3 ON t3.k = t2.k CROSS JOIN t4 ...
        assertOrderingEdgeApplicationsGrowAsSquare(60, 3, "RIGHT", (sb, a) -> sb
                .append(" CROSS JOIN t").append(a)
                .append(" JOIN t").append(a + 1).append(" ON t").append(a + 1).append(".k = t").append(a).append(".k")
                .append(" RIGHT JOIN t").append(a + 2).append(" ON t").append(a + 2).append(".k = t").append(a + 1).append(".k"));
    }

    @Test
    public void testImpliedKeyLeftJoinsAfterRightAndFullJoinsStayCompact() throws Exception {
        // M RIGHT/FULL joins followed by M keyless LEFT JOIN t a_i ON true with WHERE a_i.k = a0.k:
        // attachImpliedOuterJoinKeys() keeps the M * M (master-nulling -> implied-key LEFT) ordering edges in
        // OuterJoinOrderingEdges instead of materializing them into tempIntList, JoinContext.parents and
        // QueryModel.dependencies. Only the M - 1 explicit (i - 1 -> i) edges between consecutive LEFT joins
        // enter tempIntList, and repeated compiles reuse the O(M) buffers without growing.
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t (k INT)");
            execute("INSERT INTO t VALUES (1), (null)");
            try (SqlCompilerImpl compiler = new SqlCompilerImpl(engine)) {
                for (String prefixJoin : new String[]{"RIGHT", "FULL"}) {
                    for (int m = 40; m <= 80; m += 40) {
                        final long pinCount = m * (m + 1L) / 2;
                        final long impliedLeftEdges = (long) m * m;
                        final int explicitEdges = m - 1;
                        assertPinFootprint(
                                compiler,
                                rightOrFullThenImpliedLeftChain(prefixJoin, m, false),
                                3L * m - 1,
                                3L * m,
                                pinCount,
                                0,
                                pinCount + impliedLeftEdges + explicitEdges,
                                explicitEdges
                        );
                    }
                }
                // Non-equi RIGHT JOIN prefix (ON a_p.k > a0.k): RIGHT joins have no join-context parents,
                // while addOuterJoinExpression links (p - 1 -> p) in dependencies.
                final int m = 80;
                final long pinCount = m * (m + 1L) / 2;
                assertPinFootprint(
                        compiler,
                        rightOrFullThenImpliedLeftChain("RIGHT", m, true),
                        2L * m - 1,
                        3L * m,
                        pinCount,
                        0,
                        pinCount + (long) m * m + (m - 1),
                        m - 1
                );
                // Repeated compiles fit in the O(M) ordering-edge buffers without growing.
                final int capacity = compiler.getOrderingEdgeCapacityForTesting();
                for (int i = 0; i < 3; i++) {
                    compileAndCountReads(compiler, rightOrFullThenImpliedLeftChain("RIGHT", m, false), SqlCompilerImpl::getOrderingEdgeApplicationsForTesting);
                    Assert.assertEquals(capacity, compiler.getOrderingEdgeCapacityForTesting());
                }
            }
            assertQuery(rightOrFullThenImpliedLeftChain("RIGHT", 10, false))
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .withPlanContaining("Hash Left Outer Join Light", "impliedKey: true")
                    .returns("""
                            count
                            2
                            """);
        });
    }

    @Test
    public void testInnerJoinKeyedToCrossJoinBehindNonEquiFullJoins() throws Exception {
        // t0 CROSS JOIN t1 JOIN t2 ON t2.k = t1.k FULL JOIN t3 ON t3.k > t2.k CROSS JOIN t4 ...
        assertEdgeReadsGrowAsCube(80, 3, "FULL", (sb, a) -> sb
                .append(" CROSS JOIN t").append(a)
                .append(" JOIN t").append(a + 1).append(" ON t").append(a + 1).append(".k = t").append(a).append(".k")
                .append(" FULL JOIN t").append(a + 2).append(" ON t").append(a + 2).append(".k > t").append(a + 1).append(".k"));
    }

    @Test
    public void testInnerJoinKeyedToTwoTablesBehindNonEquiRightJoins() throws Exception {
        // t0 CROSS JOIN t1 JOIN t2 ON t2.k = t1.k JOIN t3 ON t3.k = t1.k AND t3.j = t2.j RIGHT JOIN t4 ON t4.k > t3.k ...
        // t3 follows t1 through t2, so isJoinedAfter keeps the key t3.k = t1.k on t3 and reorderTables
        // asks again for every CROSS join of the level.
        assertEdgeReadsGrowAsCube(60, 4, "RIGHT", (sb, a) -> sb
                .append(" CROSS JOIN t").append(a)
                .append(" JOIN t").append(a + 1).append(" ON t").append(a + 1).append(".k = t").append(a).append(".k")
                .append(" JOIN t").append(a + 2).append(" ON t").append(a + 2).append(".k = t").append(a).append(".k AND t")
                .append(a + 2).append(".j = t").append(a + 1).append(".j")
                .append(" RIGHT JOIN t").append(a + 3).append(" ON t").append(a + 3).append(".k > t").append(a + 2).append(".k"));
    }

    @Test
    public void testNonEquiFullAndInnerJoinChainKeepsEdgesCompact() throws Exception {
        // t0 FULL JOIN t1 ON t1.k > t0.k JOIN t2 ON t2.k = t1.k FULL JOIN t3 ON t3.k > t2.k ...: each of the B
        // non-equi FULL joins pins its whole prefix, 1 + 3 + ... + (2B - 1) = B * B pins, and runs before every later
        // INNER join, which consumes its rows: B (B + 1) / 2 consumer edges. The join contexts hold the key of each
        // INNER join, and the dependencies those keys and the link of each FULL join to the model before it.
        assertMemoryLeak(() -> {
            createChainTables(80);
            try (SqlCompilerImpl compiler = new SqlCompilerImpl(engine)) {
                for (int boundaryCount = 20; boundaryCount <= 40; boundaryCount += 20) {
                    final long pinCount = (long) boundaryCount * boundaryCount;
                    assertPinFootprint(
                            compiler,
                            nonEquiFullAndInnerChain(boundaryCount),
                            boundaryCount,
                            2L * boundaryCount,
                            pinCount,
                            0,
                            pinCount + boundaryCount * (boundaryCount + 1L) / 2
                    );
                }
            }
            assertQuery(nonEquiFullAndInnerChain(40))
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .returns("""
                            count
                            0
                            """);
        });
    }

    @Test
    public void testNonEquiFullAndPartialPinFullJoinChainCountsEdgesOnce() throws Exception {
        // Two partial-pin consumer chains behind B non-equi FULL joins:
        // 1) keyless LEFT JOIN ON true between B non-equi FULL joins and B equi FULL joins: each equi FULL join
        //    leaves the LEFT join unpinned and pins the B boundaries, giving B * (2B + 1) pins and 0 extra consumer edges.
        // 2) forward-referencing t1 read by B non-equi FULL joins followed by B equi FULL joins and t(2B+2): each
        //    equi FULL join leaves t1 and the B boundaries unpinned, giving B * (B + 2) pins and B * (B + 1) non-pin
        //    consumer edges, plus 1 explicit ordering edge from deferredInnerKeyEdges (the B Loop 3 edges into t(2B+2)
        //    stay in OuterJoinOrderingEdges and are deduplicated against the consumer edges instead of duplicating
        //    into tempIntList, JoinContext.parents and QueryModel.dependencies).
        // Both shapes run a second deferral pass of doReorderTables, which must not double-count the outer edges.
        assertMemoryLeak(() -> {
            createChainTables(82);
            try (SqlCompilerImpl compiler = new SqlCompilerImpl(engine)) {
                for (int boundaryCount = 20; boundaryCount <= 40; boundaryCount += 20) {
                    final long keylessPinCount = (long) boundaryCount * (2L * boundaryCount + 1);
                    final int keylessPinWords = 2 * boundaryCount + 1;
                    assertPinFootprint(
                            compiler,
                            nonEquiFullAndKeylessLeftPartialPinChain(boundaryCount),
                            boundaryCount,
                            2L * boundaryCount + 1,
                            keylessPinCount,
                            keylessPinWords,
                            keylessPinCount,
                            0
                    );

                    final long unpinnedBoundaryPinCount = (long) boundaryCount * (boundaryCount + 2);
                    final long unpinnedBoundaryConsumerEdges = (long) boundaryCount * (boundaryCount + 1);
                    final long explicitEdges = 1;
                    final int unpinnedBoundaryPinWords = 2 * boundaryCount + 1;
                    assertPinFootprint(
                            compiler,
                            nonEquiFullAndUnpinnedBoundaryPartialPinChain(boundaryCount),
                            boundaryCount + 2L,
                            2L * boundaryCount + 2,
                            unpinnedBoundaryPinCount,
                            unpinnedBoundaryPinWords,
                            unpinnedBoundaryPinCount + unpinnedBoundaryConsumerEdges + explicitEdges,
                            0
                    );
                }
            }
            assertQuery(nonEquiFullAndKeylessLeftPartialPinChain(40))
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .returns("""
                            count
                            0
                            """);
            assertQuery(nonEquiFullAndUnpinnedBoundaryPartialPinChain(40))
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .returns("""
                            count
                            0
                            """);
            // Verify non-empty rows for both shapes (B = 1):
            // t0=(1), t1=(1), t2=(2), t3=(1),(99), t4=(1)
            execute("INSERT INTO t0 VALUES (1, 0)");
            execute("INSERT INTO t1 VALUES (1, 0)");
            execute("INSERT INTO t2 VALUES (2, 0)");
            execute("INSERT INTO t3 VALUES (1, 0), (99, 0)");
            execute("INSERT INTO t4 VALUES (1, 0)");
            // keyless LEFT shape: (t0=1,t1=null,t2=2,t3=1), (null,1,2,null), (null,null,null,99) -> 3 rows
            assertQuery(nonEquiFullAndKeylessLeftPartialPinChain(1))
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .returns("""
                            count
                            3
                            """);
            // unpinned boundary shape: (t0=1,t1=1,t2=2,t3=1,t4=1) survives the final INNER JOIN t4 -> 1 row
            assertQuery(nonEquiFullAndUnpinnedBoundaryPartialPinChain(1))
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .returns("""
                            count
                            1
                            """);
        });
    }

    @Test
    public void testNonEquiOuterAndFilteredInnerJoinChainKeepsPoolAndEdgesCompact() throws Exception {
        // Non-equi RIGHT/FULL joins mixed with filtered INNER joins (keyed with single-table/multi-table/derived
        // ON filters, keyless JOIN ... ON a_j.x > 0, and multi-conjunct ON clauses): constrainJoinsAfterReorderedNullingJoins()
        // memoizes forward-ref checks using tempIntHashSet (zero intHashSetPool growth) and keeps the ordering edges
        // in OuterJoinOrderingEdges (zero explicit edges in tempIntList/keyMoveEdgeLinks, linear parents/dependencies).
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t (k INT, x INT)");
            execute("INSERT INTO t VALUES (1, 1), (2, 2), (3, 3), (4, 4), (5, 5)");

            try (SqlCompilerImpl compiler = new SqlCompilerImpl(engine)) {
                for (String outerJoin : new String[]{"RIGHT", "FULL"}) {
                    for (int m = 40; m <= 80; m += 40) {
                        final long pinCount = m * (m + 1L) / 2;
                        final long consumerEdges = (long) m * m;
                        // Keyed filtered INNER joins (ON a_j.k = a_{j-1}.k AND a_j.x > 0):
                        // parents hold the m INNER keys; dependencies hold those m keys + m outer-join links.
                        assertPinFootprint(
                                compiler,
                                nonEquiOuterAndFilteredInnerChain(outerJoin, m, m, 1, 1, "single_gt"),
                                m,
                                2L * m,
                                pinCount,
                                0,
                                pinCount + consumerEdges,
                                0
                        );
                        Assert.assertTrue(
                                "intHashSetPool pos must stay linear in filter count, got " + compiler.getIntHashSetPoolPosForTesting(),
                                compiler.getIntHashSetPoolPosForTesting() <= m + 16
                        );

                        // Keyless filtered INNER joins (ON a_j.x > 0, homogenized to JOIN_CROSS with no dependents):
                        // 0 key parents; dependencies hold only the m outer-join links.
                        assertPinFootprint(
                                compiler,
                                nonEquiOuterAndFilteredInnerChain(outerJoin, m, m, 1, 1, "keyless_gt"),
                                0,
                                m,
                                pinCount,
                                0,
                                pinCount + consumerEdges,
                                0
                        );
                        Assert.assertTrue(
                                "intHashSetPool pos must stay linear for keyless filtered INNER joins, got " + compiler.getIntHashSetPoolPosForTesting(),
                                compiler.getIntHashSetPoolPosForTesting() <= m + 16
                        );
                    }
                }

                // Multi-table ON filter (AND a0.x < a1.x) and derived multi-key equality (AND a_j.x = a0.x AND a_j.x = a1.x).
                final int m = 40;
                final long pinCount = m * (m + 1L) / 2;
                final long consumerEdges = (long) m * m;
                assertPinFootprint(
                        compiler,
                        nonEquiOuterAndFilteredInnerChain("RIGHT", m, m, 1, 1, "multi_lt"),
                        m,
                        2L * m,
                        pinCount,
                        0,
                        pinCount + consumerEdges,
                        0
                );
                Assert.assertTrue(compiler.getIntHashSetPoolPosForTesting() <= m + 16);

                // Each of the m INNER joins derives a0.x = a1.x behind the RIGHT joins, adding m deferred edges.
                assertPinFootprint(
                        compiler,
                        nonEquiOuterAndFilteredInnerChain("RIGHT", m, m, 1, 1, "derived_eq"),
                        2L * m + 1,
                        3L * m,
                        pinCount,
                        0,
                        pinCount + consumerEdges + m,
                        0
                );
                Assert.assertTrue(compiler.getIntHashSetPoolPosForTesting() <= m + 16);

                // Multi-conjunct ON clauses (M=32 boundaries x C=8 conjuncts, K=8 INNER joins x P=16 filters = 128 filters):
                // previously allocated 32 * 128 = 4,096 IntHashSets and walked each boundary ON 128 times.
                final String multiConjunctSql = nonEquiOuterAndFilteredInnerChain("RIGHT", 32, 8, 8, 16, "single_gt");
                final long checksBefore = compiler.getForwardRefOuterJoinChecksForTesting();
                assertPinFootprint(
                        compiler,
                        multiConjunctSql,
                        8,
                        32 + 8,
                        32L * 33 / 2,
                        0,
                        32L * 33 / 2 + 32L * 8,
                        0
                );
                Assert.assertEquals(32, compiler.getForwardRefOuterJoinChecksForTesting() - checksBefore);
                Assert.assertTrue(
                        "expected bounded intHashSetPool pos, got " + compiler.getIntHashSetPoolPosForTesting(),
                        compiler.getIntHashSetPoolPosForTesting() <= 128 + 16
                );

                // Repeat compiles reuse buffers without growing and clear() releases all scratch references.
                final int edgeCapacity = compiler.getOrderingEdgeCapacityForTesting();
                final int poolPos = compiler.getIntHashSetPoolPosForTesting();
                for (int i = 0; i < 3; i++) {
                    compileAndCountReads(compiler, multiConjunctSql, SqlCompilerImpl::getOrderingEdgeApplicationsForTesting);
                    Assert.assertEquals(edgeCapacity, compiler.getOrderingEdgeCapacityForTesting());
                    Assert.assertEquals(poolPos, compiler.getIntHashSetPoolPosForTesting());
                }
                compiler.clear();
                Assert.assertEquals(0, compiler.getScratchReferenceCountForTesting());
            }

            // Verify non-empty rows match nested sub-query ground truth for keyed and keyless shapes.
            assertQuery(nonEquiOuterAndFilteredInnerChain("RIGHT", 2, 2, 1, 1, "single_gt"))
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .returns("""
                            count
                            15
                            """);
            assertQuery("SELECT count() FROM ("
                    + "SELECT a2.k a2k FROM (SELECT a1.k a1k FROM t a0 RIGHT JOIN t a1 ON a1.k > a0.k) p0 "
                    + "RIGHT JOIN t a2 ON a2.k > p0.a1k) p1 "
                    + "JOIN t a3 ON a3.k = p1.a2k AND a3.x > 0 JOIN t a4 ON a4.k = a3.k AND a4.x > 0")
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .returns("""
                            count
                            15
                            """);
            assertQuery(nonEquiOuterAndFilteredInnerChain("FULL", 2, 2, 1, 1, "keyless_gt"))
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .returns("""
                            count
                            500
                            """);
            assertQuery("SELECT count() FROM ("
                    + "SELECT a2.k a2k FROM (SELECT a1.k a1k FROM t a0 FULL JOIN t a1 ON a1.k > a0.k) p0 "
                    + "FULL JOIN t a2 ON a2.k > p0.a1k) p1 "
                    + "JOIN t a3 ON a3.x > 0 JOIN t a4 ON a4.x > 0")
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .returns("""
                            count
                            500
                            """);
        });
    }

    @Test
    public void testOrderingReleasesPinnedKeyParentOnce() throws Exception {
        // Every FULL join of t0 FULL JOIN t1 ON t1.k = t0.k FULL JOIN t2 ON t2.k = t1.k ... has its key parent both in
        // its join context and, as a pin, in OuterJoinOrderingEdges. doReorderTables counts that parent once when it
        // sets the number of parents each join waits for, so it releases it once when the parent runs: each FULL join
        // ends the ordering with no parent left to wait for.
        assertMemoryLeak(() -> {
            createChainTables(100);
            try (SqlCompilerImpl compiler = new SqlCompilerImpl(engine)) {
                final ExecutionModel executionModel = compiler.generateExecutionModel(fullChain(100), sqlExecutionContext);
                final ObjList<IQueryModel> joinModels = joinLevel((IQueryModel) executionModel).getJoinModels();
                Assert.assertEquals(101, joinModels.size());
                for (int i = 1; i <= 100; i++) {
                    Assert.assertEquals("t" + i, 0, joinModels.getQuick(i).getJoinContext().inCount);
                }
            }
        });
    }

    @Test
    public void testOuterJoinExpressionParentsStaySubCubicBehindNonEquiBoundaries() throws Exception {
        // When a level has a context-free RIGHT/FULL join before 2-equality outer joins,
        // constrainOuterJoinsAfterExpressionParents() must run ancestor reachability across all
        // four dense OuterJoinOrderingEdges families (whole-prefix pins, multi-block partial pins,
        // in-force nulling consumers, and implied-key LEFT joins) without scaling cubically.
        assertMemoryLeak(() -> {
            execute("CREATE TABLE td (d DOUBLE, d1 DOUBLE, d2 DOUBLE)");
            execute("INSERT INTO td VALUES (1.0, 1.0, 2.0), (2.0, 2.0, 2.0)");
            execute("CREATE TABLE ti (k INT, k2 INT)");
            execute("INSERT INTO ti VALUES (1, 2), (2, 2)");

            try (SqlCompilerImpl compiler = new SqlCompilerImpl(engine)) {
                // 1) Whole-prefix pins behind an early non-equi RIGHT JOIN: early exit after hitting
                // the highest whole-prefix ancestor keeps steps linear (old collectAncestors was cubic).
                final long wholeSmall = compileAndCountReads(
                        compiler,
                        nonEquiThenEquiRightAndDoubleEqLeftIntChain(40, 40),
                        SqlCompilerImpl::getOuterJoinExpressionConstraintStepsForTesting
                );
                final long wholeLarge = compileAndCountReads(
                        compiler,
                        nonEquiThenEquiRightAndDoubleEqLeftIntChain(80, 80),
                        SqlCompilerImpl::getOuterJoinExpressionConstraintStepsForTesting
                );
                Assert.assertTrue("expected non-zero steps, got " + wholeSmall, wholeSmall > 0);
                Assert.assertTrue(
                        "whole-prefix steps must grow linearly (small=" + wholeSmall + ", large=" + wholeLarge + ")",
                        wholeLarge < 3 * wholeSmall
                );

                // 2) Multi-block partial pins (>64 partial boundaries) behind an early non-equi FULL
                // JOIN: both pinned (movable LEFT JOIN makes every FULL JOIN a partial pin) and
                // unpinned (forward-referencing prefix model leaves r0 unpinned so every partial
                // block is flushed without early exit). 64-way block-batched partial-pin expansion
                // keeps steps well below cubic growth and reuses O(N/64) scratch buffers.
                final long pinnedPartialSmall = compileAndCountReads(
                        compiler,
                        nonEquiThenMovableLeftAndPartialPinDoubleChain(80),
                        SqlCompilerImpl::getOuterJoinExpressionConstraintStepsForTesting
                );
                Assert.assertTrue(compiler.getOuterJoinPinWordCountForTesting() > 0);
                final long pinnedPartialLarge = compileAndCountReads(
                        compiler,
                        nonEquiThenMovableLeftAndPartialPinDoubleChain(160),
                        SqlCompilerImpl::getOuterJoinExpressionConstraintStepsForTesting
                );
                Assert.assertTrue(compiler.getOuterJoinPinWordCountForTesting() > 0);
                Assert.assertTrue("expected non-zero pinned partial-pin steps, got " + pinnedPartialSmall, pinnedPartialSmall > 0);
                Assert.assertTrue(
                        "pinned partial-pin steps must stay sub-cubic (small=" + pinnedPartialSmall + ", large=" + pinnedPartialLarge + ")",
                        pinnedPartialLarge < 5 * pinnedPartialSmall
                );

                final long partialSmall = compileAndCountReads(
                        compiler,
                        unpinnedNonEquiAndPartialPinDoubleChain(80),
                        SqlCompilerImpl::getOuterJoinExpressionConstraintStepsForTesting
                );
                Assert.assertTrue(compiler.getOuterJoinPinWordCountForTesting() > 0);
                final long partialLarge = compileAndCountReads(
                        compiler,
                        unpinnedNonEquiAndPartialPinDoubleChain(160),
                        SqlCompilerImpl::getOuterJoinExpressionConstraintStepsForTesting
                );
                Assert.assertTrue(compiler.getOuterJoinPinWordCountForTesting() > 0);
                Assert.assertTrue("expected non-zero partial-pin steps, got " + partialSmall, partialSmall > 0);
                Assert.assertTrue(
                        "partial-pin steps must stay sub-cubic (small=" + partialSmall + ", large=" + partialLarge + ")",
                        partialLarge < 5 * partialSmall
                );

                final int scratchCap = compiler.getOuterJoinExpressionScratchCapacityForTesting();
                Assert.assertTrue(scratchCap > 0);
                for (int i = 0; i < 3; i++) {
                    compileAndCountReads(
                            compiler,
                            unpinnedNonEquiAndPartialPinDoubleChain(160),
                            SqlCompilerImpl::getOuterJoinExpressionConstraintStepsForTesting
                    );
                    Assert.assertEquals(scratchCap, compiler.getOuterJoinExpressionScratchCapacityForTesting());
                }

                // 3) In-force nulling consumers (filtered INNER joins behind non-equi RIGHT joins)
                // followed by 2-equality LEFT joins: watermark + word-parallel OR stays sub-cubic.
                final long consumerSmall = compileAndCountReads(
                        compiler,
                        nonEquiRightFilteredInnerAndDoubleEqLeftChain(30, 30),
                        SqlCompilerImpl::getOuterJoinExpressionConstraintStepsForTesting
                );
                final long consumerLarge = compileAndCountReads(
                        compiler,
                        nonEquiRightFilteredInnerAndDoubleEqLeftChain(60, 60),
                        SqlCompilerImpl::getOuterJoinExpressionConstraintStepsForTesting
                );
                Assert.assertTrue("expected non-zero consumer steps, got " + consumerSmall, consumerSmall > 0);
                Assert.assertTrue(
                        "in-force consumer steps must stay sub-cubic (small=" + consumerSmall + ", large=" + consumerLarge + ")",
                        consumerLarge < 5 * consumerSmall
                );

                // 4) Master-nulling joins + implied-key LEFT joins + 2-equality LEFT joins behind an
                // early non-equi RIGHT JOIN: watermark + word-parallel OR stays sub-cubic.
                final long impliedSmall = compileAndCountReads(
                        compiler,
                        nonEquiRightImpliedLeftAndDoubleEqLeftChain(30, 30),
                        SqlCompilerImpl::getOuterJoinExpressionConstraintStepsForTesting
                );
                final long impliedLarge = compileAndCountReads(
                        compiler,
                        nonEquiRightImpliedLeftAndDoubleEqLeftChain(60, 60),
                        SqlCompilerImpl::getOuterJoinExpressionConstraintStepsForTesting
                );
                Assert.assertTrue("expected non-zero implied-left steps, got " + impliedSmall, impliedSmall > 0);
                Assert.assertTrue(
                        "implied-key LEFT steps must stay sub-cubic (small=" + impliedSmall + ", large=" + impliedLarge + ")",
                        impliedLarge < 5 * impliedSmall
                );
            }

            assertQuery(nonEquiThenEquiRightAndDoubleEqLeftIntChain(2, 2))
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .returns("""
                            count
                            2
                            """);
        });
    }

    @Test
    public void testOuterJoinExpressionParentsStaySubCubicWithoutNonEquiBoundaries() throws Exception {
        // Without any context-free RIGHT/FULL join on the level, constrainOuterJoinsAfterExpressionParents()
        // takes the linear fast path and skips ancestor BFS and ordered-model scans completely.
        assertMemoryLeak(() -> {
            execute("CREATE TABLE td (d DOUBLE, d1 DOUBLE, d2 DOUBLE)");
            execute("INSERT INTO td VALUES (1.0, 1.0, 2.0), (2.0, 2.0, 2.0)");
            execute("CREATE TABLE ti (k INT, k2 INT)");
            execute("INSERT INTO ti VALUES (1, 2), (2, 2)");
            execute("CREATE TABLE tl (k LONG, k2 LONG)");
            execute("INSERT INTO tl VALUES (1, 2), (2, 2)");
            execute("CREATE TABLE ts (k SYMBOL, k2 SYMBOL)");
            execute("INSERT INTO ts VALUES ('a', 'b'), ('b', 'b')");

            try (SqlCompilerImpl compiler = new SqlCompilerImpl(engine)) {
                Assert.assertEquals(
                        0L,
                        compileAndCountReads(compiler, fullDoubleSameMasterChain(160), SqlCompilerImpl::getOuterJoinExpressionConstraintStepsForTesting)
                );
                Assert.assertEquals(
                        0L,
                        compileAndCountReads(compiler, equiOuterThenDoubleEqLeftChain("RIGHT", "ti", "k", 80, 80), SqlCompilerImpl::getOuterJoinExpressionConstraintStepsForTesting)
                );
                Assert.assertEquals(
                        0L,
                        compileAndCountReads(compiler, equiOuterThenDoubleEqLeftChain("FULL", "ti", "k", 80, 80), SqlCompilerImpl::getOuterJoinExpressionConstraintStepsForTesting)
                );
                Assert.assertEquals(
                        0L,
                        compileAndCountReads(compiler, equiOuterThenDoubleEqLeftChain("RIGHT", "tl", "k", 80, 80), SqlCompilerImpl::getOuterJoinExpressionConstraintStepsForTesting)
                );
                Assert.assertEquals(
                        0L,
                        compileAndCountReads(compiler, equiOuterThenDoubleEqLeftChain("RIGHT", "ts", "k", 80, 80), SqlCompilerImpl::getOuterJoinExpressionConstraintStepsForTesting)
                );
                Assert.assertEquals(
                        0L,
                        compileAndCountReads(compiler, partialPinDoubleChain(160), SqlCompilerImpl::getOuterJoinExpressionConstraintStepsForTesting)
                );
                Assert.assertTrue(compiler.getOuterJoinPinWordCountForTesting() > 0);
            }

            // Preserved unmatched outer-join rows must remain intact (unlike pushing a0.d1 = a0.d2 onto a0).
            assertQuery(fullDoubleSameMasterChain(4))
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .returns("""
                            count
                            5
                            """);
            assertQuery(equiOuterThenDoubleEqLeftChain("RIGHT", "ti", "k", 2, 2))
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .returns("""
                            count
                            2
                            """);
            assertQuery(partialPinDoubleChain(4))
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .returns("""
                            count
                            6
                            """);
        });
    }

    @Test
    public void testOuterJoinExpressionParentsWithUnpinnedRightJoinAndCrossJoins() throws Exception {
        // M 2-equality LEFT JOINs + unpinned non-equi RIGHT JOIN + C CROSS JOINs + ordered tail:
        // precomputing lastUnorderedCrossBoundary reduces the ordered-model check from O(M^2 * C)
        // to O(M + C), and stopping reorderTables() after two consecutive key-move-free passes
        // reduces swapJoinOrder() from O(C^3) to O(C^2).
        assertMemoryLeak(() -> {
            execute("CREATE TABLE ti (k INT, k2 INT)");
            execute("INSERT INTO ti VALUES (1, 2), (2, 2)");

            try (SqlCompilerImpl compiler = new SqlCompilerImpl(engine)) {
                for (String tailJoin : new String[]{"JOIN", "LEFT JOIN"}) {
                    final String smallSql = doubleEqLeftUnpinnedRightAndCrossChain(40, 37, tailJoin);
                    final String largeSql = doubleEqLeftUnpinnedRightAndCrossChain(80, 77, tailJoin);

                    final long smallSteps = compileAndCountReads(compiler, smallSql, SqlCompilerImpl::getOuterJoinExpressionConstraintStepsForTesting);
                    final long largeSteps = compileAndCountReads(compiler, largeSql, SqlCompilerImpl::getOuterJoinExpressionConstraintStepsForTesting);
                    Assert.assertTrue("expected non-zero pre-scan steps, got " + smallSteps, smallSteps > 0);
                    Assert.assertTrue(
                            "ordered-model scan must grow linearly for " + tailJoin + " (small=" + smallSteps + ", large=" + largeSteps + ")",
                            largeSteps < 3 * smallSteps
                    );

                    final long smallSwaps = compileAndCountReads(compiler, smallSql, SqlCompilerImpl::getSwapJoinOrderCallsForTesting);
                    final long largeSwaps = compileAndCountReads(compiler, largeSql, SqlCompilerImpl::getSwapJoinOrderCallsForTesting);
                    Assert.assertTrue("expected non-zero swapJoinOrder calls, got " + smallSwaps, smallSwaps > 0);
                    Assert.assertTrue(
                            "swapJoinOrder calls must grow quadratically for " + tailJoin + " (small=" + smallSwaps + ", large=" + largeSwaps + ")",
                            largeSwaps < 5 * smallSwaps
                    );

                    final int scratchCap = compiler.getOuterJoinExpressionScratchCapacityForTesting();
                    for (int i = 0; i < 3; i++) {
                        compileAndCountReads(compiler, largeSql, SqlCompilerImpl::getOuterJoinExpressionConstraintStepsForTesting);
                        Assert.assertEquals(scratchCap, compiler.getOuterJoinExpressionScratchCapacityForTesting());
                    }
                }
            }

            for (String tailJoin : new String[]{"JOIN", "LEFT JOIN"}) {
                assertQuery(doubleEqLeftUnpinnedRightAndCrossChain(2, 2, tailJoin))
                        .noLeakCheck()
                        .noRandomAccess()
                        .expectSize()
                        .returns("""
                                count
                                8
                                """);
            }
        });
    }

    @Test
    public void testRepeatedCompileReusesOrderingEdgeBuffers() throws Exception {
        // A second compile of the same chains fits in the buffers that the first one grew: the optimiser keeps
        // them and starts every level and statement from empty, without growing them again.
        assertMemoryLeak(() -> {
            createChainTables(202);
            try (SqlCompilerImpl compiler = new SqlCompilerImpl(engine)) {
                compileAndCountReads(compiler, fullChain(200), SqlCompilerImpl::getOrderingEdgeApplicationsForTesting);
                compileAndCountReads(compiler, forwardReadFullChain(200), SqlCompilerImpl::getOrderingEdgeApplicationsForTesting);
                final int capacity = compiler.getOrderingEdgeCapacityForTesting();
                for (int i = 0; i < 3; i++) {
                    compileAndCountReads(compiler, fullChain(200), SqlCompilerImpl::getOrderingEdgeApplicationsForTesting);
                    compileAndCountReads(compiler, forwardReadFullChain(200), SqlCompilerImpl::getOrderingEdgeApplicationsForTesting);
                    Assert.assertEquals(capacity, compiler.getOrderingEdgeCapacityForTesting());
                }
            }
        });
    }

    @Test
    public void testRightAndFullJoinPinsStayCompact() throws Exception {
        // Every FULL join of t0 FULL JOIN t1 ON t1.k = t0.k FULL JOIN t2 ON t2.k = t1.k ... pins its whole prefix,
        // J(J + 1) / 2 pins for J joins. In t0 JOIN t1 ON t1.k = t(J+2).k FULL JOIN t2 ON t2.k = t0.k ... FULL JOIN
        // t(J+1) ON t(J+1).k = t0.k JOIN t(J+2) ON t(J+2).k = t0.k, t1 reads a table that every FULL join precedes,
        // so each FULL join pins its prefix except t1: J(J + 1) / 2 pins again, which take a bit each, in blocks of
        // 64 joins that hold a word per model below the last join of the block. The join contexts and dependencies
        // hold the join keys and the deferred edge 0 -> 1 only, and no pin enters the list of recorded edges.
        assertMemoryLeak(() -> {
            createChainTables(202);
            try (SqlCompilerImpl compiler = new SqlCompilerImpl(engine)) {
                for (int joinCount = 100; joinCount <= 200; joinCount += 100) {
                    final long pinCount = joinCount * (joinCount + 1L) / 2;
                    assertPinFootprint(compiler, fullChain(joinCount), joinCount, joinCount, pinCount, 0, pinCount);
                    // blocks of the joins 2 to 65, 66 to 101, and, for 200 joins, 66 to 129, 130 to 193 and 194 to 201
                    final int pinWordCount = joinCount == 100 ? 65 + 101 : 65 + 129 + 193 + 201;
                    assertPinFootprint(compiler, forwardReadFullChain(joinCount), joinCount + 2, joinCount + 2, pinCount, pinWordCount, pinCount + 1);
                }
            }
            assertQuery(forwardReadFullChain(200))
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .returns("""
                            count
                            0
                            """);
        });
    }

    @Test
    public void testTimeSeriesJoinAfterKeyMoveOnLongChain() throws Exception {
        // trades t CROSS JOIN c0 JOIN c1 ON c1.p = c0.id ... JOIN cN ON cN.p = cN-1.id AND cN.sym = t.sym
        // ASOF JOIN quotes q ON (q.sym = t.sym): reorderTables moves cN.sym = t.sym onto trades, and
        // runFromModelFirst places trades and the whole chain again
        assertLinkReadsGrowLinearly(200, 0);
    }

    @Test
    public void testTimeSeriesJoinAfterKeyMoveOnLongChainWithDeferredKeys() throws Exception {
        // the same chain, then RIGHT JOIN r ON r.id = c0.id and JOIN zj ON zj.id = r.id AND ci.sym = ci-1.sym
        // for every link of the chain: the RIGHT JOIN NULL-extends the chain, so the optimiser filters on
        // ci.sym = ci-1.sym after it and keeps a deferred edge between the two tables of the chain
        assertLinkReadsGrowLinearly(100, 100);
    }

    @Test
    public void testKeyMoveInLaterPassReordersLevel() throws Exception {
        // The first pass of reorderTables skips the CROSS join t0 and moves t4.b = t3.b onto t3. The second
        // pass moves t4.a = t0.a onto t0, which turns the CROSS join of t0 into a hash join. The second
        // pass must order the level again even though the first pass ordered it: with the order of the
        // first pass, t0 is a CROSS join.
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t0 (a INT)");
            execute("CREATE TABLE t1 (k INT)");
            execute("CREATE TABLE t2 (k INT, c INT)");
            execute("CREATE TABLE t3 (b INT)");
            execute("CREATE TABLE t4 (a INT, b INT, c INT)");
            execute("INSERT INTO t0 VALUES (1), (2)");
            execute("INSERT INTO t1 VALUES (1), (2)");
            execute("INSERT INTO t2 VALUES (1, 10), (2, 20)");
            execute("INSERT INTO t3 VALUES (100), (200)");
            execute("INSERT INTO t4 VALUES (1, 100, 10), (2, 200, 20), (1, 200, 20)");
            assertQuery("""
                    SELECT t0.a, t1.k, t2.c, t3.b, t4.a a4, t4.b b4, t4.c c4
                    FROM t0
                    CROSS JOIN t1
                    JOIN t2 ON t2.k = t1.k
                    CROSS JOIN t3
                    JOIN t4 ON t4.a = t0.a AND t4.b = t3.b AND t4.c = t2.c
                    ORDER BY a4, b4, c4
                    """)
                    .noLeakCheck()
                    .withPlan("""
                            Encode sort
                              keys: [a4, b4, c4]
                                SelectedRecord
                                    Hash Join Light
                                      condition: t3.b=t4.b
                                        Hash Join Light
                                          condition: t0.a=t4.a
                                            Hash Join Light
                                              condition: t4.c=t2.c
                                                Async Hash Join workers: 1
                                                  stages: 1
                                                    Probe
                                                        PageFrame
                                                            Row forward scan
                                                            Frame forward scan on: t1
                                                    Build
                                                      joinType: inner
                                                      condition: t2.k=t1.k
                                                      inputSwap: when the left input is smaller
                                                      buildPayload: copied when the probe is large enough
                                                        PageFrame
                                                            Row forward scan
                                                            Frame forward scan on: t2
                                                Hash
                                                    PageFrame
                                                        Row forward scan
                                                        Frame forward scan on: t4
                                            Hash
                                                PageFrame
                                                    Row forward scan
                                                    Frame forward scan on: t0
                                        Hash
                                            PageFrame
                                                Row forward scan
                                                Frame forward scan on: t3
                            """)
                    .returns("""
                            a\tk\tc\tb\ta4\tb4\tc4
                            1\t1\t10\t100\t1\t100\t10
                            1\t2\t20\t200\t1\t200\t20
                            2\t2\t20\t200\t2\t200\t20
                            """);
        });
    }

    private static String chain(int blocks, int blockSize, BlockAppender appender) {
        final StringBuilder sb = new StringBuilder("SELECT count(*) FROM t0");
        for (int b = 0; b < blocks; b++) {
            appender.append(sb, b * blockSize + 1);
        }
        return sb.toString();
    }

    private static String doubleEqLeftUnpinnedRightAndCrossChain(int m, int c, String tailJoin) {
        final StringBuilder sb = new StringBuilder("SELECT count() FROM ti a0");
        for (int i = 1; i <= m; i++) {
            sb.append(" LEFT JOIN ti l").append(i)
                    .append(" ON l").append(i).append(".k = a0.k AND l").append(i).append(".k = a0.k2");
        }
        sb.append(" RIGHT JOIN ti r ON r.k > tail.k");
        for (int j = 1; j <= c; j++) {
            sb.append(" CROSS JOIN ti c").append(j);
        }
        return sb.append(' ').append(tailJoin).append(" ti tail ON tail.k = a0.k").toString();
    }

    private static String equiOuterThenDoubleEqLeftChain(String prefixJoin, String table, String col, int k, int m) {
        final StringBuilder sb = new StringBuilder("SELECT count() FROM ").append(table).append(" a0");
        for (int i = 1; i <= k; i++) {
            final String prev = i == 1 ? "a0" : "r" + (i - 1);
            sb.append(' ').append(prefixJoin).append(" JOIN ").append(table).append(" r").append(i)
                    .append(" ON r").append(i).append('.').append(col).append(" = ").append(prev).append('.').append(col);
        }
        for (int j = 1; j <= m; j++) {
            sb.append(" LEFT JOIN ").append(table).append(" l").append(j)
                    .append(" ON l").append(j).append('.').append(col).append(" = r").append(k).append('.').append(col)
                    .append(" AND l").append(j).append('.').append(col).append(" = a0.").append(col);
        }
        return sb.toString();
    }

    private static String fullDoubleSameMasterChain(int n) {
        final StringBuilder sb = new StringBuilder("SELECT count() FROM td a0");
        for (int i = 1; i < n; i++) {
            sb.append(" FULL JOIN td a").append(i)
                    .append(" ON a").append(i).append(".d = a0.d1 AND a").append(i).append(".d = a0.d2");
        }
        return sb.toString();
    }

    private static String nonEquiRightFilteredInnerAndDoubleEqLeftChain(int k, int m) {
        final StringBuilder sb = new StringBuilder("SELECT count() FROM ti a0");
        for (int i = 1; i <= k; i++) {
            final String prev = i == 1 ? "a0" : "r" + (i - 1);
            sb.append(" RIGHT JOIN ti r").append(i)
                    .append(" ON r").append(i).append(".k > ").append(prev).append(".k");
        }
        for (int j = 1; j <= k; j++) {
            final String prev = j == 1 ? "r" + k : "inn" + (j - 1);
            sb.append(" JOIN ti inn").append(j)
                    .append(" ON inn").append(j).append(".k = ").append(prev).append(".k AND inn").append(j).append(".k2 > 0");
        }
        for (int j = 1; j <= m; j++) {
            sb.append(" LEFT JOIN ti l").append(j)
                    .append(" ON l").append(j).append(".k = inn").append(k).append(".k AND l").append(j).append(".k = a0.k");
        }
        return sb.toString();
    }

    private static String nonEquiRightImpliedLeftAndDoubleEqLeftChain(int k, int m) {
        final StringBuilder sb = new StringBuilder("SELECT count() FROM ti a0 RIGHT JOIN ti r0 ON r0.k > a0.k");
        for (int i = 1; i <= k; i++) {
            sb.append(" RIGHT JOIN ti r").append(i).append(" ON r").append(i).append(".k = a0.k");
        }
        for (int j = 1; j <= k; j++) {
            sb.append(" LEFT JOIN ti imp").append(j).append(" ON true");
        }
        for (int j = 1; j <= m; j++) {
            sb.append(" LEFT JOIN ti l").append(j)
                    .append(" ON l").append(j).append(".k = imp").append(k).append(".k AND l").append(j).append(".k = a0.k");
        }
        sb.append(" WHERE ");
        for (int j = 1; j <= k; j++) {
            if (j > 1) {
                sb.append(" AND ");
            }
            sb.append("imp").append(j).append(".k = a0.k");
        }
        return sb.toString();
    }

    private static String nonEquiThenEquiRightAndDoubleEqLeftIntChain(int k, int m) {
        final StringBuilder sb = new StringBuilder("SELECT count() FROM ti a0 RIGHT JOIN ti r0 ON r0.k > a0.k");
        for (int i = 1; i <= k; i++) {
            final String prev = "r" + (i - 1);
            sb.append(" RIGHT JOIN ti r").append(i)
                    .append(" ON r").append(i).append(".k = ").append(prev).append(".k");
        }
        for (int j = 1; j <= m; j++) {
            sb.append(" LEFT JOIN ti l").append(j)
                    .append(" ON l").append(j).append(".k = r").append(k).append(".k AND l").append(j).append(".k = a0.k");
        }
        return sb.toString();
    }

    private static String nonEquiThenMovableLeftAndPartialPinDoubleChain(int k) {
        final StringBuilder sb = new StringBuilder("SELECT count() FROM td a0 FULL JOIN td r0 ON r0.d > a0.d LEFT JOIN td mov ON true");
        for (int i = 1; i <= k; i++) {
            sb.append(" FULL JOIN td f").append(i)
                    .append(" ON f").append(i).append(".d = a0.d1 AND f").append(i).append(".d = a0.d2");
        }
        return sb.toString();
    }

    private static String partialPinDoubleChain(int n) {
        final StringBuilder sb = new StringBuilder("SELECT count() FROM td a0 LEFT JOIN td mov ON true");
        for (int i = 2; i < n; i++) {
            sb.append(" FULL JOIN td a").append(i)
                    .append(" ON a").append(i).append(".d = a0.d1 AND a").append(i).append(".d = a0.d2");
        }
        return sb.toString();
    }

    private static String unpinnedNonEquiAndPartialPinDoubleChain(int k) {
        final StringBuilder sb = new StringBuilder("SELECT count() FROM td a0 JOIN td fwd ON fwd.d = tail.d FULL JOIN td r0 ON r0.d > fwd.d");
        for (int i = 1; i <= k; i++) {
            sb.append(" FULL JOIN td f").append(i)
                    .append(" ON f").append(i).append(".d = a0.d1 AND f").append(i).append(".d = a0.d2");
        }
        return sb.append(" JOIN td tail ON tail.d = a0.d").toString();
    }

    // t0 JOIN t1 ON t1.k = t(J+2).k FULL JOIN t2 ON t2.k = t0.k ... FULL JOIN t(J+1) ON t(J+1).k = t0.k JOIN t(J+2) ON t(J+2).k = t0.k
    private static String forwardReadFullChain(int joinCount) {
        final StringBuilder sb = new StringBuilder("SELECT count(*) FROM t0 JOIN t1 ON t1.k = t").append(joinCount + 2).append(".k");
        for (int t = 2; t <= joinCount + 1; t++) {
            sb.append(" FULL JOIN t").append(t).append(" ON t").append(t).append(".k = t0.k");
        }
        return sb.append(" JOIN t").append(joinCount + 2).append(" ON t").append(joinCount + 2).append(".k = t0.k").toString();
    }

    // t0 FULL JOIN t1 ON t1.k = t0.k FULL JOIN t2 ON t2.k = t1.k ... FULL JOIN tJ ON tJ.k = t(J-1).k
    private static String fullChain(int joinCount) {
        final StringBuilder sb = new StringBuilder("SELECT count(*) FROM t0");
        for (int t = 1; t <= joinCount; t++) {
            sb.append(" FULL JOIN t").append(t).append(" ON t").append(t).append(".k = t").append(t - 1).append(".k");
        }
        return sb.toString();
    }

    // the join level of the optimised model: the first model on the nested chain that joins several models
    private static IQueryModel joinLevel(IQueryModel model) {
        while (model.getJoinModels().size() < 2) {
            model = model.getNestedModel();
        }
        return model;
    }

    // t0 FULL JOIN t1 ON t1.k > t0.k JOIN t2 ON t2.k = t1.k ... FULL JOIN t(2B-1) ON t(2B-1).k > t(2B-2).k JOIN t2B ON t2B.k = t(2B-1).k
    private static String nonEquiFullAndInnerChain(int boundaryCount) {
        final StringBuilder sb = new StringBuilder("SELECT count(*) FROM t0");
        for (int t = 1; t <= 2 * boundaryCount; t++) {
            sb.append(t % 2 == 1 ? " FULL JOIN t" : " JOIN t").append(t).append(" ON t").append(t)
                    .append(t % 2 == 1 ? ".k > t" : ".k = t").append(t - 1).append(".k");
        }
        return sb.toString();
    }

    // t0 FULL JOIN t1 ON t1.k > t0.k ... FULL JOIN tB ON tB.k > t(B-1).k LEFT JOIN t(B+1) ON true
    // FULL JOIN t(B+2) ON t(B+2).k = t0.k ... FULL JOIN t(2B+1) ON t(2B+1).k = t0.k
    private static String nonEquiFullAndKeylessLeftPartialPinChain(int boundaryCount) {
        final StringBuilder sb = new StringBuilder("SELECT count(*) FROM t0");
        for (int i = 1; i <= boundaryCount; i++) {
            sb.append(" FULL JOIN t").append(i).append(" ON t").append(i).append(".k > t").append(i - 1).append(".k");
        }
        sb.append(" LEFT JOIN t").append(boundaryCount + 1).append(" ON true");
        for (int j = 0; j < boundaryCount; j++) {
            final int idx = boundaryCount + 2 + j;
            sb.append(" FULL JOIN t").append(idx).append(" ON t").append(idx).append(".k = t0.k");
        }
        return sb.toString();
    }

    // t0 JOIN t1 ON t1.k = t(2B+2).k FULL JOIN t2 ON t2.k > t1.k ... FULL JOIN t(B+1) ON t(B+1).k > t1.k
    // FULL JOIN t(B+2) ON t(B+2).k = t0.k ... FULL JOIN t(2B+1) ON t(2B+1).k = t0.k JOIN t(2B+2) ON t(2B+2).k = t0.k
    private static String nonEquiFullAndUnpinnedBoundaryPartialPinChain(int boundaryCount) {
        final int last = 2 * boundaryCount + 2;
        final StringBuilder sb = new StringBuilder("SELECT count(*) FROM t0 JOIN t1 ON t1.k = t").append(last).append(".k");
        for (int i = 2; i <= boundaryCount + 1; i++) {
            sb.append(" FULL JOIN t").append(i).append(" ON t").append(i).append(".k > t1.k");
        }
        for (int j = 0; j < boundaryCount; j++) {
            final int idx = boundaryCount + 2 + j;
            sb.append(" FULL JOIN t").append(idx).append(" ON t").append(idx).append(".k = t0.k");
        }
        return sb.append(" JOIN t").append(last).append(" ON t").append(last).append(".k = t0.k").toString();
    }

    private static String nonEquiOuterAndFilteredInnerChain(
            String outerJoin,
            int m,
            int k,
            int c,
            int pPerInner,
            String innerFilterMode
    ) {
        final StringBuilder sb = new StringBuilder("SELECT count() FROM t a0");
        int idx = 1;
        for (int i = 0; i < m; i++, idx++) {
            sb.append(' ').append(outerJoin).append(" JOIN t a").append(idx)
                    .append(" ON a").append(idx).append(".k > a").append(idx - 1).append(".k");
            for (int ci = 1; ci < c; ci++) {
                sb.append(" AND a").append(idx).append(".x + ").append(ci).append(" > a").append(idx - 1).append(".x");
            }
        }
        for (int j = 0; j < k; j++, idx++) {
            if ("keyless_gt".equals(innerFilterMode)) {
                sb.append(" JOIN t a").append(idx).append(" ON a").append(idx).append(".x > 0");
                for (int pi = 1; pi < pPerInner; pi++) {
                    sb.append(" AND a").append(idx).append(".x > ").append(pi);
                }
            } else {
                sb.append(" JOIN t a").append(idx).append(" ON a").append(idx).append(".k = a").append(idx - 1).append(".k");
                if ("single_gt".equals(innerFilterMode)) {
                    for (int pi = 0; pi < pPerInner; pi++) {
                        sb.append(" AND a").append(idx).append(".x > ").append(pi);
                    }
                } else if ("multi_lt".equals(innerFilterMode)) {
                    for (int pi = 0; pi < pPerInner; pi++) {
                        sb.append(" AND a0.x + ").append(pi).append(" < a1.x");
                    }
                } else if ("derived_eq".equals(innerFilterMode)) {
                    sb.append(" AND a").append(idx).append(".x = a0.x AND a").append(idx).append(".x = a1.x");
                }
            }
        }
        return sb.toString();
    }

    // t a0 {RIGHT|FULL} JOIN t a1 ON ... ... LEFT JOIN t a(M+1) ON true ... WHERE a(M+1).k = a0.k AND ...
    private static String rightOrFullThenImpliedLeftChain(String prefixJoin, int m, boolean nonEquiPrefix) {
        final StringBuilder sb = new StringBuilder("SELECT count(*) FROM t a0");
        for (int p = 1; p <= m; p++) {
            sb.append(' ').append(prefixJoin).append(" JOIN t a").append(p)
                    .append(" ON a").append(p).append(nonEquiPrefix ? ".k > a0.k" : ".k = a0.k");
        }
        for (int j = 1; j <= m; j++) {
            sb.append(" LEFT JOIN t a").append(m + j).append(" ON true");
        }
        sb.append(" WHERE ");
        for (int j = 1; j <= m; j++) {
            if (j > 1) {
                sb.append(" AND ");
            }
            sb.append('a').append(m + j).append(".k = a0.k");
        }
        return sb.toString();
    }

    private static String timeSeriesJoinAfterChain(int chainLength, int deferredKeyCount) {
        final StringBuilder sb = new StringBuilder("SELECT count(*) FROM trades t CROSS JOIN c0");
        for (int i = 1; i <= chainLength; i++) {
            sb.append(" JOIN c").append(i).append(" ON c").append(i).append(".p = c").append(i - 1).append(".id");
        }
        sb.append(" AND c").append(chainLength).append(".sym = t.sym ASOF JOIN quotes q ON (q.sym = t.sym)");
        if (deferredKeyCount > 0) {
            sb.append(" RIGHT JOIN r ON r.id = c0.id");
            for (int j = 1; j <= deferredKeyCount; j++) {
                final int i = 1 + (j - 1) % chainLength;
                sb.append(" JOIN z").append(j).append(" ON z").append(j).append(".id = r.id AND c").append(i)
                        .append(".sym = c").append(i - 1).append(".sym");
            }
        }
        return sb.toString();
    }

    private void assertChainCountGrowsBelow(
            int blocks,
            int blockSize,
            String outerJoin,
            BlockAppender appender,
            ToLongFunction<SqlCompilerImpl> counter,
            String countName,
            String reachedMethod,
            String growth,
            int maxFactor
    ) throws Exception {
        assertMemoryLeak(() -> {
            for (int i = 0, n = 1 + blocks * blockSize; i < n; i++) {
                execute("CREATE TABLE t" + i + " (k INT, j INT)");
            }
            final String smallSql = chain(blocks / 2, blockSize, appender);
            final String largeSql = chain(blocks, blockSize, appender);
            Assert.assertTrue(largeSql.contains(outerJoin + " JOIN"));
            try (SqlCompilerImpl compiler = new SqlCompilerImpl(engine)) {
                final long smallCount = compileAndCountReads(compiler, smallSql, counter);
                final long largeCount = compileAndCountReads(compiler, largeSql, counter);
                Assert.assertTrue("the chain must reach " + reachedMethod + ", " + countName + ": " + smallCount, smallCount > 0);
                Assert.assertTrue(
                        countName + " must grow as " + growth + " of the chain length, "
                                + (1 + blocks / 2 * blockSize) + " tables: " + smallCount + ", "
                                + (1 + blocks * blockSize) + " tables: " + largeCount,
                        largeCount < maxFactor * smallCount
                );
            }
            assertQuery(largeSql)
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .returns("""
                            count
                            0
                            """);
        });
    }

    private void assertEdgeReadsGrowAsCube(int blocks, int blockSize, String outerJoin, BlockAppender appender) throws Exception {
        assertChainCountGrowsBelow(
                blocks, blockSize, outerJoin, appender, SqlCompilerImpl::getKeyMoveEdgeReadsForTesting,
                "edge reads", "isJoinedAfter", "the cube", 12
        );
    }

    private void assertLinkReadsGrowLinearly(int chainLength, int deferredKeyCount) throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE trades (sym SYMBOL, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE quotes (sym SYMBOL, bid DOUBLE, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE r (id INT)");
            for (int i = 0; i <= chainLength; i++) {
                execute("CREATE TABLE c" + i + " (id INT, p INT, sym SYMBOL)");
            }
            for (int j = 1; j <= deferredKeyCount; j++) {
                execute("CREATE TABLE z" + j + " (id INT)");
            }
            final String smallSql = timeSeriesJoinAfterChain(chainLength / 2, deferredKeyCount / 2);
            final String largeSql = timeSeriesJoinAfterChain(chainLength, deferredKeyCount);
            try (SqlCompilerImpl compiler = new SqlCompilerImpl(engine)) {
                final long smallReads = compileAndCountReads(compiler, smallSql, SqlCompilerImpl::getFromModelLinkReadsForTesting);
                final long largeReads = compileAndCountReads(compiler, largeSql, SqlCompilerImpl::getFromModelLinkReadsForTesting);
                Assert.assertTrue("the chain must reach runFromModelFirst, link reads: " + smallReads, smallReads > 0);
                Assert.assertTrue(
                        "link reads must grow linearly with the chain length, "
                                + (chainLength / 2) + " joins: " + smallReads + ", "
                                + chainLength + " joins: " + largeReads,
                        largeReads < 3 * smallReads
                );
            }
            assertQuery(largeSql)
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .returns("""
                            count
                            0
                            """);
        });
    }

    private void assertOrderingEdgeApplicationsGrowAsSquare(int blocks, int blockSize, String outerJoin, BlockAppender appender) throws Exception {
        assertChainCountGrowsBelow(
                blocks, blockSize, outerJoin, appender, SqlCompilerImpl::getOrderingEdgeApplicationsForTesting,
                "ordering edge applications", "applyModelOnOrderingConstraints", "the square", 6
        );
    }

    // The entries of the join context parents and the dependencies of the level, the ordering edges that
    // reorderTables indexed, the pins and their words, and the ordering edges in force at the one ordering pass
    // of the level.
    private void assertPinFootprint(
            SqlCompilerImpl compiler,
            String sql,
            long parentCount,
            long dependencyCount,
            long pinCount,
            int pinWordCount,
            long edgeCount
    ) throws Exception {
        assertPinFootprint(compiler, sql, parentCount, dependencyCount, pinCount, pinWordCount, edgeCount, 0);
    }

    private void assertPinFootprint(
            SqlCompilerImpl compiler,
            String sql,
            long parentCount,
            long dependencyCount,
            long pinCount,
            int pinWordCount,
            long edgeCount,
            int edgeListSize
    ) throws Exception {
        final long edgesBefore = compiler.getOrderingEdgeApplicationsForTesting();
        final ExecutionModel executionModel = compiler.generateExecutionModel(sql, sqlExecutionContext);
        final ObjList<IQueryModel> joinModels = joinLevel((IQueryModel) executionModel).getJoinModels();
        long parents = 0;
        long dependencies = 0;
        for (int i = 0, n = joinModels.size(); i < n; i++) {
            final JoinContext jc = joinModels.getQuick(i).getJoinContext();
            parents += jc != null ? jc.parents.size() : 0;
            dependencies += joinModels.getQuick(i).getDependencies().size();
        }
        Assert.assertEquals(sql, parentCount, parents);
        Assert.assertEquals(sql, dependencyCount, dependencies);
        Assert.assertEquals(sql, edgeCount, compiler.getOrderingEdgeApplicationsForTesting() - edgesBefore);
        Assert.assertEquals(sql, edgeListSize, compiler.getOrderingEdgeListSizeForTesting());
        Assert.assertEquals(sql, pinCount, compiler.getOuterJoinPinCountForTesting());
        Assert.assertEquals(sql, pinWordCount, compiler.getOuterJoinPinWordCountForTesting());
    }

    private long compileAndCountReads(SqlCompilerImpl compiler, String sql, ToLongFunction<SqlCompilerImpl> reads) throws Exception {
        final long readsBefore = reads.applyAsLong(compiler);
        final RecordCursorFactory factory = compiler.compile(sql, sqlExecutionContext).getRecordCursorFactory();
        Misc.free(factory);
        return reads.applyAsLong(compiler) - readsBefore;
    }

    private void createChainTables(int lastTable) throws Exception {
        for (int i = 0; i <= lastTable; i++) {
            execute("CREATE TABLE t" + i + " (k INT, j INT)");
        }
    }

    @FunctionalInterface
    private interface BlockAppender {
        void append(StringBuilder sb, int firstTableIndex);
    }
}
