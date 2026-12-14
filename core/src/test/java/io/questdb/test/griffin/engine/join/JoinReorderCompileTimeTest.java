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
                                                Hash Join Light
                                                  condition: t2.k=t1.k
                                                    PageFrame
                                                        Row forward scan
                                                        Frame forward scan on: t1
                                                    Hash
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
