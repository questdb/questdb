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
import io.questdb.cairo.TableToken;
import io.questdb.cairo.pool.SqlCompilerPool;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.griffin.SqlCompiler;
import io.questdb.griffin.SqlCompilerImpl;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContextImpl;
import io.questdb.griffin.plan.logical.JoinGraph;
import io.questdb.griffin.plan.logical.OutputSchema;
import io.questdb.std.RetainedCapacity;
import io.questdb.std.str.StringSink;
import io.questdb.test.AbstractCairoTest;
import io.questdb.test.tools.TestUtils;
import org.junit.Assert;
import org.junit.Test;

import java.util.Collections;
import java.util.function.ToIntFunction;

/**
 * A statement that grows the compiler's pools past their configured capacities keeps that capacity while it comes
 * back, so compiling it again creates no pooled objects, and leaves the pools back at the configured capacities once
 * two windows of uses pass without it. Ordinary statements leave the pools untouched.
 */
public class SqlCompilerRetentionTest extends AbstractCairoTest {
    private static final int MIN_RETAINED_BINDING_FRAMES = 4;
    private static final int MIN_RETAINED_DEPTH = 32;
    private static final int MIN_RETAINED_SELECT_OVERRIDES = 8;

    @Test
    public void testBindPoolsKeepCapacityForWindowOfStatements() throws Exception {
        assertMemoryLeak(() -> {
            setProperty(PropertyKey.CAIRO_COLUMN_POOL_CAPACITY, "1");
            setProperty(PropertyKey.CAIRO_EXPRESSION_POOL_CAPACITY, "1");
            setProperty(PropertyKey.CAIRO_MODEL_POOL_CAPACITY, "1");
            setProperty(PropertyKey.CAIRO_SQL_JOIN_CONTEXT_POOL_CAPACITY, "1");
            execute("CREATE TABLE t (s SYMBOL, v LONG, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE q (sym SYMBOL, px DOUBLE, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE u (k SYMBOL, w LONG)");
            final String latestWindowJoinPivot = """
                    SELECT * FROM t JOIN u ON t.s = u.k
                    WINDOW JOIN q ON (t.s = q.sym) RANGE BETWEEN 1 SECOND PRECEDING AND CURRENT ROW
                    LATEST ON ts PARTITION BY s PIVOT (sum(px) FOR s IN ('a', 'b'))""";
            final String[][] pools = {
                    {"hintScopes", "SELECT /*+ h */ x FROM (".repeat(6) + "SELECT x FROM long_sequence(1)" + ")".repeat(6)},
                    {"joinChildren", """
                            SELECT * FROM long_sequence(1) a
                            JOIN long_sequence(1) b ON a.x = b.x
                            JOIN long_sequence(1) c ON b.x = c.x
                            JOIN long_sequence(1) d ON c.x = d.x
                            JOIN long_sequence(1) e ON d.x = e.x
                            JOIN long_sequence(1) f ON e.x = f.x"""},
                    {"lateralScopes", """
                            SELECT a.x, l1.y, l2.y, l3.y FROM long_sequence(2) a
                            CROSS JOIN LATERAL (SELECT b.x y FROM long_sequence(2) b WHERE b.x = a.x) l1
                            CROSS JOIN LATERAL (SELECT b.x y FROM long_sequence(2) b WHERE b.x = a.x) l2
                            CROSS JOIN LATERAL (SELECT b.x y FROM long_sequence(2) b WHERE b.x = a.x) l3"""},
                    {"pivotForColumns", String.join(" UNION ALL ", Collections.nCopies(5, "SELECT * FROM t PIVOT (sum(v) FOR s IN ('a'))"))},
                    {"pivotWindowJoinAggregates", """
                            SELECT * FROM t
                            WINDOW JOIN q ON (t.s = q.sym) RANGE BETWEEN 1 SECOND PRECEDING AND CURRENT ROW EXCLUDE PREVAILING
                            PIVOT (sum(px) a, min(px) b, max(px) c, first(px) d, last(px) e FOR s IN ('a', 'b'))"""},
                    {"syntheticNodes", "SELECT x" + " + x".repeat(40) + " y FROM long_sequence(1)"},
                    {"windowJoinConjuncts", String.join(" UNION ALL ", Collections.nCopies(3, latestWindowJoinPivot))},
                    {"windowSyntax", """
                            SELECT row_number() OVER (ORDER BY x), rank() OVER (ORDER BY x), dense_rank() OVER (ORDER BY x),
                            sum(x) OVER (ORDER BY x), count() OVER (ORDER BY x), min(x) OVER (ORDER BY x)
                            FROM long_sequence(3)"""}
            };
            for (String[] pool : pools) {
                final String name = pool[0];
                try (SqlCompilerImpl compiler = new SqlCompilerImpl(engine)) {
                    compileSelectOne(compiler, 1);
                    final int floor = poolCapacity(compiler, name);
                    compileAndClose(compiler, pool[1]);
                    compiler.clear();
                    final String retained = compiler.getBindPoolCapacities();
                    Assert.assertTrue(name, poolCapacity(compiler, name) > floor);
                    compileSelectOne(compiler, RetainedCapacity.WINDOW_USES - 2);
                    Assert.assertEquals(name, retained, compiler.getBindPoolCapacities());
                    compileSelectOne(compiler, RetainedCapacity.USES_TO_FLOOR);
                    Assert.assertEquals(name, floor, poolCapacity(compiler, name));
                }
            }
        });
    }

    @Test
    public void testCompilerKeepsCapacityForWindowOfStatements() throws Exception {
        assertMemoryLeak(() -> {
            final StringSink create = new StringSink();
            create.put("CREATE TABLE window_wide (");
            for (int i = 0, n = OutputSchema.MAX_RETAINED_CAPACITY + 88; i < n; i++) {
                if (i > 0) {
                    create.put(", ");
                }
                create.put('c').put(i).put(" INT");
            }
            create.put(')');
            execute(create);
            final int expressionFloor = configuration.getSqlExpressionPoolCapacity();
            final StringSink aliasedSelect = wideSelect(expressionFloor + 1_000, true);
            final StringSink unaliasedSelect = wideSelect(expressionFloor + 1_000, false);
            final StringSink cteChain = cteChain(8);
            final SqlCompilerImpl pooled;
            try (SqlCompiler compiler = engine.getSqlCompiler()) {
                pooled = (SqlCompilerImpl) ((SqlCompilerPool.C) compiler).getDelegate();
            }
            try (SqlCompilerImpl direct = new SqlCompilerImpl(engine)) {
                for (SqlCompilerImpl compiler : new SqlCompilerImpl[]{direct, pooled}) {
                    final boolean isPooled = compiler == pooled;
                    assertKeepsCapacity(compiler, isPooled, aliasedSelect, SqlCompilerImpl::getSqlNodePoolCapacity, expressionFloor);
                    assertKeepsCapacity(compiler, isPooled, aliasedSelect, SqlCompilerImpl::getQueryColumnPoolCapacity, configuration.getSqlColumnPoolCapacity());
                    assertKeepsCapacity(compiler, isPooled, aliasedSelect, SqlCompilerImpl::getPlanColumnPoolCapacity, expressionFloor);
                    assertKeepsCapacity(compiler, isPooled, unaliasedSelect, SqlCompilerImpl::getCharacterStorePoolCapacity, expressionFloor);
                    assertKeepsCapacity(compiler, isPooled, cteChain, SqlCompilerImpl::getQueryModelPoolCapacity, configuration.getSqlModelPoolCapacity());
                    assertKeepsCapacity(compiler, isPooled, cteChain, SqlCompilerImpl::getCharacterStoreCapacity, configuration.getSqlCharacterStoreCapacity());
                    assertKeepsCapacity(compiler, isPooled, "SELECT * FROM window_wide", SqlCompilerImpl::getPlanTableColumnCapacity, OutputSchema.MAX_RETAINED_CAPACITY);
                }
            }
        });
    }

    @Test
    public void testCteChainReturnsPoolsAfterSmallStatements() throws Exception {
        assertMemoryLeak(() -> {
            final int modelCeiling = configuration.getSqlModelPoolCapacity();
            final int characterCeiling = configuration.getSqlCharacterStoreCapacity();
            try (SqlCompilerImpl compiler = new SqlCompilerImpl(engine)) {
                compileAndClose(compiler, cteChain(8));
                Assert.assertTrue(compiler.getQueryModelPoolCapacity() > modelCeiling);
                compiler.clear();
                Assert.assertTrue(compiler.getQueryModelPoolCapacity() > modelCeiling);
                Assert.assertTrue(compiler.getCharacterStoreCapacity() > characterCeiling);

                for (int i = 0, n = 2 * RetainedCapacity.WINDOW_USES; i < n; i++) {
                    compileAndClose(compiler, "SELECT 1");
                    compiler.clear();
                }
                Assert.assertEquals(modelCeiling, compiler.getQueryModelPoolCapacity());
                Assert.assertEquals(characterCeiling, compiler.getCharacterStoreCapacity());

                assertQuery("SELECT count() FROM (SELECT x FROM long_sequence(3) UNION ALL SELECT x FROM long_sequence(3))")
                        .withCompiler(compiler)
                        .noLeakCheck()
                        .noRandomAccess()
                        .expectSize()
                        .returns("""
                                count
                                6
                                """);
                Assert.assertEquals(modelCeiling, compiler.getQueryModelPoolCapacity());
            }
        });
    }

    @Test
    public void testDeepBindFailureReturnsScopes() throws Exception {
        assertMemoryLeak(() -> {
            String sql = "SELECT missing FROM long_sequence(1)";
            for (int i = 0; i < MIN_RETAINED_DEPTH + 8; i++) {
                sql = "SELECT x FROM long_sequence(1) WHERE x = (" + sql + ")";
            }
            try (SqlCompilerImpl compiler = new SqlCompilerImpl(engine)) {
                assertQuery(sql)
                        .withCompiler(compiler)
                        .noLeakCheck()
                        .fails(sql.indexOf("missing"), "Invalid column: missing");
                Assert.assertTrue(compiler.getBindScopeCount() > MIN_RETAINED_DEPTH);
                compiler.clear();
                Assert.assertTrue(compiler.getBindScopeCount() > MIN_RETAINED_DEPTH);
                clearPastRetention(compiler);
                Assert.assertEquals(MIN_RETAINED_DEPTH, compiler.getBindScopeCount());

                assertQuery("SELECT x FROM long_sequence(2) WHERE x = (SELECT max(x) FROM long_sequence(2))")
                        .withCompiler(compiler)
                        .noLeakCheck()
                        .returns("""
                                x
                                2
                                """);
                compiler.clear();
                compileAndClose(compiler, sql.replace("missing", "x"));
                Assert.assertTrue(compiler.getBindScopeCount() > MIN_RETAINED_DEPTH);
                compiler.clear();
                clearPastRetention(compiler);
                Assert.assertEquals(MIN_RETAINED_DEPTH, compiler.getBindScopeCount());
            }
        });
    }

    @Test
    public void testDeepCursorNestingReturnsGenerationFrames() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE s (sym SYMBOL)");
            execute("INSERT INTO s VALUES ('a'), ('b')");
            String sql = "SELECT sym FROM s";
            for (int i = 0; i < MIN_RETAINED_DEPTH + 8; i++) {
                sql = "SELECT sym FROM s WHERE sym IN (" + sql + ")";
            }
            try (SqlCompilerImpl compiler = new SqlCompilerImpl(engine)) {
                compileAndClose(compiler, sql);
                Assert.assertTrue(compiler.getGenerationFrameCount() > MIN_RETAINED_DEPTH);
                compiler.clear();
                Assert.assertTrue(compiler.getGenerationFrameCount() > MIN_RETAINED_DEPTH);
                clearPastRetention(compiler);
                Assert.assertEquals(MIN_RETAINED_DEPTH, compiler.getGenerationFrameCount());

                assertQuery("SELECT sym FROM s WHERE sym IN (SELECT sym FROM s WHERE sym = 'b')")
                        .withCompiler(compiler)
                        .noLeakCheck()
                        .returns("""
                                sym
                                b
                                """);
                Assert.assertEquals(MIN_RETAINED_DEPTH, compiler.getGenerationFrameCount());
            }
        });
    }

    @Test
    public void testDeepGenerationFailureReturnsFrames() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE s (sym SYMBOL)");
            execute("INSERT INTO s VALUES ('a'), ('b')");
            String sql = "SELECT sym FROM s WHERE length(sym) > 0";
            for (int i = 0; i < MIN_RETAINED_DEPTH + 8; i++) {
                sql = "SELECT sym FROM s WHERE sym IN (" + sql + ")";
            }
            final RuntimeException failure = new IllegalStateException("generation failure");
            try (
                    SqlCompilerImpl compiler = new SqlCompilerImpl(engine);
                    SqlExecutionContextImpl context = new SqlExecutionContextImpl(engine, 1) {
                        @Override
                        public boolean isParquetRowGroupPruningEnabled() {
                            if (compiler.getGenerationDepth() > MIN_RETAINED_DEPTH) {
                                throw failure;
                            }
                            return super.isParquetRowGroupPruningEnabled();
                        }
                    }
            ) {
                context.with(sqlExecutionContext.getSecurityContext());
                try (RecordCursorFactory ignored = compiler.compile(sql, context).getRecordCursorFactory()) {
                    Assert.fail("generation must fail");
                } catch (RuntimeException e) {
                    Assert.assertSame(failure, e);
                }
                Assert.assertEquals(0, compiler.getGenerationDepth());
                Assert.assertTrue(compiler.getGenerationFrameCount() > MIN_RETAINED_DEPTH);
                compiler.clear();
                Assert.assertTrue(compiler.getGenerationFrameCount() > MIN_RETAINED_DEPTH);
                clearPastRetention(compiler);
                Assert.assertEquals(MIN_RETAINED_DEPTH, compiler.getGenerationFrameCount());

                assertQuery("SELECT sym FROM s WHERE sym IN (SELECT sym FROM s WHERE sym = 'b')")
                        .withCompiler(compiler)
                        .noLeakCheck()
                        .returns("""
                                sym
                                b
                                """);
                compiler.clear();
                compileAndClose(compiler, sql);
                Assert.assertTrue(compiler.getGenerationFrameCount() > MIN_RETAINED_DEPTH);
                compiler.clear();
                clearPastRetention(compiler);
                Assert.assertEquals(MIN_RETAINED_DEPTH, compiler.getGenerationFrameCount());
            }
        });
    }

    @Test
    public void testDeepNestingReturnsBindScopes() throws Exception {
        assertMemoryLeak(() -> {
            String sql = "SELECT x FROM long_sequence(1)";
            for (int i = 0; i < MIN_RETAINED_DEPTH + 8; i++) {
                sql = "SELECT x FROM long_sequence(1) WHERE x = (" + sql + ")";
            }
            try (SqlCompilerImpl compiler = new SqlCompilerImpl(engine)) {
                compileAndClose(compiler, sql);
                Assert.assertEquals(MIN_RETAINED_DEPTH + 9, compiler.getBindScopeCount());
                compiler.clear();
                Assert.assertEquals(MIN_RETAINED_DEPTH + 9, compiler.getBindScopeCount());
                clearPastRetention(compiler);
                Assert.assertEquals(MIN_RETAINED_DEPTH, compiler.getBindScopeCount());

                assertQuery("SELECT x FROM long_sequence(2) WHERE x = (SELECT max(x) FROM long_sequence(2))")
                        .withCompiler(compiler)
                        .noLeakCheck()
                        .returns("""
                                x
                                2
                                """);
            }
        });
    }

    @Test
    public void testFailedCteReparseLeavesNoLexerStash() throws Exception {
        assertMemoryLeak(() -> {
            final String sql = "WITH c AS (SELECT @x v FROM long_sequence(1)) SELECT * FROM c UNION ALL SELECT * FROM (DECLARE @y := 1 SELECT * FROM c)";
            try (SqlCompilerImpl compiler = new SqlCompilerImpl(engine)) {
                for (int i = 0; i < 3; i++) {
                    try {
                        compileAndClose(compiler, sql);
                        Assert.fail();
                    } catch (SqlException e) {
                        Assert.assertEquals(18, e.getPosition());
                        TestUtils.assertContains(e.getFlyweightMessage(), "Invalid column: @x");
                    }
                    Assert.assertEquals(0, compiler.getLexerStashSize());
                }
            }
        });
    }

    @Test
    public void testIdleViewLexersReturnToFloor() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t (x LONG)");
            execute("INSERT INTO t VALUES (1), (2)");
            final int floor = configuration.getSqlLexerPoolCapacity();
            final StringSink view = new StringSink();
            view.put("CREATE VIEW wide AS (SELECT ");
            for (int i = 0; i < floor; i++) {
                if (i > 0) {
                    view.put(", ");
                }
                view.put("x + ").put(i).put(" c").put(i);
            }
            view.put(" FROM t)");
            execute(view);
            // the outer view holds its lexer while the inner one expands, so the wide body takes a second lexer
            execute("CREATE VIEW outer_wide AS (SELECT c0 FROM wide)");
            execute("CREATE VIEW narrow AS (SELECT x FROM t)");
            drainWalAndViewQueues();
            try (SqlCompilerImpl compiler = new SqlCompilerImpl(engine)) {
                compileAndClose(compiler, "SELECT c0 FROM outer_wide");
                compiler.clear();
                Assert.assertTrue(compiler.getViewLexerMaxPoolCapacity() > floor);
                for (int i = 0; i < RetainedCapacity.USES_TO_FLOOR; i++) {
                    compileAndClose(compiler, "SELECT x FROM narrow");
                    compiler.clear();
                }
                Assert.assertEquals(floor, compiler.getViewLexerMaxPoolCapacity());
            }
        });
    }

    @Test
    public void testJoinChainReturnsCapacity() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE c (k INT, j INT)");
            // the graph states a few edges per input, two values each
            final StringSink sql = nonEquiFullAndInnerChain(JoinGraph.MAX_RETAINED_CAPACITY / 4 + 8);
            try (SqlCompilerImpl compiler = new SqlCompilerImpl(engine)) {
                compileAndClose(compiler, "SELECT 1");
                compiler.clear();
                final int temporaryFloor = compiler.getTemporaryListCapacity();

                compileAndClose(compiler, sql);
                Assert.assertTrue(compiler.getJoinSchemaCapacity() > OutputSchema.MAX_RETAINED_CAPACITY);
                Assert.assertTrue(compiler.getJoinGraphCapacity() > JoinGraph.MAX_RETAINED_CAPACITY);
                final int temporaryPeak = compiler.getTemporaryListCapacity();
                Assert.assertTrue(temporaryPeak > JoinGraph.MAX_RETAINED_CAPACITY);
                compiler.clear();
                final int retained = compiler.getJoinSchemaCapacity();
                Assert.assertTrue(retained <= OutputSchema.MAX_RETAINED_CAPACITY);
                Assert.assertTrue(retained > OutputSchema.MAX_RETAINED_CAPACITY / 2);
                Assert.assertTrue(compiler.getJoinGraphCapacity() <= JoinGraph.MAX_RETAINED_CAPACITY);
                Assert.assertEquals(temporaryPeak, compiler.getTemporaryListCapacity());

                compileAndClose(compiler, "SELECT * FROM c t0 JOIN c t1 ON t1.k = t0.k");
                compiler.clear();
                Assert.assertEquals(retained, compiler.getJoinSchemaCapacity());
                Assert.assertEquals(temporaryPeak, compiler.getTemporaryListCapacity());

                for (int i = 0, n = 2 * RetainedCapacity.WINDOW_USES; i < n; i++) {
                    compileAndClose(compiler, "SELECT 1");
                    compiler.clear();
                }
                Assert.assertEquals(temporaryFloor, compiler.getTemporaryListCapacity());
                Assert.assertEquals(retained, compiler.getJoinSchemaCapacity());
            }
        });
    }

    @Test
    public void testJoinChainStatesLinearlyManyEdges() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE c (k INT, j INT)");
            execute("CREATE TABLE ct (k INT, j INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            final int inputCount = 400;
            final int half = inputCount / 2;
            final StringSink full = new StringSink();
            final StringSink right = new StringSink();
            final StringSink crossFull = new StringSink();
            final StringSink forwardLeft = new StringSink();
            final StringSink fullThenAsOf = new StringSink();
            final StringSink rightThenLt = new StringSink();
            final StringSink fullThenInner = new StringSink();
            final StringSink fullAndInnerOnTwoTables = new StringSink();
            full.put("SELECT count(*) FROM c t0");
            right.put("SELECT count(*) FROM c t0");
            crossFull.put("SELECT count(*) FROM c t0");
            forwardLeft.put("SELECT count(*) FROM c t0");
            fullThenAsOf.put("SELECT count(*) FROM ct t0");
            rightThenLt.put("SELECT count(*) FROM ct t0");
            fullThenInner.put("SELECT count(*) FROM c t0");
            fullAndInnerOnTwoTables.put("SELECT count(*) FROM c t0");
            for (int i = 1; i < inputCount; i++) {
                // time-series joins after a chain of non-equi FULL or RIGHT joins, each reading the first table
                if (i < half) {
                    fullThenAsOf.put(" FULL JOIN ct t").put(i).put(" ON t").put(i).put(".k > t").put(i - 1).put(".k");
                    rightThenLt.put(" RIGHT JOIN ct t").put(i).put(" ON t").put(i).put(".k > t").put(i - 1).put(".k");
                    fullThenInner.put(" FULL JOIN c t").put(i).put(" ON t").put(i).put(".k > t").put(i - 1).put(".k");
                } else {
                    fullThenAsOf.put(" ASOF JOIN ct t").put(i).put(" ON t").put(i).put(".k = t0.k");
                    rightThenLt.put(" LT JOIN ct t").put(i).put(" ON t").put(i).put(".k = t0.k");
                    // INNER joins whose ON clause filters two tables written before the non-equi FULL joins
                    fullThenInner.put(" JOIN c t").put(i).put(" ON t").put(i).put(".k = t").put(i - 1)
                            .put(".k AND t").put(i - half).put(".j > t0.j");
                }
                if (i % 2 == 1) {
                    fullAndInnerOnTwoTables.put(" FULL JOIN c t").put(i).put(" ON t").put(i).put(".k > t").put(i - 1).put(".k");
                } else {
                    fullAndInnerOnTwoTables.put(" JOIN c t").put(i).put(" ON t").put(i).put(".k = t").put(i - 1)
                            .put(".k AND t").put(i - 2).put(".j > t0.j");
                }
                full.put(" FULL JOIN c t").put(i).put(" ON t").put(i).put(".k = t").put(i - 1).put(".k");
                right.put(" RIGHT JOIN c t").put(i).put(" ON t").put(i).put(".k > t").put(i - 1).put(".k");
                if (i % 2 == 1) {
                    crossFull.put(" CROSS JOIN c t").put(i);
                } else {
                    crossFull.put(" FULL JOIN c t").put(i).put(" ON t").put(i).put(".k = t").put(i - 1).put(".k");
                }
                if (i < inputCount - 1) {
                    forwardLeft.put(" LEFT JOIN c t").put(i).put(" ON t").put(i).put(".k = t").put(inputCount - 1).put(".k");
                } else {
                    forwardLeft.put(" JOIN c t").put(i).put(" ON t").put(i).put(".k = t0.k");
                }
            }
            try (SqlCompilerImpl compiler = new SqlCompilerImpl(engine)) {
                for (CharSequence sql : new CharSequence[]{
                        full, right, crossFull, forwardLeft, nonEquiFullAndInnerChain(inputCount),
                        fullThenAsOf, rightThenLt, fullThenInner, fullAndInnerOnTwoTables
                }) {
                    compileAndClose(compiler, sql);
                    final int capacity = compiler.getJoinGraphCapacity();
                    Assert.assertTrue(sql.subSequence(0, 80) + ", edge values: " + capacity, capacity < 16 * inputCount);
                    // one set of children per input, none per pair of a predicate and a FULL or RIGHT join
                    final int childSets = poolCapacity(compiler, "joinChildren");
                    Assert.assertTrue(sql.subSequence(0, 80) + ", child sets: " + childSets, childSets < 2 * inputCount);
                }
            }
        });
    }

    @Test
    public void testLongChainsReturnDepthLimitCapacity() throws Exception {
        assertMemoryLeak(() -> {
            setProperty(PropertyKey.CAIRO_SQL_EXPRESSION_MAX_DEPTH, 24);
            execute("CREATE TABLE t (x LONG, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            final StringSink chains = nestedChains(30, 30);
            final StringSink filter = new StringSink();
            filter.put("DECLARE @v := 0 SELECT ").repeat("x + (", 20).put("x + @v").repeat(")", 20)
                    .put(" y, row_number() OVER (PARTITION BY x");
            for (int i = 1; i < 20; i++) {
                filter.put(", x + ").put(i);
            }
            filter.put(") n FROM t WHERE ").put(chains);
            final String window = "SELECT x, row_number() OVER (PARTITION BY " + chains + ") n FROM t";
            final SqlCompilerImpl pooled;
            try (SqlCompiler compiler = engine.getSqlCompiler()) {
                pooled = (SqlCompilerImpl) ((SqlCompilerPool.C) compiler).getDelegate();
            }
            try (SqlCompilerImpl direct = new SqlCompilerImpl(engine)) {
                final int expressionFloor = direct.getExpressionDepthLimitCapacity();
                final int windowFloor = direct.getWindowDepthLimitCapacity();
                for (SqlCompilerImpl compiler : new SqlCompilerImpl[]{direct, pooled}) {
                    final boolean isPooled = compiler == pooled;
                    assertKeepsCapacity(
                            compiler,
                            isPooled,
                            filter,
                            SqlCompilerImpl::getExpressionDepthLimitCapacity,
                            expressionFloor
                    );
                    assertKeepsCapacity(
                            compiler,
                            isPooled,
                            window,
                            SqlCompilerImpl::getWindowDepthLimitCapacity,
                            windowFloor
                    );
                }
                compileAndClose(direct, filter);
                compileAndClose(direct, window);
                Assert.assertTrue(direct.getExpressionDepthLimitCapacity() > expressionFloor);
                Assert.assertTrue(direct.getWindowDepthLimitCapacity() > windowFloor);
                direct.releaseRetainedCapacity();
                Assert.assertEquals(expressionFloor, direct.getExpressionDepthLimitCapacity());
                Assert.assertEquals(windowFloor, direct.getWindowDepthLimitCapacity());
            }
        });
    }

    @Test
    public void testLongDeclaredValueAliasesReturnStore() throws Exception {
        assertMemoryLeak(() -> {
            setProperty(PropertyKey.CAIRO_SQL_COLUMN_ALIAS_EXPRESSION_ENABLED, "true");
            final int valueLength = 15_000;
            final int columnCount = 1_000;
            final StringSink sql = new StringSink();
            sql.put("DECLARE @s := '").repeat("x", valueLength).put("' SELECT ");
            for (int i = 0; i < columnCount; i++) {
                if (i > 0) {
                    sql.put(',');
                }
                sql.put("@s");
            }
            sql.put(" FROM long_sequence(1)");
            final int ceiling = configuration.getSqlCharacterStoreCapacity();
            try (SqlCompilerImpl compiler = new SqlCompilerImpl(engine)) {
                compileAndClose(compiler, sql);
                Assert.assertTrue(compiler.getCharacterStoreCapacity() > ceiling);
                Assert.assertTrue(compiler.getCharacterStoreCapacity() < valueLength * 50);
                compiler.clear();
                Assert.assertTrue(compiler.getCharacterStoreCapacity() > ceiling);
                clearPastRetention(compiler);
                Assert.assertEquals(ceiling, compiler.getCharacterStoreCapacity());

                assertQuery("DECLARE @s := 'abc' SELECT @s, @s FROM long_sequence(1)")
                        .withCompiler(compiler)
                        .noLeakCheck()
                        .expectSize()
                        .returns("""
                                'abc'\t'abc'_2
                                abc\tabc
                                """);
            }
        });
    }

    @Test
    public void testLongInListPreparesNoConstants() throws Exception {
        assertMemoryLeak(() -> {
            setProperty(PropertyKey.CAIRO_EXPRESSION_POOL_CAPACITY, "64");
            final int ceiling = configuration.getSqlExpressionPoolCapacity();
            final StringSink sql = new StringSink();
            sql.put("SELECT x FROM long_sequence(3) WHERE x IN (");
            for (int i = 0, n = ceiling + 1_000; i < n; i++) {
                if (i > 0) {
                    sql.put(", ");
                }
                sql.put(i);
            }
            sql.put(')');
            try (SqlCompilerImpl compiler = new SqlCompilerImpl(engine)) {
                assertQuery(sql)
                        .withCompiler(compiler)
                        .noLeakCheck()
                        .returns("""
                                x
                                1
                                2
                                3
                                """);
                compiler.clear();
                Assert.assertTrue("IN-list constants must not take bound function slots", compiler.getPlanFunctionPoolCapacity() <= ceiling);
            }
        });
    }

    @Test
    public void testMinimalPoolCapacitiesCompile() throws Exception {
        assertMemoryLeak(() -> {
            setProperty(PropertyKey.CAIRO_EXPRESSION_POOL_CAPACITY, "1");
            setProperty(PropertyKey.CAIRO_COLUMN_POOL_CAPACITY, "1");
            setProperty(PropertyKey.CAIRO_MODEL_POOL_CAPACITY, "1");
            setProperty(PropertyKey.CAIRO_SQL_WINDOW_COLUMN_POOL_CAPACITY, "1");
            try (SqlCompilerImpl compiler = new SqlCompilerImpl(engine)) {
                assertQuery("""
                        SELECT a.x, b.x y, row_number() OVER (ORDER BY a.x) n
                        FROM long_sequence(3) a
                        JOIN long_sequence(3) b ON a.x = b.x
                        WHERE a.x > 1""")
                        .withCompiler(compiler)
                        .expectSize()
                        .returns("""
                                x\ty\tn
                                2\t2\t1
                                3\t3\t2
                                """);
            }
        });
    }

    @Test
    public void testNestedRootsKeepBindingFramesForWindowOfStatements() throws Exception {
        assertMemoryLeak(() -> {
            String sql = "SELECT x FROM long_sequence(1)";
            for (int i = 0; i < MIN_RETAINED_BINDING_FRAMES + 4; i++) {
                sql = "SELECT x FROM long_sequence(1) WHERE x = (" + sql + ")";
            }
            try (SqlCompilerImpl compiler = new SqlCompilerImpl(engine)) {
                compileAndClose(compiler, sql);
                final int peak = compiler.getFunctionBinderFrameCount();
                Assert.assertTrue(peak > MIN_RETAINED_BINDING_FRAMES);
                for (int i = 0; i < RetainedCapacity.WINDOW_USES - 1; i++) {
                    compileAndClose(compiler, "SELECT 1");
                }
                Assert.assertEquals(peak, compiler.getFunctionBinderFrameCount());
                for (int i = 0; i < RetainedCapacity.USES_TO_FLOOR; i++) {
                    compileAndClose(compiler, "SELECT 1");
                }
                Assert.assertEquals(MIN_RETAINED_BINDING_FRAMES, compiler.getFunctionBinderFrameCount());

                assertQuery(sql)
                        .withCompiler(compiler)
                        .noLeakCheck()
                        .returns("""
                                x
                                1
                                """);
                Assert.assertEquals(peak, compiler.getFunctionBinderFrameCount());
            }
        });
    }

    @Test
    public void testOrdinaryStatementsKeepCapacity() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t (sym SYMBOL, price DOUBLE, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE VIEW v AS (SELECT sym, price, ts FROM t WHERE price > 0)");
            execute("INSERT INTO t VALUES ('a', 1.5, '2024-01-01T00:00:00.000000Z'), ('b', 2.5, '2024-01-01T00:00:01.000000Z')");
            drainWalAndViewQueues();
            final String sql = "SELECT sym, sum(price) s FROM v WHERE sym IN (SELECT sym FROM t) ORDER BY sym";
            try (SqlCompilerImpl compiler = new SqlCompilerImpl(engine)) {
                final int queryModels = compiler.getQueryModelPoolCapacity();
                final int sqlNodes = compiler.getSqlNodePoolCapacity();
                final int viewLexers = compiler.getViewLexerCapacity();
                compileAndClose(compiler, sql);
                compiler.clear();
                final int characterStore = compiler.getCharacterStorePoolCapacity();
                final int viewLexerSequences = compiler.getViewLexerMaxPoolCapacity();
                final int generationFrames = compiler.getGenerationFrameCount();
                final int planColumns = compiler.getPlanColumnPoolCapacity();
                final int planFunctions = compiler.getPlanFunctionPoolCapacity();
                for (int i = 0; i < 3; i++) {
                    assertQuery(sql)
                            .withCompiler(compiler)
                            .noLeakCheck()
                            .expectSize()
                            .returns("""
                                    sym\ts
                                    a\t1.5
                                    b\t2.5
                                    """);
                    compiler.clear();
                    Assert.assertEquals(queryModels, compiler.getQueryModelPoolCapacity());
                    Assert.assertEquals(sqlNodes, compiler.getSqlNodePoolCapacity());
                    Assert.assertEquals(viewLexers, compiler.getViewLexerCapacity());
                    Assert.assertEquals(viewLexerSequences, compiler.getViewLexerMaxPoolCapacity());
                    Assert.assertEquals(characterStore, compiler.getCharacterStorePoolCapacity());
                    Assert.assertEquals(generationFrames, compiler.getGenerationFrameCount());
                    Assert.assertEquals(planColumns, compiler.getPlanColumnPoolCapacity());
                    Assert.assertEquals(planFunctions, compiler.getPlanFunctionPoolCapacity());
                }
            }
        });
    }

    @Test
    public void testQuotedQualifiedNamesReturnSelectOverrides() throws Exception {
        assertMemoryLeak(() -> {
            final int branchCount = 64;
            final StringSink sql = new StringSink();
            for (int i = 0; i < branchCount; i++) {
                if (i > 0) {
                    sql.put(" UNION ALL ");
                }
                sql.put("SELECT \"a.b\" FROM (SELECT ").put(i).put(" AS \"a.b\")");
            }
            final int columnCount = 1_000;
            final StringSink wideSql = new StringSink();
            wideSql.put("SELECT ");
            for (int i = 0; i < columnCount; i++) {
                wideSql.put(i > 0 ? ", " : "").put("\"a.b").put(i).put('"');
            }
            wideSql.put(" FROM (SELECT ");
            for (int i = 0; i < columnCount; i++) {
                wideSql.put(i > 0 ? ", " : "").put(i).put(" AS \"a.b").put(i).put('"');
            }
            wideSql.put(')');
            try (SqlCompilerImpl compiler = new SqlCompilerImpl(engine)) {
                final int floor = compiler.getSelectOverrideCapacity();
                compileAndClose(compiler, sql);
                Assert.assertEquals(branchCount, compiler.getSelectOverridePoolSize());
                Assert.assertTrue(compiler.getSelectOverrideCapacity() >= branchCount);
                compiler.clear();
                Assert.assertEquals(branchCount, compiler.getSelectOverridePoolSize());
                Assert.assertTrue(compiler.getSelectOverrideCapacity() >= branchCount);
                compileAndClose(compiler, wideSql);
                final int peak = compiler.getSelectOverrideCapacity();
                Assert.assertTrue(peak >= columnCount);
                compiler.clear();
                Assert.assertEquals(peak, compiler.getSelectOverrideCapacity());
                clearPastRetention(compiler);
                Assert.assertEquals(MIN_RETAINED_SELECT_OVERRIDES, compiler.getSelectOverridePoolSize());
                Assert.assertEquals(floor, compiler.getSelectOverrideCapacity());

                assertQuery("SELECT \"a.b\" FROM (SELECT 7 AS \"a.b\") UNION ALL SELECT \"a.b\" FROM (SELECT 8 AS \"a.b\")")
                        .withCompiler(compiler)
                        .noLeakCheck()
                        .noRandomAccess()
                        .expectSize()
                        .returns("""
                                a.b
                                7
                                8
                                """);
            }
        });
    }

    @Test
    public void testRecurringCteChainCreatesNoPooledObjects() throws Exception {
        assertMemoryLeak(() -> {
            setProperty(PropertyKey.CAIRO_MODEL_POOL_CAPACITY, "16");
            assertRecurringStatementCreatesNoPooledObjects(cteChain(4), SqlCompilerImpl::getQueryModelPoolCapacity, 16);
        });
    }

    @Test
    public void testRecurringLongChainsKeepDepthLimitRoom() throws Exception {
        assertMemoryLeak(() -> {
            final StringSink chain = andChain(1_100);
            assertRecurringStatementCreatesNoPooledObjects(
                    "SELECT x FROM long_sequence(1) WHERE " + chain,
                    SqlCompilerImpl::getExpressionDepthLimitCapacity
            );
            assertRecurringStatementCreatesNoPooledObjects(
                    "SELECT x, row_number() OVER (PARTITION BY " + chain + ") n FROM long_sequence(1)",
                    SqlCompilerImpl::getWindowDepthLimitCapacity
            );
        });
    }

    @Test
    public void testRecurringNullRejectingFilterKeepsRoom() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE nr_a (x LONG)");
            execute("CREATE TABLE nr_c (z LONG)");
            execute("CREATE TABLE nr_d (k LONG)");
            final StringSink sql = new StringSink();
            sql.put("SELECT a.x, d.k FROM nr_a a CROSS JOIN nr_c c RIGHT JOIN nr_d d ON a.x = d.k WHERE a.x IN (");
            for (int i = 0; i < 2_000; i++) {
                sql.put(i > 0 ? ", " : "").put(i);
            }
            sql.put(')');
            assertRecurringStatementCreatesNoPooledObjects(sql, SqlCompilerImpl::getNullRowEvaluatorCapacity);
        });
    }

    @Test
    public void testRecurringQuotedQualifiedNamesKeepSelectOverrideRoom() throws Exception {
        assertMemoryLeak(() -> {
            final StringSink sql = new StringSink();
            sql.put("SELECT ");
            for (int i = 0; i < 1_000; i++) {
                sql.put(i > 0 ? ", " : "").put("\"a.b").put(i).put('"');
            }
            sql.put(" FROM (SELECT ");
            for (int i = 0; i < 1_000; i++) {
                sql.put(i > 0 ? ", " : "").put(i).put(" AS \"a.b").put(i).put('"');
            }
            sql.put(')');
            assertRecurringStatementCreatesNoPooledObjects(sql, SqlCompilerImpl::getSelectOverrideCapacity);
        });
    }

    @Test
    public void testRecurringReferencesOfFloorColumnsKeepRoom() throws Exception {
        assertMemoryLeak(() -> {
            final StringSink create = new StringSink();
            create.put("CREATE TABLE recurring_floor (");
            final StringSink select = new StringSink();
            select.put("SELECT ");
            for (int i = 0; i < OutputSchema.MAX_RETAINED_CAPACITY; i++) {
                create.put(i > 0 ? ", " : "").put('c').put(i).put(" INT");
                select.put(i > 0 ? ", " : "").put('c').put(i);
            }
            create.put(')');
            select.put(" FROM recurring_floor");
            execute(create);
            assertRecurringStatementCreatesNoPooledObjects(select, SqlCompilerImpl::getReferencedColumnsCapacity);
        });
    }

    @Test
    public void testRecurringWideProjectionKeepsBindScopeRoom() throws Exception {
        assertMemoryLeak(() -> assertRecurringStatementCreatesNoPooledObjects(
                wideSelect(2_000, true),
                SqlCompilerImpl::getBindScopeCapacity
        ));
    }

    @Test
    public void testRecurringWideProjectionKeepsTemporaryRoom() throws Exception {
        assertMemoryLeak(() -> assertRecurringStatementCreatesNoPooledObjects(
                wideSelect(2_000, true),
                SqlCompilerImpl::getTemporaryCollectionCapacity
        ));
    }

    @Test
    public void testRecurringWideTableScanKeepsTemporaryRoom() throws Exception {
        assertMemoryLeak(() -> {
            final StringSink create = new StringSink();
            create.put("CREATE TABLE recurring_wide (");
            for (int i = 0; i < 1_000; i++) {
                create.put(i > 0 ? ", " : "").put('c').put(i).put(" INT");
            }
            create.put(')');
            execute(create);
            assertRecurringStatementCreatesNoPooledObjects(
                    "SELECT * FROM recurring_wide",
                    SqlCompilerImpl::getTemporaryListCapacity
            );
        });
    }

    @Test
    public void testRecurringWideSelectCreatesNoPooledObjects() throws Exception {
        assertMemoryLeak(() -> {
            setProperty(PropertyKey.CAIRO_EXPRESSION_POOL_CAPACITY, "64");
            assertRecurringStatementCreatesNoPooledObjects(wideSelect(100, true), SqlCompilerImpl::getSqlNodePoolCapacity, 64);
        });
    }

    @Test
    public void testUnaliasedWideSelectReturnsNames() throws Exception {
        assertMemoryLeak(() -> {
            final int ceiling = configuration.getSqlExpressionPoolCapacity();
            try (SqlCompilerImpl compiler = new SqlCompilerImpl(engine)) {
                compileAndClose(compiler, wideSelect(ceiling + 1_000, false));
                Assert.assertTrue(compiler.getCharacterStorePoolCapacity() > ceiling);
                compiler.clear();
                Assert.assertTrue(compiler.getCharacterStorePoolCapacity() > ceiling);
                clearPastRetention(compiler);
                Assert.assertEquals(ceiling, compiler.getCharacterStorePoolCapacity());
            }
        });
    }

    @Test
    public void testViewExpansionsReturnLexers() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t (x LONG)");
            execute("INSERT INTO t VALUES (1), (2)");
            execute("CREATE VIEW v1 AS (SELECT x FROM t)");
            execute("CREATE VIEW v2 AS (SELECT x FROM v1 UNION ALL SELECT x FROM v1)");
            // A view expanded inside another holds its lexer until the outer expansion returns,
            // so a chain of views nested deeper than the pool's capacity grows the pool.
            final int ceiling = configuration.getViewLexerPoolCapacity();
            execute("CREATE VIEW c0 AS (SELECT x FROM v2)");
            for (int i = 1; i <= ceiling; i++) {
                execute("CREATE VIEW c" + i + " AS (SELECT x FROM c" + (i - 1) + ")");
            }
            drainWalAndViewQueues();
            final String sql = "SELECT count() FROM c" + ceiling;
            try (SqlCompilerImpl compiler = new SqlCompilerImpl(engine)) {
                compileAndClose(compiler, sql);
                Assert.assertTrue(compiler.getViewLexerCapacity() > ceiling);
                compiler.clear();
                Assert.assertTrue(compiler.getViewLexerCapacity() > ceiling);
                clearPastRetention(compiler);
                Assert.assertEquals(ceiling, compiler.getViewLexerCapacity());

                assertQuery("SELECT x FROM v2 ORDER BY x")
                        .withCompiler(compiler)
                        .noLeakCheck()
                        .expectSize()
                        .returns("""
                                x
                                1
                                1
                                2
                                2
                                """);
                Assert.assertEquals(ceiling, compiler.getViewLexerCapacity());
            }
        });
    }

    @Test
    public void testViewLexersStartSmall() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t (x LONG)");
            execute("INSERT INTO t VALUES (1), (2)");
            final StringSink view = new StringSink();
            view.put("CREATE VIEW wide AS (SELECT ");
            for (int i = 0; i < 100; i++) {
                if (i > 0) {
                    view.put(", ");
                }
                view.put("x + ").put(i).put(" c").put(i);
            }
            view.put(" FROM t)");
            execute(view);
            execute("CREATE VIEW narrow AS (SELECT x FROM t)");
            drainWalAndViewQueues();
            final int lexerPoolCapacity = configuration.getSqlLexerPoolCapacity();
            try (SqlCompilerImpl compiler = new SqlCompilerImpl(engine)) {
                assertQuery("SELECT x FROM narrow ORDER BY x")
                        .withCompiler(compiler)
                        .noLeakCheck()
                        .expectSize()
                        .returns("""
                                x
                                1
                                2
                                """);
                final int narrowSequences = compiler.getViewLexerMaxPoolCapacity();
                Assert.assertTrue(narrowSequences < lexerPoolCapacity);

                compileAndClose(compiler, "SELECT c99 FROM wide");
                final int wideSequences = compiler.getViewLexerMaxPoolCapacity();
                Assert.assertTrue(wideSequences > narrowSequences);
                Assert.assertTrue(wideSequences <= lexerPoolCapacity);
                compiler.clear();
                compileAndClose(compiler, "SELECT c99 FROM wide");
                compiler.clear();
                Assert.assertEquals(wideSequences, compiler.getViewLexerMaxPoolCapacity());
            }
        });
    }

    @Test
    public void testWideJoinReturnsJoinKeys() throws Exception {
        assertMemoryLeak(() -> {
            final int ceiling = configuration.getSqlJoinContextPoolCapacity();
            final int columnCount = ceiling + 8;
            final StringSink ddl = new StringSink();
            for (String table : new String[]{"a", "b", "c"}) {
                ddl.clear();
                ddl.put("CREATE TABLE ").put(table).put(" (");
                for (int i = 0; i < columnCount; i++) {
                    if (i > 0) {
                        ddl.put(", ");
                    }
                    ddl.put('k').put(i).put(" LONG");
                }
                ddl.put(')');
                execute(ddl);
            }
            final StringSink sql = new StringSink();
            sql.put("SELECT a.k0 FROM a JOIN c ON a.k0 = c.k0 JOIN b ON ");
            for (int i = 0; i < columnCount; i++) {
                if (i > 0) {
                    sql.put(" AND ");
                }
                sql.put("a.k").put(i).put(" = b.k").put(i);
            }
            try (SqlCompilerImpl compiler = new SqlCompilerImpl(engine)) {
                compileAndClose(compiler, sql);
                compiler.clear();
                final int retained = compiler.getJoinEqualityCapacity();
                Assert.assertTrue(retained > ceiling);

                compileAndClose(compiler, "SELECT a.k0 FROM a JOIN b ON a.k0 = b.k0 JOIN c ON b.k1 = c.k1");
                compiler.clear();
                Assert.assertEquals(retained, compiler.getJoinEqualityCapacity());
                clearPastRetention(compiler);
                Assert.assertEquals(ceiling, compiler.getJoinEqualityCapacity());
            }
        });
    }

    @Test
    public void testWideJoinKeepsSchemaCapacity() throws Exception {
        assertMemoryLeak(() -> {
            final int columnCount = OutputSchema.MAX_RETAINED_CAPACITY / 4;
            final StringSink ddl = new StringSink();
            ddl.put("CREATE TABLE w (");
            for (int i = 0; i < columnCount; i++) {
                if (i > 0) {
                    ddl.put(", ");
                }
                ddl.put('c').put(i).put(" LONG");
            }
            ddl.put(')');
            execute(ddl);
            final String sql = "SELECT * FROM w a JOIN w b ON a.c0 = b.c0";
            try (SqlCompilerImpl compiler = new SqlCompilerImpl(engine)) {
                compileAndClose(compiler, sql);
                compiler.clear();
                final int retained = compiler.getJoinSchemaCapacity();
                Assert.assertTrue(retained >= 2 * columnCount);
                for (int i = 0; i < 3; i++) {
                    compileAndClose(compiler, sql);
                    compiler.clear();
                    Assert.assertEquals(retained, compiler.getJoinSchemaCapacity());
                }
            }
        });
    }

    @Test
    public void testChainedComputedProjectionsInAllFoldedColumnsDoNotGrowExponentially() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE in_all_chain_t (a LONG, b LONG, k SYMBOL)");
            // 12 chained computed projections, each referencing its inputs 4 times; without deduplication
            // pushing the IN ALL-folded TRUE carrier down would expand inAllFoldedColumns to 4^12 entries.
            String inner = "SELECT a, b, k FROM in_all_chain_t";
            for (int i = 0; i < 12; i++) {
                inner = "SELECT a + a + a + a AS a, b + b + b + b AS b, k FROM (" + inner + ")";
            }
            final String viewSql = "CREATE VIEW v_in_all_chain AS (DECLARE OVERRIDABLE @k := ALL SELECT a FROM ("
                    + inner
                    + ") WHERE (k IN @k OR b > 0) AND a > 0)";

            try (
                    SqlCompilerImpl compiler = new SqlCompilerImpl(engine);
                    var op = compiler.compile(viewSql, sqlExecutionContext).getOperation()
            ) {
                compiler.execute(op, sqlExecutionContext);
                compiler.clear();
                final int exprCap = compiler.getMaxExpressionInAllFoldedColumnsCapacity();
                final int rewriterCap = compiler.getRewriterInAllFoldedColumnIdsCapacity();
                Assert.assertTrue(
                        "deduplicated inAllFoldedColumns capacity must stay small, got " + exprCap,
                        exprCap <= 32
                );
                Assert.assertTrue(
                        "rewriter inAllFoldedColumnIds capacity must stay small, got " + rewriterCap,
                        rewriterCap <= 64
                );
            }
        });
    }

    @Test
    public void testInAllFoldedColumnsCopyDoesNotPinOversizedCapacity() throws Exception {
        assertMemoryLeak(() -> {
            final int colCount = OutputSchema.MAX_RETAINED_CAPACITY + 100;
            final StringSink create = new StringSink();
            create.put("CREATE TABLE in_all_copy_t (a LONG, b LONG");
            for (int i = 0; i < colCount; i++) {
                create.put(", c").put(i).put(" LONG");
            }
            create.put(')');
            execute(create);

            final StringSink viewSql = new StringSink();
            viewSql.put("CREATE VIEW v_in_all_copy AS (DECLARE OVERRIDABLE @x := ALL SELECT a FROM in_all_copy_t WHERE a > 0 AND (");
            for (int i = 0; i < colCount; i++) {
                if (i > 0) {
                    viewSql.put(" + ");
                }
                viewSql.put('c').put(i);
            }
            viewSql.put(" > 0 OR b IN @x))");

            try (
                    SqlCompilerImpl compiler = new SqlCompilerImpl(engine);
                    var op = compiler.compile(viewSql, sqlExecutionContext).getOperation()
            ) {
                compiler.execute(op, sqlExecutionContext);
                Assert.assertTrue(
                        "test must collect > MAX_RETAINED_CAPACITY distinct columns into inAllFoldedColumns",
                        compiler.getRewriterInAllFoldedColumnIdsCapacity() > OutputSchema.MAX_RETAINED_CAPACITY
                );
                compiler.clear();
                final int maxCapacity = compiler.getMaxExpressionInAllFoldedColumnsCapacity();
                Assert.assertTrue(
                        "pooled BoundExpression inAllFoldedColumns must trim to <= MAX_RETAINED_CAPACITY, got " + maxCapacity,
                        maxCapacity <= OutputSchema.MAX_RETAINED_CAPACITY
                );
            }
        });
    }

    @Test
    public void testWideInAllConjunctionSharesFoldedColumnsWithoutCopying() throws Exception {
        assertMemoryLeak(() -> {
            final int foldedCols = OutputSchema.MAX_RETAINED_CAPACITY + 100;
            final int conjunctCount = 200;
            final StringSink create = new StringSink();
            create.put("CREATE TABLE in_all_conj_t (k SYMBOL");
            for (int i = 0; i < foldedCols; i++) {
                create.put(", c").put(i).put(" LONG");
            }
            create.put(')');
            execute(create);

            final StringSink viewSql = new StringSink();
            viewSql.put("CREATE VIEW v_in_all_conj AS (DECLARE OVERRIDABLE @x := ALL SELECT c0 FROM in_all_conj_t WHERE (");
            for (int i = 0; i < foldedCols; i++) {
                if (i > 0) {
                    viewSql.put(" + ");
                }
                viewSql.put('c').put(i);
            }
            viewSql.put(" > 0 OR k IN @x)");
            for (int i = 0; i < conjunctCount; i++) {
                viewSql.put(" AND c").put(i).put(" > 0");
            }
            viewSql.put(')');

            try (
                    SqlCompilerImpl compiler = new SqlCompilerImpl(engine);
                    var op = compiler.compile(viewSql, sqlExecutionContext).getOperation()
            ) {
                compiler.execute(op, sqlExecutionContext);
                compiler.clear();
                final int totalCapacity = compiler.getTotalExpressionInAllFoldedColumnsCapacity();
                Assert.assertTrue(
                        "AND chain extending a conjunction must share inAllFoldedColumns instead of copying per conjunct, got totalCapacity=" + totalCapacity,
                        totalCapacity <= 4 * OutputSchema.MAX_RETAINED_CAPACITY
                );
                Assert.assertEquals(0, compiler.getRetainedInAllFoldedColumnSetCount());
            }
        });
    }

    @Test
    public void testWideInAllFoldedRewriterReturnsRoom() throws Exception {
        assertMemoryLeak(() -> {
            final int colCount = OutputSchema.MAX_RETAINED_CAPACITY + 88;
            final StringSink create = new StringSink();
            create.put("CREATE TABLE in_all_wide (");
            for (int i = 0; i < colCount; i++) {
                if (i > 0) {
                    create.put(", ");
                }
                create.put('c').put(i).put(" INT");
            }
            create.put(')');
            execute(create);

            final StringSink viewSql = new StringSink();
            viewSql.put("CREATE VIEW v_in_all_wide AS (DECLARE OVERRIDABLE @a := ALL SELECT c0 FROM (SELECT * FROM in_all_wide WHERE ");
            for (int i = 1; i < colCount; i++) {
                if (i > 1) {
                    viewSql.put(" + ");
                }
                viewSql.put('c').put(i);
            }
            viewSql.put(" > 0) WHERE c0 NOT IN @a)");

            try (
                    SqlCompilerImpl compiler = new SqlCompilerImpl(engine);
                    var op = compiler.compile(viewSql, sqlExecutionContext).getOperation()
            ) {
                final int floor = compiler.getRewriterInAllFoldedColumnIdsCapacity();
                final int authColsFloor = compiler.getViewDefinitionReadsAuthorizedColumnsCapacity();
                final int authSetFloor = compiler.getViewDefinitionReadsAuthorizedColumnSetCapacity();
                compiler.execute(op, sqlExecutionContext);
                final int peak = compiler.getRewriterInAllFoldedColumnIdsCapacity();
                final int authColsPeak = compiler.getViewDefinitionReadsAuthorizedColumnsCapacity();
                final int authSetPeak = compiler.getViewDefinitionReadsAuthorizedColumnSetCapacity();
                Assert.assertTrue("expected peak > MAX_RETAINED_CAPACITY, got " + peak, peak > OutputSchema.MAX_RETAINED_CAPACITY);
                Assert.assertTrue("expected authColsPeak > MAX_RETAINED_CAPACITY, got " + authColsPeak, authColsPeak > OutputSchema.MAX_RETAINED_CAPACITY);
                Assert.assertTrue("expected authSetPeak > MAX_RETAINED_CAPACITY, got " + authSetPeak, authSetPeak > OutputSchema.MAX_RETAINED_CAPACITY);
                for (int i = 0; i < RetainedCapacity.WINDOW_USES - 1; i++) {
                    compileAndClose(compiler, "SELECT 1");
                }
                Assert.assertEquals(peak, compiler.getRewriterInAllFoldedColumnIdsCapacity());
                Assert.assertEquals(authColsPeak, compiler.getViewDefinitionReadsAuthorizedColumnsCapacity());
                Assert.assertEquals(authSetPeak, compiler.getViewDefinitionReadsAuthorizedColumnSetCapacity());
                for (int i = 0; i < RetainedCapacity.USES_TO_FLOOR; i++) {
                    compileAndClose(compiler, "SELECT 1");
                }
                Assert.assertEquals(floor, compiler.getRewriterInAllFoldedColumnIdsCapacity());
                Assert.assertEquals(authColsFloor, compiler.getViewDefinitionReadsAuthorizedColumnsCapacity());
                Assert.assertEquals(authSetFloor, compiler.getViewDefinitionReadsAuthorizedColumnSetCapacity());
            }
        });
    }

    @Test
    public void testWideInAllOrAndAndJoinChainsStayLinearAndReleaseColumnSets() throws Exception {
        assertMemoryLeak(() -> {
            final int maxCols = 160;
            final StringSink create = new StringSink();
            create.put("CREATE TABLE in_all_lin (k SYMBOL");
            for (int i = 0; i < maxCols; i++) {
                create.put(", c").put(i).put(" LONG");
            }
            create.put(')');
            execute(create);
            execute("CREATE TABLE in_all_lin_r (k SYMBOL, r0 LONG, r1 LONG)");

            final int smallN = 80;
            final int largeN = maxCols;
            final int[] orSmall = compileWideInAllChainAndMeasure("v_or_small", smallN, true);
            final int[] orLarge = compileWideInAllChainAndMeasure("v_or_large", largeN, true);
            Assert.assertTrue(
                    "OR chain constants must scale linearly: small=" + orSmall[0] + ", large=" + orLarge[0],
                    orLarge[0] < 3 * orSmall[0]
            );
            Assert.assertTrue(
                    "OR chain functions must scale linearly: small=" + orSmall[1] + ", large=" + orLarge[1],
                    orLarge[1] < 3 * orSmall[1]
            );
            Assert.assertTrue(
                    "OR chain total inAllFoldedColumns capacity must stay O(N), not O(N^2): small=" + orSmall[2] + ", large=" + orLarge[2],
                    orLarge[2] < 3 * orSmall[2] && orLarge[2] <= 8 * largeN
            );

            final int[] andSmall = compileWideInAllChainAndMeasure("v_and_small", smallN, false);
            final int[] andLarge = compileWideInAllChainAndMeasure("v_and_large", largeN, false);
            Assert.assertTrue(
                    "AND/NOT IN ALL chain constants must scale linearly: small=" + andSmall[0] + ", large=" + andLarge[0],
                    andLarge[0] < 3 * andSmall[0]
            );
            Assert.assertTrue(
                    "AND/NOT IN ALL chain functions must scale linearly: small=" + andSmall[1] + ", large=" + andLarge[1],
                    andLarge[1] < 3 * andSmall[1]
            );
            Assert.assertTrue(
                    "AND/NOT IN ALL chain total inAllFoldedColumns capacity must stay O(N), not O(N^2): small=" + andSmall[2] + ", large=" + andLarge[2],
                    andLarge[2] < 3 * andSmall[2] && andLarge[2] <= 8 * largeN
            );

            // JoinOrdering.place with K pure IN ALL constant filters targeting the SAME join step as an M-term
            // residual must scale linearly in both K and M (combining at most one carrier per join step instead of
            // copying the M-term residual K times).
            final int[] joinSmall = compileWideInAllJoinAndMeasure("v_join_small", 40, 40, false);
            final int[] joinLarge = compileWideInAllJoinAndMeasure("v_join_large", 80, 80, false);
            Assert.assertTrue(
                    "JoinOrdering IN ALL placement functions must scale linearly: small=" + joinSmall[1] + ", large=" + joinLarge[1],
                    joinLarge[1] < 3 * joinSmall[1]
            );
            Assert.assertTrue(
                    "JoinOrdering IN ALL placement constants must scale linearly: small=" + joinSmall[0] + ", large=" + joinLarge[0],
                    joinLarge[0] < 3 * joinSmall[0]
            );

            // JoinOrdering.place with K pure NOT IN ALL constant filters targeting the same join step must merge
            // FALSE carriers in place in BoundExpressionRewriter.combineConstantFilter (O(K) instead of O(K^2)).
            final int[] joinFalseSmall = compileWideInAllJoinAndMeasure("v_join_false_small", 40, 10, true);
            final int[] joinFalseLarge = compileWideInAllJoinAndMeasure("v_join_false_large", 80, 10, true);
            Assert.assertTrue(
                    "JoinOrdering NOT IN ALL placement total inAllFoldedColumns capacity must stay O(K): small="
                            + joinFalseSmall[2] + ", large=" + joinFalseLarge[2],
                    joinFalseLarge[2] < 3 * joinFalseSmall[2] && joinFalseLarge[2] <= 16 * 80
            );

            // Right-associative OR and AND/NOT IN ALL chains where the right carrier holds >= 16 folded columns
            // (past IN_ALL_SET_THRESHOLD so IntHashSet is allocated) reuse the larger carrier in place and release
            // every IntHashSet on clear(). Nesting the third case under OR prevents SqlUtil.optimiseBooleanNot from
            // applying De Morgan so AndFunctionFactory's in-place FALSE-carrier branch actually executes.
            final StringSink rightOrTail = new StringSink();
            final StringSink rightAndTail = new StringSink();
            rightOrTail.put("(c1 IN @a)");
            rightAndTail.put("(c1 NOT IN @a)");
            for (int i = 2; i < 20; i++) {
                rightOrTail.put(" OR c").put(i).put(" > 0");
                rightAndTail.put(" AND c").put(i).put(" > 0");
            }
            final String rightOrView = "CREATE VIEW v_right_or AS (DECLARE OVERRIDABLE @a := ALL SELECT c0 FROM in_all_lin WHERE (c0 IN @a) OR (" + rightOrTail + "))";
            final String rightAndView = "CREATE VIEW v_right_and AS (DECLARE OVERRIDABLE @a := ALL SELECT c0 FROM in_all_lin WHERE (c0 NOT IN @a) AND (" + rightAndTail + "))";
            final String rightNotAndView = "CREATE VIEW v_right_not_and AS (DECLARE OVERRIDABLE @a := ALL SELECT c0 FROM in_all_lin WHERE ((c0 NOT IN @a) AND (" + rightAndTail + ")) OR c20 > 0)";
            try (SqlCompilerImpl compiler = new SqlCompilerImpl(engine)) {
                for (String sql : new String[]{rightOrView, rightAndView, rightNotAndView}) {
                    try (var op = compiler.compile(sql, sqlExecutionContext).getOperation()) {
                        compiler.execute(op, sqlExecutionContext);
                    }
                    compiler.clear();
                    Assert.assertEquals(0, compiler.getRetainedInAllFoldedColumnSetCount());
                }
            }
        });
    }

    @Test
    public void testWideNullRejectingFilterReturnsRoom() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE nr_a (x LONG)");
            execute("CREATE TABLE nr_c (z LONG)");
            execute("CREATE TABLE nr_d (k LONG)");
            final int listSize = 2_000;
            final StringSink sql = new StringSink();
            sql.put("SELECT a.x, d.k FROM nr_a a CROSS JOIN nr_c c RIGHT JOIN nr_d d ON a.x = d.k WHERE a.x IN (");
            for (int i = 0; i < listSize; i++) {
                if (i > 0) {
                    sql.put(", ");
                }
                sql.put(i);
            }
            sql.put(')');
            try (SqlCompilerImpl compiler = new SqlCompilerImpl(engine)) {
                final int floor = compiler.getNullRowEvaluatorCapacity();
                compileAndClose(compiler, sql);
                final int peak = compiler.getNullRowEvaluatorCapacity();
                Assert.assertTrue(peak > listSize);
                for (int i = 0; i < RetainedCapacity.WINDOW_USES; i++) {
                    compileAndClose(compiler, "SELECT 1");
                }
                Assert.assertEquals(peak, compiler.getNullRowEvaluatorCapacity());
                for (int i = 0; i < RetainedCapacity.USES_TO_FLOOR; i++) {
                    compileAndClose(compiler, "SELECT 1");
                }
                Assert.assertEquals(floor, compiler.getNullRowEvaluatorCapacity());
            }
        });
    }

    @Test
    public void testWideSelectReturnsExpressions() throws Exception {
        assertMemoryLeak(() -> {
            final int ceiling = configuration.getSqlExpressionPoolCapacity();
            final StringSink sql = new StringSink();
            sql.put("SELECT ");
            for (int i = 0, n = ceiling + 1_000; i < n; i++) {
                if (i > 0) {
                    sql.put(", ");
                }
                sql.put("x + ").put(i).put(" c").put(i);
            }
            sql.put(" FROM long_sequence(1)");
            try (SqlCompilerImpl compiler = new SqlCompilerImpl(engine)) {
                compileAndClose(compiler, sql);
                Assert.assertTrue(compiler.getSqlNodePoolCapacity() > ceiling);
                Assert.assertTrue(compiler.getPlanColumnPoolCapacity() > ceiling);
                Assert.assertTrue(compiler.getPlanFunctionPoolCapacity() > ceiling);
                compiler.clear();
                Assert.assertTrue(compiler.getSqlNodePoolCapacity() > ceiling);
                Assert.assertTrue(compiler.getPlanColumnPoolCapacity() > ceiling);
                Assert.assertTrue(compiler.getPlanFunctionPoolCapacity() > ceiling);
                clearPastRetention(compiler);
                Assert.assertEquals(ceiling, compiler.getSqlNodePoolCapacity());
                Assert.assertEquals(ceiling, compiler.getPlanColumnPoolCapacity());
                Assert.assertEquals(ceiling, compiler.getPlanFunctionPoolCapacity());

                assertQuery("SELECT x + 1 c0, x + 2 c1 FROM long_sequence(2)")
                        .withCompiler(compiler)
                        .noLeakCheck()
                        .expectSize()
                        .returns("""
                                c0\tc1
                                2\t3
                                3\t4
                                """);
                Assert.assertEquals(ceiling, compiler.getSqlNodePoolCapacity());
            }
        });
    }

    @Test
    public void testWideSelectReturnsBindScopeRoom() throws Exception {
        assertMemoryLeak(() -> {
            try (SqlCompilerImpl compiler = new SqlCompilerImpl(engine)) {
                final int floor = compiler.getBindScopeCapacity();
                compileAndClose(compiler, wideSelect(2_000, true));
                final int peak = compiler.getBindScopeCapacity();
                Assert.assertTrue(peak > OutputSchema.MAX_RETAINED_CAPACITY);
                compiler.clear();
                Assert.assertEquals(peak, compiler.getBindScopeCapacity());
                clearPastRetention(compiler);
                Assert.assertEquals(floor, compiler.getBindScopeCapacity());

                assertQuery("SELECT x + 1 c0, x + 2 c1 FROM long_sequence(2)")
                        .withCompiler(compiler)
                        .noLeakCheck()
                        .expectSize()
                        .returns("""
                                c0\tc1
                                2\t3
                                3\t4
                                """);
            }
        });
    }

    @Test
    public void testWideSelectReturnsTemporaryCollections() throws Exception {
        assertMemoryLeak(() -> {
            try (SqlCompilerImpl compiler = new SqlCompilerImpl(engine)) {
                final int floor = compiler.getTemporaryCollectionCapacity();
                compileAndClose(compiler, wideSelect(2_000, true));
                final int peak = compiler.getTemporaryCollectionCapacity();
                Assert.assertTrue(peak > OutputSchema.MAX_RETAINED_CAPACITY);
                compiler.clear();
                Assert.assertEquals(peak, compiler.getTemporaryCollectionCapacity());
                clearPastRetention(compiler);
                Assert.assertEquals(floor, compiler.getTemporaryCollectionCapacity());

                assertQuery("SELECT x + 1 c0, x + 2 c1 FROM long_sequence(2)")
                        .withCompiler(compiler)
                        .noLeakCheck()
                        .expectSize()
                        .returns("""
                                c0\tc1
                                2\t3
                                3\t4
                                """);
            }
        });
    }

    @Test
    public void testWideWithReturnsWithClauseCopies() throws Exception {
        assertMemoryLeak(() -> {
            final int ceiling = configuration.getWithClauseModelPoolCapacity();
            final StringSink sql = new StringSink();
            sql.put("WITH c0 AS (SELECT 0 x FROM long_sequence(1))");
            for (int i = 1, n = ceiling + 8; i < n; i++) {
                sql.put(", c").put(i).put(" AS (SELECT ").put(i).put(" x FROM long_sequence(1))");
            }
            sql.put(" SELECT x FROM c").put(ceiling + 7);
            try (SqlCompilerImpl compiler = new SqlCompilerImpl(engine)) {
                compileAndClose(compiler, sql);
                Assert.assertTrue(compiler.getWithClausesCopyPoolCapacity() > ceiling);
                compiler.clear();
                Assert.assertTrue(compiler.getWithClausesCopyPoolCapacity() > ceiling);
                clearPastRetention(compiler);
                Assert.assertEquals(ceiling, compiler.getWithClausesCopyPoolCapacity());

                assertQuery("WITH a AS (SELECT 1 x FROM long_sequence(1)), b AS (SELECT x + 1 x FROM a) SELECT x FROM b")
                        .withCompiler(compiler)
                        .noLeakCheck()
                        .expectSize()
                        .returns("""
                                x
                                2
                                """);
                Assert.assertEquals(ceiling, compiler.getWithClausesCopyPoolCapacity());
            }
        });
    }

    @Test
    public void testWindowCallsReturnBindScopeRoom() throws Exception {
        assertMemoryLeak(() -> {
            final int count = OutputSchema.MAX_RETAINED_CAPACITY + 100;
            final StringSink sql = new StringSink();
            sql.put("SELECT ");
            for (int i = 0; i < count; i++) {
                sql.put("x + ").put(i).put(" a").put(i).put(", ");
            }
            sql.put("sum(a0) OVER () w FROM long_sequence(1)");
            assertReturnsBindScopeRoom(sql);

            sql.clear();
            sql.put("SELECT ");
            for (int i = 0; i < count; i++) {
                sql.put(i > 0 ? " + " : "").put("sum(x + ").put(i).put(") OVER ()");
            }
            sql.put(" w FROM long_sequence(1)");
            assertReturnsBindScopeRoom(sql);
        });
    }

    @Test
    public void testWindowExpressionsRetainColumnCapacity() throws Exception {
        assertMemoryLeak(() -> {
            setProperty(PropertyKey.CAIRO_SQL_WINDOW_COLUMN_POOL_CAPACITY, "2");
            setProperty(PropertyKey.CAIRO_COLUMN_POOL_CAPACITY, "8");
            try (SqlCompilerImpl compiler = new SqlCompilerImpl(engine)) {
                Assert.assertEquals(2, compiler.getWindowExpressionPoolCapacity());
                compileAndClose(compiler, windowSelect(6));
                Assert.assertTrue(compiler.getWindowExpressionPoolCapacity() >= 6);
                compiler.clear();
                Assert.assertEquals(8, compiler.getWindowExpressionPoolCapacity());

                compileAndClose(compiler, windowSelect(9));
                Assert.assertTrue(compiler.getWindowExpressionPoolCapacity() >= 9);
                compiler.clear();
                final int retained = compiler.getWindowExpressionPoolCapacity();
                Assert.assertTrue(retained >= 9);

                compileAndClose(compiler, windowSelect(6));
                compiler.clear();
                Assert.assertEquals(retained, compiler.getWindowExpressionPoolCapacity());
                clearPastRetention(compiler);
                Assert.assertEquals(8, compiler.getWindowExpressionPoolCapacity());

                assertQuery("SELECT x, row_number() OVER (ORDER BY x DESC) n FROM long_sequence(3) ORDER BY x")
                        .withCompiler(compiler)
                        .noLeakCheck()
                        .expectSize()
                        .returns("""
                                x\tn
                                1\t3
                                2\t2
                                3\t1
                                """);
            }
        });
    }

    @Test
    public void testWideTableRetainsAndDecaysCompilerBuffers() throws Exception {
        assertMemoryLeak(() -> {
            final int floor = OutputSchema.MAX_RETAINED_CAPACITY;
            final int colCount = floor + 88;
            final StringSink create = new StringSink();
            create.put("CREATE TABLE wide (");
            final StringSink insert = new StringSink();
            insert.put("INSERT INTO wide VALUES (");
            final StringSink aliasSelect = new StringSink();
            aliasSelect.put("SELECT ");
            for (int i = 0; i < colCount; i++) {
                if (i > 0) {
                    create.put(", ");
                    insert.put(", ");
                    aliasSelect.put(", ");
                }
                create.put('c').put(i).put(" INT");
                insert.put(i);
                aliasSelect.put('c').put(i);
            }
            create.put(')');
            insert.put(')');
            aliasSelect.put(", c0 + 1 a, a + 1 b FROM wide");
            execute(create);
            execute(insert);

            // Narrow alias projection keeps its slot-metadata cache across statements without clearing on clear().
            try (SqlCompilerImpl compiler = new SqlCompilerImpl(engine)) {
                compileAndClose(compiler, "SELECT x + 1 a, a * 2 b FROM long_sequence(1)");
                final int cachedSlots = compiler.getGenerationFrameSlotColumnCount();
                Assert.assertEquals(2, cachedSlots);
                compiler.clear();
                Assert.assertEquals(cachedSlots, compiler.getGenerationFrameSlotColumnCount());
                compileAndClose(compiler, "SELECT x + 1 a, a * 2 b FROM long_sequence(1)");
                Assert.assertEquals(cachedSlots, compiler.getGenerationFrameSlotColumnCount());
            }

            // Wide statement survives a full window of narrow statements at worst-case window phase,
            // including a multi-expression INSERT that resets expression stages repeatedly,
            // and decays every buffer back to floor after USES_TO_FLOOR narrow statements.
            try (SqlCompilerImpl compiler = new SqlCompilerImpl(engine)) {
                // Advance so ending aliasSelect lands on the 32nd use of the window and rolls straight
                // into previousWindowPeak (worst-case retention phase).
                for (int i = 0; i < RetainedCapacity.WINDOW_USES - 2; i++) {
                    compileAndClose(compiler, "SELECT 1");
                }

                compileAndClose(compiler, aliasSelect);
                final int retainedPlanTableCols = compiler.getPlanTableColumnCapacity();
                final int retainedRefCols = compiler.getReferencedColumnsCapacity();
                final int retainedSchema = compiler.getGenerationFrameSchemaCapacity();
                final int retainedColRefCounts = compiler.getGenerationFrameColumnRefCountCapacity();
                final int retainedProjRefCounts = compiler.getGenerationFrameProjectionRefCountCapacity();
                final int retainedSlotCap = compiler.getGenerationFrameSlotColumnCapacity();
                final int retainedSlotCount = compiler.getGenerationFrameSlotColumnCount();

                Assert.assertEquals(colCount, retainedPlanTableCols);
                Assert.assertTrue(retainedRefCols > floor);
                Assert.assertTrue(retainedSchema > floor);
                Assert.assertTrue(retainedColRefCounts > floor);
                Assert.assertTrue(retainedProjRefCounts > floor);
                Assert.assertTrue(retainedSlotCap > floor);
                Assert.assertEquals(colCount + 2, retainedSlotCount);

                // Every narrow statement (and a wide-tuple INSERT) must consume exactly one use,
                // so WINDOW_USES narrow statements in between keep every retained buffer intact.
                for (int i = 0; i < RetainedCapacity.WINDOW_USES - 1; i++) {
                    compileAndClose(compiler, "SELECT 1");
                }
                // One multi-expression INSERT counts as one statement, not one per value expression.
                compiler.compile(insert, sqlExecutionContext);

                Assert.assertEquals(retainedPlanTableCols, compiler.getPlanTableColumnCapacity());
                Assert.assertEquals(retainedRefCols, compiler.getReferencedColumnsCapacity());
                Assert.assertEquals(retainedSchema, compiler.getGenerationFrameSchemaCapacity());
                Assert.assertEquals(retainedColRefCounts, compiler.getGenerationFrameColumnRefCountCapacity());
                Assert.assertEquals(retainedProjRefCounts, compiler.getGenerationFrameProjectionRefCountCapacity());
                Assert.assertEquals(retainedSlotCap, compiler.getGenerationFrameSlotColumnCapacity());
                Assert.assertEquals(retainedSlotCount, compiler.getGenerationFrameSlotColumnCount());

                // Returning wide compile reuses every retained buffer without growing or reallocating.
                compileAndClose(compiler, aliasSelect);
                Assert.assertEquals(retainedPlanTableCols, compiler.getPlanTableColumnCapacity());
                Assert.assertEquals(retainedRefCols, compiler.getReferencedColumnsCapacity());
                Assert.assertEquals(retainedSchema, compiler.getGenerationFrameSchemaCapacity());
                Assert.assertEquals(retainedColRefCounts, compiler.getGenerationFrameColumnRefCountCapacity());
                Assert.assertEquals(retainedProjRefCounts, compiler.getGenerationFrameProjectionRefCountCapacity());
                Assert.assertEquals(retainedSlotCap, compiler.getGenerationFrameSlotColumnCapacity());
                Assert.assertEquals(retainedSlotCount, compiler.getGenerationFrameSlotColumnCount());

                // A failed acquire on a locked table resets its PlanTable slot without leaking or
                // prematurely burning retention windows.
                final TableToken wideToken = engine.verifyTableName("wide");
                Assert.assertTrue(engine.lockReaders(wideToken));
                try {
                    compiler.compile("SELECT c0 FROM wide", sqlExecutionContext);
                    Assert.fail("compile must fail while readers are locked");
                } catch (SqlException e) {
                    TestUtils.assertContains(e.getFlyweightMessage(), "table is locked: wide");
                } finally {
                    engine.unlockReaders(wideToken);
                }
                Assert.assertEquals(retainedPlanTableCols, compiler.getPlanTableColumnCapacity());

                // A wide RIGHT JOIN predicate grows FunctionInstantiator's null-probe caches past floor
                // and trims them cleanly when the compiler clears.
                final StringSink wideNullProbe = new StringSink();
                wideNullProbe.put("SELECT a.c0 FROM wide a RIGHT JOIN wide b ON a.c0 = b.c0 WHERE ");
                for (int i = 0; i < floor + 8; i++) {
                    if (i > 0) {
                        wideNullProbe.put(" + ");
                    }
                    wideNullProbe.put("a.c").put(i);
                }
                wideNullProbe.put(" > 0");
                compileAndClose(compiler, wideNullProbe);
                compiler.clear();

                // After USES_TO_FLOOR narrow statements without the wide query, every buffer decays to floor.
                for (int i = 0; i < RetainedCapacity.USES_TO_FLOOR; i++) {
                    compileAndClose(compiler, "SELECT 1");
                }
                Assert.assertEquals(0, compiler.getPlanTableColumnCapacity());
                Assert.assertTrue(compiler.getReferencedColumnsCapacity() <= floor);
                Assert.assertTrue(compiler.getGenerationFrameSchemaCapacity() <= floor);
                Assert.assertTrue(compiler.getGenerationFrameColumnRefCountCapacity() <= floor);
                Assert.assertTrue(compiler.getGenerationFrameProjectionRefCountCapacity() <= floor);
                Assert.assertTrue(compiler.getGenerationFrameSlotColumnCapacity() <= floor);
                Assert.assertEquals(0, compiler.getGenerationFrameSlotColumnCount());

                // PlanTables retains >8 table slots across a window of narrow statements and decays to 8.
                final int tableCount = 10;
                final StringSink tenTableJoin = new StringSink();
                tenTableJoin.put("SELECT t0.k FROM t0");
                for (int i = 0; i < tableCount; i++) {
                    execute("CREATE TABLE t" + i + " (k INT)");
                    if (i > 0) {
                        tenTableJoin.put(" JOIN t").put(i).put(" ON t0.k = t").put(i).put(".k");
                    }
                }
                compileAndClose(compiler, tenTableJoin);
                Assert.assertEquals(tableCount, compiler.getPlanTableCapacity());
                for (int i = 0; i < RetainedCapacity.WINDOW_USES - 1; i++) {
                    compileAndClose(compiler, "SELECT 1");
                }
                Assert.assertEquals(tableCount, compiler.getPlanTableCapacity());
                for (int i = 0; i < RetainedCapacity.USES_TO_FLOOR; i++) {
                    compileAndClose(compiler, "SELECT 1");
                }
                Assert.assertEquals(8, compiler.getPlanTableCapacity());

                // validateExpiryPolicy binds a keep-filter using reset-only expression cleanup.
                execute("CREATE TABLE exp (ts TIMESTAMP, k INT) TIMESTAMP(ts) PARTITION BY DAY");
                try (var meta = engine.getTableMetadata(engine.verifyTableName("exp"))) {
                    Assert.assertTrue(compiler.validateExpiryPolicy(
                            sqlExecutionContext, "exp", meta, "ts < dateadd('d', -1, now())", 0
                    ).isMonotonic());
                }

                // Many computed projections grow projectionReferencePlans past floor and decay back.
                final StringSink cteProjections = new StringSink();
                cteProjections.put("WITH c0 AS (SELECT x + 1 l FROM long_sequence(1))");
                for (int i = 1; i <= 8; i++) {
                    cteProjections.put(", c").put(i)
                            .put(" AS (SELECT l + 1 l FROM c").put(i - 1)
                            .put(" UNION ALL SELECT l + 1 l FROM c").put(i - 1).put(')');
                }
                cteProjections.put(" SELECT sum(l) FROM c8");
                compileAndClose(compiler, cteProjections);
                Assert.assertTrue(compiler.getGenerationFrameProjectionPlanCapacity() > floor);
                compiler.clear();
                Assert.assertTrue(compiler.getGenerationFrameProjectionPlanCapacity() > floor);
                clearPastRetention(compiler);
                Assert.assertTrue(compiler.getGenerationFrameProjectionPlanCapacity() <= floor);

                compiler.releaseRetainedCapacity();
                assertQuery("SELECT c0, c" + (colCount - 1) + " FROM wide")
                        .withCompiler(compiler)
                        .noLeakCheck()
                        .expectSize()
                        .returns("c0\tc" + (colCount - 1) + "\n0\t" + (colCount - 1) + "\n");
            }
        });
    }

    private static StringSink andChain(int terms) {
        final StringSink sink = new StringSink();
        for (int i = 0; i < terms; i++) {
            sink.put(i > 0 ? " AND x <> " : "x <> ").put(i);
        }
        return sink;
    }

    private static void assertKeepsCapacity(
            SqlCompilerImpl compiler,
            boolean isPooled,
            CharSequence wideSql,
            ToIntFunction<SqlCompilerImpl> capacity,
            int floor
    ) throws SqlException {
        if (isPooled) {
            try (SqlCompiler borrowed = borrow(compiler)) {
                borrowed.releaseRetainedCapacity();
            }
        } else {
            compiler.releaseRetainedCapacity();
        }
        Assert.assertTrue(capacity.applyAsInt(compiler) <= floor);
        compileAndClose(compiler, isPooled, wideSql, 1);
        compileAndClose(compiler, isPooled, "SELECT 1", 1);
        final String retained = capacities(compiler) + ", " + compiler.getBindPoolCapacities();
        final int retainedCapacity = capacity.applyAsInt(compiler);
        Assert.assertTrue(retainedCapacity > floor);
        compileAndClose(compiler, isPooled, "SELECT 1", RetainedCapacity.WINDOW_USES - 1);
        Assert.assertEquals(retained, capacities(compiler) + ", " + compiler.getBindPoolCapacities());
        Assert.assertEquals(retainedCapacity, capacity.applyAsInt(compiler));
        compileAndClose(compiler, isPooled, "SELECT 1", RetainedCapacity.USES_TO_FLOOR);
        Assert.assertTrue(capacity.applyAsInt(compiler) <= floor);
    }

    private static void assertRecurringStatementCreatesNoPooledObjects(
            CharSequence sql,
            ToIntFunction<SqlCompilerImpl> grownCapacity
    ) throws SqlException {
        final int floor;
        try (SqlCompilerImpl compiler = new SqlCompilerImpl(engine)) {
            floor = grownCapacity.applyAsInt(compiler);
        }
        assertRecurringStatementCreatesNoPooledObjects(sql, grownCapacity, floor);
    }

    private static void assertRecurringStatementCreatesNoPooledObjects(
            CharSequence sql,
            ToIntFunction<SqlCompilerImpl> grownCapacity,
            int ceiling
    ) throws SqlException {
        try (SqlCompilerImpl compiler = new SqlCompilerImpl(engine)) {
            compileAndClose(compiler, sql);
            compiler.clear();
            Assert.assertTrue(grownCapacity.applyAsInt(compiler) > ceiling);
            final String retained = capacities(compiler);
            // three uses a compile, an odd count, so a trim lands on each of them as the windows go by
            for (int i = 0, n = 2 * RetainedCapacity.USES_TO_FLOOR; i < n; i++) {
                compileAndClose(compiler, sql);
                Assert.assertEquals("compiled " + i, retained, capacities(compiler));
                compiler.clear();
                Assert.assertEquals("cleared " + i, retained, capacities(compiler));
                compiler.clear();
                Assert.assertEquals("cleared again " + i, retained, capacities(compiler));
            }
            Assert.assertTrue(grownCapacity.applyAsInt(compiler) > ceiling);
        }
    }

    private static void assertReturnsBindScopeRoom(CharSequence sql) throws SqlException {
        try (SqlCompilerImpl compiler = new SqlCompilerImpl(engine)) {
            final int floor = compiler.getBindScopeCapacity();
            compileAndClose(compiler, sql);
            Assert.assertTrue(compiler.getBindScopeCapacity() > OutputSchema.MAX_RETAINED_CAPACITY);
            clearPastRetention(compiler);
            Assert.assertEquals(floor, compiler.getBindScopeCapacity());
        }
    }

    private static SqlCompiler borrow(SqlCompilerImpl delegate) {
        for (int i = 0; i < 64; i++) {
            final SqlCompiler compiler = engine.getSqlCompiler();
            if (((SqlCompilerPool.C) compiler).getDelegate() == delegate) {
                return compiler;
            }
            compiler.close();
        }
        throw new AssertionError("the pool did not lend the compiler again");
    }

    // the pools grow only by creating objects, so an unchanged capacity means the compile created none
    private static String capacities(SqlCompilerImpl compiler) {
        return "bindScopes=" + compiler.getBindScopeCount()
                + ", bindScopeRoom=" + compiler.getBindScopeCapacity()
                + ", characters=" + compiler.getCharacterStoreCapacity()
                + ", characterSequences=" + compiler.getCharacterStorePoolCapacity()
                + ", expressionDepthLimitRoom=" + compiler.getExpressionDepthLimitCapacity()
                + ", functionBinderFrames=" + compiler.getFunctionBinderFrameCount()
                + ", generationFrames=" + compiler.getGenerationFrameCount()
                + ", joinEqualities=" + compiler.getJoinEqualityCapacity()
                + ", nullRowEvaluatorRoom=" + compiler.getNullRowEvaluatorCapacity()
                + ", planColumns=" + compiler.getPlanColumnPoolCapacity()
                + ", planFunctions=" + compiler.getPlanFunctionPoolCapacity()
                + ", planTables=" + compiler.getPlanTableCapacity()
                + ", queryModels=" + compiler.getQueryModelPoolCapacity()
                + ", referencedColumnsRoom=" + compiler.getReferencedColumnsCapacity()
                + ", selectOverrides=" + compiler.getSelectOverridePoolSize()
                + ", selectOverrideRoom=" + compiler.getSelectOverrideCapacity()
                + ", sqlNodes=" + compiler.getSqlNodePoolCapacity()
                + ", subqueries=" + compiler.getSubqueryPoolCapacity()
                + ", temporaryCollectionRoom=" + compiler.getTemporaryCollectionCapacity()
                + ", temporaryListRoom=" + compiler.getTemporaryListCapacity()
                + ", viewLexers=" + compiler.getViewLexerCapacity()
                + ", viewLexerSequences=" + compiler.getViewLexerMaxPoolCapacity()
                + ", windowDepthLimitRoom=" + compiler.getWindowDepthLimitCapacity()
                + ", windowExpressions=" + compiler.getWindowExpressionPoolCapacity()
                + ", withClauseCopies=" + compiler.getWithClausesCopyPoolCapacity();
    }

    private static void clearPastRetention(SqlCompilerImpl compiler) {
        for (int i = 0, n = 2 * RetainedCapacity.WINDOW_USES; i < n; i++) {
            compiler.clear();
        }
    }

    private static void compileAndClose(SqlCompiler compiler, CharSequence sql) throws SqlException {
        try (RecordCursorFactory factory = compiler.compile(sql, sqlExecutionContext).getRecordCursorFactory()) {
            Assert.assertNotNull(factory);
        }
    }

    private static void compileAndClose(SqlCompilerImpl compiler, boolean isPooled, CharSequence sql, int count) throws SqlException {
        for (int i = 0; i < count; i++) {
            if (isPooled) {
                try (SqlCompiler borrowed = borrow(compiler)) {
                    compileAndClose(borrowed, sql);
                }
            } else {
                compileAndClose(compiler, sql);
            }
        }
    }

    private static void compileSelectOne(SqlCompilerImpl compiler, int count) throws SqlException {
        for (int i = 0; i < count; i++) {
            compileAndClose(compiler, "SELECT 1");
        }
        compiler.clear();
    }

    private static int[] compileWideInAllChainAndMeasure(String viewName, int terms, boolean isOr) throws SqlException {
        final StringSink viewSql = new StringSink();
        viewSql.put("CREATE VIEW ").put(viewName).put(" AS (DECLARE OVERRIDABLE @a := ALL SELECT c0 FROM in_all_lin WHERE ");
        viewSql.put(isOr ? "c0 IN @a" : "c0 NOT IN @a");
        for (int i = 1; i < terms; i++) {
            viewSql.put(isOr ? " OR c" : " AND c").put(i).put(" > 0");
        }
        viewSql.put(')');
        try (SqlCompilerImpl compiler = new SqlCompilerImpl(engine)) {
            try (var op = compiler.compile(viewSql, sqlExecutionContext).getOperation()) {
                compiler.execute(op, sqlExecutionContext);
            }
            final int constCap = compiler.getPlanConstantPoolCapacity();
            final int funcCap = compiler.getPlanFunctionPoolCapacity();
            final int totalInAllCap = compiler.getTotalExpressionInAllFoldedColumnsCapacity();
            compiler.clear();
            Assert.assertEquals(
                    "clear() must release all pooled BoundExpression.inAllFoldedColumnSet instances",
                    0,
                    compiler.getRetainedInAllFoldedColumnSetCount()
            );
            return new int[]{constCap, funcCap, totalInAllCap};
        }
    }

    private static int[] compileWideInAllJoinAndMeasure(String viewName, int inAllFilterCount, int residualTermCount, boolean isNotIn) throws SqlException {
        final StringSink viewSql = new StringSink();
        viewSql.put("CREATE VIEW ").put(viewName).put(" AS (DECLARE OVERRIDABLE @a := ALL SELECT l.k FROM in_all_lin l JOIN in_all_lin_r r ON l.k = r.k WHERE (");
        for (int i = 0; i < residualTermCount; i++) {
            if (i > 0) {
                viewSql.put(" + ");
            }
            viewSql.put("l.c").put(i);
        }
        viewSql.put(" > 0 OR r.r0 > 0)");
        for (int i = 0; i < inAllFilterCount; i++) {
            viewSql.put(" AND (l.c").put(i).put(" + r.r0)").put(isNotIn ? " NOT IN @a" : " IN @a");
        }
        viewSql.put(')');
        try (SqlCompilerImpl compiler = new SqlCompilerImpl(engine)) {
            try (var op = compiler.compile(viewSql, sqlExecutionContext).getOperation()) {
                compiler.execute(op, sqlExecutionContext);
            }
            final int constCap = compiler.getPlanConstantPoolCapacity();
            final int funcCap = compiler.getPlanFunctionPoolCapacity();
            final int totalInAllCap = compiler.getTotalExpressionInAllFoldedColumnsCapacity();
            compiler.clear();
            Assert.assertEquals(
                    "clear() must release all pooled BoundExpression.inAllFoldedColumnSet instances",
                    0,
                    compiler.getRetainedInAllFoldedColumnSetCount()
            );
            return new int[]{constCap, funcCap, totalInAllCap};
        }
    }

    private static StringSink cteChain(int levels) {
        final StringSink sql = new StringSink();
        sql.put("WITH c0 AS (SELECT x l FROM long_sequence(3))");
        for (int i = 1; i <= levels; i++) {
            sql.put(", c").put(i).put(" AS (SELECT * FROM c").put(i - 1).put(" UNION ALL SELECT * FROM c").put(i - 1).put(')');
        }
        sql.put(" SELECT count() FROM c").put(levels);
        return sql;
    }

    /**
     * Joins {@code chainCount} chains of {@code terms} ORs with right-nested ANDs, so that every OR chain waits on the
     * stack of the tree builder until the ANDs join them.
     */
    private static StringSink nestedChains(int chainCount, int terms) {
        final StringSink sink = new StringSink();
        for (int i = 0; i < chainCount; i++) {
            sink.put(i > 0 ? " AND ((" : "(");
            for (int j = 0; j < terms; j++) {
                if (j > 0) {
                    sink.put(" OR ");
                }
                sink.put("x = ").put(i * terms + j);
            }
            sink.put(')');
        }
        sink.repeat(")", chainCount - 1);
        return sink;
    }

    private static StringSink nonEquiFullAndInnerChain(int inputCount) {
        final StringSink sink = new StringSink();
        sink.put("SELECT * FROM c t0");
        for (int i = 1; i < inputCount; i++) {
            if (i % 2 == 1) {
                sink.put(" FULL JOIN c t").put(i).put(" ON t").put(i).put(".k > t").put(i - 1).put(".k");
            } else {
                sink.put(" JOIN c t").put(i).put(" ON t").put(i).put(".k = t").put(i - 1).put(".k AND t").put(i - 2).put(".j > 0");
            }
        }
        return sink;
    }

    private static int poolCapacity(SqlCompilerImpl compiler, String pool) {
        final String capacities = compiler.getBindPoolCapacities();
        final int start = capacities.indexOf(pool + '=') + pool.length() + 1;
        final int end = capacities.indexOf(',', start);
        return Integer.parseInt(capacities, start, end < 0 ? capacities.length() : end, 10);
    }

    private static StringSink wideSelect(int columnCount, boolean isAliased) {
        final StringSink sql = new StringSink();
        sql.put("SELECT ");
        for (int i = 0; i < columnCount; i++) {
            if (i > 0) {
                sql.put(", ");
            }
            sql.put("x + ").put(i);
            if (isAliased) {
                sql.put(" c").put(i);
            }
        }
        sql.put(" FROM long_sequence(1)");
        return sql;
    }

    private static StringSink windowSelect(int windowCount) {
        final StringSink sql = new StringSink();
        sql.put("SELECT ").repeat("sum(x) OVER (), ", windowCount - 1).put("sum(x) OVER () FROM long_sequence(1)");
        return sql;
    }
}
