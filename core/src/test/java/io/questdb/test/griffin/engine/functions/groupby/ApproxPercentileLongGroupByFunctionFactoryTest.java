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

package io.questdb.test.griffin.engine.functions.groupby;

import io.questdb.cairo.CairoException;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.griffin.SqlException;
import io.questdb.test.AbstractCairoTest;
import io.questdb.test.tools.TestUtils;
import org.junit.Assert;
import org.junit.Test;

public class ApproxPercentileLongGroupByFunctionFactoryTest extends AbstractCairoTest {

    @Test
    public void testApprox0thPercentileLongValues() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table test as (select x from long_sequence(100))");
            assertQuery("select approx_percentile(x, 0) from test")
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .returns("approx_percentile\n1.0\n");
        });
    }

    @Test
    public void testApprox100thPercentileLongValues() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table test as (select x from long_sequence(100))");
            assertQuery("select approx_percentile(x, 1.0) from test")
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .returns("approx_percentile\n103.0\n");
        });
    }

    @Test
    public void testApprox50thPercentileIntValues() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table test as (select cast(x as int) x from long_sequence(100))");
            assertQuery("select approx_percentile(x, 0.5) from test")
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .returns("approx_percentile\n51.0\n");
        });
    }

    @Test
    public void testApprox50thPercentileLongValues() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table test as (select x from long_sequence(100))");
            assertQuery("select approx_percentile(x, 0.5) from test")
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .returns("approx_percentile\n51.0\n");
        });
    }

    @Test
    public void testApprox50thPercentileLongValuesWith5() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table test as (select x from long_sequence(100))");
            assertQuery("select approx_percentile(x, 0.5) from test")
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .returns("approx_percentile\n51.0\n");
        });
    }

    // test increasing level of precision
    @Test
    public void testApprox50thPercentileWithPrecision1() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table test as (select x from long_sequence(1000))");
            assertQuery("select approx_percentile(x, 0.5, 1) from test")
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .returns("approx_percentile\n511.0\n");
        });
    }

    @Test
    public void testApprox50thPercentileWithPrecision2() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table test as (select x from long_sequence(1000))");
            assertQuery("select approx_percentile(x, 0.5, 2) from test")
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .returns("approx_percentile\n501.0\n");
        });
    }

    @Test
    public void testApprox50thPercentileWithPrecision3() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table test as (select x from long_sequence(1000))");
            assertQuery("select approx_percentile(x, 0.5, 3) from test")
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .returns("approx_percentile\n500.0\n");
        });
    }

    @Test
    public void testApprox50thPercentileWithPrecision4() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table test as (select x from long_sequence(1000))");
            assertQuery("select approx_percentile(x, 0.5, 4) from test")
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .returns("approx_percentile\n500.0\n");
        });
    }

    @Test
    public void testApprox50thPercentileWithPrecision5() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table test as (select x from long_sequence(1000))");
            assertQuery("select approx_percentile(x, 0.5, 5) from test")
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .returns("approx_percentile\n500.0\n");
        });
    }

    @Test
    public void testApproxPercentileAllNulls() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table test (x long)");
            execute("insert into test values (null), (null), (null)");
            assertQuery("select approx_percentile(x, 0.5) from test")
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .returns("""
                            approx_percentile
                            null
                            """);
        });
    }

    @Test
    public void testApproxPercentileAllSameValues() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table test as (select 5 x from long_sequence(100))");
            assertQuery("select approx_percentile(x, 0.5) from test")
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .returns("approx_percentile\n5.0\n");
        });
    }

    @Test
    public void testApproxPercentileEmptyTable() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table test (x long)");
            assertQuery("select approx_percentile(x, 0.5) from test")
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .returns("""
                            approx_percentile
                            null
                            """);
        });
    }

    @Test
    public void testApproxPercentilePackedAllNulls() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table test (x long)");
            execute("insert into test values (null), (null), (null)");
            assertQuery("select approx_percentile(x, 0.5, 5) from test")
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .returns("""
                            approx_percentile
                            null
                            """);
        });
    }

    @Test
    public void testApproxPercentilePackedEmptyTable() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table test (x long)");
            assertQuery("select approx_percentile(x, 0.5, 5) from test")
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .returns("""
                            approx_percentile
                            null
                            """);
        });
    }

    @Test
    public void testApproxPercentilePackedWithPercentileBindVariable() throws Exception {
        bindVariableService.setDouble(0, 0.5);
        assertMemoryLeak(() -> {
            execute("create table test as (select 5 x from long_sequence(100))");
            assertQuery("select approx_percentile(x, $1, 5) from test")
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .returns("approx_percentile\n5.0\n");
        });
    }

    @Test
    public void testApproxPercentileSampleByFillPrevAlignToFirstObservation() throws Exception {
        // The keyed fill cursor seeds every key with setNull() before the first bucket. 'c' has no
        // rows until 02:45, so it must read as null rather than as the histogram of the first key.
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t (k SYMBOL, v LONG, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("""
                    INSERT INTO t VALUES
                    ('a', 1, '2024-01-01T00:00:00.000000Z'),
                    ('b', 1, '2024-01-01T00:40:00.000000Z'),
                    ('a', 1, '2024-01-01T02:00:00.000000Z'),
                    ('c', 1, '2024-01-01T02:45:00.000000Z')
                    """);
            // p and m use the default precision, p4 and m4 the packed histogram
            assertQuery("""
                    SELECT ts, k, approx_percentile(v, 0.5) p, approx_percentile(v, 0.5, 4) p4, approx_median(v) m, approx_median(v, 4) m4
                    FROM t
                    SAMPLE BY 1h FILL(PREV) ALIGN TO FIRST OBSERVATION
                    """)
                    .noLeakCheck()
                    .noRandomAccess()
                    .timestamp("ts")
                    .returns("""
                            ts\tk\tp\tp4\tm\tm4
                            2024-01-01T00:00:00.000000Z\ta\t1.0\t1.0\t1.0\t1.0
                            2024-01-01T00:00:00.000000Z\tb\t1.0\t1.0\t1.0\t1.0
                            2024-01-01T00:00:00.000000Z\tc\tnull\tnull\tnull\tnull
                            2024-01-01T01:00:00.000000Z\ta\t1.0\t1.0\t1.0\t1.0
                            2024-01-01T01:00:00.000000Z\tb\t1.0\t1.0\t1.0\t1.0
                            2024-01-01T01:00:00.000000Z\tc\tnull\tnull\tnull\tnull
                            2024-01-01T02:00:00.000000Z\ta\t1.0\t1.0\t1.0\t1.0
                            2024-01-01T02:00:00.000000Z\tb\t1.0\t1.0\t1.0\t1.0
                            2024-01-01T02:00:00.000000Z\tc\t1.0\t1.0\t1.0\t1.0
                            """);
        });
    }

    @Test
    public void testApproxPercentileSomeNulls() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table test (x long)");
            execute("insert into test values (1), (null), (null), (null)");
            assertQuery("select approx_percentile(x, 0.5) from test")
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .returns("""
                            approx_percentile
                            1.0
                            """);
        });
    }

    @Test
    public void testApproxPercentileWindowJoinEmptyWindow() throws Exception {
        // WINDOW JOIN resets the value with setEmpty() for every master row. The 00:10 trade has no
        // price in its window, so it must read as null rather than as the histogram of the first row.
        assertMemoryLeak(() -> {
            execute("CREATE TABLE trades (price DOUBLE, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE prices (v LONG, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("""
                    INSERT INTO trades VALUES
                    (1.0, '2024-01-01T00:00:00.000000Z'),
                    (2.0, '2024-01-01T00:10:00.000000Z'),
                    (3.0, '2024-01-01T00:20:00.000000Z')
                    """);
            execute("""
                    INSERT INTO prices VALUES
                    (1, '2024-01-01T00:00:30.000000Z'),
                    (1, '2024-01-01T00:00:40.000000Z'),
                    (1, '2024-01-01T00:20:10.000000Z')
                    """);
            assertQuery("""
                    SELECT t.ts, approx_percentile(p.v, 0.5) p, approx_percentile(p.v, 0.5, 4) p4, approx_median(p.v) m, approx_median(p.v, 4) m4
                    FROM trades t
                    WINDOW JOIN prices p
                    RANGE BETWEEN 1 MINUTE PRECEDING AND 1 MINUTE FOLLOWING
                    EXCLUDE PREVAILING
                    """)
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .timestamp("ts")
                    .returns("""
                            ts\tp\tp4\tm\tm4
                            2024-01-01T00:00:00.000000Z\t1.0\t1.0\t1.0\t1.0
                            2024-01-01T00:10:00.000000Z\tnull\tnull\tnull\tnull
                            2024-01-01T00:20:00.000000Z\t1.0\t1.0\t1.0\t1.0
                            """);
        });
    }

    @Test
    public void testApproxPercentileWithPercentileBindVariable() throws Exception {
        bindVariableService.setDouble(0, 0.5);
        assertMemoryLeak(() -> {
            execute("create table test as (select 5 x from long_sequence(100))");
            assertQuery("select approx_percentile(x, $1) from test")
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .returns("approx_percentile\n5.0\n");
        });
    }

    @Test
    public void testInvalidPercentile1() throws Exception {
        assertQuery("select approx_percentile(x, 1.1) from long_sequence(1)")
                .fails(7, "percentile must be between 0.0 and 1.0");
    }

    @Test
    public void testInvalidPercentile2() throws Exception {
        assertQuery("select approx_percentile(x, -1) from long_sequence(1)")
                .fails(7, "percentile must be between 0.0 and 1.0");
    }

    @Test
    public void testInvalidPercentile3() throws Exception {
        assertQuery("select approx_percentile(x, x) from long_sequence(1)")
                .fails(28, "percentile must be a constant");
    }

    @Test
    public void testInvalidPercentilePacked1() throws Exception {
        assertQuery("select approx_percentile(x, 1.1, 5) from long_sequence(1)")
                .fails(7, "percentile must be between 0.0 and 1.0");
    }

    @Test
    public void testInvalidPercentilePacked2() throws Exception {
        assertQuery("select approx_percentile(x, -1, 5) from long_sequence(1)")
                .fails(7, "percentile must be between 0.0 and 1.0");
    }

    @Test
    public void testInvalidPercentilePacked3() throws Exception {
        assertQuery("select approx_percentile(x, x, 5) from long_sequence(1)")
                .fails(28, "percentile must be a constant");
    }

    @Test
    public void testInvalidPrecision1() throws Exception {
        assertQuery("select approx_percentile(x, 0.5, 6) from long_sequence(1)")
                .fails(33, "precision must be between 0 and 5");
    }

    @Test
    public void testInvalidPrecision2() throws Exception {
        assertQuery("select approx_percentile(x, 0.5, -1) from long_sequence(1)")
                .fails(33, "precision must be between 0 and 5");
    }

    @Test
    public void testSharedReferenceThroughLateral() throws Exception {
        // The LATERAL body reads the outer aggregate through a shared copy of the group-by function.
        // Keyed GROUP BY factories never call init() on that copy, so it reads the percentile its
        // primary validated. The keyed queries exercise that for the non-packed (precision 2) and
        // packed (precision 3) functions; the non-keyed query runs the factories that do call
        // init() on the copy. Of these, only the keyed precision-2 queries returned wrong rows
        // before the copies read their primary's percentile: the packed function evaluated a
        // constant percentile on every read.
        // All values stay below 200 so GroupByHistogram(precision=2) keeps unit magnitude 1.
        assertMemoryLeak(() -> {
            execute("CREATE TABLE items (k SYMBOL, lval LONG, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE rates (min_val DOUBLE, rate DOUBLE, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("""
                    INSERT INTO items VALUES
                    ('A', 10, '2024-01-01T00:00:00Z'), ('A', 20, '2024-01-01T01:00:00Z'), ('A', 30, '2024-01-01T02:00:00Z'),
                    ('B', 80, '2024-01-01T03:00:00Z'), ('B', 100, '2024-01-01T04:00:00Z'), ('B', 120, '2024-01-01T05:00:00Z')
                    """);
            execute("""
                    INSERT INTO rates VALUES
                    (15.0, 0.1, '2024-01-01T00:00:00Z'),
                    (90.0, 0.2, '2024-01-01T00:00:01Z'),
                    (110.0, 0.3, '2024-01-01T00:00:02Z')
                    """);
            for (boolean isParallelGroupBy : new boolean[]{true, false}) {
                sqlExecutionContext.setParallelGroupByEnabled(isParallelGroupBy);
                for (int precision : new int[]{2, 3}) {
                    // Only the non-packed function supports parallel GROUP BY.
                    final boolean isParallel = isParallelGroupBy && precision <= 2;
                    final String keyedSql = """
                            SELECT o.k, o.p, sub.rate
                            FROM (SELECT k, approx_percentile(lval, 0.5, %d) p FROM items GROUP BY k) o
                            JOIN LATERAL (SELECT rate FROM rates WHERE min_val <= o.p) sub
                            ORDER BY o.k, sub.rate
                            """.formatted(precision);
                    assertGroupByMode(keyedSql, isParallel);
                    assertQuery(keyedSql)
                            .noLeakCheck()
                            .expectSize()
                            .returns("""
                                    k\tp\trate
                                    A\t20.0\t0.1
                                    B\t100.0\t0.1
                                    B\t100.0\t0.2
                                    """);
                    assertQuery("""
                            SELECT o.k, o.p, sub.rate
                            FROM (SELECT k, approx_median(lval, %d) p FROM items GROUP BY k) o
                            JOIN LATERAL (SELECT rate FROM rates WHERE min_val <= o.p) sub
                            ORDER BY o.k, sub.rate
                            """.formatted(precision))
                            .noLeakCheck()
                            .expectSize()
                            .returns("""
                                    k\tp\trate
                                    A\t20.0\t0.1
                                    B\t100.0\t0.1
                                    B\t100.0\t0.2
                                    """);
                    final String notKeyedSql = """
                            SELECT o.p, sub.rate
                            FROM (SELECT approx_percentile(lval, 0.5, %d) p FROM items) o
                            JOIN LATERAL (SELECT rate FROM rates WHERE min_val <= o.p) sub
                            ORDER BY sub.rate
                            """.formatted(precision);
                    assertGroupByMode(notKeyedSql, isParallel);
                    assertQuery(notKeyedSql)
                            .noLeakCheck()
                            .expectSize()
                            .returns("""
                                    p\trate
                                    30.0\t0.1
                                    """);
                    assertQuery("""
                            SELECT o.k, o.p, sub.x
                            FROM (SELECT k, approx_percentile(lval, 0.9, %d) p FROM items GROUP BY k) o
                            JOIN LATERAL (SELECT o.p AS x FROM rates LIMIT 1) sub
                            ORDER BY o.k
                            """.formatted(precision))
                            .noLeakCheck()
                            .expectSize()
                            .returns("""
                                    k\tp\tx
                                    A\t30.0\t30.0
                                    B\t120.0\t120.0
                                    """);
                    // Three aggregates precede p, so its map value slot is not 0. Slot 0, which a
                    // copy would read if it did not take its primary's slot, holds the histogram
                    // of q: such a copy would return 35 and 125 for p, which match no outer row.
                    final String multiAggregateSql = """
                            SELECT o.k, o.q, o.c, o.s, o.p, sub.x
                            FROM (
                                SELECT
                                    k,
                                    approx_percentile(lval + 5, 0.9, %1$d) q,
                                    count() c,
                                    sum(lval) s,
                                    approx_percentile(lval, 0.9, %1$d) p
                                FROM items
                                GROUP BY k
                            ) o
                            JOIN LATERAL (SELECT o.p AS x FROM rates LIMIT 1) sub
                            ORDER BY o.k
                            """.formatted(precision);
                    assertGroupByMode(multiAggregateSql, isParallel);
                    assertQuery(multiAggregateSql)
                            .noLeakCheck()
                            .expectSize()
                            .returns("""
                                    k\tq\tc\ts\tp\tx
                                    A\t35.0\t3\t60\t30.0\t30.0
                                    B\t125.0\t3\t300\t120.0\t120.0
                                    """);
                }
            }
        });
    }

    @Test
    public void testSharedReferenceThroughLateralWithBindVariable() throws Exception {
        // One compiled factory runs with a sequence of bind values: the shared copy must follow
        // the percentile its primary reads on each execution, at both precisions.
        assertMemoryLeak(() -> {
            execute("CREATE TABLE items (k SYMBOL, lval LONG, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE rates (min_val DOUBLE, rate DOUBLE, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("""
                    INSERT INTO items VALUES
                    ('A', 10, '2024-01-01T00:00:00Z'), ('A', 20, '2024-01-01T01:00:00Z'), ('A', 30, '2024-01-01T02:00:00Z'),
                    ('B', 80, '2024-01-01T03:00:00Z'), ('B', 100, '2024-01-01T04:00:00Z'), ('B', 120, '2024-01-01T05:00:00Z')
                    """);
            execute("""
                    INSERT INTO rates VALUES
                    (15.0, 0.1, '2024-01-01T00:00:00Z'),
                    (90.0, 0.2, '2024-01-01T00:00:01Z'),
                    (110.0, 0.3, '2024-01-01T00:00:02Z')
                    """);
            final String minRows = """
                    k\tp\trate
                    B\t80.0\t0.1
                    """;
            final String medianRows = """
                    k\tp\trate
                    A\t20.0\t0.1
                    B\t100.0\t0.1
                    B\t100.0\t0.2
                    """;
            final String p90Rows = """
                    k\tp\trate
                    A\t30.0\t0.1
                    B\t120.0\t0.1
                    B\t120.0\t0.2
                    B\t120.0\t0.3
                    """;
            for (boolean isParallelGroupBy : new boolean[]{true, false}) {
                sqlExecutionContext.setParallelGroupByEnabled(isParallelGroupBy);
                for (int precision : new int[]{2, 3}) {
                    final String sql = """
                            SELECT o.k, o.p, sub.rate
                            FROM (SELECT k, approx_percentile(lval, $1, %d) p FROM items GROUP BY k) o
                            JOIN LATERAL (SELECT rate FROM rates WHERE min_val <= o.p) sub
                            ORDER BY o.k, sub.rate
                            """.formatted(precision);
                    bindVariableService.setDouble(0, 0.5);
                    // Only the non-packed function supports parallel GROUP BY.
                    assertGroupByMode(sql, isParallelGroupBy && precision <= 2);
                    try (RecordCursorFactory factory = select(sql)) {
                        assertFactory(factory).withContext(sqlExecutionContext).expectSize().returns(medianRows);
                        bindVariableService.setDouble(0, 0.0);
                        assertFactory(factory).withContext(sqlExecutionContext).expectSize().returns(minRows);
                        bindVariableService.setDouble(0, 0.9);
                        assertFactory(factory).withContext(sqlExecutionContext).expectSize().returns(p90Rows);
                        for (double invalid : new double[]{1.5, -0.1, Double.NaN}) {
                            bindVariableService.setDouble(0, invalid);
                            try (RecordCursor ignored = factory.getCursor(sqlExecutionContext)) {
                                Assert.fail("Expected SqlException for percentile=" + invalid);
                            } catch (SqlException e) {
                                Assert.assertEquals(sql.indexOf("approx_percentile"), e.getPosition());
                                TestUtils.assertContains(e.getFlyweightMessage(), "percentile must be between 0.0 and 1.0");
                            }
                            // The rejected value must leave the factory usable.
                            bindVariableService.setDouble(0, 0.9);
                            assertFactory(factory).withContext(sqlExecutionContext).expectSize().returns(p90Rows);
                        }
                    }
                }
            }
        });
    }

    @Test
    public void testThrowsOnNegativeValues() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table test (x long)");
            execute("insert into test values (1), (-1)");
            try {
                assertQuery("select approx_percentile(x, 0.5) from test")
                        .noLeakCheck()
                        .noRandomAccess()
                        .expectSize()
                        .returns("""
                                approx_percentile
                                1.0
                                """);
                Assert.fail();
            } catch (CairoException ignore) {
            }
        });
    }

    @Test
    public void testThrowsOnNegativeValuesPacked() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table test (x long)");
            execute("insert into test values (1), (-1)");
            try {
                assertQuery("select approx_percentile(x, 0.5, 5) from test")
                        .noLeakCheck()
                        .noRandomAccess()
                        .expectSize()
                        .returns("""
                                approx_percentile
                                1.0
                                """);
                Assert.fail();
            } catch (CairoException ignore) {
            }
        });
    }

    private void assertGroupByMode(String sql, boolean isParallel) throws Exception {
        if (isParallel) {
            assertQuery(sql).noLeakCheck().assertsPlanContaining("Async Group By");
        } else {
            assertQuery(sql).noLeakCheck().assertsPlanNotContaining("Async Group By");
        }
    }
}
