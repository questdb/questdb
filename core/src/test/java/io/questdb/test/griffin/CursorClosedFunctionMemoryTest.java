/*******************************************************************************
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

import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.griffin.SqlException;
import io.questdb.test.AbstractCairoTest;
import io.questdb.test.QueryAssertion;
import io.questdb.test.tools.TestUtils;
import org.junit.Assert;
import org.junit.Before;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.Parameterized;

import java.util.Arrays;
import java.util.Collection;
import java.util.function.UnaryOperator;

/**
 * A function such as json_extract() allocates its result buffers in init() and frees them in
 * cursorClosed(). Each test runs such a function in one query context through assertQuery() with
 * its memory check on, which fails when the closed cursor keeps more than 64 KiB, so it confirms
 * that the operator calls cursorClosed() on every function it initializes, the per-worker copies
 * of the parallel paths included. json_extract() returning VARCHAR keeps 2 MiB at the default
 * buffer size.
 */
@RunWith(Parameterized.class)
public class CursorClosedFunctionMemoryTest extends AbstractCairoTest {
    private static final String JSON_ABC = "{\"p\":\"abc\"}";
    private static final String JSON_XYZ = "{\"p\":\"xyz\"}";
    private final boolean isParallel;

    public CursorClosedFunctionMemoryTest(boolean isParallel) {
        this.isParallel = isParallel;
    }

    @Parameterized.Parameters(name = "parallel={0}")
    public static Collection<Object[]> testParams() {
        return Arrays.asList(new Object[][]{{false}, {true}});
    }

    @Override
    @Before
    public void setUp() {
        super.setUp();
        sqlExecutionContext.setParallelFilterEnabled(isParallel);
        sqlExecutionContext.setParallelGroupByEnabled(isParallel);
        sqlExecutionContext.setParallelTopKEnabled(isParallel);
    }

    @Test
    public void testCteFilter() throws Exception {
        assertWithTable(
                "WITH q AS (SELECT * FROM t WHERE json_extract(v, '$.p') = 'abc') SELECT s FROM q",
                """
                        s
                        zabcz
                        """
        );
    }

    @Test
    public void testFilterInitFailsAfterExtractInitialized() throws Exception {
        // Rebinding $2 as INT makes init() of the IN list fail after json_extract() allocated its
        // buffers. The next cursor of the same factory runs with a valid value and closes with
        // nothing kept, and the factory frees everything when it closes.
        final String query = "SELECT s FROM t WHERE v ~ json_extract($1, '$.p') AND s IN ($2, 'none')";
        assertMemoryLeak(() -> {
            createTable();
            bindVariableService.setStr(0, JSON_ABC);
            bindVariableService.setStr(1, "zabcz");
            try (RecordCursorFactory factory = select(query)) {
                assertFactoryRows(factory, "s\nzabcz\n");
                final long memoryBeforeFailure = QueryAssertion.getMemUsedByFactories();

                bindVariableService.clear();
                bindVariableService.setStr(0, JSON_ABC);
                bindVariableService.setInt(1, 30);
                try (RecordCursor ignore = factory.getCursor(sqlExecutionContext)) {
                    Assert.fail("the IN list must reject an INT value");
                } catch (SqlException e) {
                    Assert.assertEquals(query.indexOf("$2"), e.getPosition());
                    TestUtils.assertContains(e.getFlyweightMessage(), "inconvertible types: INT -> SYMBOL");
                }

                bindVariableService.clear();
                bindVariableService.setStr(0, JSON_ABC);
                bindVariableService.setStr(1, "abc");
                assertFactoryRows(factory, "s\nabc\n");
                // the buffers the failed init() allocated are gone too
                final long kept = QueryAssertion.getMemUsedByFactories() - memoryBeforeFailure;
                Assert.assertTrue("the factory keeps " + kept + " bytes", kept <= 64 * 1024);
            }
        });
    }

    @Test
    public void testFilterOnColumnExtract() throws Exception {
        assertWithTable(
                "SELECT s FROM t WHERE json_extract(v, '$.p') = 'abc'",
                """
                        s
                        zabcz
                        """
        );
    }

    @Test
    public void testFilterOnCrossJoin() throws Exception {
        // NULL = NULL is true in QuestDB, so the rows without $.p (the first and the last) match
        // each other as well
        assertWithTable(
                "SELECT a.s FROM t a CROSS JOIN t b WHERE json_extract(a.v, '$.p') = json_extract(b.v, '$.p')",
                """
                        s
                        abc
                        abc
                        xyz
                        zabcz
                        
                        
                        """,
                QueryAssertion::noRandomAccess
        );
    }

    @Test
    public void testFilterOnRuntimeConstantExtract() throws Exception {
        assertWithTable(
                "SELECT s, v FROM t WHERE v = json_extract($1, '$.p')",
                """
                        s\tv
                        abc\tabc
                        """
        );
    }

    @Test
    public void testFilterRegexOnSymbol() throws Exception {
        assertWithTable(
                "SELECT s FROM t WHERE s ~ json_extract($1, '$.p')",
                """
                        s
                        abc
                        zabcz
                        """
        );
    }

    @Test
    public void testFilterRegexOnVarchar() throws Exception {
        assertWithTable(
                "SELECT s FROM t WHERE v ~ json_extract($1, '$.p')",
                """
                        s
                        abc
                        zabcz
                        """
        );
    }

    @Test
    public void testFilterReusedWithChangedBindVariable() throws Exception {
        // the second cursor of the same factory must re-create the buffers the first one released
        assertMemoryLeak(() -> {
            createTable();
            bindVariableService.setStr(0, JSON_ABC);
            try (RecordCursorFactory factory = select("SELECT s FROM t WHERE v ~ json_extract($1, '$.p')")) {
                assertFactoryRows(factory, "s\nabc\nzabcz\n");
                bindVariableService.setStr(0, JSON_XYZ);
                assertFactoryRows(factory, "s\nxyz\n");
                bindVariableService.setStr(0, "{\"q\":1}");
                assertFactoryRows(factory, "s\n");
                bindVariableService.setStr(0, JSON_ABC);
                assertFactoryRows(factory, "s\nabc\nzabcz\n");
            }
        });
    }

    @Test
    public void testFilterWithNegativeLimit() throws Exception {
        assertWithTable(
                "SELECT s FROM t WHERE json_extract(v, '$.p') IS NOT NULL LIMIT -1",
                """
                        s
                        zabcz
                        """,
                QueryAssertion::expectSize
        );
    }

    @Test
    public void testGroupByKeyExtract() throws Exception {
        assertWithTable(
                "SELECT json_extract(v, '$.p') k, count() c FROM t ORDER BY k",
                """
                        k\tc
                        \t2
                        abc\t1
                        xyz\t1
                        """,
                QueryAssertion::expectSize
        );
    }

    @Test
    public void testGroupByKeyedAggregateExtract() throws Exception {
        assertWithTable(
                "SELECT s, max(json_extract(v, '$.p')) m FROM t ORDER BY s",
                """
                        s\tm
                        \t
                        abc\t
                        xyz\txyz
                        zabcz\tabc
                        """,
                QueryAssertion::expectSize
        );
    }

    @Test
    public void testGroupByKeyedWithFilter() throws Exception {
        assertWithTable(
                "SELECT s, count() c FROM t WHERE json_extract(v, '$.p') IS NOT NULL ORDER BY s",
                """
                        s\tc
                        xyz\t1
                        zabcz\t1
                        """,
                QueryAssertion::expectSize
        );
    }

    @Test
    public void testGroupByNotKeyedAggregateExtract() throws Exception {
        assertWithTable(
                "SELECT max(json_extract(v, '$.p')) m FROM t",
                """
                        m
                        xyz
                        """,
                a -> a.noRandomAccess().expectSize()
        );
    }

    @Test
    public void testGroupByNotKeyedWithFilter() throws Exception {
        assertWithTable(
                "SELECT count() c FROM t WHERE json_extract(v, '$.p') = 'abc'",
                """
                        c
                        1
                        """,
                a -> a.noRandomAccess().expectSize()
        );
    }

    @Test
    public void testLateralJoinOverSharedNotKeyedGroupBy() throws Exception {
        // the LATERAL subquery reads the outer GROUP BY through a shared cursor, whose aggregate
        // copies initialize on their own
        assertWithTable(
                """
                        SELECT o.m, sub.s
                        FROM (SELECT max(json_extract(v, '$.p')) m FROM t) o
                        JOIN LATERAL (SELECT s FROM t WHERE json_extract(v, '$.p') = o.m) sub
                        """,
                """
                        m\ts
                        xyz\txyz
                        """,
                a -> a.noRandomAccess().expectSize()
        );
    }

    @Test
    public void testOrderByLimitWithFilter() throws Exception {
        assertWithTable(
                "SELECT s FROM t WHERE json_extract(v, '$.p') IS NOT NULL ORDER BY s DESC LIMIT 1",
                """
                        s
                        zabcz
                        """,
                QueryAssertion::expectSize
        );
    }

    @Test
    public void testSampleByAggregateExtract() throws Exception {
        assertMemoryLeak(() -> {
            createTable();
            bindVariableService.setStr(0, JSON_ABC);
            assertQuery("SELECT ts, max(json_extract(v, '$.p')) m FROM t SAMPLE BY 1d")
                    .noLeakCheck()
                    .timestamp("ts")
                    .expectSize()
                    .returns("""
                            ts\tm
                            2024-01-01T00:00:00.000000Z\txyz
                            2024-01-02T00:00:00.000000Z\tabc
                            """);
        });
    }

    @Test
    public void testSampleByWithFilter() throws Exception {
        assertMemoryLeak(() -> {
            createTable();
            bindVariableService.setStr(0, JSON_ABC);
            assertQuery("SELECT ts, count() c FROM t WHERE json_extract(v, '$.p') IS NOT NULL SAMPLE BY 1d")
                    .noLeakCheck()
                    .timestamp("ts")
                    .noRandomAccess()
                    .returns("""
                            ts\tc
                            2024-01-01T00:00:00.000000Z\t1
                            2024-01-02T00:00:00.000000Z\t1
                            """);
        });
    }

    @Test
    public void testSubqueryFilter() throws Exception {
        assertWithTable(
                "SELECT s FROM (SELECT * FROM t WHERE v = json_extract($1, '$.p'))",
                """
                        s
                        abc
                        """
        );
    }

    private static void assertFactoryRows(RecordCursorFactory factory, String expected) throws Exception {
        final long memoryBefore = QueryAssertion.getMemUsedByFactories();
        try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
            println(factory, cursor);
        }
        Assert.assertEquals(expected, sink.toString());
        final long kept = QueryAssertion.getMemUsedByFactories() - memoryBefore;
        Assert.assertTrue("the closed cursor keeps " + kept + " bytes", kept <= 64 * 1024);
    }

    private static void createTable() throws Exception {
        execute("CREATE TABLE t (s SYMBOL, v VARCHAR, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
        execute("""
                INSERT INTO t VALUES
                ('abc', 'abc', '2024-01-01T00:00:00.000000Z'),
                ('xyz', '{"p":"xyz"}', '2024-01-01T01:00:00.000000Z'),
                ('zabcz', '{"p":"abc"}', '2024-01-02T00:00:00.000000Z'),
                (NULL, NULL, '2024-01-02T01:00:00.000000Z')
                """);
    }

    private void assertWithTable(String query, String expected) throws Exception {
        assertWithTable(query, expected, UnaryOperator.identity());
    }

    private void assertWithTable(String query, String expected, UnaryOperator<QueryAssertion> properties) throws Exception {
        assertMemoryLeak(() -> {
            createTable();
            bindVariableService.setStr(0, JSON_ABC);
            properties.apply(assertQuery(query).noLeakCheck()).returns(expected);
        });
    }
}
