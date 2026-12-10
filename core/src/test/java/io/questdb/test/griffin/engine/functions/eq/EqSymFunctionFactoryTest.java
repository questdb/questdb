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

package io.questdb.test.griffin.engine.functions.eq;

import com.sun.management.ThreadMXBean;
import io.questdb.cairo.sql.Function;
import io.questdb.cairo.sql.Record;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.cairo.sql.SymbolTable;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.engine.functions.SymbolFunction;
import io.questdb.griffin.engine.functions.columns.SymbolColumn;
import io.questdb.griffin.engine.functions.eq.EqSymFunctionFactory;
import io.questdb.test.AbstractCairoTest;
import io.questdb.test.QueryAssertion;
import io.questdb.test.tools.TestUtils;
import org.junit.Assert;
import org.junit.Test;

public class EqSymFunctionFactoryTest extends AbstractCairoTest {

    @Test
    public void testCachedColumnsAllocateLittleHeapPerExecution() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE x (a SYMBOL CACHE, b SYMBOL CACHE)");
            execute("INSERT INTO x VALUES ('k1', 'k1'), ('k2', 'k3'), ('k3', 'k3')");
            try (
                    RecordCursorFactory factory = select("SELECT count() FROM x WHERE a = b");
                    TestUtils.ThreadMetricsScope<ThreadMXBean> scope = TestUtils.threadAllocationScope()
            ) {
                // the first round fills the pools the query reuses
                assertCount(factory, 100);
                final ThreadMXBean threadMXBean = scope.getBean();
                final long threadId = Thread.currentThread().threadId();
                final long before = threadMXBean.getThreadAllocatedBytes(threadId);
                assertCount(factory, 1_000);
                final long allocated = threadMXBean.getThreadAllocatedBytes(threadId) - before;
                Assert.assertTrue("1,000 executions allocated " + allocated + " bytes", allocated < 4_000_000);
            }
        });
    }

    @Test
    public void testInfallibleOnlyOverInfallibleArgs() throws Exception {
        assertMemoryLeak(() -> {
            // A filter passes SYMBOL columns, which cannot fail. A static-table SYMBOL function that
            // no one audited may fail, on either side.
            try (
                    Function columns = new EqSymFunctionFactory.Func(new SymbolColumn(0, true), new SymbolColumn(1, true));
                    Function unauditedLeft = new EqSymFunctionFactory.Func(unauditedSymbol(), new SymbolColumn(1, true));
                    Function unauditedRight = new EqSymFunctionFactory.Func(new SymbolColumn(0, true), unauditedSymbol())
            ) {
                Assert.assertTrue(columns.isInfallible());
                Assert.assertFalse(unauditedLeft.isInfallible());
                Assert.assertFalse(unauditedRight.isInfallible());
            }
        });
    }

    @Test
    public void testLargeSymbolTable() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table x as (select rnd_symbol(4000,1,7,3) a, rnd_symbol(4000,1,7,3) b from long_sequence(5000))");
            assertQuery("select count() from x where a = b")
                    .noRandomAccess()
                    .expectSize()
                    .returns("""
                            count
                            288
                            """);
        });
    }

    @Test
    public void testLeftViewLastsAsLongAsItsReader() throws Exception {
        assertMemoryLeak(() -> {
            for (String walMode : new String[]{"BYPASS WAL", "WAL"}) {
                for (String cacheFlag : new String[]{"CACHE", "NOCACHE"}) {
                    execute("CREATE TABLE x (ts TIMESTAMP, a SYMBOL " + cacheFlag + ", b SYMBOL " + cacheFlag + ") TIMESTAMP(ts) PARTITION BY DAY " + walMode);
                    execute("""
                            INSERT INTO x VALUES
                            ('2024-01-01T00:00:00.000000Z', 'k1', 'k1'),
                            ('2024-01-01T00:00:01.000000Z', 'k2', 'k3'),
                            ('2024-01-01T00:00:02.000000Z', 'k3', 'k3'),
                            ('2024-01-01T00:00:03.000000Z', NULL, NULL),
                            ('2024-01-01T00:00:04.000000Z', NULL, 'k1')
                            """);
                    drainWalQueue();
                    try (RecordCursorFactory factory = select("SELECT a, b FROM x WHERE a = b")) {
                        // QueryProgress wraps the filter factory
                        final EqSymFunctionFactory.Func filter = (EqSymFunctionFactory.Func) factory.getBaseFactory().getFilter();
                        assertRows(factory, """
                                a\tb
                                k1\tk1
                                k3\tk3
                                \t
                                """);
                        final SymbolTable view = filter.getLeftView();
                        Assert.assertNotNull(view);

                        // the reader reloads in place and the view reads the values it gains
                        execute("""
                                INSERT INTO x VALUES
                                ('2024-01-01T00:00:05.000000Z', 'k4', 'k4'),
                                ('2024-01-01T00:00:06.000000Z', 'k5', 'k1')
                                """);
                        drainWalQueue();
                        assertRows(factory, """
                                a\tb
                                k1\tk1
                                k3\tk3
                                \t
                                k4\tk4
                                """);
                        Assert.assertSame(view, filter.getLeftView());

                        // Non-WAL TRUNCATE closes the idle readers, so the next run reads a new reader through a new view.
                        // WAL TRUNCATE rebuilds the dictionary under the same reader, which the kept view reads.
                        execute("TRUNCATE TABLE x");
                        execute("""
                                INSERT INTO x VALUES
                                ('2024-01-02T00:00:00.000000Z', 'k9', 'k9'),
                                ('2024-01-02T00:00:01.000000Z', 'k1', 'k2')
                                """);
                        drainWalQueue();
                        assertRows(factory, """
                                a\tb
                                k9\tk9
                                """);
                        Assert.assertEquals("WAL".equals(walMode), view == filter.getLeftView());

                        // a new reader gets a new view
                        final SymbolTable viewBeforeRelease = filter.getLeftView();
                        engine.releaseAllReaders();
                        assertRows(factory, """
                                a\tb
                                k9\tk9
                                """);
                        Assert.assertNotSame(viewBeforeRelease, filter.getLeftView());
                    }
                    execute("DROP TABLE x");
                }
            }
        });
    }

    @Test
    public void testLookupDoesNotRebindValueOfOtherCaller() throws Exception {
        assertMemoryLeak(() -> {
            for (String cacheFlag : new String[]{"CACHE", "NOCACHE"}) {
                execute("CREATE TABLE fw (id INT, s SYMBOL " + cacheFlag + ", ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
                execute("""
                        INSERT INTO fw VALUES
                        (1, 'alpha', '2024-01-01T00:00:00.000000Z'),
                        (2, 'bravo', '2024-01-01T01:00:00.000000Z'),
                        (3, 'charlie', '2024-01-01T02:00:00.000000Z')
                        """);
                assertQuery("""
                        SELECT id, nullif(s, CASE WHEN p = s THEN 'same' ELSE 'different' END) result
                        FROM (SELECT id, s, lag(s) OVER (ORDER BY ts) p FROM fw)
                        """)
                        .noLeakCheck()
                        .noRandomAccess()
                        .expectSize()
                        .returns("""
                                id\tresult
                                1\talpha
                                2\tbravo
                                3\tcharlie
                                """);
                execute("DROP TABLE fw");
            }
        });
    }

    @Test
    public void testNonStaticSymbolsFromSameTableCompareByValue() throws Exception {
        // A UNION re-symbolises its columns through one dictionary that is not static, so = falls
        // back to the text comparison. Both sides then resolve through the same table and must
        // read distinct flyweights, otherwise the second read clobbers the first and every pair
        // compares equal.
        assertMemoryLeak(() -> {
            execute("CREATE TABLE x (k SYMBOL, a SYMBOL)");
            execute("CREATE TABLE y (k SYMBOL, a SYMBOL)");
            execute("""
                    INSERT INTO x VALUES
                    ('k1', 'a1'),
                    ('k2', 'a2'),
                    ('k3', 'a3')
                    """);
            execute("""
                    INSERT INTO y VALUES
                    ('k1', 'a1'),
                    ('k2', 'a4'),
                    ('k3', NULL)
                    """);
            assertQuery("""
                    SELECT k, f, l FROM (
                        SELECT k, first(a) f, last(a) l
                        FROM (SELECT k, a FROM x UNION ALL SELECT k, a FROM y)
                    ) WHERE f = l ORDER BY k
                    """)
                    .returns("""
                            k\tf\tl
                            k1\ta1\ta1
                            """);
            assertQuery("""
                    SELECT k, f, l FROM (
                        SELECT k, first(a) f, last(a) l
                        FROM (SELECT k, a FROM x UNION ALL SELECT k, a FROM y)
                    ) WHERE f != l ORDER BY k
                    """)
                    .returns("""
                            k\tf\tl
                            k2\ta2\ta4
                            k3\ta3\t
                            """);
        });
    }

    @Test
    public void testNullExtendedRows() throws Exception {
        // An outer join null-extends rows whose symbol table may store no NULL: b stores none,
        // and a constant-false ON clause replaces the null-extended input with an empty table.
        // NULL must still equal NULL there, in both argument orders.
        assertMemoryLeak(() -> {
            execute("CREATE TABLE a (s SYMBOL, k INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE b (s SYMBOL, k INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("""
                    INSERT INTO a VALUES
                        ('x', 1, '2024-01-01T00:00'),
                        (NULL, 2, '2024-01-01T01:00'),
                        ('y', 3, '2024-01-01T02:00')
                    """);
            execute("""
                    INSERT INTO b VALUES
                        ('x', 1, '2024-01-01T00:00'),
                        ('z', 4, '2024-01-01T01:00')
                    """);
            final String select = "SELECT l.k lk, r.k rk, l.s = l.s ll, r.s = r.s rr, l.s = r.s lr, r.s = l.s rl, "
                    + "l.s != l.s nll, r.s != r.s nrr, l.s != r.s nlr FROM a l ";
            final String[] joins = {"LEFT JOIN", "RIGHT JOIN", "FULL JOIN"};
            final String[][] results = {
                    {
                            """
                            lk\trk\tll\trr\tlr\trl\tnll\tnrr\tnlr
                            1\t1\ttrue\ttrue\ttrue\ttrue\tfalse\tfalse\tfalse
                            2\tnull\ttrue\ttrue\ttrue\ttrue\tfalse\tfalse\tfalse
                            3\tnull\ttrue\ttrue\tfalse\tfalse\tfalse\tfalse\ttrue
                            """,
                            """
                            lk\trk\tll\trr\tlr\trl\tnll\tnrr\tnlr
                            1\tnull\ttrue\ttrue\tfalse\tfalse\tfalse\tfalse\ttrue
                            2\tnull\ttrue\ttrue\ttrue\ttrue\tfalse\tfalse\tfalse
                            3\tnull\ttrue\ttrue\tfalse\tfalse\tfalse\tfalse\ttrue
                            """
                    },
                    {
                            """
                            lk\trk\tll\trr\tlr\trl\tnll\tnrr\tnlr
                            null\t4\ttrue\ttrue\tfalse\tfalse\tfalse\tfalse\ttrue
                            1\t1\ttrue\ttrue\ttrue\ttrue\tfalse\tfalse\tfalse
                            """,
                            """
                            lk\trk\tll\trr\tlr\trl\tnll\tnrr\tnlr
                            null\t1\ttrue\ttrue\tfalse\tfalse\tfalse\tfalse\ttrue
                            null\t4\ttrue\ttrue\tfalse\tfalse\tfalse\tfalse\ttrue
                            """
                    },
                    {
                            """
                            lk\trk\tll\trr\tlr\trl\tnll\tnrr\tnlr
                            null\t4\ttrue\ttrue\tfalse\tfalse\tfalse\tfalse\ttrue
                            1\t1\ttrue\ttrue\ttrue\ttrue\tfalse\tfalse\tfalse
                            2\tnull\ttrue\ttrue\ttrue\ttrue\tfalse\tfalse\tfalse
                            3\tnull\ttrue\ttrue\tfalse\tfalse\tfalse\tfalse\ttrue
                            """,
                            """
                            lk\trk\tll\trr\tlr\trl\tnll\tnrr\tnlr
                            null\t1\ttrue\ttrue\tfalse\tfalse\tfalse\tfalse\ttrue
                            null\t4\ttrue\ttrue\tfalse\tfalse\tfalse\tfalse\ttrue
                            1\tnull\ttrue\ttrue\tfalse\tfalse\tfalse\tfalse\ttrue
                            2\tnull\ttrue\ttrue\ttrue\ttrue\tfalse\tfalse\tfalse
                            3\tnull\ttrue\ttrue\tfalse\tfalse\tfalse\tfalse\ttrue
                            """
                    }
            };
            final String[] ons = {"l.k = r.k", "l.k = r.k AND 1 = 2"};
            for (int i = 0; i < joins.length; i++) {
                for (int j = 0; j < ons.length; j++) {
                    final String sql = select + joins[i] + " b r ON " + ons[j] + " ORDER BY lk, rk";
                    // The constant-false ON clause replaces the null-extended input of LEFT and
                    // RIGHT joins with an empty table; FULL joins keep both tables.
                    final QueryAssertion assertion = assertQuery(sql);
                    if (j == 1 && i < 2) {
                        assertion.withPlanContaining("Empty table");
                    } else {
                        assertion.withPlanNotContaining("Empty table");
                    }
                    assertion.returns(results[i][j]);
                }
            }
        });
    }

    @Test
    public void testNullFromOuterJoinMatchesNull() throws Exception {
        // y.s stores no NULL, so its dictionary reports containsNullValue() == false. The outer
        // join's null record still hands out a NULL y.s for the unmatched row, and it has to
        // equal the stored NULL in x.s, in line with the STRING comparison.
        assertMemoryLeak(() -> {
            execute("CREATE TABLE x (id INT, s SYMBOL)");
            execute("CREATE TABLE y (id INT, s SYMBOL)");
            execute("INSERT INTO x VALUES (1, NULL), (2, 'a'), (3, 'b'), (4, 'c')");
            execute("INSERT INTO y VALUES (2, 'a'), (3, 'c')");

            assertQuery("""
                    SELECT x.id, x.s = y.s eq, y.s = x.s eq_rev, x.s != y.s ne, x.s::STRING = y.s::STRING str_eq
                    FROM x LEFT JOIN y ON x.id = y.id
                    """)
                    .noRandomAccess()
                    .returns("""
                            id\teq\teq_rev\tne\tstr_eq
                            1\ttrue\ttrue\tfalse\ttrue
                            2\ttrue\ttrue\tfalse\ttrue
                            3\tfalse\tfalse\ttrue\tfalse
                            4\tfalse\tfalse\ttrue\tfalse
                            """);
            assertQuery("SELECT x.id FROM x LEFT JOIN y ON x.id = y.id WHERE x.s = y.s")
                    .noRandomAccess()
                    .returns("""
                            id
                            1
                            2
                            """);
        });
    }

    @Test
    public void testSmoke() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table x as (select rnd_symbol('1','3','5',null) a, rnd_symbol('1','4','5',null) b from long_sequence(50))");
            assertQuery("select * from x where a = b")
                    .returns("""
                            a\tb
                            1\t1
                            \t
                            1\t1
                            \t
                            5\t5
                            \t
                            5\t5
                            \t
                            1\t1
                            """);
        });
    }

    private static void assertCount(RecordCursorFactory factory, int executions) throws Exception {
        for (int i = 0; i < executions; i++) {
            try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                Assert.assertTrue(cursor.hasNext());
                Assert.assertEquals(2, cursor.getRecord().getLong(0));
            }
        }
    }

    private static void assertRows(RecordCursorFactory factory, String expected) throws SqlException {
        try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
            TestUtils.assertCursor(expected, cursor, factory.getMetadata(), true, sink);
        }
    }

    // Keeps the default isInfallible(), false: it may fail on a row.
    private static SymbolFunction unauditedSymbol() {
        return new SymbolFunction() {
            @Override
            public int getInt(Record rec) {
                return 0;
            }

            @Override
            public CharSequence getSymbol(Record rec) {
                return null;
            }

            @Override
            public CharSequence getSymbolB(Record rec) {
                return null;
            }

            @Override
            public boolean isSymbolTableStatic() {
                return true;
            }

            @Override
            public CharSequence valueBOf(int key) {
                return null;
            }

            @Override
            public CharSequence valueOf(int key) {
                return null;
            }
        };
    }
}
