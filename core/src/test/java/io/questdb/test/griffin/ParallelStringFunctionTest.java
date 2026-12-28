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
import io.questdb.cairo.CairoEngine;
import io.questdb.cairo.SqlJitMode;
import io.questdb.cairo.sql.BindVariableService;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.griffin.QueryEngine;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.engine.table.AsyncFilterAtom;
import io.questdb.griffin.engine.table.AsyncGroupByAtom;
import io.questdb.mp.WorkerPool;
import io.questdb.std.DirectLongLongSortedList;
import io.questdb.std.ObjList;
import io.questdb.test.AbstractCairoTest;
import io.questdb.test.QueryAssertion;
import io.questdb.test.mp.TestWorkerPool;
import io.questdb.test.tools.TestUtils;
import org.junit.Assert;
import org.junit.Before;
import org.junit.Test;

/**
 * Parallel queries over string-like functions that the engine reads in a type other than
 * their own. STRING, VARCHAR, SYMBOL and CHAR functions convert such reads through
 * per-instance sinks, so the engine must give every worker its own function instance.
 * A shared instance returns values that mix the bytes of several rows. CASE and the BOOLEAN
 * casts take every value from an argument instead, so over constant branches the workers
 * share one instance and the conversions run in the constants.
 * <p>
 * Every expected result follows from the row numbers 1..ROW_COUNT: ROW_COUNT is a multiple
 * of 2 and 3, so half of the rows are even, a third are multiples of 3 and a sixth are
 * multiples of 6.
 */
public class ParallelStringFunctionTest extends AbstractCairoTest {
    private static final String ASYNC_FILTER = "Async Filter workers: 4";
    private static final String ASYNC_GROUP_BY = "Async Group By workers: 4";
    private static final int PAGE_FRAME_MAX_ROWS = 1_000;
    private static final int ROW_COUNT = 600 * PAGE_FRAME_MAX_ROWS;

    @Before
    public void setUp() {
        setProperty(PropertyKey.CAIRO_SQL_PAGE_FRAME_MAX_ROWS, PAGE_FRAME_MAX_ROWS);
        super.setUp();
    }

    @Test
    public void testBooleanCastToStringAsVarcharCaseKey() throws Exception {
        assertGroupBy(
                "SELECT CASE WHEN x % 3 = 0 THEN 'W'::VARCHAR ELSE (x % 2 = 0)::STRING END k, count() FROM t GROUP BY k ORDER BY k",
                """
                        k\tcount
                        W\t200000
                        false\t200000
                        true\t200000
                        """
        );
    }

    @Test
    public void testBooleanCastToStringReadAsVarcharInFilter() throws Exception {
        // 'true' has 4 bytes, 'false' has 5
        assertFilter("SELECT count() FROM t WHERE length_bytes((x % 2 = 0)::STRING) = 4", 300_000);
    }

    @Test
    public void testCharCaseReadAsStringInFilter() throws Exception {
        assertFilter("SELECT count() FROM t WHERE starts_with(CASE WHEN x % 3 = 0 THEN 'P'::CHAR ELSE 'Q'::CHAR END, 'P')", 200_000);
    }

    @Test
    public void testCurrentUserAsVarcharCaseKey() throws Exception {
        assertGroupBy(
                "SELECT CASE WHEN x % 2 = 0 THEN 'W'::VARCHAR ELSE current_user() END k, count() FROM t GROUP BY k ORDER BY k",
                """
                        k\tcount
                        W\t300000
                        admin\t300000
                        """
        );
    }

    @Test
    public void testNullIfStringCaseInVarcharCaseKey() throws Exception {
        assertGroupBy(
                "SELECT CASE WHEN x % 2 = 0 THEN 'W'::VARCHAR ELSE nullif(CASE WHEN x % 3 = 0 THEN 'PNP' ELSE 'QQ' END, 'QQ') END k, count() FROM t GROUP BY k ORDER BY k",
                """
                        k\tcount
                        \t200000
                        PNP\t100000
                        W\t300000
                        """
        );
    }

    @Test
    public void testNullIfStringCaseReadAsVarcharInFilter() throws Exception {
        assertFilter("SELECT count() FROM t WHERE length_bytes(nullif(CASE WHEN x % 3 = 0 THEN 'PNP' ELSE 'QQQQ' END, 'zz')) = 3", 200_000);
    }

    @Test
    public void testStringCaseAggregatesInParallelTopK() throws Exception {
        // Group k holds x = k + 1_000 * j; the CASE keeps j < k - 990: 9, 8 and 7 rows for the top keys.
        // The largest kept x of group k is k + 1_000 * (k - 991); ts is x - 1 seconds.
        final String isKept = "x - x % 1_000 < (x % 1_000 - 990) * 1_000";
        // The first CASE takes 'PNP' from a constant, so the workers share the aggregate. The second
        // takes x::STRING, which converts through a sink, so every worker reads its own copy.
        final String[] keptValues = {
                "length(CASE WHEN " + isKept + " THEN 'PNP' END) = 3",
                "length(CASE WHEN " + isKept + " THEN x::STRING END) > 0",
        };
        for (String kept : keptValues) {
            final String[][] cases = {
                    {"count(CASE WHEN " + kept + " THEN 'PNP' END)", "9", "8", "7"},
                    {"count_distinct(CASE WHEN " + kept + " THEN x END)", "9", "8", "7"},
                    {"approx_count_distinct(CASE WHEN " + kept + " THEN x END)", "9", "8", "7"},
                    {"sum(length(CASE WHEN " + kept + " THEN 'PNP' ELSE '' END))", "27", "24", "21"},
                    {"max(CASE WHEN " + kept + " THEN x END)", "8999", "7998", "6997"},
                    {"mode(CASE WHEN " + kept + " THEN x % 1_000 - 990 END)", "9", "8", "7"},
                    {"percentile_disc(CASE WHEN " + kept + " THEN x % 1_000 - 990 END, 0.5)", "9", "8", "7"},
                    {
                            "max(CASE WHEN " + kept + " THEN ts END)",
                            "1970-01-01T02:29:58.000000Z",
                            "1970-01-01T02:13:17.000000Z",
                            "1970-01-01T01:56:36.000000Z"
                    },
            };
            for (String[] c : cases) {
                assertParallelTopK(
                        "SELECT x % 1_000 k, " + c[0] + " c FROM t GROUP BY k ORDER BY c DESC LIMIT 3",
                        "k\tc\n999\t" + c[1] + "\n998\t" + c[2] + "\n997\t" + c[3] + "\n",
                        c[0].endsWith("ts END)")
                );
            }
        }
    }

    @Test
    public void testStringCaseAsCoalesceVarcharKey() throws Exception {
        assertGroupBy(
                "SELECT coalesce(CASE WHEN x % 2 = 0 THEN 'W'::VARCHAR END, CASE WHEN x % 3 = 0 THEN 'PNP' ELSE 'QQ' END) k, count() FROM t GROUP BY k ORDER BY k",
                """
                        k\tcount
                        PNP\t100000
                        QQ\t200000
                        W\t300000
                        """
        );
    }

    @Test
    public void testStringCaseCountNextToParallelTopKKey() throws Exception {
        // the top-K orders by the key, which every worker reads through one shared function, while
        // x::STRING makes every worker aggregate through its own copy of count()
        assertParallelTopK(
                "SELECT x % 1_000 k, count(CASE WHEN x - x % 1_000 < (x % 1_000 - 990) * 1_000 THEN x::STRING END) c FROM t GROUP BY k ORDER BY k DESC LIMIT 3",
                """
                        k\tc
                        999\t9
                        998\t8
                        997\t7
                        """,
                false
        );
    }

    @Test
    public void testStringCaseInVarcharCaseAggregateArgument() throws Exception {
        // 300_000 x 'W' + 100_000 x 'PNP' + 200_000 x 'QQQQ'
        assertParallel(
                "SELECT sum(length(CASE WHEN x % 2 = 0 THEN 'W'::VARCHAR ELSE CASE WHEN x % 3 = 0 THEN 'PNP' ELSE 'QQQQ' END END)) FROM t",
                ASYNC_GROUP_BY,
                new String[]{"Group By", "Table Scan"},
                false,
                "sum\n1400000\n"
        );
    }

    @Test
    public void testStringCaseInVarcharCaseFilter() throws Exception {
        assertFilter(
                "SELECT count() FROM t WHERE length(CASE WHEN x % 2 = 0 THEN 'W'::VARCHAR ELSE CASE WHEN x % 3 = 0 THEN 'PNP' ELSE 'QQQQ' END END) = 3",
                100_000
        );
    }

    @Test
    public void testStringCaseInVarcharCaseKey() throws Exception {
        assertGroupBy(
                "SELECT CASE WHEN x % 2 = 0 THEN 'W'::VARCHAR ELSE CASE WHEN x % 3 = 0 THEN 'PNP' END END k, count() FROM t GROUP BY k ORDER BY k",
                """
                        k\tcount
                        \t200000
                        PNP\t100000
                        W\t300000
                        """
        );
    }

    @Test
    public void testStringCaseInVarcharSwitchKey() throws Exception {
        assertGroupBy(
                "SELECT CASE x % 2 WHEN 0 THEN 'W'::VARCHAR ELSE CASE WHEN x % 3 = 0 THEN 'PNP' END END k, count() FROM t GROUP BY k ORDER BY k",
                """
                        k\tcount
                        \t200000
                        PNP\t100000
                        W\t300000
                        """
        );
    }

    @Test
    public void testStringCaseOverBindVariablesSharedByWorkers() throws Exception {
        // The CASE over typed bind variables is thread-safe, so every worker reads the one filter,
        // and each run reads the values bound for it as VARCHAR. 'né' takes 3 bytes, like 'PNP'.
        final WorkerPool pool = new TestWorkerPool(4, TestUtils.getWorkerPoolMode(TestUtils.generateRandom(LOG)));
        TestUtils.execute(
                pool,
                (engine, compiler, sqlExecutionContext) -> {
                    sqlExecutionContext.setJitMode(SqlJitMode.JIT_MODE_DISABLED);
                    engine.execute(
                            "CREATE TABLE t AS (SELECT x, timestamp_sequence(0, 1_000_000) ts FROM long_sequence(" + ROW_COUNT + ")) TIMESTAMP(ts) PARTITION BY DAY",
                            sqlExecutionContext
                    );
                    final BindVariableService bindVariableService = sqlExecutionContext.getBindVariableService();
                    bindVariableService.clear();
                    bindVariableService.setStr("a", "PNP");
                    bindVariableService.setStr("b", "QQQQ");
                    final String query = "SELECT count() FROM t WHERE length_bytes(CASE WHEN x % 3 = 0 THEN :a ELSE :b END) = 3";
                    try (RecordCursorFactory factory = compiler.compile(query, sqlExecutionContext).getRecordCursorFactory()) {
                        // AsyncFilterAtom is a LEGACY parallel filter internal; BATCH evaluates the same bind variables without it.
                        if (sqlExecutionContext.getQueryEngine() == QueryEngine.LEGACY) {
                            final AsyncFilterAtom atom = (AsyncFilterAtom) TestUtils.findAtom(factory, query);
                            Assert.assertSame(atom.getFilter(-1), atom.getFilter(0));
                        }
                        // a, b and the rows of 3 bytes: the multiples of 3 are a third of the rows
                        final Object[][] runs = {
                                {"PNP", "QQQQ", 200_000L},
                                {"né", "QQQQ", 200_000L},
                                {"QQQQ", "né", 400_000L},
                                {null, "né", 400_000L},
                                {"", "QQQQ", 0L},
                        };
                        for (Object[] run : runs) {
                            bindVariableService.setStr("a", (String) run[0]);
                            bindVariableService.setStr("b", (String) run[1]);
                            try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                                Assert.assertTrue(cursor.hasNext());
                                Assert.assertEquals(run[0] + "/" + run[1], (long) run[2], cursor.getRecord().getLong(0));
                            }
                        }
                    }
                },
                configuration,
                LOG
        );
    }

    @Test
    public void testStringCaseReadAsVarcharInAggregateArgument() throws Exception {
        // 200_000 x 'PNP' + 400_000 x 'QQQQ'
        assertParallel(
                "SELECT sum(length_bytes(CASE WHEN x % 3 = 0 THEN 'PNP' ELSE 'QQQQ' END)) FROM t",
                ASYNC_GROUP_BY,
                new String[]{"Group By", "Table Scan"},
                false,
                "sum\n2200000\n"
        );
    }

    @Test
    public void testStringCaseReadAsVarcharInFilter() throws Exception {
        assertFilter("SELECT count() FROM t WHERE length_bytes(CASE WHEN x % 3 = 0 THEN 'PNP' ELSE 'QQQQ' END) = 3", 200_000);
    }

    @Test
    public void testVarcharCaseAsSwitchOperand() throws Exception {
        // the switch reads its VARCHAR operand as a STRING; a non-ASCII value takes the sink
        assertGroupBy(
                "SELECT CASE (CASE WHEN x % 2 = 0 THEN 'Wéé'::VARCHAR ELSE 'Qñ'::VARCHAR END) WHEN 'Wéé' THEN 1 ELSE 2 END k, count() FROM t GROUP BY k ORDER BY k",
                """
                        k\tcount
                        1\t300000
                        2\t300000
                        """
        );
    }

    @Test
    public void testVarcharCaseReadAsStringInFilter() throws Exception {
        // a non-ASCII VARCHAR converts to UTF-16 through the sink; an ASCII one is a view
        assertFilter("SELECT count() FROM t WHERE starts_with(CASE WHEN x % 2 = 0 THEN 'Wéé'::VARCHAR ELSE 'Qñ'::VARCHAR END, 'W')", 300_000);
    }

    private void assertFilter(String query, long expectedCount) throws Exception {
        assertParallel(query, ASYNC_FILTER, new String[]{"Group By", "Table Scan", "filter:"}, false, "count\n" + expectedCount + "\n");
    }

    // 1_000 groups in a sharded map, over the top-K threshold, so the top-K runs one task per shard.
    private void assertParallelTopK(String query, String expected, boolean expectsDescTimestamp) throws Exception {
        setProperty(PropertyKey.CAIRO_SQL_PARALLEL_GROUPBY_SHARDING_THRESHOLD, 1);
        setProperty(PropertyKey.CAIRO_SQL_PARALLEL_GROUPBY_TOP_K_THRESHOLD, 10);
        assertParallel(query, ASYNC_GROUP_BY, new String[]{"Top K", "Group By", "Table Scan"}, true, expected, true, expectsDescTimestamp);
    }

    // Only the per-shard top-K takes lists from the atom; the single-threaded top-K fills the caller's list.
    private static void assertTopKRunsOnShards(CairoEngine engine, SqlExecutionContext sqlExecutionContext, String query) throws SqlException {
        try (RecordCursorFactory factory = engine.select(query, sqlExecutionContext)) {
            try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                Assert.assertTrue(query, cursor.hasNext());
            }
            final AsyncGroupByAtom atom = (AsyncGroupByAtom) TestUtils.findAtom(factory, query);
            boolean hasList = atom.getOwnerLongTopKList() != null;
            final ObjList<DirectLongLongSortedList> workerLists = atom.getPerWorkerLongTopKLists();
            for (int i = 0, n = workerLists.size(); i < n; i++) {
                hasList |= workerLists.getQuick(i) != null;
            }
            Assert.assertTrue("top-K ran on one thread: " + query, hasList);
        }
    }

    private void assertGroupBy(String query, String expected) throws Exception {
        assertParallel(query, ASYNC_GROUP_BY, new String[]{"Sort", "Group By", "Table Scan"}, true, expected);
    }

    private void assertParallel(String query, String planFragment, String[] batchPlanFragments, boolean supportsRandomAccess, String expected) throws Exception {
        assertParallel(query, planFragment, batchPlanFragments, supportsRandomAccess, expected, false, false);
    }

    private void assertParallel(
            String query,
            String planFragment,
            String[] batchPlanFragments,
            boolean supportsRandomAccess,
            String expected,
            boolean expectsParallelTopK,
            boolean expectsDescTimestamp
    ) throws Exception {
        final WorkerPool pool = new TestWorkerPool(4, TestUtils.getWorkerPoolMode(TestUtils.generateRandom(LOG)));
        TestUtils.execute(
                pool,
                (engine, _, sqlExecutionContext) -> {
                    // the functions under test are not JIT-compiled; keep the filter in Java
                    sqlExecutionContext.setJitMode(SqlJitMode.JIT_MODE_DISABLED);
                    engine.execute(
                            "CREATE TABLE IF NOT EXISTS t AS (SELECT x, timestamp_sequence(0, 1_000_000) ts FROM long_sequence(" + ROW_COUNT + ")) TIMESTAMP(ts) PARTITION BY DAY",
                            sqlExecutionContext
                    );
                    final QueryAssertion assertion = assertQuery(query)
                            .withEngine(engine)
                            .withContext(sqlExecutionContext)
                            .noLeakCheck()
                            .supportsRandomAccess(supportsRandomAccess)
                            .expectSize()
                            .withPlanContaining(planFragment)
                            .withBatchPlanContaining(batchPlanFragments);
                    if (expectsDescTimestamp) {
                        // the sort on a TIMESTAMP column makes it the designated timestamp of the result
                        assertion.timestampDesc("c");
                    }
                    assertion.returns(expected);
                    // AsyncGroupByAtom sharded top-K list check inspects LEGACY parallel GroupBy internals.
                    if (expectsParallelTopK && sqlExecutionContext.getQueryEngine() == QueryEngine.LEGACY) {
                        assertTopKRunsOnShards(engine, sqlExecutionContext, query);
                    }
                },
                configuration,
                LOG
        );
    }
}
