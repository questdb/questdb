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
import io.questdb.cairo.SqlJitMode;
import io.questdb.mp.WorkerPool;
import io.questdb.test.AbstractCairoTest;
import io.questdb.test.mp.TestWorkerPool;
import io.questdb.test.tools.TestUtils;
import org.junit.Before;
import org.junit.Test;

/**
 * Parallel queries over string-like functions that the engine reads in a type other than
 * their own. STRING, VARCHAR, SYMBOL and CHAR functions convert such reads through
 * per-instance sinks, so the engine must give every worker its own function instance.
 * A shared instance returns values that mix the bytes of several rows.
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
    public void testStringCaseInVarcharCaseAggregateArgument() throws Exception {
        // 300_000 x 'W' + 100_000 x 'PNP' + 200_000 x 'QQQQ'
        assertParallel(
                "SELECT sum(length(CASE WHEN x % 2 = 0 THEN 'W'::VARCHAR ELSE CASE WHEN x % 3 = 0 THEN 'PNP' ELSE 'QQQQ' END END)) FROM t",
                ASYNC_GROUP_BY,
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
    public void testStringCaseCountInParallelTopK() throws Exception {
        // 1_000 groups in a sharded map, over the top-K threshold, so the top-K runs on the workers.
        // Group k holds x = k + 1_000 * j; the CASE keeps j < k - 990: 9, 8 and 7 rows for the top keys.
        setProperty(PropertyKey.CAIRO_SQL_PARALLEL_GROUPBY_SHARDING_THRESHOLD, 1);
        setProperty(PropertyKey.CAIRO_SQL_PARALLEL_GROUPBY_TOP_K_THRESHOLD, 10);
        assertParallel(
                "SELECT x % 1_000 k, count(CASE WHEN x - x % 1_000 < (x % 1_000 - 990) * 1_000 THEN 'PNP' END) c FROM t GROUP BY k ORDER BY c DESC LIMIT 3",
                ASYNC_GROUP_BY,
                true,
                """
                        k\tc
                        999\t9
                        998\t8
                        997\t7
                        """
        );
    }

    @Test
    public void testStringCaseReadAsVarcharInAggregateArgument() throws Exception {
        // 200_000 x 'PNP' + 400_000 x 'QQQQ'
        assertParallel(
                "SELECT sum(length_bytes(CASE WHEN x % 3 = 0 THEN 'PNP' ELSE 'QQQQ' END)) FROM t",
                ASYNC_GROUP_BY,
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
        assertParallel(query, ASYNC_FILTER, false, "count\n" + expectedCount + "\n");
    }

    private void assertGroupBy(String query, String expected) throws Exception {
        assertParallel(query, ASYNC_GROUP_BY, true, expected);
    }

    private void assertParallel(String query, String planFragment, boolean supportsRandomAccess, String expected) throws Exception {
        final WorkerPool pool = new TestWorkerPool(4, TestUtils.getWorkerPoolMode(TestUtils.generateRandom(LOG)));
        TestUtils.execute(
                pool,
                (engine, _, sqlExecutionContext) -> {
                    // the functions under test are not JIT-compiled; keep the filter in Java
                    sqlExecutionContext.setJitMode(SqlJitMode.JIT_MODE_DISABLED);
                    engine.execute(
                            "CREATE TABLE t AS (SELECT x, timestamp_sequence(0, 1_000_000) ts FROM long_sequence(" + ROW_COUNT + ")) TIMESTAMP(ts) PARTITION BY DAY",
                            sqlExecutionContext
                    );
                    assertQuery(query)
                            .withEngine(engine)
                            .withContext(sqlExecutionContext)
                            .noLeakCheck()
                            .supportsRandomAccess(supportsRandomAccess)
                            .expectSize()
                            .withPlanContaining(planFragment)
                            .returns(expected);
                },
                configuration,
                LOG
        );
    }
}
