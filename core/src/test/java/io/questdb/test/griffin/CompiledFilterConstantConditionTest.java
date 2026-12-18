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
import io.questdb.cairo.CairoConfiguration;
import io.questdb.cairo.CairoConfigurationWrapper;
import io.questdb.cairo.SqlJitMode;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.griffin.SqlCompiler;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.engine.table.LatestByCompiledFilter;
import io.questdb.griffin.engine.table.parquet.ParquetPartitionDecoder;
import io.questdb.griffin.engine.table.parquet.RowGroupBuffers;
import io.questdb.jit.JitUtil;
import io.questdb.std.DirectIntList;
import io.questdb.std.Numbers;
import io.questdb.std.Rnd;
import io.questdb.std.datetime.microtime.Micros;
import io.questdb.std.str.StringSink;
import io.questdb.test.AbstractCairoTest;
import io.questdb.test.QueryAssertion;
import io.questdb.test.tools.TestUtils;
import org.junit.Assert;
import org.junit.Assume;
import org.junit.Before;
import org.junit.Test;

import java.util.concurrent.atomic.AtomicLong;
import java.util.function.UnaryOperator;

public class CompiledFilterConstantConditionTest extends AbstractCairoTest {
    private static final int[] ALL_KEYS = {1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12};
    private static final String[] COLUMN_CONDITIONS = {
            "s = 'a'", "'b' = s", "s != 'c'", "s IN ('a', 'b')", "s NOT IN ('a', 'b')", "t = 'odd'", "t IN ('even')",
            "q > 50", "70 >= q", "q = 100", "q != 30", "k IN (1, 2, 3, 12)", "k < 4", "ts >= '2024-01-02'", "ts < '2024-01-01T12'",
    };
    private static final String[] CONSTANT_CONDITIONS = {
            "'*' IN ('*')", "'*' IN ('x', 'y')", "'*' NOT IN ('x', 'y')", "'*' IN ('x', NULL)", "NULL IN ('x')", "NULL = NULL",
            "NULL != NULL", "1 = 1", "1 = 2", "2 > 1", "1 + 1 = 3", "'a' < 'b'", "'a' = 'b'", "5 BETWEEN 1 AND 10",
            "5 BETWEEN 6 AND 7", "'abc' LIKE 'a%'", "'abc' LIKE 'b%'", "true", "false",
    };
    private static final int[] JIT_MODES = {SqlJitMode.JIT_MODE_ENABLED, SqlJitMode.JIT_MODE_FORCE_SCALAR, SqlJitMode.JIT_MODE_DISABLED};

    @Before
    public void setUp() {
        Assume.assumeTrue(JitUtil.isJitSupported());
        super.setUp();
    }

    @Test
    public void testBindVariable() throws Exception {
        assertMemoryLeak(() -> {
            createTable();
            bindVariableService.clear();
            bindVariableService.setStr(0, "a");
            try (RecordCursorFactory factory = select("SELECT k FROM x WHERE '*' IN ('x', 'y') OR s = $1")) {
                Assert.assertTrue(factory.usesCompiledFilter());
                assertFactory(factory).withContext(sqlExecutionContext).returns(rows(1, 5, 9));
                bindVariableService.setStr(0, "b");
                assertFactory(factory).withContext(sqlExecutionContext).returns(rows(2, 6, 10));
            }
            bindVariableService.clear();
            bindVariableService.setInt(0, 1);
            try (RecordCursorFactory factory = select("SELECT k FROM x WHERE $1 = 1 OR s = 'a'")) {
                assertFactory(factory).withContext(sqlExecutionContext).returns(rows(ALL_KEYS));
                bindVariableService.setInt(0, 2);
                assertFactory(factory).withContext(sqlExecutionContext).returns(rows(1, 5, 9));
            }
        });
    }

    @Test
    public void testConstantConditionDecidesItsAndOrOr() throws Exception {
        assertMemoryLeak(() -> {
            createTable();
            assertFilter("s = 'a' AND ('*' IN ('*') OR q > 50)", true, 1, 5, 9);
            assertFilter("(true OR q > 50) AND s = 'a'", true, 1, 5, 9);
            assertFilter("(q > 50 OR 'a' < 'b') AND s = 'a'", true, 1, 5, 9);
            assertFilter("(false AND q > 50) OR s = 'a'", true, 1, 5, 9);
            assertFilter("('*' IN ('x', 'y') AND q > 50) OR s = 'a'", true, 1, 5, 9);
            assertFilter("s = 'a' OR (q > 50 AND 1 = 2)", true, 1, 5, 9);
            assertFilter("s = 'a' AND ('*' IN ('x') OR q > 50)", true, 9);
            assertFilter("s IN ('a', 'b') AND ('*' IN ('*') OR t IN ('*')) AND q > 50", true, 6, 9, 10);
        });
    }

    @Test
    public void testConstantConditionUnderAnd() throws Exception {
        assertMemoryLeak(() -> {
            createTable();
            assertFilter("'*' IN ('*') AND s = 'a'", true, 1, 5, 9);
            assertFilter("s = 'a' AND '*' IN ('*')", true, 1, 5, 9);
            assertFilter("true AND s = 'a'", true, 1, 5, 9);
            assertFilter("1 = 1 AND s = 'a'", true, 1, 5, 9);
            assertFilter("2 > 1 AND s = 'a'", true, 1, 5, 9);
            assertFilter("1 + 1 = 2 AND s = 'a'", true, 1, 5, 9);
            assertFilter("NOT ('*' IN ('x', 'y')) AND s = 'a'", true, 1, 5, 9);
            assertFilter("'*' NOT IN ('x', 'y') AND s = 'a'", true, 1, 5, 9);
            assertFilter("5 BETWEEN 1 AND 10 AND s = 'a'", true, 1, 5, 9);
            assertFilter("'abc' LIKE 'a%' AND s = 'a'", true, 1, 5, 9);
            assertFilter("s = 'a' AND 'a' < 'b' AND q > 50", true, 9);
            assertFilter("'*' IN ('*') AND s = 'a' AND 1 = 1 AND q > 50 AND true", true, 9);
        });
    }

    @Test
    public void testConstantConditionUnderOr() throws Exception {
        assertMemoryLeak(() -> {
            createTable();
            assertFilter("'*' IN ('x', 'y') OR s IN ('a', 'b')", true, 1, 2, 5, 6, 9, 10);
            assertFilter("s IN ('a', 'b') OR '*' IN ('x', 'y')", true, 1, 2, 5, 6, 9, 10);
            assertFilter("false OR q > 50", true, 6, 7, 8, 9, 10, 11, 12);
            assertFilter("'a' = 'b' OR q > 50", true, 6, 7, 8, 9, 10, 11, 12);
            assertFilter("1 = 2 OR q > 50", true, 6, 7, 8, 9, 10, 11, 12);
            assertFilter("1 + 1 = 3 OR q > 50", true, 6, 7, 8, 9, 10, 11, 12);
            assertFilter("NOT ('*' IN ('*')) OR q > 50", true, 6, 7, 8, 9, 10, 11, 12);
            assertFilter("'*' NOT IN ('*') OR q > 50", true, 6, 7, 8, 9, 10, 11, 12);
            assertFilter("5 BETWEEN 6 AND 7 OR q > 50", true, 6, 7, 8, 9, 10, 11, 12);
            assertFilter("'abc' LIKE 'b%' OR q > 50", true, 6, 7, 8, 9, 10, 11, 12);
            assertFilter("'*' IN ('x') OR 'y' IN ('z') OR s = 'a'", true, 1, 5, 9);
            assertFilter("'*' IN ('x', 'y') OR 'a' = s", true, 1, 5, 9);
            assertFilter("50 < q OR 'a' = 'b'", true, 6, 7, 8, 9, 10, 11, 12);
            assertFilter("('*' IN ('a') OR s IN ('a')) AND ('*' IN ('odd') OR t IN ('odd')) AND q > 50", true, 9);
            assertFilter("NOT ('*' IN ('x') OR s = 'a')", true, 2, 3, 4, 6, 7, 8, 10, 11, 12);
        });
    }

    @Test
    public void testCountAndGroupBy() throws Exception {
        assertMemoryLeak(() -> {
            createTable();
            assertQueryUsesJit(
                    "SELECT count() FROM x WHERE '*' IN ('x', 'y') OR s IN ('a', 'b')",
                    "count\n6\n",
                    "Async JIT Filter",
                    q -> q.expectSize().noRandomAccess()
            );
            assertQueryUsesJit(
                    "SELECT t, sum(q) FROM x WHERE '*' IN ('x', 'y') OR s IN ('a', 'b') ORDER BY t",
                    """
                            t\tsum
                            even\t180
                            odd\t150
                            """,
                    "Async JIT Group By",
                    q -> q.expectSize()
            );
            assertQueryUsesJit(
                    "SELECT sum(q) FROM x WHERE s = 'a' AND ('*' IN ('*') OR t IN ('*'))",
                    "sum\n150\n",
                    "Async JIT Group By",
                    q -> q.expectSize().noRandomAccess()
            );
        });
    }

    @Test
    public void testDroppedConditionStillReportsItsErrors() throws Exception {
        assertMemoryLeak(() -> {
            createTable();
            assertErrorAt("SELECT k FROM x WHERE true OR nosuch = 1", "nosuch", "Invalid column: nosuch");
            assertErrorAt("SELECT k FROM x WHERE '*' IN ('*') OR nosuch IN ('*')", "nosuch", "Invalid column: nosuch");
            assertErrorAt("SELECT k FROM x WHERE false AND nosuch = 1", "nosuch", "Invalid column: nosuch");
            assertErrorAt(
                    "SELECT k FROM x WHERE s = 'a' AND ('*' IN ('*') OR length(q) > 1)",
                    "length",
                    "there is no matching function `length` with the argument types: (LONG)"
            );
            assertErrorAt("SELECT k FROM x WHERE (false AND nofunc(q) > 1) OR s = 'a'", "nofunc", "unknown function name: nofunc(LONG)");
            assertErrorAt("SELECT k FROM x WHERE 'a' IN (1) OR s = 'a'", "1)", "cannot compare STRING with type INT");
            assertErrorAt("SELECT k FROM x WHERE 1", "1", "boolean expression expected");
            assertErrorAt("SELECT k FROM x WHERE 1 OR s = 'a'", "1 OR", "expression type mismatch, expected: BOOLEAN, actual: INT");
            assertErrorAt("SELECT k FROM x WHERE 1 + 1 OR s = 'a'", "+", "expression type mismatch, expected: BOOLEAN, actual: INT");
            assertErrorAt(
                    "SELECT k FROM x WHERE 'a' IN (1) OR length(q) > 1",
                    "length",
                    "there is no matching function `length` with the argument types: (LONG)"
            );
            assertErrorAt("SELECT k FROM x WHERE length(q) > 1 OR 'a' IN (1)", "1)", "cannot compare STRING with type INT");
            assertErrorAt(
                    "SELECT k FROM x WHERE 1.0m / 0.0m = 1.0m OR length(q) > 1",
                    "length",
                    "there is no matching function `length` with the argument types: (LONG)"
            );
            assertErrorAt("SELECT k FROM x WHERE length(q) > 1 OR 1.0m / 0.0m = 1.0m", "/", "'/' operation failed");
            assertErrorAt(
                    "SELECT k FROM x WHERE s = 'a' OR ((null AND q) AND '*' IN ('x'))",
                    "null",
                    "expression type mismatch, expected: BOOLEAN, actual: NULL"
            );
            assertErrorAt(
                    "SELECT k FROM x WHERE s = 'a' OR ((null AND (1 = 1)) AND 123)",
                    "123",
                    "expression type mismatch, expected: BOOLEAN, actual: INT"
            );
        });
    }

    @Test
    public void testFilterConstantAsAWhole() throws Exception {
        assertMemoryLeak(() -> {
            createTable();
            for (String filter : new String[]{"'*' IN ('*') OR s = 'a'", "s = 'a' OR NOT ('*' IN ('x', 'y'))", "'*' IN ('*') AND 1 = 1"}) {
                assertQuery("SELECT k FROM x WHERE " + filter).noLeakCheck().expectSize()
                        .withPlanNotContaining("Filter", "filter")
                        .returns(rows(ALL_KEYS));
            }
            for (String filter : new String[]{"'*' IN ('x', 'y') AND s = 'a'", "NOT ('*' IN ('*') OR s = 'a')", "'*' IN ('x') OR 1 = 2"}) {
                assertQuery("SELECT k FROM x WHERE " + filter).noLeakCheck().expectSize()
                        .withPlanContaining("Empty table")
                        .returns("k\n");
            }
        });
    }

    @Test
    public void testFunctionCallAndCast() throws Exception {
        assertMemoryLeak(() -> {
            createTable();
            assertFilter("length('abc') = 3 AND s = 'a'", true, 1, 5, 9);
            assertFilter("3 = length('abc') AND s = 'a'", true, 1, 5, 9);
            assertFilter("length('abc') = 4 OR s = 'a'", true, 1, 5, 9);
            assertFilter("'1'::INT = 1 AND s = 'a'", true, 1, 5, 9);
            assertFilter("'*' IN ('x') OR (length('abc') = 3 AND s = 'a')", true, 1, 5, 9);
            assertFilter("'*' IN ('x', upper('y')) OR s = 'a'", true, 1, 5, 9);
            assertFilter("NOT (s = 'a' AND length('abc') = 3)", true, 2, 3, 4, 6, 7, 8, 10, 11, 12);
            assertFilter("now() > '2020-01-01' AND s = 'a'", false, 1, 5, 9);
            assertFilter("length(s) = 1 AND s = 'a'", false, 1, 5, 9);
        });
    }

    @Test
    public void testLatestOn() throws Exception {
        assertMemoryLeak(() -> {
            createTable();
            final String[] jitFilters = {
                    "'*' IN ('x', 'y') OR s IN ('a', 'b')",
                    "'*' IN ('*') AND s IN ('a', 'b')",
                    "(true OR q > 50) AND s IN ('a', 'b')",
                    "ts >= '2024-01-02' AND ('*' IN ('x', 'y') OR s IN ('a', 'b'))",
            };
            for (String filter : jitFilters) {
                assertQueryUsesJit(
                        "SELECT k FROM x WHERE " + filter + " LATEST ON ts PARTITION BY t",
                        rows(9, 10),
                        "jit: true",
                        q -> q.expectSize()
                );
            }
            try {
                for (int mode : JIT_MODES) {
                    sqlExecutionContext.setJitMode(mode);
                    final String constTrueQuery = "SELECT k FROM x WHERE '*' IN ('*') OR s = 'a' LATEST ON ts PARTITION BY t";
                    assertQuery(constTrueQuery).noLeakCheck().expectSize()
                            .withPlanNotContaining("filter:")
                            .returns(rows(11, 12));
                    try (RecordCursorFactory factory = select(constTrueQuery)) {
                        Assert.assertFalse(factory.usesCompiledFilter());
                    }
                }
            } finally {
                sqlExecutionContext.setJitMode(SqlJitMode.JIT_MODE_ENABLED);
            }

            execute("CREATE TABLE x_idx (k INT, t SYMBOL INDEX, s SYMBOL, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("INSERT INTO x_idx SELECT k, t, s, ts FROM x");
            assertQuery("SELECT k FROM x_idx WHERE t = 'odd' AND ('*' IN ('*') AND s = 'a') LATEST ON ts PARTITION BY t")
                    .noLeakCheck()
                    .withPlanNotContaining("jit: true")
                    .returns(rows(9));
            assertQuery("SELECT k FROM x_idx WHERE '*' IN ('*') OR s IN ('*') LATEST ON ts PARTITION BY t")
                    .noLeakCheck().expectSize()
                    .withPlanNotContaining("LatestByAllIndexed")
                    .withPlanNotContaining("filter:")
                    .returns(rows(11, 12));
            final String intervalIndexedLatestBy = "SELECT k FROM x_idx WHERE ts >= '2024-01-01' LATEST ON ts PARTITION BY t";
            assertQuery(intervalIndexedLatestBy)
                    .noLeakCheck().expectSize()
                    .withPlanNotContaining("LatestByAllIndexed")
                    .returns(rows(11, 12));
            setProperty(PropertyKey.QUERY_WITHIN_LATEST_BY_OPTIMISATION_ENABLED, "true");
            try {
                assertQuery(intervalIndexedLatestBy)
                        .noLeakCheck().expectSize()
                        .withPlanContaining("LatestByAllIndexed")
                        .returns(rows(11, 12));
            } finally {
                setProperty(PropertyKey.QUERY_WITHIN_LATEST_BY_OPTIMISATION_ENABLED, "false");
            }

            execute("CREATE TABLE geo_latest (k INT, g GEOHASH(1c), s SYMBOL, t SYMBOL, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("""
                    INSERT INTO geo_latest VALUES
                      (1, #u, 'a', 'odd',  '2024-01-01T00:00:00.000000Z'),
                      (2, #s, 'b', 'even', '2024-01-01T04:00:00.000000Z'),
                      (3, #s, 'a', 'odd',  '2024-01-02T00:00:00.000000Z'),
                      (4, #u, 'a', 'even', '2024-01-02T04:00:00.000000Z')
                    """);
            execute("CREATE TABLE geo_idx (k INT, g GEOHASH(1c), s SYMBOL, t SYMBOL INDEX, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("INSERT INTO geo_idx SELECT k, g, s, t, ts FROM geo_latest");
            setProperty(PropertyKey.QUERY_WITHIN_LATEST_BY_OPTIMISATION_ENABLED, "true");
            try {
                assertQuery("SELECT k FROM geo_idx WHERE g WITHIN (#u) AND (1 = 2 OR k IN (1, 4)) AND k > 0 LATEST ON ts PARTITION BY t")
                        .noLeakCheck().expectSize()
                        .withPlanNotContaining("jit: true")
                        .returns(rows(1, 4));
            } finally {
                setProperty(PropertyKey.QUERY_WITHIN_LATEST_BY_OPTIMISATION_ENABLED, "false");
            }
            assertQueryUsesJit(
                    "SELECT k FROM geo_latest WHERE ('*' IN ('*') OR g WITHIN (#u)) AND s = 'a' LATEST ON ts PARTITION BY t",
                    rows(3, 4),
                    "jit: true",
                    q -> q.expectSize()
            );
            assertQuery("SELECT k FROM geo_latest WHERE ('*' IN ('x') OR g WITHIN (#u)) AND s = 'a' LATEST ON ts PARTITION BY t")
                    .noLeakCheck().expectSize()
                    .withPlanNotContaining("jit: true")
                    .returns(rows(1, 4));

            assertQueryUsesJit(
                    "SELECT k FROM x WHERE ('*' IN ('*') AND s IN ('a', 'b')) AND (false OR q > 50) LATEST ON ts PARTITION BY s, t",
                    rows(9, 10),
                    "jit: true",
                    q -> q.expectSize()
            );
            execute("CREATE TABLE cfg_latest (b BOOLEAN)");
            execute("INSERT INTO cfg_latest VALUES (true)");
            try {
                for (int mode : new int[]{SqlJitMode.JIT_MODE_ENABLED, SqlJitMode.JIT_MODE_DISABLED}) {
                    sqlExecutionContext.setJitMode(mode);
                    assertQuery("SELECT k FROM x WHERE '*' IN ('x') OR (SELECT b FROM cfg_latest) LATEST ON ts PARTITION BY s, t")
                            .noLeakCheck().expectSize()
                            .returns(rows(9, 10, 11, 12));
                }
            } finally {
                sqlExecutionContext.setJitMode(SqlJitMode.JIT_MODE_ENABLED);
            }
            assertQuery("SELECT k FROM x WHERE '*' IN ('x') AND s = 'a' LATEST ON ts PARTITION BY t")
                    .noLeakCheck().expectSize()
                    .withPlanContaining("Empty table")
                    .returns("k\n");

            execute("CREATE TABLE x_top (k INT, s SYMBOL, t SYMBOL, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("""
                    INSERT INTO x_top VALUES
                      (1, 'a', 'odd',  '2024-01-01T00:00:00.000000Z'),
                      (2, 'b', 'even', '2024-01-01T04:00:00.000000Z')
                    """);
            execute("ALTER TABLE x_top ADD COLUMN extra INT");
            execute("""
                    INSERT INTO x_top VALUES
                      (3, 'a', 'odd',  '2024-01-02T00:00:00.000000Z', 10),
                      (4, 'b', 'even', '2024-01-02T04:00:00.000000Z', 20)
                    """);
            final AtomicLong jitBatches = new AtomicLong();
            final AtomicLong javaFallbackFrames = new AtomicLong();
            LatestByCompiledFilter.setBatchObserverForTesting(new LatestByCompiledFilter.BatchObserver() {
                @Override
                public void onJavaFallbackFrame() {
                    javaFallbackFrames.incrementAndGet();
                }

                @Override
                public void onJitBatch() {
                    jitBatches.incrementAndGet();
                }
            });
            try {
                assertQuery("SELECT k FROM x_top WHERE (true OR extra > 0) AND s = 'a' LATEST ON ts PARTITION BY t")
                        .noLeakCheck().expectSize()
                        .withPlanContaining("jit: true")
                        .returns(rows(3));
                Assert.assertTrue(jitBatches.get() > 0);
                Assert.assertEquals(0, javaFallbackFrames.get());

                jitBatches.set(0);
                javaFallbackFrames.set(0);
                assertQuery("SELECT k FROM x_top WHERE (false OR extra > 0) AND s = 'a' LATEST ON ts PARTITION BY t")
                        .noLeakCheck().expectSize()
                        .withPlanContaining("jit: true")
                        .returns(rows(3));
                Assert.assertTrue(javaFallbackFrames.get() > 0);
            } finally {
                LatestByCompiledFilter.clearBatchObserverForTesting();
            }

            assertQueryUsesJit(
                    "SELECT k FROM x WHERE (k = 1) = (1 = 2 AND q = 20) LATEST ON ts PARTITION BY t",
                    rows(11, 12),
                    "jit: true",
                    q -> q.expectSize()
            );
            assertQueryUsesJit(
                    "SELECT k FROM x WHERE (k = 12) = (1 = 1 OR q = 20) LATEST ON ts PARTITION BY t",
                    rows(12),
                    "jit: true",
                    q -> q.expectSize()
            );
            assertQueryUsesJit(
                    "SELECT k FROM x WHERE k > 0 AND ((k = 1) = (1 = 2 AND q = 20)) LATEST ON ts PARTITION BY t",
                    rows(11, 12),
                    "jit: true",
                    q -> q.expectSize()
            );
        });
    }

    @Test
    public void testNullInConstantCondition() throws Exception {
        assertMemoryLeak(() -> {
            createTable();
            assertFilter("NULL IN ('a') OR s = 'a'", true, 1, 5, 9);
            assertFilter("'*' IN ('a', NULL) OR s = 'a'", true, 1, 5, 9);
            assertFilter("NULL != NULL OR s = 'a'", true, 1, 5, 9);
            assertFilter("1 > NULL OR s = 'a'", true, 1, 5, 9);
            assertFilter("NULL = NULL AND s = 'a'", true, 1, 5, 9);
            assertFilter("NULL IN (NULL) AND s = 'a'", true, 1, 5, 9);
            assertFilter("NULL OR s = 'a'", true, 1, 5, 9);
            assertFilter("(true AND NULL) OR s = 'a'", true, 1, 5, 9);
            assertFilter("(NULL AND true) OR s = 'a'", true, 1, 5, 9);
            assertFilter("(NULL OR false) OR s = 'a'", true, 1, 5, 9);
            assertErrorAt("SELECT k FROM x WHERE NULL", "NULL", "boolean expression expected");
            assertErrorAt("SELECT k FROM x WHERE true AND NULL", "NULL", "boolean expression expected");
        });
    }

    @Test
    public void testOrderByAndLimit() throws Exception {
        assertMemoryLeak(() -> {
            createTable();
            final String from = "SELECT k FROM x WHERE '*' IN ('x', 'y') OR s IN ('a', 'b')";
            assertQueryUsesJit(from + " LIMIT 2", rows(1, 2), "Async JIT Filter", UnaryOperator.identity());
            assertQueryUsesJit(from + " LIMIT -2", rows(9, 10), "Async JIT Filter", q -> q.expectSize());
            assertQueryUsesJit(from + " ORDER BY q DESC LIMIT 2", rows(10, 9), "Async JIT", q -> q.expectSize());
        });
    }

    @Test
    public void testOrderDashboardViews() throws Exception {
        assertMemoryLeak(() -> {
            try {
                createOrderDashboard();
                final String columns = "TransactTime, BTCSOrderID, ClientID, AccountId, ExDestination, BTCSInstrumentID, OrdStatus, OrderQty";
                final String today = "TransactTime >= '2024-01-02' AND TransactTime <= '2024-01-02T12:00:00.000000Z'";
                final String latest = "ORDER BY TransactTime DESC LIMIT 500";

                assertDashboardQuery(
                        "SELECT * FROM orders_dash " + latest,
                        "SELECT " + columns + " FROM orders WHERE " + today + " " + latest,
                        null
                );
                assertDashboardQuery(
                        "DECLARE @from := dateadd('h', -6, now()), @clients := ('CL0', 'CL2'), @exchanges := ('XLON',) SELECT * FROM orders_dash " + latest,
                        "SELECT " + columns + " FROM orders WHERE TransactTime >= '2024-01-02T06:00:00.000000Z' AND TransactTime <= '2024-01-02T12:00:00.000000Z'"
                                + " AND ClientID IN ('CL0', 'CL2') AND ExDestination = 'XLON' " + latest,
                        "Async JIT Filter"
                );
                assertDashboardQuery(
                        "DECLARE @clients := ('CL0', 'CL1', 'CL2'), @accounts := ('AC0', 'AC1'), @exchanges := ('XLON', 'CHIX'), @instruments := ('I1', 'I2', 'I3')"
                                + " SELECT * FROM orders_dash " + latest,
                        "SELECT " + columns + " FROM orders WHERE " + today + " AND ClientID IN ('CL0', 'CL1', 'CL2') AND AccountId IN ('AC0', 'AC1')"
                                + " AND ExDestination IN ('XLON', 'CHIX') AND BTCSInstrumentID IN ('I1', 'I2', 'I3') " + latest,
                        "Async JIT Filter"
                );

                final String blotter = "SELECT * FROM (SELECT " + columns + " FROM orders WHERE TransactTime >= '2024-01-02'";
                assertDashboardQuery(
                        "SELECT * FROM orders_blotter " + latest,
                        blotter + " LATEST ON TransactTime PARTITION BY BTCSOrderID) " + latest,
                        null
                );
                assertDashboardQuery(
                        "DECLARE @clients := ('CL0',), @statuses := ('NEW', 'PARTIALLY_FILLED') SELECT * FROM orders_blotter " + latest,
                        blotter + " AND ClientID = 'CL0' LATEST ON TransactTime PARTITION BY BTCSOrderID)"
                                + " WHERE OrdStatus IN ('NEW', 'PARTIALLY_FILLED') " + latest,
                        "jit: true"
                );
                assertDashboardQuery(
                        "DECLARE @clients := ('CL0', 'CL2'), @accounts := ('AC1',) SELECT * FROM orders_blotter " + latest,
                        blotter + " AND ClientID IN ('CL0', 'CL2') AND AccountId = 'AC1' LATEST ON TransactTime PARTITION BY BTCSOrderID) " + latest,
                        "jit: true"
                );
            } finally {
                setCurrentMicros(-1);
            }
        });
    }

    @Test
    public void testParquetAdaptivePatternResetsFoldedBoolean() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE p (k INT, s SYMBOL INDEX, q LONG, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("""
                    INSERT INTO p VALUES
                      (1, 'a1', 10, '2024-01-01T00:00:00.000000Z'),
                      (2, 'a2', 20, '2024-01-01T01:00:00.000000Z'),
                      (3, 'a3', 30, '2024-01-01T02:00:00.000000Z'),
                      (4, 'b1', 40, '2024-01-01T03:00:00.000000Z'),
                      (5, 'b2', 50, '2024-01-02T00:00:00.000000Z')
                    """);
            execute("ALTER TABLE p CONVERT PARTITION TO PARQUET WHERE ts < '2024-01-02'");
            final String victim = "SELECT k FROM p WHERE s LIKE 'a%' AND q > 10";
            assertQuery(victim).noLeakCheck().assertsPlanContaining("AdaptiveSymbolPattern", "Async Filter");
            try (SqlCompiler compiler = engine.getSqlCompiler()) {
                assertQuery("SELECT k FROM p WHERE 1 = 1 OR q > 10")
                        .withCompiler(compiler).noLeakCheck().expectSize().returns(rows(1, 2, 3, 4, 5));
                assertQuery(victim)
                        .withCompiler(compiler).noLeakCheck().returns(rows(2, 3));
                assertQuery("SELECT k FROM p WHERE q > 10 OR 1 = 1")
                        .withCompiler(compiler).noLeakCheck().expectSize().returns(rows(1, 2, 3, 4, 5));
                assertQuery(victim)
                        .withCompiler(compiler).noLeakCheck().returns(rows(2, 3));
            }
        });
    }

    @Test
    public void testParquetSkipsConstantEliminatedColumns() throws Exception {
        final AtomicLong decodedCols = new AtomicLong();
        final CairoConfiguration parquetCountingConfig = new CairoConfigurationWrapper(configuration) {
            @Override
            public ParquetPartitionDecoder newParquetPartitionDecoder() {
                return new ParquetPartitionDecoder() {
                    @Override
                    public int decodeRowGroup(RowGroupBuffers rowGroupBuffers, DirectIntList columns, int rowGroupIndex, int rowLo, int rowHi) {
                        long mask = 0;
                        for (long i = 0, n = columns.size(); i < n; i += 2) {
                            mask |= 1L << columns.get(i);
                        }
                        decodedCols.getAndAccumulate(mask, (a, b) -> a | b);
                        return super.decodeRowGroup(rowGroupBuffers, columns, rowGroupIndex, rowLo, rowHi);
                    }
                };
            }
        };
        assertMemoryLeak(() -> TestUtils.execute(
                null,
                (engine, compiler, ctx) -> {
                    engine.execute("""
                            CREATE TABLE orders AS (
                              SELECT ('C' || (x % 100))::SYMBOL client,
                                     ('A' || (x % 50))::SYMBOL account,
                                     ('X' || (x % 5))::SYMBOL exchange,
                                     ('I' || (x % 20))::SYMBOL instrument,
                                     x qty,
                                     x * 2 qty2,
                                     timestamp_sequence('2024-01-01', 1_000_000) ts
                              FROM long_sequence(200)
                            ) TIMESTAMP(ts) PARTITION BY DAY
                            """, ctx);
                    engine.execute("INSERT INTO orders VALUES ('C999', 'A999', 'X9', 'I999', 0, 0, '2024-01-02T00:00:00.000000Z')", ctx);
                    engine.execute("ALTER TABLE orders CONVERT PARTITION TO PARQUET WHERE ts < '2024-01-02'", ctx);
                    assertQuery("SELECT name, isParquet FROM table_partitions('orders')")
                            .withEngine(engine)
                            .withContext(ctx)
                            .noLeakCheck()
                            .expectSize()
                            .noRandomAccess()
                            .returns("""
                                    name\tisParquet
                                    2024-01-01\ttrue
                                    2024-01-02\tfalse
                                    """);

                    final String optFilter = "('*' IN ('*') AND ('*' IN ('C0') OR client = 'C0'))"
                            + " AND ('*' IN ('*') OR account IN ('*'))"
                            + " AND (exchange IN ('*') OR '*' IN ('*'))"
                            + " AND ('*' IN ('*') OR instrument IN ('*'))";
                    final String rhsOrFilter = "(client = 'C0' OR '*' IN ('x'))"
                            + " AND ('*' IN ('*') OR account IN ('*'))";
                    // client IN (...) keeps its operands in args, which the subtree walk must push onto the stack
                    final String argsOrFilter = "client IN ('C0', 'C1') OR (qty > 1000 AND ('*' IN ('*') OR account IN ('*')))";
                    final String argsAndFilter = "(client IN ('C0', 'C1') OR qty > 1000)"
                            + " AND (qty > 0 OR ('*' IN ('x') AND account IN ('*')))";
                    final String javaFallbackFilter = "length(client) = 2 AND client = 'C0'"
                            + " AND ('*' IN ('*') OR account IN ('*'))"
                            + " AND ('*' IN ('*') OR exchange IN ('*'))"
                            + " AND ('*' IN ('*') OR instrument IN ('*'))";

                    final long clientBit = 1L;
                    final long eliminatedBits = (1L << 1) | (1L << 2) | (1L << 3);

                    final String[][] cases = {
                            {"SELECT count() FROM orders WHERE " + optFilter, "count\n2\n", "Async JIT Filter"},
                            {"SELECT count() FROM orders WHERE " + rhsOrFilter, "count\n2\n", "Async JIT Filter"},
                            {"SELECT count() FROM orders WHERE " + argsOrFilter, "count\n4\n", "Async JIT Filter"},
                            {"SELECT count() FROM orders WHERE " + argsAndFilter, "count\n4\n", "Async JIT Filter"},
                            {"SELECT sum(qty) s FROM orders WHERE " + optFilter, "s\n300\n", "Async JIT Group By"},
                            {"SELECT client, qty FROM orders WHERE " + optFilter + " ORDER BY qty DESC LIMIT 5", "client\tqty\nC0\t200\nC0\t100\n", "Async JIT Top K"},
                            {"SELECT sum(qty) s FROM orders WHERE " + javaFallbackFilter, "s\n300\n", "Async Group By"},
                    };

                    for (String[] testCase : cases) {
                        decodedCols.set(0);
                        final QueryAssertion assertion = assertQuery(testCase[0])
                                .withEngine(engine)
                                .withContext(ctx)
                                .noLeakCheck()
                                .expectSize()
                                .withPlanContaining(testCase[2]);
                        (testCase[0].contains("LIMIT") ? assertion : assertion.noRandomAccess()).returns(testCase[1]);
                        final long mask = decodedCols.get();
                        Assert.assertNotEquals(testCase[0], 0L, mask & clientBit);
                        Assert.assertEquals(testCase[0] + " mask=" + Long.toBinaryString(mask), 0L, mask & eliminatedBits);
                    }

                    decodedCols.set(0);
                    assertQuery("SELECT count() FROM orders WHERE (qty = 100) = (1 = 2 AND qty2 = 20)")
                            .withEngine(engine)
                            .withContext(ctx)
                            .noLeakCheck()
                            .expectSize()
                            .noRandomAccess()
                            .withPlanContaining("Async JIT Filter")
                            .returns("count\n200\n");
                    Assert.assertNotEquals(0L, decodedCols.get() & (1L << 5));

                    engine.execute("""
                            CREATE TABLE orders_idx AS (
                              SELECT ('a' || (x % 5))::SYMBOL client,
                                     x qty,
                                     timestamp_sequence('2024-01-01', 1_000_000) ts
                              FROM long_sequence(100)
                            ), INDEX(client) TIMESTAMP(ts) PARTITION BY DAY
                            """, ctx);
                    engine.execute("INSERT INTO orders_idx VALUES ('b0', 0, '2024-01-02T00:00:00.000000Z')", ctx);
                    engine.execute("ALTER TABLE orders_idx CONVERT PARTITION TO PARQUET WHERE ts < '2024-01-02'", ctx);
                    final String[] absorbingPatternQueries = {
                            "SELECT count() FROM orders_idx WHERE client LIKE 'a%' AND ('*' IN ('*') OR qty > 10)",
                            "SELECT count() FROM orders_idx WHERE client LIKE 'a%' AND (qty > 10 OR '*' IN ('*'))",
                    };
                    for (String query : absorbingPatternQueries) {
                        decodedCols.set(0);
                        assertQuery(query)
                                .withEngine(engine)
                                .withContext(ctx)
                                .noLeakCheck()
                                .expectSize()
                                .noRandomAccess()
                                .withPlanContaining("AdaptiveSymbolPattern", "Async Filter")
                                .returns("count\n100\n");
                        Assert.assertNotEquals(query, 0L, decodedCols.get() & 1L);
                        Assert.assertEquals(query, 0L, decodedCols.get() & (1L << 1));
                    }
                },
                parquetCountingConfig,
                LOG
        ));
    }

    @Test
    public void testRandomFilters() throws Exception {
        assertMemoryLeak(() -> {
            createTable();
            final Rnd rnd = TestUtils.generateRandom(LOG);
            final StringSink expected = new StringSink();
            try {
                for (int i = 0; i < 200; i++) {
                    final String query = "SELECT k FROM x WHERE " + randomCondition(rnd, 3);
                    sqlExecutionContext.setParallelFilterEnabled(false);
                    printSql(query, expected);
                    sqlExecutionContext.setParallelFilterEnabled(true);
                    for (int mode : JIT_MODES) {
                        sqlExecutionContext.setJitMode(mode);
                        final QueryAssertion q = assertQuery(query).noLeakCheck().inferRandomAccess().sizeMayVary();
                        (mode == SqlJitMode.JIT_MODE_DISABLED ? q : q.withPlanNotContaining("Async Filter")).returns(expected);
                    }
                }
            } finally {
                sqlExecutionContext.setJitMode(SqlJitMode.JIT_MODE_ENABLED);
                sqlExecutionContext.setParallelFilterEnabled(configuration.isSqlParallelFilterEnabled());
            }
        });
    }

    @Test
    public void testSubQueryCondition() throws Exception {
        assertMemoryLeak(() -> {
            createTable();
            assertFilter("s = 'a' AND (SELECT k > 0 FROM x LIMIT 1)", false, 1, 5, 9);
            assertFilter("('*' IN ('x', 'y') OR s = 'a') AND (SELECT k > 0 FROM x LIMIT 1)", false, 1, 5, 9);
            assertFilter("('*' IN ('*') OR s = 'a') AND q > 50 AND (SELECT k > 0 FROM x LIMIT 1)", false, 6, 7, 8, 9, 10, 11, 12);
            assertFilter("s = 'a' AND (SELECT k > 100 FROM x LIMIT 1)", false);
        });
    }

    @Test
    public void testSubQueryCteUnionAndJoin() throws Exception {
        assertMemoryLeak(() -> {
            createTable();
            assertQueryUsesJit(
                    "SELECT k FROM (SELECT k, s FROM x) WHERE '*' IN ('x', 'y') OR s = 'a'",
                    rows(1, 5, 9),
                    "Async JIT Filter",
                    UnaryOperator.identity()
            );
            assertQueryUsesJit(
                    "WITH c AS (SELECT k FROM x WHERE '*' IN ('*') AND s = 'a') SELECT k FROM c",
                    rows(1, 5, 9),
                    "Async JIT Filter",
                    UnaryOperator.identity()
            );
            final String union = "SELECT k FROM x WHERE '*' IN ('x', 'y') OR s = 'a' UNION ALL SELECT k FROM x WHERE '*' IN ('*') AND s = 'b'";
            assertQuery(union).noLeakCheck().noRandomAccess()
                    .withPlanContaining("Async JIT Filter")
                    .withPlanNotContaining("Async Filter")
                    .returns(rows(1, 5, 9, 2, 6, 10));
            final String join = "SELECT a.k FROM x a JOIN x b ON a.k = b.k WHERE ('*' IN ('x', 'y') OR a.s = 'a') AND ('*' IN ('*') AND b.q > 50)";
            assertQuery(join).noLeakCheck().noRandomAccess()
                    .withPlanContaining("Async JIT Filter")
                    .withPlanNotContaining("Async Filter")
                    .returns(rows(9));

            final String rightJoinTrueOr = "SELECT a.k, b.k FROM x a RIGHT JOIN x b ON a.k = b.k WHERE a.s = 'a' AND ('*' IN ('*') OR a.q > 50) ORDER BY b.k";
            final String rightJoinTrueOrExpected = """
                    k\tk1
                    1\t1
                    5\t5
                    9\t9
                    """;
            final String rightJoinSubqueryConst = "SELECT a.k, b.k FROM (SELECT * FROM x WHERE '*' IN ('*')) a RIGHT JOIN x b ON a.k = b.k WHERE a.s = 'a' ORDER BY b.k";
            final String rightJoinFalseAnd = "SELECT a.k, b.k FROM x a RIGHT JOIN x b ON a.k = b.k WHERE a.s = 'a' AND ('*' IN ('x') OR (a.q > 50 AND false)) ORDER BY b.k";
            final String fullJoinTrueOr = "SELECT a.k, b.k FROM x a FULL JOIN x b ON a.k = b.k WHERE a.s = 'a' AND ('*' IN ('*') OR a.q > 50) ORDER BY a.k";
            final String rightJoinCondJit = "SELECT a.k, b.k FROM (SELECT * FROM x) a RIGHT JOIN (SELECT k + 1 k FROM x) b ON a.k = b.k WHERE a.k = $1 AND ('*' IN ('*') OR a.q > 50) ORDER BY b.k";
            try {
                for (int mode : JIT_MODES) {
                    sqlExecutionContext.setJitMode(mode);
                    final boolean isJitOn = mode != SqlJitMode.JIT_MODE_DISABLED;
                    final QueryAssertion q1 = assertQuery(rightJoinTrueOr).noLeakCheck();
                    (isJitOn ? q1.withPlanContaining("Async JIT Filter").withPlanNotContaining("Async Filter") : q1).returns(rightJoinTrueOrExpected);
                    final QueryAssertion q2 = assertQuery(rightJoinSubqueryConst).noLeakCheck();
                    (isJitOn ? q2.withPlanContaining("Async JIT Filter").withPlanNotContaining("Async Filter") : q2).returns(rightJoinTrueOrExpected);
                    assertQuery(rightJoinFalseAnd).noLeakCheck().returns("k\tk1\n");
                    final QueryAssertion q4 = assertQuery(fullJoinTrueOr).noLeakCheck();
                    (isJitOn ? q4.withPlanContaining("Async JIT Filter").withPlanNotContaining("Async Filter") : q4).returns(rightJoinTrueOrExpected);
                    bindVariableService.clear();
                    bindVariableService.setInt(0, 5);
                    final QueryAssertion q5 = assertQuery(rightJoinCondJit).noLeakCheck();
                    (isJitOn ? q5.withPlanContaining("Conditional Filter", "Async JIT Filter").withPlanNotContaining("Async Filter") : q5).returns("""
                            k\tk1
                            5\t5
                            """);
                    bindVariableService.setInt(0, Numbers.INT_NULL);
                    assertQuery(rightJoinCondJit).noLeakCheck().returns("""
                            k\tk1
                            null\t13
                            """);
                }
            } finally {
                bindVariableService.clear();
                sqlExecutionContext.setJitMode(SqlJitMode.JIT_MODE_ENABLED);
            }
        });
    }

    @Test
    public void testViewWithOptionalListParameters() throws Exception {
        assertMemoryLeak(() -> {
            createTable();
            execute("""
                    CREATE VIEW v AS (
                      DECLARE OVERRIDABLE @syms := ('*',), OVERRIDABLE @types := ('*',)
                      SELECT k, t, q, ts FROM x
                      WHERE ('*' IN @syms OR s IN @syms) AND ('*' IN @types OR t IN @types)
                    )
                    """);
            drainWalAndViewQueues();
            assertQuery("SELECT k FROM v").noLeakCheck().expectSize().withPlanNotContaining("Filter").returns(rows(ALL_KEYS));
            assertQueryUsesJit("DECLARE @syms := ('a', 'b') SELECT k FROM v", rows(1, 2, 5, 6, 9, 10), "Async JIT Filter", UnaryOperator.identity());
            assertQueryUsesJit("DECLARE @types := ('odd',) SELECT k FROM v", rows(1, 3, 5, 7, 9, 11), "Async JIT Filter", UnaryOperator.identity());
            assertQueryUsesJit(
                    "DECLARE @syms := ('a', 'b'), @types := ('odd',) SELECT k FROM v",
                    rows(1, 5, 9),
                    "Async JIT Filter",
                    UnaryOperator.identity()
            );
            execute("""
                    CREATE VIEW latest AS (
                      DECLARE OVERRIDABLE @syms := ('*',)
                      SELECT k FROM x WHERE '*' IN @syms OR s IN @syms LATEST ON ts PARTITION BY t
                    )
                    """);
            drainWalAndViewQueues();
            assertQuery("SELECT k FROM latest").noLeakCheck().expectSize().returns(rows(11, 12));
            assertQueryUsesJit("DECLARE @syms := ('a', 'b') SELECT k FROM latest", rows(9, 10), "jit: true", q -> q.expectSize());
        });
    }

    private static String randomCondition(Rnd rnd, int depth) {
        final int choice = depth == 0 ? rnd.nextInt(2) : rnd.nextInt(7);
        return switch (choice) {
            case 0 -> COLUMN_CONDITIONS[rnd.nextInt(COLUMN_CONDITIONS.length)];
            case 1 -> CONSTANT_CONDITIONS[rnd.nextInt(CONSTANT_CONDITIONS.length)];
            case 2 -> "NOT (" + randomCondition(rnd, depth - 1) + ")";
            case 3, 4 -> "(" + randomCondition(rnd, depth - 1) + " AND " + randomCondition(rnd, depth - 1) + ")";
            default -> "(" + randomCondition(rnd, depth - 1) + " OR " + randomCondition(rnd, depth - 1) + ")";
        };
    }

    private static String rows(int... keys) {
        final StringBuilder expected = new StringBuilder("k\n");
        for (int key : keys) {
            expected.append(key).append('\n');
        }
        return expected.toString();
    }

    private void assertDashboardQuery(String query, String reference, String jitPlanFragment) throws Exception {
        try {
            for (int mode : JIT_MODES) {
                sqlExecutionContext.setJitMode(mode);
                assertSqlCursors(reference, query);
            }
        } finally {
            sqlExecutionContext.setJitMode(SqlJitMode.JIT_MODE_ENABLED);
        }
        if (jitPlanFragment == null) {
            assertQuery(query).noLeakCheck().assertsPlanNotContaining("Async Filter", "JIT", "jit: true", "filter:");
        } else {
            assertQuery(query).noLeakCheck().assertsPlanContaining(jitPlanFragment);
            assertQuery(query).noLeakCheck().assertsPlanNotContaining("Async Filter");
        }
    }

    private void assertErrorAt(String query, String offendingToken, String message) throws Exception {
        try {
            for (int mode : JIT_MODES) {
                sqlExecutionContext.setJitMode(mode);
                assertExceptionNoLeakCheck(query, query.indexOf(offendingToken), message);
            }
        } finally {
            sqlExecutionContext.setJitMode(SqlJitMode.JIT_MODE_ENABLED);
        }
    }

    private void assertFilter(String filter, boolean isJitExpected, int... expectedKeys) throws Exception {
        final String query = "SELECT k FROM x WHERE " + filter;
        final String expected = rows(expectedKeys);
        try {
            for (int mode : JIT_MODES) {
                sqlExecutionContext.setJitMode(mode);
                assertQuery(query).noLeakCheck().returns(expected);
                try (RecordCursorFactory factory = select(query)) {
                    Assert.assertEquals(
                            filter + ", JIT mode " + mode,
                            isJitExpected && mode != SqlJitMode.JIT_MODE_DISABLED,
                            factory.usesCompiledFilter()
                    );
                }
            }
            sqlExecutionContext.setParallelFilterEnabled(false);
            assertQuery(query).noLeakCheck().returns(expected);
        } finally {
            sqlExecutionContext.setJitMode(SqlJitMode.JIT_MODE_ENABLED);
            sqlExecutionContext.setParallelFilterEnabled(configuration.isSqlParallelFilterEnabled());
        }
    }

    private void assertQueryUsesJit(String query, String expected, String planFragment, UnaryOperator<QueryAssertion> options) throws Exception {
        try {
            for (int mode : JIT_MODES) {
                sqlExecutionContext.setJitMode(mode);
                final boolean isJitOn = mode != SqlJitMode.JIT_MODE_DISABLED;
                final QueryAssertion q = options.apply(assertQuery(query).noLeakCheck());
                (isJitOn ? q.withPlanContaining(planFragment) : q.withPlanNotContaining(planFragment)).returns(expected);
                try (RecordCursorFactory factory = select(query)) {
                    Assert.assertEquals(query + ", JIT mode " + mode, isJitOn, factory.usesCompiledFilter());
                }
            }
        } finally {
            sqlExecutionContext.setJitMode(SqlJitMode.JIT_MODE_ENABLED);
        }
    }

    private void createOrderDashboard() throws SqlException {
        setCurrentMicros(Micros.toMicros(2024, 1, 2, 12, 0));
        execute("""
                CREATE TABLE orders AS (
                  SELECT timestamp_sequence('2024-01-01T12', 3_600_000_000L) TransactTime,
                         ('O' || (x % 6))::VARCHAR BTCSOrderID,
                         ('I' || (x % 5))::SYMBOL BTCSInstrumentID,
                         CASE WHEN x % 2 = 0 THEN 'XLON' ELSE 'CHIX' END::SYMBOL ExDestination,
                         CASE x % 3 WHEN 0 THEN 'NEW' WHEN 1 THEN 'PARTIALLY_FILLED' ELSE 'FILLED' END::SYMBOL OrdStatus,
                         ('CL' || (x % 4))::SYMBOL ClientID,
                         ('AC' || (x % 3))::SYMBOL AccountId,
                         x * 10 OrderQty
                  FROM long_sequence(36)
                ) TIMESTAMP(TransactTime) PARTITION BY DAY WAL
                """);
        execute("""
                CREATE VIEW orders_dash AS (
                  DECLARE OVERRIDABLE @from := timestamp_floor('d', now()),
                          OVERRIDABLE @to := now(),
                          OVERRIDABLE @clients := ('*',),
                          OVERRIDABLE @accounts := ('*',),
                          OVERRIDABLE @exchanges := ('*',),
                          OVERRIDABLE @instruments := ('*',)
                  SELECT TransactTime, BTCSOrderID, ClientID, AccountId, ExDestination, BTCSInstrumentID, OrdStatus, OrderQty
                  FROM orders
                  WHERE TransactTime >= @from AND TransactTime <= @to
                    AND ('*' IN @clients OR ClientID IN @clients)
                    AND ('*' IN @accounts OR AccountId IN @accounts)
                    AND ('*' IN @exchanges OR ExDestination IN @exchanges)
                    AND ('*' IN @instruments OR BTCSInstrumentID IN @instruments)
                )
                """);
        execute("""
                CREATE VIEW orders_blotter AS (
                  DECLARE OVERRIDABLE @from := timestamp_floor('d', now()),
                          OVERRIDABLE @clients := ('*',),
                          OVERRIDABLE @accounts := ('*',),
                          OVERRIDABLE @instruments := ('*',),
                          OVERRIDABLE @exchanges := ('*',),
                          OVERRIDABLE @statuses := ('*',)
                  SELECT * FROM (
                    SELECT TransactTime, BTCSOrderID, ClientID, AccountId, ExDestination, BTCSInstrumentID, OrdStatus, OrderQty
                    FROM orders
                    WHERE TransactTime >= @from
                      AND ('*' IN @clients OR ClientID IN @clients)
                      AND ('*' IN @accounts OR AccountId IN @accounts)
                      AND ('*' IN @instruments OR BTCSInstrumentID IN @instruments)
                    LATEST ON TransactTime PARTITION BY BTCSOrderID
                  )
                  WHERE ('*' IN @exchanges OR ExDestination IN @exchanges)
                    AND ('*' IN @statuses OR OrdStatus IN @statuses)
                )
                """);
        drainWalAndViewQueues();
    }

    private void createTable() throws SqlException {
        execute("""
                CREATE TABLE x AS (
                  SELECT x k,
                         CASE x % 4 WHEN 1 THEN 'a' WHEN 2 THEN 'b' WHEN 3 THEN 'c' END::SYMBOL s,
                         CASE WHEN x % 2 = 0 THEN 'even' ELSE 'odd' END::SYMBOL t,
                         x * 10 q,
                         timestamp_sequence('2024-01-01', 4 * 3_600_000_000L) ts
                  FROM long_sequence(12)
                ) TIMESTAMP(ts) PARTITION BY DAY
                """);
    }
}
