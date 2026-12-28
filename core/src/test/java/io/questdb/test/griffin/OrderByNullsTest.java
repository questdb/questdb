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
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.griffin.QueryEngine;
import io.questdb.std.QuietCloseable;
import io.questdb.test.AbstractCairoTest;
import io.questdb.test.cairo.TestExecutionMode;
import io.questdb.test.griffin.engine.orderby.SortKeyEncoderNullsTest;
import io.questdb.test.tools.TestUtils;
import org.junit.Assert;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.Parameterized;

import java.util.Arrays;
import java.util.Collection;

/**
 * ORDER BY with a written NULLS FIRST or NULLS LAST, end to end. Each test runs with the encoded sort and the
 * parallel top K each switched on and off, as the planner picks a different sort factory under each setting.
 */
@RunWith(Parameterized.class)
public class OrderByNullsTest extends AbstractCairoTest {
    private final boolean isParallelTopKEnabled;
    private final boolean isSortEnabled;

    public OrderByNullsTest(boolean isSortEnabled, boolean isParallelTopKEnabled) {
        this.isSortEnabled = isSortEnabled;
        this.isParallelTopKEnabled = isParallelTopKEnabled;
    }

    @Parameterized.Parameters(name = "sort={0}, parallelTopK={1}")
    public static Collection<Object[]> data() {
        return Arrays.asList(new Object[][]{
                {true, true},
                {true, false},
                {false, true},
                {false, false},
        });
    }

    @Override
    public void setUp() {
        node1.setProperty(PropertyKey.CAIRO_SQL_ORDER_BY_SORT_ENABLED, isSortEnabled);
        node1.setProperty(PropertyKey.CAIRO_SQL_PARALLEL_TOP_K_ENABLED, isParallelTopKEnabled);
        super.setUp();
    }

    @Test
    public void testBindVariables() throws Exception {
        assertMemoryLeak(() -> {
            createTables();
            bindVariableService.clear();
            bindVariableService.setLong("lim", 2);
            try (RecordCursorFactory factory = select("SELECT id FROM t ORDER BY v NULLS LAST, id LIMIT :lim")) {
                assertIds(factory, 3, 1);
                bindVariableService.setLong("lim", -2);
                assertIds(factory, 2, 5);
            }
        });
    }

    @Test
    public void testDataShapes() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE empty (id INT, v INT)");
            execute("CREATE TABLE single (id INT, v INT)");
            execute("INSERT INTO single VALUES (1, NULL)");
            execute("CREATE TABLE all_null (id INT, v INT)");
            execute("INSERT INTO all_null VALUES (3, NULL), (1, NULL), (2, NULL)");
            // v NULLS LAST keeps its placement on an INT, v DESC NULLS LAST repeats the plain order
            for (String order : new String[]{"v DESC NULLS LAST", "v NULLS LAST"}) {
                assertIds("SELECT id FROM empty ORDER BY " + order + ", id");
                assertIds("SELECT id FROM single ORDER BY " + order + ", id", 1);
                assertIds("SELECT id FROM all_null ORDER BY " + order + ", id", 1, 2, 3);
            }

            createTables();
            // the rows of 2024 live in a Parquet partition
            execute("CREATE TABLE p AS (SELECT id, v, ts FROM t) TIMESTAMP(ts) PARTITION BY YEAR");
            execute("INSERT INTO p VALUES (6, 5, '2025-01-01')");
            execute("ALTER TABLE p CONVERT PARTITION TO PARQUET LIST '2024'");
            assertIds("SELECT id FROM p ORDER BY v DESC NULLS LAST, id", 4, 1, 3, 6, 2, 5);
            assertIds("SELECT id FROM p ORDER BY v NULLS LAST, id", 6, 3, 1, 4, 2, 5);

            // the rows written before the column existed read it as NULL
            execute("ALTER TABLE t ADD COLUMN w INT");
            execute("INSERT INTO t (id, ts, w) VALUES (6, '2024-01-06', 1)");
            assertIds("SELECT id FROM t ORDER BY w NULLS LAST, id", 6, 1, 2, 3, 4, 5);
        });
    }

    @Test
    public void testDefaultPlacementKeepsPlan() throws Exception {
        // A placement that repeats where the type sorts NULL anyway, or one on a designated timestamp, which holds
        // no NULL, changes nothing, and the plan is the plan without it.
        assertMemoryLeak(() -> {
            createTables();
            execute("CREATE TABLE sh (id INT, v SHORT)");
            assertSamePlan("SELECT * FROM t ORDER BY v NULLS FIRST", "SELECT * FROM t ORDER BY v");
            assertSamePlan("SELECT * FROM t ORDER BY v DESC NULLS LAST LIMIT 3", "SELECT * FROM t ORDER BY v DESC LIMIT 3");
            execute("CREATE TABLE fl (id INT, d DOUBLE, f FLOAT)");
            for (String c : new String[]{"d", "f"}) {
                assertSamePlan("SELECT * FROM fl ORDER BY " + c + " NULLS FIRST", "SELECT * FROM fl ORDER BY " + c);
                assertSamePlan(
                        "SELECT * FROM fl ORDER BY " + c + " DESC NULLS LAST LIMIT 3",
                        "SELECT * FROM fl ORDER BY " + c + " DESC LIMIT 3"
                );
            }
            assertSamePlan("SELECT * FROM t ORDER BY ts DESC NULLS LAST LIMIT 2", "SELECT * FROM t ORDER BY ts DESC LIMIT 2");
            assertSamePlan("SELECT * FROM t ORDER BY ts NULLS LAST", "SELECT * FROM t ORDER BY ts");
            assertSamePlan(
                    "SELECT * FROM t WHERE s IN ('a', 'b') ORDER BY s NULLS FIRST",
                    "SELECT * FROM t WHERE s IN ('a', 'b') ORDER BY s"
            );
            // a SHORT holds no NULL
            for (String placement : new String[]{"NULLS FIRST", "NULLS LAST"}) {
                assertSamePlan("SELECT * FROM sh ORDER BY v " + placement, "SELECT * FROM sh ORDER BY v");
                assertSamePlan("SELECT * FROM sh ORDER BY v DESC " + placement, "SELECT * FROM sh ORDER BY v DESC");
            }
            assertSamePlan(
                    "SELECT ts, sum(v) FROM t SAMPLE BY 1d ORDER BY ts DESC NULLS LAST",
                    "SELECT ts, sum(v) FROM t SAMPLE BY 1d ORDER BY ts DESC"
            );
        });
    }

    @Test
    public void testDistinctAggregate() throws Exception {
        assertMemoryLeak(() -> {
            createTables();
            assertQuery("SELECT DISTINCT s, max(v) m FROM t GROUP BY s ORDER BY m NULLS LAST")
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            s\tm
                            a\t10
                            b\t20
                            c\t30
                            \tnull
                            """);
            assertQuery("SELECT DISTINCT s, max(v) m FROM t GROUP BY s ORDER BY m DESC NULLS FIRST")
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            s\tm
                            \tnull
                            c\t30
                            b\t20
                            a\t10
                            """);
        });
    }

    @Test
    public void testEveryType() throws Exception {
        // Rows enter as middle, NULL, lowest, highest, NULL, with ids 1 to 5.
        assertMemoryLeak(() -> {
            for (String[] row : SortKeyEncoderNullsTest.TYPE_VALUES) {
                final String table = "t_" + row[0].replaceAll("[^A-Za-z0-9]", "_");
                execute("CREATE TABLE " + table + " (id INT, v " + row[0] + ")");
                execute(
                        "INSERT INTO " + table + " VALUES (1, " + row[2] + "), (2, NULL), (3, " + row[1] + "), (4, "
                                + row[3] + "), (5, NULL)"
                );
                assertLimits(table, "v NULLS FIRST", 2, 5, 3, 1, 4);
                assertLimits(table, "v NULLS LAST", 3, 1, 4, 2, 5);
                assertLimits(table, "v DESC NULLS FIRST", 2, 5, 4, 1, 3);
                assertLimits(table, "v DESC NULLS LAST", 4, 1, 3, 2, 5);
                // one key: the NULL rows tie, and the LIMIT leaves them out
                assertIds("SELECT id FROM " + table + " ORDER BY v NULLS LAST LIMIT 3", 3, 1, 4);
                assertIds("SELECT id FROM " + table + " ORDER BY v DESC NULLS LAST LIMIT 3", 4, 1, 3);
            }
        });
    }

    @Test
    public void testFloatPlacementInPlan() throws Exception {
        // A placement that is not the default of the type stays in the plan; a repeated default does not
        assertMemoryLeak(() -> {
            execute("CREATE TABLE dbl (id INT, v DOUBLE)");
            assertQuery("SELECT * FROM dbl ORDER BY v DESC NULLS LAST")
                    .noLeakCheck()
                    .withBatchPlanContaining("keys: [v desc]")
                    .assertsPlanContaining("keys: [v desc]");
            assertQuery("SELECT * FROM dbl ORDER BY v NULLS LAST")
                    .noLeakCheck()
                    .withBatchPlanContaining("keys: [v nulls last]")
                    .assertsPlanContaining("keys: [v nulls last]");
        });
    }

    @Test
    public void testFloatDefaultEqualsWrittenPlacement() throws Exception {
        // The default and the written placement that repeats it give one order, with stored infinities
        assertMemoryLeak(() -> {
            for (String type : new String[]{"DOUBLE", "FLOAT"}) {
                final String table = "same_" + type;
                execute("CREATE TABLE " + table + " (id INT, v " + type + ")");
                execute("INSERT INTO " + table + " VALUES (1, 'Infinity'), (2, NULL), (3, '-Infinity'), (4, 1.5), (5, -1.5)");
                for (String limit : new String[]{"", " LIMIT 4"}) {
                    final int n = limit.isEmpty() ? 5 : 4;
                    final String from = "SELECT id FROM " + table + " ORDER BY ";
                    assertIds(from + "v, id" + limit, Arrays.copyOf(new int[]{1, 2, 3, 5, 4}, n));
                    assertIds(from + "v NULLS FIRST, id" + limit, Arrays.copyOf(new int[]{1, 2, 3, 5, 4}, n));
                    assertIds(from + "v DESC, id" + limit, Arrays.copyOf(new int[]{4, 5, 1, 2, 3}, n));
                    assertIds(from + "v DESC NULLS LAST, id" + limit, Arrays.copyOf(new int[]{4, 5, 1, 2, 3}, n));
                }
            }
        });
    }

    @Test
    public void testGroupingSetsOverSubquery() throws Exception {
        // ROLLUP over SAMPLE BY needs the rows of the sub-query ordered by its designated timestamp. The designated
        // timestamp of a table holds no NULL, so either placement on it gives the plain order.
        assertMemoryLeak(() -> {
            createTables();
            final String query = "SELECT ts, s, sum(v) FROM (SELECT * FROM t ORDER BY ts%s) SAMPLE BY 1d ROLLUP(s)";
            assertSqlCursors(String.format(query, ""), String.format(query, " NULLS FIRST"));
            assertSqlCursors(String.format(query, ""), String.format(query, " NULLS LAST"));
            // a timestamp that holds NULL keeps the placement, and the sorted rows have no designated timestamp
            final String nullable = "SELECT ots, id, count() FROM (SELECT * FROM r ORDER BY ots NULLS LAST) SAMPLE BY 1d ROLLUP(id)";
            assertException(nullable, nullable.indexOf("(SELECT") + 1, "base query does not provide designated TIMESTAMP column");
        });
    }

    @Test
    public void testIndexedSymbol() throws Exception {
        assertMemoryLeak(() -> {
            createTables();
            assertQuery("SELECT id FROM t WHERE s IN ('c', NULL, 'a') ORDER BY s NULLS LAST").noLeakCheck().returns(ids(3, 4, 2, 5));
            assertQuery("SELECT id FROM t WHERE s IN ('c', NULL, 'a') ORDER BY s DESC NULLS FIRST").noLeakCheck().returns(ids(2, 5, 4, 3));
            assertQuery("SELECT id FROM t WHERE s != 'b' ORDER BY s NULLS LAST").noLeakCheck().returns(ids(3, 4, 2, 5));
            // the index cursor reads one key forward, so only a sort gives the descending order
            assertQuery("SELECT id FROM t WHERE s IS NULL ORDER BY ts DESC NULLS FIRST").noLeakCheck().returns(ids(5, 2));
            assertQuery("SELECT id FROM t WHERE s IS NULL ORDER BY ts DESC NULLS LAST").noLeakCheck().returns(ids(5, 2));
        });
    }

    @Test
    public void testInfinitiesWithLimit() throws Exception {
        // NaN and both infinities are NULL, and they tie
        assertMemoryLeak(() -> {
            for (String type : new String[]{"DOUBLE", "FLOAT"}) {
                final String table = "inf_" + type;
                execute("CREATE TABLE " + table + " (id INT, v " + type + ")");
                execute("INSERT INTO " + table + " VALUES (1, 'Infinity'), (2, NULL), (3, '-Infinity'), (4, 1.5), (5, -1.5)");
                assertIds("SELECT id FROM " + table + " ORDER BY v DESC NULLS LAST, id LIMIT 3", 4, 5, 1);
                assertIds("SELECT id FROM " + table + " ORDER BY v NULLS LAST, id LIMIT 3", 5, 4, 1);
                assertIds("SELECT id FROM " + table + " ORDER BY v DESC NULLS FIRST, id LIMIT 4", 1, 2, 3, 4);
            }
        });
    }

    @Test
    public void testLateralOverPlacement() throws Exception {
        // the decorrelated sub-query reads its own copy of the outer rows, sorted as the outer rows are
        assertMemoryLeak(() -> {
            createTables();
            assertQuery("""
                    SELECT a.id, l.c FROM (SELECT * FROM t ORDER BY v NULLS LAST, id LIMIT 4) a
                    CROSS JOIN LATERAL (SELECT count() c FROM t b WHERE b.id <= a.id) l ORDER BY a.id""")
                    .noLeakCheck()
                    .returns("""
                            id\tc
                            1\t1
                            2\t2
                            3\t3
                            4\t4
                            """);
            assertQuery("""
                    SELECT a.id, l.c FROM (SELECT * FROM t ORDER BY v NULLS LAST, id) a
                    LEFT JOIN LATERAL (SELECT max(b.v) c FROM t b WHERE b.id < a.id) l ON true""")
                    .noLeakCheck()
                    .noRandomAccess()
                    .returns("""
                            id\tc
                            3\t20
                            1\tnull
                            4\t20
                            2\t20
                            5\t30
                            """);
        });
    }

    @Test
    public void testLateNullsMeetThreshold() throws Exception {
        // Once a top K has seen a few thousand rows, it rejects a row by its key, before it keeps the row. The rows that
        // decide come after 10,000 equal ones, so the order holds only if that check also knows where NULL goes.
        assertMemoryLeak(() -> {
            for (String[] row : SortKeyEncoderNullsTest.TYPE_VALUES) {
                final String suffix = row[0].replaceAll("[^A-Za-z0-9]", "_");
                final String table = "late_" + suffix;
                execute("CREATE TABLE seed_" + suffix + " (v " + row[0] + ")");
                execute("INSERT INTO seed_" + suffix + " VALUES (" + row[2] + ")");
                execute(
                        "CREATE TABLE " + table + " AS ("
                                + "SELECT x::INT id, v, dateadd('s', x::INT, '2024-01-01T00:00:00.000000Z') ts"
                                + " FROM long_sequence(10_000) CROSS JOIN seed_" + suffix
                                + ") TIMESTAMP(ts) PARTITION BY YEAR"
                );
                execute(
                        "INSERT INTO " + table + " VALUES (10_001, NULL, '2024-06-01'), (10_002, " + row[1]
                                + ", '2024-06-02'), (10_003, " + row[3] + ", '2024-06-03'), (10_004, " + row[2]
                                + ", '2025-01-01')"
                );
                assertLateNulls(table);
                // a filter hands the top K a list of rows instead of a whole frame
                assertLateNulls(table + " WHERE id <> 7");
            }
            // a cast to SYMBOL has no static symbol table, so the key holds the text, not a rank
            assertLateNulls("(SELECT id, v::SYMBOL v FROM late_VARCHAR)");
        });
    }

    @Test
    public void testLimitAfterTimestamp() throws Exception {
        // the rows arrive sorted by the timestamp, and the sort orders each run of equal timestamps by the later keys
        assertMemoryLeak(() -> {
            createTables();
            assertIds("SELECT id FROM d ORDER BY ts, v NULLS LAST, id LIMIT 3", 3, 1, 4);
            assertIds("SELECT id FROM d ORDER BY ts, v DESC NULLS FIRST, id LIMIT 3", 2, 5, 4);
            assertQuery("SELECT id FROM d ORDER BY ts, v NULLS LAST, id LIMIT 3")
                    .noLeakCheck()
                    .withBatchPlanContaining("Top K", "keys: [ts, v nulls last, id]", "limit: 3")
                    .assertsPlanContaining("keys: [ts, v nulls last, id]");
        });
    }

    @Test
    public void testLimitWithTwoTerms() throws Exception {
        assertMemoryLeak(() -> {
            createTables();
            assertIds("SELECT id FROM t ORDER BY ts DESC NULLS LAST, v LIMIT 2", 5, 4);
            assertIds("SELECT id FROM t ORDER BY ts DESC NULLS FIRST, v LIMIT 2", 5, 4);
            assertSamePlan("SELECT id FROM t ORDER BY ts DESC NULLS LAST, v LIMIT 2", "SELECT id FROM t ORDER BY ts DESC, v LIMIT 2");
        });
    }

    @Test
    public void testMarkoutHorizon() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE orders (id INT, order_ts TIMESTAMP) TIMESTAMP(order_ts)");
            // the second order starts half a second later, so no two rows share a horizon timestamp
            execute("INSERT INTO orders VALUES (1, 0::timestamp), (2, 500_000::timestamp)");
            final String query = """
                    SELECT /*+ markout_horizon(orders offsets) */ id, order_ts + usec_offs AS ts
                    FROM orders CROSS JOIN (SELECT 1_000_000 * (x-1) AS usec_offs FROM long_sequence(100)) offsets
                    ORDER BY order_ts + usec_offs""";
            // the horizon join delivers ascending rows, whose NULLs sort first
            assertQuery(query + " NULLS FIRST").noLeakCheck().withBatchPlanContaining("Markout Horizon Join").assertsPlanContaining("Markout Horizon Join");
            assertQuery(query + " NULLS LAST").noLeakCheck().withBatchPlanNotContaining("Markout Horizon Join").assertsPlanNotContaining("Markout Horizon Join");
            assertSqlCursors(query + " NULLS FIRST", query + " NULLS LAST");
        });
    }

    @Test
    public void testNegativeLimitAfterTimestamp() throws Exception {
        // All rows of d share one timestamp. A negative LIMIT reverses every term to fetch the last rows, so the
        // placement must swap too.
        assertMemoryLeak(() -> {
            createTables();
            assertIds("SELECT id FROM d ORDER BY ts, v NULLS LAST, id LIMIT -4", 1, 4, 2, 5);
            assertIds("SELECT id FROM d ORDER BY ts NULLS FIRST, v NULLS LAST, id LIMIT -4", 1, 4, 2, 5);
            assertSamePlan(
                    "SELECT id FROM d ORDER BY ts NULLS FIRST, v NULLS LAST, id LIMIT -4",
                    "SELECT id FROM d ORDER BY ts, v NULLS LAST, id LIMIT -4"
            );
            assertIds("SELECT id FROM d ORDER BY ts, v DESC NULLS FIRST, id LIMIT -3", 4, 1, 3);
            // the statement reads the CTE twice
            assertQuery("WITH q AS (SELECT id FROM d ORDER BY ts, v NULLS LAST, id LIMIT -4) SELECT id FROM q UNION ALL SELECT id FROM q")
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .returns(ids(1, 4, 2, 5, 1, 4, 2, 5));
        });
    }

    @Test
    public void testNullsFirstLastAsNames() throws Exception {
        // NULLS, FIRST and LAST are no reserved words
        assertMemoryLeak(() -> {
            createTables();
            execute("CREATE TABLE nulls (nulls INT, first INT, last INT)");
            execute("INSERT INTO nulls VALUES (2, 1, 1), (NULL, NULL, 5), (1, 2, NULL), (3, 2, 3)");
            final String nullsLast = """
                    nulls
                    1
                    2
                    3
                    null
                    """;
            assertQuery("SELECT nulls FROM nulls ORDER BY nulls NULLS LAST").noLeakCheck().expectSize().returns(nullsLast);
            assertQuery("SELECT nulls FROM nulls ORDER BY \"nulls\" NULLS LAST").noLeakCheck().expectSize().returns(nullsLast);
            assertQuery("SELECT x.first, x.last FROM nulls x ORDER BY x.first NULLS LAST, last DESC NULLS FIRST")
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            first\tlast
                            1\t1
                            2\tnull
                            2\t3
                            null\t5
                            """);
            assertQuery("SELECT v nulls FROM t ORDER BY nulls NULLS LAST")
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            nulls
                            10
                            20
                            30
                            null
                            null
                            """);
        });
    }

    @Test
    public void testPlacementInPlan() throws Exception {
        assertMemoryLeak(() -> {
            createTables();
            // the encoded sort places NULLs, also when the setting turns it off
            assertQuery("SELECT * FROM t ORDER BY v NULLS LAST")
                    .noLeakCheck()
                    .withBatchPlanContaining("Sort", "keys: [v nulls last]")
                    .assertsPlanContaining("Encode sort light", "keys: [v nulls last]");
            assertQuery("SELECT * FROM t ORDER BY v NULLS LAST LIMIT 3")
                    .noLeakCheck()
                    .withBatchPlanContaining("Top K", "keys: [v nulls last]", "limit: 3")
                    .assertsPlanContaining(isParallelTopKEnabled ? "Async Top K" : "Encode sort light", "keys: [v nulls last]");
        });
    }

    @Test
    public void testQueryShapes() throws Exception {
        assertMemoryLeak(() -> {
            createTables();
            final String last = "SELECT id FROM t ORDER BY v NULLS LAST, id";
            assertIds("SELECT id FROM (SELECT * FROM t ORDER BY v NULLS LAST, id)", 3, 1, 4, 2, 5);
            assertIds("WITH q AS (" + last + ") SELECT id FROM q", 3, 1, 4, 2, 5);
            assertRows("SELECT v, id FROM t ORDER BY 1 DESC NULLS FIRST, 2", "v\tid\nnull\t2\nnull\t5\n30\t4\n20\t1\n10\t3\n");
            assertRows("SELECT id, v x FROM t ORDER BY x NULLS LAST, id", "id\tx\n3\t10\n1\t20\n4\t30\n2\tnull\n5\tnull\n");
            assertIds("SELECT id FROM t ORDER BY v + 1 NULLS LAST, id", 3, 1, 4, 2, 5);
            assertIds("SELECT id FROM t ORDER BY s::STRING::SYMBOL NULLS LAST, id", 3, 1, 4, 2, 5);
            assertRows("SELECT DISTINCT v FROM t ORDER BY v NULLS LAST", "v\n10\n20\n30\nnull\n");
            assertRows(
                    "SELECT v FROM t UNION SELECT 40 v FROM long_sequence(1) ORDER BY v NULLS LAST",
                    "v\n10\n20\n30\n40\nnull\n"
            );
            assertRows(
                    "SELECT v FROM t EXCEPT SELECT 10 v FROM long_sequence(1) ORDER BY v NULLS LAST",
                    "v\n20\n30\nnull\n"
            );
            assertRows(
                    "SELECT v FROM t INTERSECT SELECT v FROM t WHERE id != 3 ORDER BY v NULLS LAST",
                    "v\n20\n30\nnull\n"
            );
            assertRows(
                    "SELECT id k, sum(v) sv FROM t ORDER BY sv NULLS LAST, k LIMIT 4",
                    "k\tsv\n3\t10\n1\t20\n4\t30\n2\tnull\n"
            );
            assertRows(
                    "SELECT ts, sum(v) sv FROM t SAMPLE BY 1d ORDER BY sv NULLS LAST, ts",
                    """
                            ts\tsv
                            2024-01-03T00:00:00.000000Z\t10
                            2024-01-01T00:00:00.000000Z\t20
                            2024-01-04T00:00:00.000000Z\t30
                            2024-01-02T00:00:00.000000Z\tnull
                            2024-01-05T00:00:00.000000Z\tnull
                            """
            );
            assertIds("SELECT id FROM t LATEST ON ts PARTITION BY s ORDER BY v NULLS LAST", 3, 1, 4, 5);
            assertRows(
                    "SELECT a.id FROM t a LEFT JOIN t b ON b.id = a.id + 2 ORDER BY b.v DESC NULLS FIRST, a.id",
                    ids(3, 4, 5, 2, 1)
            );
            execute("CREATE TABLE c AS (SELECT id FROM t ORDER BY v NULLS LAST, id)");
            assertIds("SELECT id FROM c", 3, 1, 4, 2, 5);
        });
    }

    @Test
    public void testSymbolRankWidthGrowsBetweenRuns() throws Exception {
        // A SYMBOL key holds the rank of the symbol in 1, 2 or 4 bytes, whichever fits the symbol table at the time of
        // the run. A compiled query must follow a symbol table that outgrows the width of the previous run.
        assertMemoryLeak(() -> {
            // The capacity holds every symbol of the test. Growing it would change the table version and make the query
            // compile again.
            execute("CREATE TABLE grow (id INT, v SYMBOL CAPACITY 1024)");
            final String insert = "INSERT INTO grow SELECT (%1$d + x)::INT,"
                    + " CASE WHEN x %% 100 = 0 THEN NULL ELSE lpad((%1$d + x)::STRING, 6, '0') END FROM long_sequence(%2$d)";
            // 198 symbols
            execute(String.format(insert, 0, 200));
            try (
                    RecordCursorFactory asc = select("SELECT id FROM grow ORDER BY v NULLS LAST LIMIT 3");
                    RecordCursorFactory desc = select("SELECT id FROM grow ORDER BY v DESC NULLS FIRST LIMIT -3")
            ) {
                assertIds(asc, 1, 2, 3);
                assertIds(desc, 3, 2, 1);
                // 297 symbols
                execute(String.format(insert, 200, 100));
                assertIds(asc, 1, 2, 3);
                assertIds(desc, 3, 2, 1);
            }
        });
    }

    @Test
    public void testWindowOrderAgainstPlacement() throws Exception {
        // A placement that repeats the default of the timestamp is the plain direction. A window that orders the
        // other way must not be taken for the order of the scan.
        assertMemoryLeak(() -> {
            createTables();
            assertRows(
                    "SELECT id, sum(v) OVER (ORDER BY ts) s FROM t ORDER BY ts DESC NULLS LAST",
                    "id\ts\n5\t60.0\n4\t60.0\n3\t30.0\n2\t20.0\n1\t20.0\n"
            );
            assertRows(
                    "SELECT id, sum(v) OVER (ORDER BY ts DESC) s FROM t ORDER BY ts DESC NULLS LAST",
                    "id\ts\n5\tnull\n4\t30.0\n3\t40.0\n2\t40.0\n1\t60.0\n"
            );
        });
    }

    @Test
    public void testRowCount() throws Exception {
        // a single row needs no sort
        assertMemoryLeak(() -> {
            createTables();
            for (String query : new String[]{"SELECT count() c FROM t ORDER BY c NULLS LAST", "SELECT count() c FROM t WHERE v > 0 ORDER BY c DESC NULLS FIRST"}) {
                assertSamePlan(query, query.substring(0, query.indexOf(" ORDER BY")));
            }
            assertQuery("SELECT count() c FROM t ORDER BY c NULLS LAST")
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .returns("""
                            c
                            5
                            """);
        });
    }

    @Test
    public void testReusedSubquery() throws Exception {
        assertMemoryLeak(() -> {
            createTables();
            assertQuery("WITH q AS (SELECT id, v FROM t ORDER BY v NULLS LAST, id LIMIT 4) SELECT id FROM q UNION ALL SELECT id FROM q")
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .returns(ids(3, 1, 4, 2, 3, 1, 4, 2));
            assertQuery("WITH q AS (SELECT id, v FROM t ORDER BY v DESC NULLS FIRST, id) SELECT a.id FROM q a JOIN q b ON a.id = b.id")
                    .noLeakCheck()
                    .noRandomAccess()
                    .returns(ids(2, 5, 4, 1, 3));
        });
    }

    @Test
    public void testSampleByNeedsAscendingSubquery() throws Exception {
        assertMemoryLeak(() -> {
            createTables();
            assertException(
                    "SELECT ts, sum(v) sv FROM (SELECT * FROM t ORDER BY ts DESC NULLS LAST) SAMPLE BY 1d",
                    0,
                    "base query does not provide ASC order over designated TIMESTAMP column"
            );
        });
    }

    @Test
    public void testRangeWindow() throws Exception {
        // A RANGE window needs the rows in the order of its own ORDER BY. The designated timestamp of a table holds no
        // NULL, so either placement on it gives the plain DESC order.
        assertMemoryLeak(() -> {
            createTables();
            final String query = """
                    SELECT id, avg(v) OVER (ORDER BY ts DESC RANGE BETWEEN 2 DAYS PRECEDING AND CURRENT ROW) a
                    FROM t ORDER BY ts DESC""";
            assertQuery(query + " NULLS LAST")
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .returns("""
                            id\ta
                            5\tnull
                            4\t30.0
                            3\t20.0
                            2\t20.0
                            1\t15.0
                            """);
            assertSamePlan(query + " NULLS LAST", query);
            assertSamePlan(query + " NULLS FIRST", query);
        });
    }

    @Test
    public void testSpelling() throws Exception {
        assertMemoryLeak(() -> {
            createTables();
            assertIds("select id from t order by v nulls last, id", 3, 1, 4, 2, 5);
            assertIds("SELECT id FROM t ORDER BY v /* placement */ NULLS LAST, id", 3, 1, 4, 2, 5);
            assertIds("SELECT id FROM t ORDER BY v NULLS -- placement\nLAST, id", 3, 1, 4, 2, 5);
        });
    }

    @Test
    public void testTimestampThatHoldsNull() throws Exception {
        // A sort by a TIMESTAMP column and TIMESTAMP(col) mark a column that holds NULL as the timestamp. Only a
        // table's designated timestamp is free of NULL.
        assertMemoryLeak(() -> {
            createTables();
            assertIds("SELECT id FROM (SELECT * FROM r ORDER BY ots LIMIT 10) ORDER BY ots NULLS LAST", 3, 1, 2);
            assertIds("SELECT id FROM (SELECT * FROM r ORDER BY ots NULLS LAST LIMIT 10) ORDER BY ots", 2, 3, 1);
            assertIds("SELECT id FROM r TIMESTAMP(ots) ORDER BY ots NULLS LAST", 3, 1, 2);
            // the rows do not ascend by ots, so ots is not the timestamp of the result
            try (RecordCursorFactory factory = select("SELECT * FROM r ORDER BY ots NULLS LAST LIMIT 2")) {
                Assert.assertEquals(-1, factory.getMetadata().getTimestampIndex());
            }
        });
    }

    @Test
    public void testTimestampProofThroughOperators() throws Exception {
        // The operators that keep the values of their input's columns keep the designated timestamp free of NULL
        assertMemoryLeak(() -> {
            createTables();
            for (String query : new String[]{
                    "SELECT DISTINCT id, ts, sum(v) OVER (PARTITION BY s) sv FROM t ORDER BY ts DESC",
                    "SELECT * FROM t LATEST ON ts PARTITION BY s ORDER BY ts",
                    "SELECT id, ts, row_number() OVER (ORDER BY id DESC) rn FROM t ORDER BY ts DESC",
                    "SELECT * FROM (SELECT id, ts tts FROM t WHERE v > 0 LIMIT 2) ORDER BY tts DESC",
                    "SELECT * FROM (SELECT id, ts FROM t ORDER BY v) ORDER BY ts DESC"
            }) {
                assertSamePlan(query + " NULLS FIRST", query);
                assertSamePlan(query + " NULLS LAST", query);
                assertSqlCursors(query, query + " NULLS FIRST");
                assertSqlCursors(query, query + " NULLS LAST");
            }
            // an aggregate key, a computed column and a cast column are no designated timestamp
            assertQuery("SELECT DISTINCT id, ts FROM t ORDER BY ts DESC NULLS FIRST")
                    .noLeakCheck()
                    .withBatchPlanContaining("Sort", "keys: [ts desc nulls first]")
                    .assertsPlanContaining("Encode sort", "keys: [ts desc nulls first]");
            assertQuery("SELECT id, ts + 1 t1 FROM t ORDER BY t1 NULLS LAST")
                    .noLeakCheck()
                    .withBatchPlanContaining("Sort", "keys: [t1 nulls last]")
                    .assertsPlanContaining("Encode sort", "keys: [t1 nulls last]");
            assertQuery("SELECT id, ts::TIMESTAMP_NS t1 FROM t ORDER BY t1 DESC NULLS FIRST")
                    .noLeakCheck()
                    .withBatchPlanContaining("Sort", "keys: [t1 desc nulls first]")
                    .assertsPlanContaining("Encode sort", "keys: [t1 desc nulls first]");
        });
    }

    @Test
    public void testTimestampWithFilterAndLimit() throws Exception {
        // The LIMIT may go down to the filter only when the scan delivers the order of the ORDER BY
        assertMemoryLeak(() -> {
            createTables();
            // the designated timestamp holds no NULL, so the placement changes nothing
            assertQuery("SELECT id FROM t WHERE v IS NULL OR v > 0 ORDER BY ts DESC NULLS FIRST LIMIT 2")
                    .noLeakCheck()
                    .returns(ids(5, 4));
            assertSamePlan(
                    "SELECT id FROM t WHERE v IS NULL OR v > 0 ORDER BY ts DESC NULLS FIRST LIMIT 2",
                    "SELECT id FROM t WHERE v IS NULL OR v > 0 ORDER BY ts DESC LIMIT 2"
            );
            // a placement on the designated timestamp changes nothing, and the scan takes the LIMIT
            assertQuery("SELECT id FROM t WHERE v IS NULL OR v > 0 ORDER BY ts NULLS LAST LIMIT 2")
                    .noLeakCheck()
                    .returns(ids(1, 2));
        });
    }

    @Test
    public void testTimestampWithoutProof() throws Exception {
        // The timestamp of a SAMPLE BY is no table's designated timestamp, so a placement that moves its NULLs stays
        // and the result has no timestamp.
        assertMemoryLeak(() -> {
            createTables();
            assertQuery("SELECT ts, sum(v) sv FROM t SAMPLE BY 1d ORDER BY ts NULLS LAST")
                    .noLeakCheck()
                    .returns("""
                            ts\tsv
                            2024-01-01T00:00:00.000000Z\t20
                            2024-01-02T00:00:00.000000Z\tnull
                            2024-01-03T00:00:00.000000Z\t10
                            2024-01-04T00:00:00.000000Z\t30
                            2024-01-05T00:00:00.000000Z\tnull
                            """);
            final String query = "SELECT a.sv, b.id FROM (SELECT ts, sum(v) sv FROM t SAMPLE BY 1d ORDER BY ts NULLS %s) a ASOF JOIN t b";
            final String nullsLast = String.format(query, "LAST");
            assertException(nullsLast, nullsLast.indexOf("ASOF"), "left side of time series join has no timestamp");
            assertQuery(String.format(query, "FIRST"))
                    .noLeakCheck()
                    .noRandomAccess()
                    .returns("""
                            sv\tid
                            20\t1
                            null\t2
                            10\t3
                            30\t4
                            null\t5
                            """);
        });
    }

    @Test
    public void testTopAggregate() throws Exception {
        assertMemoryLeak(() -> {
            createTables();
            assertQuery("SELECT s, count() c FROM t GROUP BY s ORDER BY c DESC NULLS FIRST LIMIT 1")
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            s\tc
                            \t2
                            """);
            // LongTopK knows only ASC and DESC
            final String query = "SELECT timestamp_floor('1d', ts) b, count() c FROM t GROUP BY b ORDER BY c DESC";
            assertQuery(query + " NULLS FIRST LIMIT 1")
                    .noLeakCheck()
                    .withBatchPlanContaining("Top K", "Stream Group By", "keys: [c desc nulls first]")
                    .assertsPlanContaining("Stream Group By");
            assertSamePlan(query + " NULLS LAST LIMIT 1", query + " LIMIT 1");
            assertQuery(query + " NULLS LAST LIMIT 1")
                    .noLeakCheck()
                    .withBatchPlanContaining("Top K", "Stream Group By", "keys: [c desc]")
                    .assertsPlanContaining("Long Top K");
        });
    }

    @Test
    public void testTypeWithoutKeyEncoding() throws Exception {
        // A sort that places NULLs encodes every key, and a NULL constant has no encoding
        assertMemoryLeak(() -> {
            createTables();
            for (String query : new String[]{
                    "SELECT id, NULL n FROM t ORDER BY n, v NULLS LAST",
                    "SELECT id, NULL n FROM t ORDER BY v DESC NULLS FIRST, n"
            }) {
                assertException(query, query.lastIndexOf('n'), "NULL is not a supported type in ORDER BY clause");
            }
        });
    }

    @Test
    public void testUnionAllByTimestamp() throws Exception {
        // the designated timestamp order of each branch is not the order of DESC NULLS FIRST, so one sort on top
        // orders all rows
        assertMemoryLeak(() -> {
            createTables();
            final String query = "SELECT ts FROM (SELECT ts FROM t UNION ALL SELECT ts FROM d) ORDER BY ts DESC NULLS FIRST";
            assertQuery(query)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            ts
                            2024-01-05T00:00:00.000000Z
                            2024-01-04T00:00:00.000000Z
                            2024-01-03T00:00:00.000000Z
                            2024-01-02T00:00:00.000000Z
                            2024-01-01T00:00:00.000000Z
                            2024-01-01T00:00:00.000000Z
                            2024-01-01T00:00:00.000000Z
                            2024-01-01T00:00:00.000000Z
                            2024-01-01T00:00:00.000000Z
                            2024-01-01T00:00:00.000000Z
                            """);
            final String plan = planOf(query);
            final String[] lines = plan.split("\n");
            int sortCount = 0;
            for (String line : lines) {
                if (line.toLowerCase().contains("sort")) {
                    sortCount++;
                }
            }
            Assert.assertEquals(plan, 1, sortCount);
            if (sqlExecutionContext.getQueryEngine() == QueryEngine.BATCH) {
                // planOf() uses PlanSink compact format (Sort workers: 1 ...), not tabular EXPLAIN.
                Assert.assertTrue(plan, lines[0].toLowerCase().contains("sort"));
                Assert.assertFalse(plan, plan.contains("Merge Union All"));
            } else {
                Assert.assertTrue(plan, lines[0].toLowerCase().contains("sort"));
            }
        });
    }

    private static void createTables() throws Exception {
        execute("CREATE TABLE t (id INT, v INT, s SYMBOL INDEX, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY YEAR");
        execute("""
                INSERT INTO t VALUES (1, 20, 'b', '2024-01-01'), (2, NULL, NULL, '2024-01-02'), (3, 10, 'a', '2024-01-03'),
                    (4, 30, 'c', '2024-01-04'), (5, NULL, NULL, '2024-01-05')""");
        execute("CREATE TABLE d AS (SELECT id, v, '2024-01-01'::TIMESTAMP ts FROM t) TIMESTAMP(ts) PARTITION BY YEAR");
        execute("CREATE TABLE r (id INT, ots TIMESTAMP)");
        execute("INSERT INTO r VALUES (1, '2024-01-02'), (2, NULL), (3, '2024-01-01')");
    }

    private static String ids(int... ids) {
        final StringBuilder sb = new StringBuilder("id\n");
        for (int id : ids) {
            sb.append(id).append('\n');
        }
        return sb.toString();
    }

    private void assertIds(RecordCursorFactory factory, int... ids) throws Exception {
        try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
            assertCursor(ids(ids), cursor, factory.getMetadata(), true);
        }
    }

    private void assertIds(String query, int... ids) throws Exception {
        try {
            assertQuery(query).noLeakCheck().expectSize().returns(ids(ids));
        } catch (AssertionError e) {
            throw new AssertionError(query, e);
        }
    }

    // Row 10,001 is NULL, row 10,002 has the lowest value, row 10,003 the highest; all others share one between them.
    private void assertLateNulls(String source) throws Exception {
        final String query = "SELECT id FROM " + source + " ORDER BY v";
        assertIds(query + " DESC NULLS FIRST LIMIT 2", 10_001, 10_003);
        assertIds(query + " NULLS LAST LIMIT -2", 10_003, 10_001);
        assertIds(query + " NULLS LAST LIMIT 1", 10_002);
    }

    // ORDER BY the given terms, then id: the whole order and the parts that three LIMIT forms take of it
    private void assertLimits(String table, String order, int... ids) throws Exception {
        final String query = "SELECT id FROM " + table + " ORDER BY " + order + ", id";
        assertIds(query, ids);
        assertIds(query + " LIMIT 3", Arrays.copyOfRange(ids, 0, 3));
        assertIds(query + " LIMIT -2", Arrays.copyOfRange(ids, 3, 5));
        assertIds(query + " LIMIT 1, 4", Arrays.copyOfRange(ids, 1, 4));
    }

    private void assertRows(String query, String expected) throws Exception {
        try {
            assertQuery(query).noLeakCheck().inferRandomAccess().inferTimestamp().sizeMayVary().returns(expected);
        } catch (AssertionError e) {
            throw new AssertionError(query, e);
        }
    }

    private void assertSamePlan(String query, String plainQuery) throws Exception {
        try (QuietCloseable ignored = TestExecutionMode.freezeReadMode()) {
            TestUtils.assertEquals(query, planOf(plainQuery), planOf(query));
        }
    }

    private String planOf(String query) throws Exception {
        return getPlanSink(query).getSink().toString();
    }
}
