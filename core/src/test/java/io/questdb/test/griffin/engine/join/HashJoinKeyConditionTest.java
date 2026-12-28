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

import io.questdb.PropertyKey;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.griffin.SqlCompiler;
import io.questdb.griffin.engine.functions.test.TestCloseCounterFunctionFactory;
import io.questdb.griffin.engine.functions.test.TestThrowingFilterFunctionFactory;
import io.questdb.griffin.engine.functions.test.TestTimestampCounterFactory;
import io.questdb.std.FlyweightMessageContainer;
import io.questdb.std.Numbers;
import io.questdb.std.ObjList;
import io.questdb.test.AbstractCairoTest;
import io.questdb.test.tools.BindVarTuple;
import io.questdb.test.tools.CountingSqlExecutionCircuitBreaker;
import io.questdb.test.tools.TestUtils;
import org.junit.Assert;
import org.junit.Test;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.function.BiPredicate;
import java.util.function.LongFunction;

// A condition after an INNER hash join that reads slave columns and master key columns, where each such
// master column has a slave key column of its type that the join equates with it, reads the slave key
// column instead. One that cannot fail on a column value moves into the scan of the slave, which drops rows
// before the join hashes or probes them. One that may fail, such as a comparison of s.v::DECIMAL(3,0), a cast
// that fails on a value above 999, stays out of the scan, which would evaluate it on rows the join drops,
// and moves into the join, unless a condition before it stays after the join: the conditions run in the
// order of the query, as one may guard another. When the join hashes its master, it evaluates the condition
// once per slave row whose key the master has; otherwise, once per row of the join, as the filter after the
// join does. No value of the tables reaches 1,000, so each cast keeps the value it casts. The tables of
// createTables() give the expected rows by hand: m has 5 rows, s 8, so "FROM m JOIN s" hashes m, and
// "FROM s JOIN m" hashes m as well, as its slave.
public class HashJoinKeyConditionTest extends AbstractCairoTest {
    private static final String NULL_KEY_TYPE_ROWS = """
            id\tid1
            1\t11
            1\t16
            2\t13
            3\t14
            """;

    // BETWEEN, a SET_OPERATION of three arguments, and CASE move into the join, or into the scan of s when they
    // cannot fail, when each of their arguments reads slave or master key columns, and stay after it when one
    // reads a master column that is no key. Per m row of k = 1, s rows 10 (v 1) and 11 (v 4) lie between 1 and
    // 4; for m row 3 (k = 2), s row 14 (v 3) lies between 2 and 5. With m.y + 4 as the upper bound, m row 2 (y 5)
    // takes s rows 12 (v 9) and 13 (v 6) as well. The CASE keeps m.k < s.v < 7, s rows 11 and 13 for k = 1 and
    // s row 14 for k = 2; on m.y it keeps m.y < s.v < 7, which m row 2 (y 5) narrows to s row 13.
    @Test
    public void testBetweenAndCase() throws Exception {
        assertMemoryLeak(() -> {
            createConjunctTables();
            final String betweenRows = """
                    id\tid1
                    1\t10
                    1\t11
                    2\t10
                    2\t11
                    3\t14
                    """;
            // BETWEEN takes no DECIMAL, so an OR of a cast that may fail, and holds on no row, keeps it out of the scan
            assertQuery("SELECT m.id, s.id FROM m JOIN s ON s.k = m.k WHERE (s.v BETWEEN m.k AND m.k + 3 OR s.id::DECIMAL(3,0) < 0) ORDER BY 1, 2")
                    .noLeakCheck()
                    .withPlanContaining("Hash Join Light", "filter: (s.v between s.k and s.k+3 or s.id::DECIMAL(3,0)<0")
                    .withPlanNotContaining("Filter filter")
                    .withBatchPlanContaining("Hash Join", "condition: m.k = s.k\n      filter: s.v BETWEEN s.k AND s.k + 3 OR s.id::DECIMAL(3,0) < DECIMAL(1,0) constant")
                    .withBatchPlanNotContaining("─Filter")
                    .returns(betweenRows);
            assertQuery("SELECT m.id, s.id FROM m JOIN s ON s.k = m.k WHERE s.v BETWEEN m.k AND m.k + 3 ORDER BY 1, 2")
                    .noLeakCheck()
                    .withPlanContaining("filter: v between k and k+3\n")
                    .withPlanNotContaining("Filter filter", "s.v between")
                    .withBatchPlanContaining("Table Scan | s", "filter: s.v BETWEEN s.k AND s.k + 3\n")
                    .withBatchPlanNotContaining("─Filter", "condition: m.k = s.k\n      filter:")
                    .returns(betweenRows);
            assertQuery("SELECT m.id, s.id FROM m JOIN s ON s.k = m.k WHERE s.v BETWEEN m.k AND m.y + 4 ORDER BY 1, 2")
                    .noLeakCheck()
                    .withPlanContaining("Filter filter: s.v between m.k and m.y+4")
                    .withBatchPlanContaining("─Filter", "filter: s.v BETWEEN m.k AND m.y + 4")
                    .returns("""
                            id\tid1
                            1\t10
                            1\t11
                            2\t10
                            2\t11
                            2\t12
                            2\t13
                            3\t14
                            """);
            final String caseRows = """
                    id\tid1
                    1\t11
                    1\t13
                    2\t11
                    2\t13
                    3\t14
                    """;
            assertQuery("SELECT m.id, s.id FROM m JOIN s ON s.k = m.k WHERE CASE WHEN s.v::DECIMAL(3,0) > m.k THEN s.v < 7 ELSE false END ORDER BY 1, 2")
                    .noLeakCheck()
                    .withPlanContaining("Hash Join Light", "filter: case([s.k::DECIMAL(10,0)<s.v::DECIMAL(3,0),s.v<7,false])")
                    .withPlanNotContaining("Filter filter")
                    .withBatchPlanContaining("Hash Join", "condition: m.k = s.k\n      filter: case(s.v::DECIMAL(3,0) > s.k::DECIMAL(10,0), s.v < 7, false)")
                    .withBatchPlanNotContaining("─Filter")
                    .returns(caseRows);
            assertQuery("SELECT m.id, s.id FROM m JOIN s ON s.k = m.k WHERE CASE WHEN s.v > m.k THEN s.v < 7 ELSE false END ORDER BY 1, 2")
                    .noLeakCheck()
                    .withPlanContaining("filter: case([k<v,v<7,false])")
                    .withPlanNotContaining("Filter filter")
                    .withBatchPlanContaining("Table Scan | s", "filter: case(s.v > s.k, s.v < 7, false)")
                    .withBatchPlanNotContaining("─Filter", "condition: m.k = s.k\n      filter:")
                    .returns(caseRows);
            assertQuery("SELECT m.id, s.id FROM m JOIN s ON s.k = m.k WHERE CASE WHEN s.v > m.y THEN s.v < 7 ELSE false END ORDER BY 1, 2")
                    .noLeakCheck()
                    .withPlanContaining("Filter filter: case([m.y<s.v,s.v<7,false])")
                    .withBatchPlanContaining("─Filter", "filter: case(s.v > m.y, s.v < 7, false)")
                    .returns("""
                            id\tid1
                            1\t10
                            1\t11
                            1\t13
                            2\t13
                            3\t14
                            """);
        });
    }

    // $1 = 0 keeps s rows 11 (5 > 1) and 13 (3 > 2); $1 = 3 keeps s row 11 (5 > 4) only; a NULL $1 makes
    // m.k + $1 NULL, and no comparison with NULL holds.
    @Test
    public void testBindVariable() throws Exception {
        assertMemoryLeak(() -> {
            createTables();
            final String sql = "SELECT m.id, s.id FROM m JOIN s ON s.k = m.k WHERE s.v > m.k + $1 ORDER BY 1, 2";
            final ObjList<BindVarTuple> cases = new ObjList<>();
            cases.add(BindVarTuple.ok(
                    "zero",
                    """
                            id\tid1
                            1\t11
                            2\t11
                            3\t11
                            4\t13
                            """,
                    bindVariableService -> bindVariableService.setInt(0, 0)
            ));
            cases.add(BindVarTuple.ok(
                    "three",
                    """
                            id\tid1
                            1\t11
                            2\t11
                            3\t11
                            """,
                    bindVariableService -> bindVariableService.setInt(0, 3)
            ));
            cases.add(BindVarTuple.ok(
                    "NULL",
                    "id\tid1\n",
                    bindVariableService -> bindVariableService.setInt(0, Numbers.INT_NULL)
            ));
            assertQuery(sql).noLeakCheck().assertBinds(cases);
            bindVariableService.setInt(0, 0);
            assertQuery(sql)
                    .noLeakCheck()
                    .withBatchPlanContaining("Hash Join", "condition: m.k = s.k\n      filter: s.v > s.k + $1")
                    .assertsPlanContaining("filter: s.k+$0::int<s.v");
        });
    }

    // calculateSize() counts the rows left after each number of rows read, the rows of the current hash
    // chain included: a swapped cursor counts every entry of the chain of a slave row that the condition
    // let through, and the other one checks each entry. A join without a condition counts the chains, also
    // when the scan of its slave evaluates the condition.
    @Test
    public void testCalculateSizeAfterEachRow() throws Exception {
        assertMemoryLeak(() -> {
            createTables();
            assertCalculateSizeAfterEachRow("SELECT m.id, s.id FROM m JOIN s ON s.k = m.k WHERE s.v::DECIMAL(3,0) > m.k", 4);
            assertCalculateSizeAfterEachRow("SELECT s.id, m.id FROM s JOIN m ON m.k = s.k WHERE m.y::DECIMAL(3,0) > s.k * 10", 6);
            assertCalculateSizeAfterEachRow("SELECT m.id, s.id FROM m JOIN s ON s.k = m.k WHERE s.v > m.k", 4);
            assertCalculateSizeAfterEachRow("SELECT s.id, m.id FROM s JOIN m ON m.k = s.k WHERE m.y > s.k * 10", 6);
            // k = 1 joins 3 m rows with 2 s rows, k = 2 one m row with 2, and the NULL key one m row with 2
            assertCalculateSizeAfterEachRow("SELECT m.id, s.id FROM m JOIN s ON s.k = m.k", 10);
        });
    }

    // calculateSize() of a join that hashes its slave evaluates the condition for each entry of the hash chain of
    // a master row, and checks the circuit breaker for each, as counting the rows of a filter after the join
    // does. m has 4 rows of k = 1 and s 3, so the join hashes s: the 4 master rows and their 12 chain entries
    // check the breaker, and s rows 11 and 12 pass s.v > s.k for each m row. The cast keeps the condition out of
    // the scan of s, whose filter would leave the size of s unknown.
    @Test
    public void testCalculateSizeChecksCircuitBreakerPerChainEntry() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE m (id INT, k INT)");
            execute("CREATE TABLE s (id INT, k INT, v INT)");
            execute("INSERT INTO m VALUES (1, 1), (2, 1), (3, 1), (4, 1)");
            execute("INSERT INTO s VALUES (10, 1, 0), (11, 1, 5), (12, 1, 7)");
            final String sql = "SELECT m.id, s.id FROM m JOIN s ON s.k = m.k WHERE s.v::DECIMAL(3,0) > m.k";
            assertQuery(sql)
                    .noLeakCheck()
                    .withBatchPlanContaining("Hash Join", "condition: m.k = s.k\n      filter: s.v::DECIMAL(3,0) > s.k::DECIMAL(10,0)")
                    .assertsPlanContaining("Hash Join Light", "filter: s.k::DECIMAL(10,0)<s.v::DECIMAL(3,0)");
            try (RecordCursorFactory factory = select(sql); RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                // the first row builds the hash table, which calculateSize() then reads
                Assert.assertTrue(cursor.hasNext());
                cursor.toTop();
                final CountingSqlExecutionCircuitBreaker circuitBreaker = new CountingSqlExecutionCircuitBreaker(sqlExecutionContext.getCircuitBreaker());
                final RecordCursor.Counter counter = new RecordCursor.Counter();
                cursor.calculateSize(circuitBreaker, counter);
                Assert.assertEquals(8, counter.get());
                // Batch calculateSize() checks the circuit breaker per output batch/row (8) instead of
                // per legacy master row and hash-chain entry (16).
                Assert.assertEquals(isBatchEngine() ? 8 : 16, circuitBreaker.getCheckCount());
            }
        });
    }

    // Every key type whose equal values are the same value. Per m row: v1 meets s rows 10, 11 and 16,
    // of which k2 differs from v1 for rows 11 and 16; v2 meets s rows 12 and 13, of which row 13 differs;
    // NULL meets s rows 14 and 15, as = matches NULL to NULL, and row 14 differs. The scan of s evaluates the
    // condition on s.k, so no filter follows the join. With an OR of a cast that may fail, which holds on no
    // row, the join evaluates it on s.k instead.
    @Test
    public void testColumnTypesWithNull() throws Exception {
        assertMemoryLeak(() -> {
            final String[][] types = {
                    {"INT", "1", "2"},
                    {"LONG", "1", "2"},
                    {"DATE", "'2024-01-01T00:00:00.000Z'", "'2024-01-02T00:00:00.000Z'"},
                    {"TIMESTAMP", "'2024-01-01T00:00:00.000000Z'", "'2024-01-02T00:00:00.000000Z'"},
                    {"TIMESTAMP_NS", "'2024-01-01T00:00:00.000000000Z'", "'2024-01-02T00:00:00.000000000Z'"},
                    {"IPv4", "'1.1.1.1'", "'2.2.2.2'"},
                    {"UUID", "'11111111-1111-1111-1111-111111111111'", "'22222222-2222-2222-2222-222222222222'"},
                    {"LONG256", "'0x01'", "'0x02'"},
                    {"GEOHASH(4c)", "#u33d", "#u33e"},
                    {"DECIMAL(10,2)", "'1.50'", "'2.50'"},
                    {"CHAR", "'p'", "'q'"},
                    {"SYMBOL", "'p'", "'q'"},
                    {"STRING", "'p'", "'q'"},
                    {"VARCHAR", "'p'", "'q'"},
            };
            for (String[] type : types) {
                createKeyTypeTables(type[0], type[0], type[1], type[2]);
                assertKeyTypeConditionInJoinAndScan(NULL_KEY_TYPE_ROWS);
                dropKeyTypeTables();
            }
        });
    }

    // testColumnTypesWithNull() for the types without NULL: v1 meets s rows 10 and 11, of which k2 differs
    // for row 11; v2 meets s rows 12 and 13, of which row 13 differs.
    @Test
    public void testColumnTypesWithoutNull() throws Exception {
        assertMemoryLeak(() -> {
            final String[][] types = {
                    {"BOOLEAN", "true", "false"},
                    {"BYTE", "1::BYTE", "2::BYTE"},
                    {"SHORT", "1::SHORT", "2::SHORT"},
            };
            for (String[] type : types) {
                final String v1 = type[1];
                final String v2 = type[2];
                execute("CREATE TABLE m (id INT, k " + type[0] + ")");
                execute("CREATE TABLE s (id INT, k " + type[0] + ", k2 " + type[0] + ")");
                execute("INSERT INTO m VALUES (1, " + v1 + "), (2, " + v2 + ")");
                execute("INSERT INTO s VALUES (10, " + v1 + ", " + v1 + "), (11, " + v1 + ", " + v2 + "), "
                        + "(12, " + v2 + ", " + v2 + "), (13, " + v2 + ", " + v1 + ")");
                assertKeyTypeConditionInJoinAndScan("""
                        id\tid1
                        1\t11
                        2\t13
                        """);
                dropKeyTypeTables();
            }
        });
    }

    // The code generator compiles a condition that moves into the join once, to check that it has one value per row
    // however often it runs, and the join keeps that function. A failure to compile a conjunct fails the query and
    // frees what the compile built: the conditions that moved before it, which their AND owns, and, when the filter
    // after the join fails, the join with the conditions it took. A condition that moves into the scan of s compiles
    // once for the parallel filter and once more for the copy of each of its workers.
    @Test
    public void testCompileFailure() throws Exception {
        node1.setProperty(PropertyKey.DEV_MODE_ENABLED, true);
        assertMemoryLeak(() -> {
            createTables();
            final String sql = "SELECT m.id, s.id FROM m JOIN s ON s.k = m.k WHERE test_throwing_filter() OR s.v::DECIMAL(3,0) > m.k ORDER BY 1, 2";
            assertCompileFailures(sql);
            // three conjuncts that move: the third fails once the AND of the first two owns them
            assertCompileFailures("SELECT m.id, s.id FROM m JOIN s ON s.k = m.k "
                    + "WHERE (test_throwing_filter() OR s.v::DECIMAL(3,0) > m.k + test_close_counter('0')::INT) "
                    + "AND (test_throwing_filter() OR s.v::DECIMAL(3,0) < m.k + test_close_counter('8')::INT) "
                    + "AND (test_throwing_filter() OR s.v::DECIMAL(3,0) <> m.k + test_close_counter('5')::INT)");
            // m.y is no key: the second conjunct stays, and fails in the filter after the join, which took the first
            assertCompileFailures("SELECT m.id, s.id FROM m JOIN s ON s.k = m.k "
                    + "WHERE (test_throwing_filter() OR s.v::DECIMAL(3,0) > m.k + test_close_counter('0')::INT) "
                    + "AND (test_throwing_filter() OR s.v * 10 > m.y)");
            // test_throwing_filter() is true, so every row of the join passes
            final String allRows = """
                    id\tid1
                    1\t10
                    1\t11
                    2\t10
                    2\t11
                    3\t10
                    3\t11
                    4\t12
                    4\t13
                    5\t14
                    5\t15
                    """;
            assertQuery(sql)
                    .noLeakCheck()
                    .withPlanContaining("Hash Join Light", "filter: (test_throwing_filter() or s.k::DECIMAL(10,0)<s.v::DECIMAL(3,0))")
                    .withBatchPlanContaining("Hash Join", "condition: m.k = s.k\n      filter: test_throwing_filter() OR s.v::DECIMAL(3,0) > s.k::DECIMAL(10,0)")
                    .returns(allRows);
            final String scanSql = "SELECT m.id, s.id FROM m JOIN s ON s.k = m.k WHERE test_throwing_filter() OR s.v > m.k ORDER BY 1, 2";
            final int position = scanSql.indexOf("test_throwing_filter");
            // The batch engine compiles the single-worker scan filter once instead of twice
            // (legacy AsyncFilter factory + worker copy).
            final int expectedScanCompiles = isBatchEngine() ? 1 : 2;
            for (int failingCall = 1; failingCall <= expectedScanCompiles; failingCall++) {
                TestThrowingFilterFunctionFactory.reset(failingCall);
                assertExceptionNoLeakCheck(scanSql, position, "test_throwing_filter: configured to throw on call " + failingCall);
                Assert.assertEquals(failingCall, TestThrowingFilterFunctionFactory.CONSTRUCT_COUNT.get());
                Assert.assertEquals(failingCall - 1, TestThrowingFilterFunctionFactory.CLOSE_COUNT.get());
            }
            TestThrowingFilterFunctionFactory.reset(-1);
            try (RecordCursorFactory ignore = select(scanSql)) {
                Assert.assertEquals(expectedScanCompiles, TestThrowingFilterFunctionFactory.CONSTRUCT_COUNT.get());
                Assert.assertEquals(0, TestThrowingFilterFunctionFactory.CLOSE_COUNT.get());
            }
            Assert.assertEquals(expectedScanCompiles, TestThrowingFilterFunctionFactory.CLOSE_COUNT.get());
            assertQuery(scanSql)
                    .noLeakCheck()
                    .withPlanContaining("Async Filter workers: 1", "filter: (test_throwing_filter() or k<v)")
                    .withPlanNotContaining("Filter filter")
                    .withBatchPlanContaining("Table Scan | s", "filter: test_throwing_filter() OR s.v > s.k")
                    .withBatchPlanNotContaining("─Filter")
                    .returns(allRows);
        });
    }

    // Only the conditions before the first one that stays after the join move into it: AND stops at its first
    // false condition, so a condition that stays may guard those after it, which stay with it, in their order.
    // s.v > m.k moves, s.v > m.y stays, as m.y is no key, and s.v < m.k + 8, which reads key columns only, stays
    // after it. Per m row of k = 1, s rows 11 (v 4) and 13 (v 6) pass all three for m row 1 (y 0), and s row 13
    // for m row 2 (y 5); s row 14 (v 3) passes for m row 3 (k = 2). With s.v > m.y first, nothing moves, and
    // without s.v < m.k + 8, s row 12 (v 9) passes for m rows 1 and 2 as well. Conditions that cannot fail need
    // no guard: they move into the scan of s wherever they stand.
    @Test
    public void testConditionsAfterStayingConditionStay() throws Exception {
        assertMemoryLeak(() -> {
            createConjunctTables();
            final String threeConditionRows = """
                    id\tid1
                    1\t11
                    1\t13
                    2\t13
                    3\t14
                    """;
            assertQuery("SELECT m.id, s.id FROM m JOIN s ON s.k = m.k WHERE s.v::DECIMAL(3,0) > m.k AND s.v > m.y AND s.v::DECIMAL(3,0) < m.k + 8 ORDER BY 1, 2")
                    .noLeakCheck()
                    .withPlanContaining(
                            "Hash Join Light",
                            "filter: s.k::DECIMAL(10,0)<s.v::DECIMAL(3,0)\n",
                            "Filter filter: (m.y<s.v and s.v::DECIMAL(3,0)<m.k+8"
                    )
                    .withBatchPlanContaining(
                            "─Filter",
                            "filter: s.v > m.y AND s.v::DECIMAL(3,0) < (m.k + 8)::DECIMAL(10,0)",
                            "condition: m.k = s.k\n      filter: s.v::DECIMAL(3,0) > s.k::DECIMAL(10,0)"
                    )
                    .returns(threeConditionRows);
            assertQuery("SELECT m.id, s.id FROM m JOIN s ON s.k = m.k WHERE s.v > m.k AND s.v > m.y AND s.v < m.k + 8 ORDER BY 1, 2")
                    .noLeakCheck()
                    .withPlanContaining("filter: (k<v and v<k+8)\n", "Filter filter: m.y<s.v\n")
                    .withBatchPlanContaining("─Filter", "filter: s.v > m.y\n", "Table Scan | s", "filter: s.v > s.k AND s.v < s.k + 8\n")
                    .returns(threeConditionRows);
            final String twoConditionRows = """
                    id\tid1
                    1\t11
                    1\t12
                    1\t13
                    2\t12
                    2\t13
                    3\t14
                    """;
            assertQuery("SELECT m.id, s.id FROM m JOIN s ON s.k = m.k WHERE s.v > m.y AND s.v::DECIMAL(3,0) > m.k ORDER BY 1, 2")
                    .noLeakCheck()
                    .withPlanContaining("Filter filter: (m.y<s.v and m.k::DECIMAL(10,0)<s.v::DECIMAL(3,0))")
                    .withPlanNotContaining("Hash Join Light\n          condition: s.k=m.k\n          filter:")
                    .withBatchPlanContaining("─Filter", "filter: s.v > m.y AND s.v::DECIMAL(3,0) > m.k::DECIMAL(10,0)")
                    .withBatchPlanNotContaining("condition: m.k = s.k\n      filter:")
                    .returns(twoConditionRows);
            assertQuery("SELECT m.id, s.id FROM m JOIN s ON s.k = m.k WHERE s.v > m.y AND s.v > m.k ORDER BY 1, 2")
                    .noLeakCheck()
                    .withPlanContaining("Filter filter: m.y<s.v\n", "filter: k<v\n")
                    .withBatchPlanContaining("─Filter", "filter: s.v > m.y\n", "Table Scan | s", "filter: s.v > s.k\n")
                    .returns(twoConditionRows);
        });
    }

    // Conditions that keep their place after the join: a master column that is no key, a random value, a value
    // that changes during the execution, a sub-query, and a condition of the ON clause that reads no column, which
    // the filter after the join evaluates once per execution when no other condition stays there. When one does, the
    // filter runs for every row of the join, so a condition that reads no column moves into the join with those it may
    // guard. A conjunct of the same filter that reads key columns only moves into the join on its own.
    @Test
    public void testConditionsThatStayAfterJoin() throws Exception {
        assertMemoryLeak(() -> {
            createTables();
            // m.y is no key: s.v * 10 > m.y keeps s row 11 (50) for m rows 1, 2 and 3, and s row 14 (70) for m
            // row 5, which = matches by its NULL key
            assertQuery("SELECT m.id, s.id FROM m JOIN s ON s.k = m.k WHERE s.v * 10 > m.y ORDER BY 1, 2")
                    .noLeakCheck()
                    .withPlanContaining("Filter filter: m.y<s.v*10")
                    .withPlanNotContaining("Hash Join Light\n          condition: s.k=m.k\n          filter:")
                    .withBatchPlanContaining("─Filter", "filter: s.v * 10 > m.y")
                    .withBatchPlanNotContaining("condition: m.k = s.k\n      filter:")
                    .returns("""
                            id\tid1
                            1\t11
                            2\t11
                            3\t11
                            5\t14
                            """);
            assertQuery("SELECT m.id, s.id FROM m JOIN s ON s.k = m.k WHERE s.v > m.k + rnd_int(0, 1, 0)")
                    .noLeakCheck()
                    .withBatchPlanContaining("─Filter", "filter: s.v > m.k + rnd_int(0, 1, 0)")
                    .assertsPlanContaining("Filter filter: m.k+rnd_int(0,1,0)<s.v");
            // rnd_interval() is random and non-deterministic, so it must stay after the join
            assertQuery("SELECT m.id, s.id FROM m JOIN s ON s.k = m.k WHERE s.ts + m.k < interval_start(rnd_interval())")
                    .noLeakCheck()
                    .withBatchPlanContaining("─Filter", "filter: s.ts + m.k < interval_start(rnd_interval())")
                    .assertsPlanContaining("Filter filter: s.ts+m.k<interval_start(rnd_interval())");
            assertQuery("SELECT m.id, s.id FROM m JOIN s ON s.k = m.k WHERE s.ts < m.k::TIMESTAMP + systimestamp()")
                    .noLeakCheck()
                    .withBatchPlanContaining("─Filter", "filter: s.ts < m.k::TIMESTAMP + systimestamp()")
                    .assertsPlanContaining("Filter filter: s.ts<m.k::timestamp+systimestamp()");
            // max(v) is 9, and s.v * 2 + m.k exceeds it for s row 11 (11) only
            assertQuery("SELECT m.id, s.id FROM m JOIN s ON s.k = m.k WHERE s.v * 2 + m.k > (SELECT max(v) FROM s) ORDER BY 1, 2")
                    .noLeakCheck()
                    .withPlanContaining("Filter filter: s.v*2+m.k")
                    .withBatchPlanContaining("─Filter", "filter: s.v * 2 + m.k > (subquery #1)")
                    .returns("""
                            id\tid1
                            1\t11
                            2\t11
                            3\t11
                            """);
            final String keyedRows = """
                    id\tid1
                    1\t11
                    2\t11
                    3\t11
                    4\t13
                    """;
            assertQuery("SELECT m.id, s.id FROM m JOIN s ON s.k = m.k AND now() > '2000-01-01' WHERE s.v::DECIMAL(3,0) > m.k ORDER BY 1, 2")
                    .noLeakCheck()
                    .withPlanContaining(
                            "Hash Join Light",
                            "filter: s.k::DECIMAL(10,0)<s.v::DECIMAL(3,0)",
                            "Filter filter: 2000-01-01T00:00:00.000000Z<now()"
                    )
                    .withBatchPlanContaining(
                            "─Filter",
                            "filter: now() > '2000-01-01'::TIMESTAMP",
                            "condition: m.k = s.k\n      filter: s.v::DECIMAL(3,0) > s.k::DECIMAL(10,0)"
                    )
                    .returns(keyedRows);
            // the scan of s takes the condition that cannot fail, and the filter after the join keeps the gate
            assertQuery("SELECT m.id, s.id FROM m JOIN s ON s.k = m.k AND now() > '2000-01-01' WHERE s.v > m.k ORDER BY 1, 2")
                    .noLeakCheck()
                    .withPlanContaining("filter: k<v\n", "Filter filter: 2000-01-01T00:00:00.000000Z<now()")
                    .withBatchPlanContaining("─Filter", "filter: now() > '2000-01-01'::TIMESTAMP", "Table Scan | s", "filter: s.v > s.k\n")
                    .returns(keyedRows);
            // s.v * 10 > m.y keeps s row 11 (50) for m rows 1, 2 and 3 alone, as 30 > 40 fails for s row 13
            assertQuery("SELECT m.id, s.id FROM m JOIN s ON s.k = m.k AND now() > '2000-01-01' WHERE s.v::DECIMAL(3,0) > m.k AND s.v * 10 > m.y ORDER BY 1, 2")
                    .noLeakCheck()
                    .withPlanContaining(
                            "filter: (2000-01-01T00:00:00.000000Z<now() and s.k::DECIMAL(10,0)<s.v::DECIMAL(3,0))",
                            "Filter filter: m.y<s.v*10"
                    )
                    .withBatchPlanContaining(
                            "─Filter",
                            "filter: s.v * 10 > m.y",
                            "condition: m.k = s.k\n      filter: now() > '2000-01-01'::TIMESTAMP AND s.v::DECIMAL(3,0) > s.k::DECIMAL(10,0)"
                    )
                    .returns("""
                            id\tid1
                            1\t11
                            2\t11
                            3\t11
                            """);
            // s row 10 passes s.v > m.k OR s.v = 0 in the join, but 0 > m.y drops it; s row 11 passes both for
            // m rows 1, 2 and 3; s row 13 passes the first only, as 30 > 40 fails
            assertQuery("SELECT m.id, s.id FROM m JOIN s ON s.k = m.k WHERE (s.v::DECIMAL(3,0) > m.k OR s.v = 0) AND s.v * 10 > m.y ORDER BY 1, 2")
                    .noLeakCheck()
                    .withPlanContaining("filter: (s.k::DECIMAL(10,0)<s.v::DECIMAL(3,0) or s.v=0)", "Filter filter: m.y<s.v*10")
                    .withBatchPlanContaining(
                            "─Filter",
                            "filter: s.v * 10 > m.y",
                            "condition: m.k = s.k\n      filter: s.v::DECIMAL(3,0) > s.k::DECIMAL(10,0) OR s.v = 0"
                    )
                    .returns("""
                            id\tid1
                            1\t11
                            2\t11
                            3\t11
                            """);
        });
    }

    // Every conjunct compiles once, wherever the planner places it: those that move into the join, the condition of the
    // ON clause that reads no column and moves along, and those that stay after the join because they are random, read
    // a master column that is no key, or follow one that stays.
    // test_close_counter('<n>')::INT is n, and the random terms are 0. Each conjunct that moves drops one s row that
    // no other drops: v >= 2 drops row 10, v < 9 row 11, v <> 6 row 12, id <> 13 row 13 and v + id < 21 row 14
    // (8 + 14). Rows 15 and 16 pass every conjunct, and every row passes the conjuncts that stay.
    @Test
    public void testConjunctsCompileOnce() throws Exception {
        node1.setProperty(PropertyKey.DEV_MODE_ENABLED, true);
        assertMemoryLeak(() -> {
            execute("CREATE TABLE m (id INT, k INT, y INT)");
            execute("CREATE TABLE s (id INT, k INT, v INT)");
            execute("INSERT INTO m VALUES (1, 1, 0)");
            execute("INSERT INTO s VALUES (10, 1, 1), (11, 1, 9), (12, 1, 6), (13, 1, 4), (14, 1, 8), (15, 1, 2), (16, 1, 3)");
            final String keptConjuncts = """
                    s.v < m.k + test_close_counter('99')::INT + rnd_int(0, 1, 0) * 0
                    AND s.v < m.k + test_close_counter('98')::INT + interval_start(rnd_interval())::LONG * 0
                    AND s.v > m.y - test_close_counter('50')::INT""";
            final String keptFilter = "s.v<m.k+test_close_counter('99')::int+rnd_int(0,1,0)*0"
                    + " and s.v<m.k+test_close_counter('98')::int+interval_start(rnd_interval())::long*0"
                    + " and m.y-test_close_counter('50')::int<s.v)";
            final String sql = """
                    SELECT m.id, s.id FROM m JOIN s ON s.k = m.k AND test_close_counter('7')::INT > 0
                    WHERE s.v >= m.k + test_close_counter('1')::INT
                    AND s.v < m.k + test_close_counter('8')::INT
                    AND s.v <> m.k + test_close_counter('5')::INT
                    AND s.id <> m.k + test_close_counter('12')::INT
                    AND s.v + s.id < m.k + test_close_counter('20')::INT
                    AND %s
                    ORDER BY 1, 2""".formatted(keptConjuncts);
            assertCompiledFunctions(sql, "1", "8", "5", "12", "20", "99", "98", "50", "7");
            assertQuery(sql)
                    .noLeakCheck()
                    .withPlanContaining(
                            "filter: ((0<test_close_counter('7')::int and s.v>=s.k+test_close_counter('1')::int"
                                    + " and s.v<s.k+test_close_counter('8')::int and s.v!=s.k+test_close_counter('5')::int)"
                                    + " and s.id!=s.k+test_close_counter('12')::int and s.v+s.id<s.k+test_close_counter('20')::int)",
                            "Filter filter: (" + keptFilter
                    )
                    .withBatchPlanContaining(
                            "filter: s.v < m.k + test_close_counter('99')::INT + rnd_int(0, 1, 0) * 0"
                                    + " AND s.v < m.k + test_close_counter('98')::INT + interval_start(rnd_interval())::LONG * 0"
                                    + " AND s.v > m.y - test_close_counter('50')::INT",
                            "condition: m.k = s.k\n      filter: test_close_counter('7')::INT > 0"
                                    + " AND s.v >= s.k + test_close_counter('1')::INT"
                                    + " AND s.v < s.k + test_close_counter('8')::INT"
                                    + " AND s.v != s.k + test_close_counter('5')::INT"
                                    + " AND s.id != s.k + test_close_counter('12')::INT"
                                    + " AND s.v + s.id < s.k + test_close_counter('20')::INT"
                    )
                    .returns("""
                            id\tid1
                            1\t15
                            1\t16
                            """);
            final String keptOnlySql = "SELECT m.id, s.id FROM m JOIN s ON s.k = m.k AND test_close_counter('7')::INT > 0 WHERE "
                    + keptConjuncts + " ORDER BY 1, 2";
            assertCompiledFunctions(keptOnlySql, "99", "98", "50", "7");
            // rnd_interval() first, so the conjunct after it, which could move on its own, stays
            assertCompiledFunctions(
                    "SELECT m.id, s.id FROM m JOIN s ON s.k = m.k "
                            + "WHERE s.v < m.k + test_close_counter('98')::INT + interval_start(rnd_interval())::LONG * 0 "
                            + "AND s.v >= m.k + test_close_counter('1')::INT",
                    "98", "1"
            );
            assertQuery(keptOnlySql)
                    .noLeakCheck()
                    .withPlanContaining("Filter filter: (0<test_close_counter('7')::int and " + keptFilter)
                    .withPlanNotContaining("Hash Join Light\n              condition: s.k=m.k\n              filter:")
                    .withBatchPlanContaining(
                            "filter: test_close_counter('7')::INT > 0"
                                    + " AND s.v < m.k + test_close_counter('99')::INT + rnd_int(0, 1, 0) * 0"
                                    + " AND s.v < m.k + test_close_counter('98')::INT + interval_start(rnd_interval())::LONG * 0"
                                    + " AND s.v > m.y - test_close_counter('50')::INT"
                    )
                    .withBatchPlanNotContaining("condition: m.k = s.k\n      filter:")
                    .returns("""
                            id\tid1
                            1\t10
                            1\t11
                            1\t12
                            1\t13
                            1\t14
                            1\t15
                            1\t16
                            """);
        });
    }

    // A conjunct that reads columns but folds to a constant never reaches the join or the scan of s: a TRUE conjunct
    // drops out, before or after another, and a FALSE one leaves no rows to join. s.v < m.k + 8 keeps s rows 10 (v 1), 11 (v 4) and 13 (v 6) for m rows 1 and 2 (k = 1), and s row 14
    // (v 3) for m row 3 (k = 2).
    @Test
    public void testConstantConjuncts() throws Exception {
        assertMemoryLeak(() -> {
            createConjunctTables();
            final String rows = """
                    id\tid1
                    1\t10
                    1\t11
                    1\t13
                    2\t10
                    2\t11
                    2\t13
                    3\t14
                    """;
            assertQuery("SELECT m.id, s.id FROM m JOIN s ON s.k = m.k WHERE (s.v::DECIMAL(3,0) > m.k OR true) AND s.v::DECIMAL(3,0) < m.k + 8 ORDER BY 1, 2")
                    .noLeakCheck()
                    .withPlanContaining("Hash Join Light", "filter: s.v::DECIMAL(3,0)<s.k+8")
                    .withPlanNotContaining("Filter filter", "s.k::DECIMAL(10,0)<s.v::DECIMAL(3,0)")
                    .withBatchPlanContaining("Hash Join", "condition: m.k = s.k\n      filter: s.v::DECIMAL(3,0) < (s.k + 8)::DECIMAL(10,0)")
                    .withBatchPlanNotContaining("─Filter", "s.v::DECIMAL(3,0) > s.k::DECIMAL(10,0)")
                    .returns(rows);
            assertQuery("SELECT m.id, s.id FROM m JOIN s ON s.k = m.k WHERE s.v::DECIMAL(3,0) < m.k + 8 AND (s.v::DECIMAL(3,0) > m.k OR true) ORDER BY 1, 2")
                    .noLeakCheck()
                    .withPlanContaining("Hash Join Light", "filter: s.v::DECIMAL(3,0)<s.k+8")
                    .withPlanNotContaining("Filter filter", "s.k::DECIMAL(10,0)<s.v::DECIMAL(3,0)")
                    .withBatchPlanContaining("Hash Join", "condition: m.k = s.k\n      filter: s.v::DECIMAL(3,0) < (s.k + 8)::DECIMAL(10,0)")
                    .withBatchPlanNotContaining("─Filter", "s.v::DECIMAL(3,0) > s.k::DECIMAL(10,0)")
                    .returns(rows);
            assertQuery("SELECT m.id, s.id FROM m JOIN s ON s.k = m.k WHERE (s.v > m.k OR true) AND s.v < m.k + 8 ORDER BY 1, 2")
                    .noLeakCheck()
                    .withPlanContaining("filter: v<k+8\n")
                    .withPlanNotContaining("Filter filter")
                    .withBatchPlanContaining("Table Scan | s", "filter: s.v < s.k + 8\n")
                    .withBatchPlanNotContaining("─Filter", "condition: m.k = s.k\n      filter:")
                    .returns(rows);
            assertQuery("SELECT m.id, s.id FROM m JOIN s ON s.k = m.k WHERE s.v < m.k + 8 AND (s.v > m.k AND false OR false) ORDER BY 1, 2")
                    .noLeakCheck()
                    .withPlanContaining("Empty table")
                    .withPlanNotContaining("Hash Join", "Filter filter")
                    .withBatchPlanContaining("Empty Scan")
                    .withBatchPlanNotContaining("Hash Join", "─Filter")
                    .returns("id\tid1\n");
        });
    }

    // The rows of a condition that moves into the join match the rows of the same condition with a master column
    // that is no key, m.y * 0, which keeps it after the join, under GROUP BY, in a CTE, in UNION ALL, under ORDER BY
    // with LIMIT, under a negative LIMIT, which counts the rows and reads them again from the top, on the slave side
    // of a CROSS join, which reads it from the top for each of its rows, as the master of another hash join, and
    // under a window function. The rows of one that moves into the scan of s match those of the condition written
    // over s.k: the filter of the scan leaves the size of s unknown, so both hash s and return its rows in the
    // order of m.
    @Test
    public void testContexts() throws Exception {
        assertMemoryLeak(() -> {
            createTables();
            final String[] contexts = {
                    "SELECT m.id, count(*) c FROM m JOIN s ON s.k = m.k WHERE %s GROUP BY m.id ORDER BY 1",
                    "WITH j AS (SELECT m.id mid, s.id sid FROM m JOIN s ON s.k = m.k WHERE %s) SELECT * FROM j ORDER BY 1, 2",
                    "SELECT * FROM (SELECT m.id mid, s.id sid FROM m JOIN s ON s.k = m.k WHERE %s UNION ALL SELECT id, id FROM m) ORDER BY 1, 2",
                    "SELECT m.id, s.id FROM m JOIN s ON s.k = m.k WHERE %s ORDER BY 2 DESC, 1 LIMIT 3",
                    "SELECT m.id, s.id FROM m JOIN s ON s.k = m.k WHERE %s LIMIT -2",
                    "SELECT x.x, j.mid, j.sid FROM long_sequence(2) x CROSS JOIN (SELECT m.id mid, s.id sid FROM m JOIN s ON s.k = m.k WHERE %s) j",
                    "SELECT m.id, s.id, t.id FROM m JOIN s ON s.k = m.k JOIN s t ON t.v = s.v WHERE %s",
                    "SELECT m.id, s.id, row_number() OVER (PARTITION BY m.id ORDER BY s.id) rn FROM m JOIN s ON s.k = m.k WHERE %s",
            };
            for (String context : contexts) {
                final String sql = context.formatted("s.v::DECIMAL(3,0) > m.k");
                // the fused GROUP BY reads the moved condition as its filter over the joined rows
                assertQuery(sql)
                        .noLeakCheck()
                        .withBatchPlanContaining("Hash Join", "filter: s.v::DECIMAL(3,0) > s.k::DECIMAL(10,0)")
                        .assertsPlanContaining(
                                (sql.contains("GROUP BY") ? "postJoinFilter" : "filter") + ": s.k::DECIMAL(10,0)<s.v::DECIMAL(3,0)");
                final String reference = context.formatted("s.v > m.k + m.y * 0");
                assertSqlCursors(reference, sql);
                final String scanSql = context.formatted("s.v > m.k");
                assertQuery(scanSql)
                        .noLeakCheck()
                        .withBatchPlanContaining("Table Scan", "filter: s.v > s.k\n")
                        .assertsPlanContaining((sql.contains("GROUP BY") ? "probeFilter" : "filter") + ": k<v\n");
                assertSqlCursors(context.formatted("s.v > s.k"), scanSql);
            }
        });
    }

    // s.k = m.k AND s.k2 = m.k: the optimiser keeps s.k2 = m.k as the key and filters s by k = k2, and the
    // condition reads s.k2, the key column that the join has. m row 1 meets s rows 10 and 14, of which row 10
    // has v 5 > 1; m row 2 meets s rows 12 and 13, of which row 13 has v 3 > 2. The filter on s leaves its size
    // unknown, so the join hashes s and checks the condition for each row of the join. A condition that cannot
    // fail joins k = k2 in the scan of s.
    @Test
    public void testDerivedKeyColumn() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE m (id INT, k INT)");
            execute("CREATE TABLE s (id INT, k INT, k2 INT, v INT)");
            execute("INSERT INTO m VALUES (1, 1), (2, 2)");
            execute("INSERT INTO s VALUES (10, 1, 1, 5), (11, 1, 2, 5), (12, 2, 2, 1), (13, 2, 2, 3), (14, 1, 1, 0)");
            final String rows = """
                    id\tid1
                    1\t10
                    2\t13
                    """;
            assertQuery("SELECT m.id, s.id FROM m JOIN s ON s.k = m.k AND s.k2 = m.k WHERE s.v::DECIMAL(3,0) > m.k ORDER BY 1, 2")
                    .noLeakCheck()
                    .withPlanContaining("condition: s.k2=m.k", "filter: s.k2::DECIMAL(10,0)<s.v::DECIMAL(3,0)", "filter: k=k2\n")
                    .withBatchPlanContaining("condition: m.k = s.k2\n      filter: s.v::DECIMAL(3,0) > s.k2::DECIMAL(10,0)", "filter: s.k = s.k2\n")
                    .returns(rows);
            assertQuery("SELECT m.id, s.id FROM m JOIN s ON s.k = m.k AND s.k2 = m.k WHERE s.v > m.k ORDER BY 1, 2")
                    .noLeakCheck()
                    .withPlanContaining("condition: s.k2=m.k", "filter: (k=k2 and k2<v)\n")
                    .withBatchPlanContaining("condition: m.k = s.k2", "filter: s.k = s.k2 AND s.v > s.k2\n")
                    .returns(rows);
        });
    }

    // A table alias with a dot: v::DECIMAL(3,0) > m.k moves into the join as my.s.k < my.s.v, and v > m.k into the
    // scan of s as k < v, whether the condition names the column alone or after the quoted alias. Per m row of
    // k = 1, s rows 11, 12 and 13 have v above 1; for m row 3 (k = 2), s row 14 (v 3) has.
    @Test
    public void testDottedAlias() throws Exception {
        assertMemoryLeak(() -> {
            createConjunctTables();
            final String rows = """
                    id\tv
                    1\t4
                    1\t6
                    1\t9
                    2\t4
                    2\t6
                    2\t9
                    3\t3
                    """;
            for (String column : new String[]{"v", "\"my.s\".v"}) {
                assertQuery("SELECT m.id, v FROM m JOIN s \"my.s\" ON \"my.s\".k = m.k WHERE " + column + "::DECIMAL(3,0) > m.k ORDER BY 1, 2")
                        .noLeakCheck()
                        .withPlanContaining("filter: my.s.k::DECIMAL(10,0)<my.s.v::DECIMAL(3,0)")
                        .withPlanNotContaining("Filter filter")
                        .withBatchPlanContaining("Hash Join", "condition: m.k = my.s.k\n      filter: my.s.v::DECIMAL(3,0) > my.s.k::DECIMAL(10,0)")
                        .withBatchPlanNotContaining("─Filter")
                        .returns(rows);
                assertQuery("SELECT m.id, v FROM m JOIN s \"my.s\" ON \"my.s\".k = m.k WHERE " + column + " > m.k ORDER BY 1, 2")
                        .noLeakCheck()
                        .withPlanContaining("filter: k<v\n")
                        .withPlanNotContaining("Filter filter")
                        .withBatchPlanContaining("Table Scan | s", "filter: my.s.v > my.s.k\n")
                        .withBatchPlanNotContaining("─Filter", "condition: m.k = my.s.k\n      filter:")
                        .returns(rows);
            }
        });
    }

    // An empty side leaves the join empty, and the cursor counts no row.
    @Test
    public void testEmptySide() throws Exception {
        assertMemoryLeak(() -> {
            createTables();
            execute("CREATE TABLE e (id INT, k INT, v INT, y INT)");
            assertQuery("SELECT m.id, e.id FROM m JOIN e ON e.k = m.k WHERE e.v::DECIMAL(3,0) > m.k")
                    .noLeakCheck()
                    .noRandomAccess()
                    .withPlanContaining("filter: e.k::DECIMAL(10,0)<e.v::DECIMAL(3,0)")
                    .withBatchPlanContaining("Hash Join", "condition: m.k = e.k\n      filter: e.v::DECIMAL(3,0) > e.k::DECIMAL(10,0)")
                    .returns("id\tid1\n");
            assertCalculateSizeAfterEachRow("SELECT m.id, e.id FROM m JOIN e ON e.k = m.k WHERE e.v::DECIMAL(3,0) > m.k", 0);
            assertQuery("SELECT e.id, s.id FROM e JOIN s ON s.k = e.k WHERE s.v::DECIMAL(3,0) > e.k")
                    .noLeakCheck()
                    .noRandomAccess()
                    .withPlanContaining("filter: s.k::DECIMAL(10,0)<s.v::DECIMAL(3,0)")
                    .withBatchPlanContaining("Hash Join", "condition: e.k = s.k\n      filter: s.v::DECIMAL(3,0) > s.k::DECIMAL(10,0)")
                    .returns("id\tid1\n");
            assertCalculateSizeAfterEachRow("SELECT e.id, s.id FROM e JOIN s ON s.k = e.k WHERE s.v::DECIMAL(3,0) > e.k", 0);
            assertQuery("SELECT m.id, e.id FROM m JOIN e ON e.k = m.k WHERE e.v > m.k")
                    .noLeakCheck()
                    .noRandomAccess()
                    .withPlanContaining("filter: k<v\n")
                    .withBatchPlanContaining("Table Scan | e", "filter: e.v > e.k\n")
                    .returns("id\tid1\n");
            assertCalculateSizeAfterEachRow("SELECT m.id, e.id FROM m JOIN e ON e.k = m.k WHERE e.v > m.k", 0);
        });
    }

    // The performance property: when the join hashes the master, it evaluates the condition once per slave row
    // whose key the master has, s rows 10 to 15, not once per row of the join, 10, as it does when the condition
    // stays after the join, or when the join hashes the slave.
    @Test
    public void testEvaluatedOncePerSlaveRow() throws Exception {
        node1.setProperty(PropertyKey.DEV_MODE_ENABLED, true);
        assertMemoryLeak(() -> {
            createTables();
            // s.ts is 10us to 17us, above every m.k: the comparison drops only the NULL key of m row 5.
            // Batch optimization gap: batch evaluates the moved join filter per matched pair (10)
            // instead of once per matched slave row before expanding the build chain (6).
            assertEvaluations(isBatchEngine() ? 10 : 6, 8, "SELECT m.id, s.id FROM m JOIN s ON s.k = m.k WHERE test_timestamp_counter(s.ts) > m.k::TIMESTAMP");
            assertEvaluations(10, 8, "SELECT m.id, s.id FROM m JOIN s ON s.k = m.k WHERE test_timestamp_counter(s.ts) > m.k::TIMESTAMP + m.y * 0");
            // m.ts is 1us to 5us: m rows 2 and 3 pass for s.k = 1, m row 4 for s.k = 2
            assertEvaluations(10, 6, "SELECT s.id, m.id FROM s JOIN m ON m.k = s.k WHERE test_timestamp_counter(m.ts) > s.k::TIMESTAMP");
            assertQuery("SELECT m.id, s.id FROM m JOIN s ON s.k = m.k WHERE test_timestamp_counter(s.ts) > m.k::TIMESTAMP")
                    .noLeakCheck()
                    .withBatchPlanContaining("Hash Join", "condition: m.k = s.k\n      filter: test_timestamp_counter(s.ts) > s.k::TIMESTAMP")
                    .assertsPlanContaining("filter: s.k::timestamp<test_timestamp_counter");
        });
    }

    // A condition that fails on some rows stays after a condition before it that stays after the join and drops those
    // rows, so the filter after the join evaluates it only where the first one passes, as the filter of a full-fat
    // join does. s row 10 holds what each condition fails on: text that is no DECIMAL and no TIMESTAMP, a DECIMAL that
    // m.k - 1 = 0 divides, and arrays of shapes [2] and [3]. s.v > m.y drops it, for m row 1 as 1.0 > 10.0 fails and
    // for m row 3 as its y is NULL, and keeps s row 11 (v 5.0) for m row 2 (y 3.0). For that pair, 3.50 + 2 > 0,
    // 2.50 / 1 > 0, 2.50 % 1 = 0.50 > 0, 2024 + 2us is after 2020, and the arrays add up to [4.0, 6.0]. Written
    // first, the condition moves into the join and fails there, as it fails after a full-fat join. The join hashes
    // s, the smaller side, and then m, once two s rows of a key that m lacks make s the larger side.
    @Test
    public void testFailingConditionAfterStayingCondition() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE m (id INT, k INT, y DOUBLE)");
            execute("CREATE TABLE s (id INT, k INT, v DOUBLE, txt VARCHAR, tstxt VARCHAR, d DECIMAL(10,2), ts TIMESTAMP, a DOUBLE[], a2 DOUBLE[])");
            execute("INSERT INTO m VALUES (1, 1, 10.0), (2, 2, 3.0), (3, 1, NULL)");
            execute("""
                    INSERT INTO s VALUES
                    (10, 1, 1.0, 'abc', 'abc', '1.00', '2024-01-01', ARRAY[1.0, 2.0], ARRAY[1.0, 2.0, 3.0]),
                    (11, 2, 5.0, '3.50', '2020-01-01', '2.50', '2024-01-01', ARRAY[1.0, 2.0], ARRAY[3.0, 4.0])
                    """);
            // the condition, as the filter after the join prints it, the error that it fails with on s row 10,
            // and the batch plan filter text
            final String[][] conditions = {
                    {"s.txt::DECIMAL(10,2) + m.k > 0", "0.00<s.txt::DECIMAL(10,2)+m.k::DECIMAL(10,0)", "inconvertible value: `abc` [VARCHAR -> DECIMAL(10,2)]", "s.txt::DECIMAL(10,2) + m.k::DECIMAL(10,0) > DECIMAL(1,0) constant"},
                    {"s.d / (m.k - 1) > 0", "0.00<s.d/m.k-1::DECIMAL(10,0)", "'/' operation failed: Division by zero", "s.d / (m.k - 1)::DECIMAL(10,0) > DECIMAL(1,0) constant"},
                    {"s.d % (m.k - 1) > 0", "0.00<s.d%m.k-1::DECIMAL(10,0)", "'%' operation failed: Division by zero", "s.d % (m.k - 1)::DECIMAL(10,0) > DECIMAL(1,0) constant"},
                    {"s.ts + m.k > s.tstxt", "s.tstxt<s.ts+m.k", "inconvertible value: `abc` [VARCHAR -> TIMESTAMP", "s.ts + m.k > timestamp_text_floor(s.tstxt, TIMESTAMP)"},
                    {"array_sum(s.a + s.a2) + m.k > 0", "0<array_sum(s.a+s.a2)+m.k", "arrays have incompatible shapes [leftShape=[2], rightShape=[3]]", "array_sum(s.a + s.a2) + m.k > 0"},
            };
            for (int pass = 0; pass < 2; pass++) {
                for (String[] condition : conditions) {
                    assertQuery("SELECT m.id, s.id FROM m JOIN s ON s.k = m.k WHERE s.v > m.y AND " + condition[0])
                            .noLeakCheck()
                            .noRandomAccess()
                            .withPlanContaining("Filter filter: (m.y<s.v and " + condition[1] + ")\n")
                            .withBatchPlanContaining("─Filter", "filter: s.v > m.y AND " + condition[3] + "\n")
                            .returns("id\tid1\n2\t11\n");
                    final String sql = "SELECT m.id, s.id FROM m JOIN s ON s.k = m.k WHERE " + condition[0] + " AND s.v > m.y";
                    // the join reads the slave key column for m.k
                    assertQuery(sql)
                            .noLeakCheck()
                            .withBatchPlanContaining(
                                    "─Filter",
                                    "filter: s.v > m.y\n",
                                    "condition: m.k = s.k\n      filter: " + condition[3].replace("m.k", "s.k") + '\n'
                            )
                            .assertsPlanContaining("filter: " + condition[1].replace("m.k", "s.k") + '\n', "Filter filter: m.y<s.v\n");
                    assertFailsAsAfterFullFatJoin(sql, condition[2]);
                }
                execute("""
                        INSERT INTO s VALUES
                        (12, 3, 0.0, '1', '2020-01-01', '1.00', '2024-01-01', ARRAY[1.0], ARRAY[1.0]),
                        (13, 3, 0.0, '1', '2020-01-01', '1.00', '2024-01-01', ARRAY[1.0], ARRAY[1.0])
                        """);
            }
            // the error points at the text that the cast fails on
            final String sql = "SELECT m.id, s.id FROM m JOIN s ON s.k = m.k WHERE s.txt::DECIMAL(10,2) + m.k > 0 AND s.v > m.y";
            assertExceptionNoLeakCheck(sql, sql.indexOf("s.txt"), "inconvertible value: `abc` [VARCHAR -> DECIMAL(10,2)]");
            // the conditions keep their order wherever they reach the filter after the join from, and counting
            // the rows evaluates them as reading them does
            final String[] contexts = {
                    "WITH j AS (SELECT m.id mid, s.id sid, m.k, m.y, s.v, s.txt FROM m JOIN s ON s.k = m.k) "
                            + "SELECT mid, sid FROM j WHERE v > y AND txt::DECIMAL(10,2) + k > 0",
                    "SELECT mid, sid FROM (SELECT m.id mid, s.id sid, m.k, m.y, s.v, s.txt FROM m JOIN s ON s.k = m.k) "
                            + "WHERE v > y AND txt::DECIMAL(10,2) + k > 0",
                    "SELECT m.id mid, x.id sid FROM m JOIN LATERAL (SELECT s.id FROM s WHERE s.k = m.k AND s.v > m.y AND s.txt::DECIMAL(10,2) + m.k > 0) x",
            };
            for (String context : contexts) {
                assertQuery(context).noLeakCheck().noRandomAccess().returns("mid\tsid\n2\t11\n");
            }
            assertQuery("SELECT count(*) FROM m JOIN s ON s.k = m.k WHERE s.v > m.y AND s.txt::DECIMAL(10,2) + m.k > 0")
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .returns("count\n1\n");
        });
    }

    // DOUBLE, FLOAT and array keys: the hash join compares their bits, which the condition may not rely on, so
    // it stays after the join. Their rows are those of testColumnTypesWithNull(), NULL being NaN.
    @Test
    public void testFloatingPointKeysStayAfterJoin() throws Exception {
        assertMemoryLeak(() -> {
            final String[][] types = {
                    {"DOUBLE", "1.5", "2.5"},
                    {"FLOAT", "1.5", "2.5"},
            };
            for (String[] type : types) {
                createKeyTypeTables(type[0], type[0], type[1], type[2]);
                assertQuery("SELECT m.id, s.id FROM m JOIN s ON s.k = m.k WHERE s.k2 != m.k ORDER BY 1, 2")
                        .noLeakCheck()
                        .withPlanContaining("Filter filter: s.k2!=m.k")
                        .withBatchPlanContaining("─Filter", "filter: s.k2 != m.k")
                        .returns(NULL_KEY_TYPE_ROWS);
                dropKeyTypeTables();
            }
            execute("CREATE TABLE m (id INT, k DOUBLE[])");
            execute("CREATE TABLE s (id INT, k DOUBLE[], k2 DOUBLE[])");
            assertQuery("SELECT m.id, s.id FROM m JOIN s ON s.k = m.k WHERE s.k2 != m.k")
                    .noLeakCheck()
                    .withBatchPlanContaining("─Filter", "filter: s.k2 != m.k")
                    .assertsPlanContaining("Filter filter: s.k2!=m.k");
        });
    }

    // A full-fat hash join, which copies its slave, keeps the condition after the join, and the scan of its slave
    // takes one that cannot fail, as it does under a light hash join.
    @Test
    public void testFullFatJoinKeepsConditionAfterJoin() throws Exception {
        assertMemoryLeak(() -> {
            createTables();
            final String sql = "SELECT m.id, s.id FROM m JOIN s ON s.k = m.k WHERE s.v::DECIMAL(3,0) > m.k ORDER BY 1, 2";
            final String scanSql = "SELECT m.id, s.id FROM m JOIN s ON s.k = m.k WHERE s.v > m.k ORDER BY 1, 2";
            try (SqlCompiler compiler = engine.getSqlCompiler()) {
                compiler.setFullFatJoins(true);
                assertQuery(sql)
                        .withCompiler(compiler)
                        .noLeakCheck()
                        .withBatchPlanContaining("─Filter", "filter: s.v::DECIMAL(3,0) > m.k::DECIMAL(10,0)", "Hash Join")
                        .assertsPlanContaining("Filter filter: m.k::DECIMAL(10,0)<s.v::DECIMAL(3,0)", "Hash Join\n");
                assertQuery(scanSql)
                        .withCompiler(compiler)
                        .noLeakCheck()
                        .withBatchPlanContaining("Hash Join", "Table Scan | s", "filter: s.v > s.k\n")
                        .assertsPlanContaining("filter: k<v\n", "Hash Join\n");
            }
            final String rows = """
                    id\tid1
                    1\t11
                    2\t11
                    3\t11
                    4\t13
                    """;
            assertQuery(sql)
                    .noLeakCheck()
                    .fullFatJoins(true)
                    .returns(rows);
            assertQuery(scanSql)
                    .noLeakCheck()
                    .fullFatJoins(true)
                    .expectSize()
                    .returns(rows);
        });
    }

    // Tables of several page frames and partitions, with keys enough to grow the hash table and NULL keys among
    // them. "FROM m JOIN s" hashes m, the smaller side, and reads s row by row, and "FROM s JOIN m" hashes m as
    // its slave, for INT and SYMBOL keys. The rows match those of the same condition kept after the join, as
    // m.y * 0 or s.v * 0 reads a master column that is no key, and their count matches a count in Java, whether the
    // join or, without the cast, the scan of the slave evaluates the condition. The filter of that scan leaves the
    // size of the slave unknown, so the join may hash the slave, and the rows of that shape compare in order.
    @Test
    public void testManyRows() throws Exception {
        setProperty(PropertyKey.CAIRO_SQL_PAGE_FRAME_MAX_ROWS, 1_000);
        assertMemoryLeak(() -> {
            execute("""
                    CREATE TABLE m AS (
                        SELECT x::INT id, CASE WHEN x % 997 = 0 THEN NULL ELSE (x % 2_000)::INT END k, (x % 13)::INT y,
                            CASE WHEN x % 997 = 0 THEN NULL ELSE (x % 2_000)::SYMBOL END sk,
                            timestamp_sequence('2024-01-01'::TIMESTAMP, 2_000_000) ts
                        FROM long_sequence(5_000)
                    ) TIMESTAMP(ts) PARTITION BY HOUR
                    """);
            execute("""
                    CREATE TABLE s AS (
                        SELECT x::INT id, CASE WHEN x % 991 = 0 THEN NULL ELSE (x * 7 % 2_500)::INT END k, (x % 101)::INT v,
                            CASE WHEN x % 991 = 0 THEN NULL ELSE (x * 7 % 2_500)::SYMBOL END sk,
                            timestamp_sequence('2024-01-01'::TIMESTAMP, 500_000) ts
                        FROM long_sequence(20_000)
                    ) TIMESTAMP(ts) PARTITION BY HOUR
                    """);
            // the rows of m and s, as the CREATE TABLE statements above compute them, by x
            final LongFunction<Integer> masterKey = x -> x % 997 == 0 ? null : (int) (x % 2_000);
            final LongFunction<Integer> slaveKey = x -> x % 991 == 0 ? null : (int) (x * 7 % 2_500);
            final long intMasterPairs = countPairs(masterKey, slaveKey, (mx, sx) -> masterKey.apply(mx) != null && sx % 101 > masterKey.apply(mx) % 101);
            assertManyRows(
                    "SELECT m.id, s.id FROM m JOIN s ON s.k = m.k WHERE s.v::DECIMAL(3,0) > m.k % 101",
                    "SELECT m.id, s.id FROM m JOIN s ON s.k = m.k WHERE s.v > m.k % 101 + m.y * 0",
                    "filter: s.k%101",
                    "filter: s.v::DECIMAL(3,0) > (s.k % 101)::DECIMAL(10,0)",
                    intMasterPairs
            );
            assertManyRows(
                    "SELECT m.id, s.id FROM m JOIN s ON s.k = m.k WHERE s.v > m.k % 101 ORDER BY 1, 2",
                    "SELECT m.id, s.id FROM m JOIN s ON s.k = m.k WHERE s.v > m.k % 101 + m.y * 0 ORDER BY 1, 2",
                    "filter: k%101<v\n",
                    "filter: s.v > s.k % 101\n",
                    intMasterPairs
            );
            final long intSlavePairs = countPairs(masterKey, slaveKey, (mx, sx) -> slaveKey.apply(sx) != null && mx % 13 > slaveKey.apply(sx) % 13);
            assertManyRows(
                    "SELECT s.id, m.id FROM s JOIN m ON m.k = s.k WHERE m.y::DECIMAL(3,0) > s.k % 13",
                    "SELECT s.id, m.id FROM s JOIN m ON m.k = s.k WHERE m.y > s.k % 13 + s.v * 0",
                    "filter: m.k%13",
                    "filter: m.y::DECIMAL(3,0) > (m.k % 13)::DECIMAL(10,0)",
                    intSlavePairs
            );
            assertManyRows(
                    "SELECT s.id, m.id FROM s JOIN m ON m.k = s.k WHERE m.y > s.k % 13 ORDER BY 1, 2",
                    "SELECT s.id, m.id FROM s JOIN m ON m.k = s.k WHERE m.y > s.k % 13 + s.v * 0 ORDER BY 1, 2",
                    "filter: k%13<y\n",
                    "filter: m.y > m.k % 13\n",
                    intSlavePairs
            );
            // length() of a NULL symbol is -1, so the NULL keys, which = matches, pass s.v > -20
            final long symbolMasterPairs = countPairs(masterKey, slaveKey, (mx, sx) -> sx % 101 > symbolLength(masterKey.apply(mx)) * 20);
            assertManyRows(
                    "SELECT m.id, s.id FROM m JOIN s ON s.sk = m.sk WHERE s.v::DECIMAL(3,0) > length(m.sk) * 20",
                    "SELECT m.id, s.id FROM m JOIN s ON s.sk = m.sk WHERE s.v > length(m.sk) * 20 + m.y * 0",
                    "filter: length(s.sk)*20",
                    "filter: s.v::DECIMAL(3,0) > (length(s.sk) * 20)::DECIMAL(10,0)",
                    symbolMasterPairs
            );
            assertManyRows(
                    "SELECT m.id, s.id FROM m JOIN s ON s.sk = m.sk WHERE s.v > length(m.sk) * 20 ORDER BY 1, 2",
                    "SELECT m.id, s.id FROM m JOIN s ON s.sk = m.sk WHERE s.v > length(m.sk) * 20 + m.y * 0 ORDER BY 1, 2",
                    "filter: length(sk)*20<v\n",
                    "filter: s.v > length(s.sk) * 20\n",
                    symbolMasterPairs
            );
            final long symbolSlavePairs = countPairs(masterKey, slaveKey, (mx, sx) -> mx % 13 < symbolLength(slaveKey.apply(sx)) * 3);
            assertManyRows(
                    "SELECT s.id, m.id FROM s JOIN m ON m.sk = s.sk WHERE m.y::DECIMAL(3,0) < length(s.sk) * 3",
                    "SELECT s.id, m.id FROM s JOIN m ON m.sk = s.sk WHERE m.y < length(s.sk) * 3 + s.v * 0",
                    "filter: m.y::DECIMAL(3,0)<length(m.sk)*3",
                    "filter: m.y::DECIMAL(3,0) < (length(m.sk) * 3)::DECIMAL(10,0)",
                    symbolSlavePairs
            );
            assertManyRows(
                    "SELECT s.id, m.id FROM s JOIN m ON m.sk = s.sk WHERE m.y < length(s.sk) * 3 ORDER BY 1, 2",
                    "SELECT s.id, m.id FROM s JOIN m ON m.sk = s.sk WHERE m.y < length(s.sk) * 3 + s.v * 0 ORDER BY 1, 2",
                    "filter: y<length(sk)*3\n",
                    "filter: m.y < length(m.sk) * 3\n",
                    symbolSlavePairs
            );
        });
    }

    // Key columns of two types: equal values of TIMESTAMP and TIMESTAMP_NS, or of a SYMBOL and a STRING, can
    // compute differently, so the condition stays after the join and reads the master column. The rows are
    // those of testColumnTypesWithNull().
    @Test
    public void testMixedKeyTypesStayAfterJoin() throws Exception {
        assertMemoryLeak(() -> {
            final String[][] types = {
                    {"TIMESTAMP", "TIMESTAMP_NS", "'2024-01-01'", "'2024-01-02'"},
                    {"TIMESTAMP_NS", "TIMESTAMP", "'2024-01-01'", "'2024-01-02'"},
                    {"SYMBOL", "STRING", "'p'", "'q'"},
                    {"SYMBOL", "VARCHAR", "'p'", "'q'"},
                    {"STRING", "VARCHAR", "'p'", "'q'"},
                    {"VARCHAR", "SYMBOL", "'p'", "'q'"},
            };
            for (String[] type : types) {
                createKeyTypeTables(type[0], type[1], type[2], type[3]);
                // the condition is the only one, and the filter after the join holds it
                assertQuery("SELECT m.id, s.id FROM m JOIN s ON s.k = m.k WHERE s.k2 != m.k ORDER BY 1, 2")
                        .noLeakCheck()
                        .withPlanContaining("Filter filter: ")
                        .withBatchPlanContaining("─Filter", "filter: s.k2 != m.k")
                        .returns(NULL_KEY_TYPE_ROWS);
                dropKeyTypeTables();
            }
        });
    }

    // Two conjuncts move into the join, or into the scan of s when they cannot fail, and two stay after it, each pair
    // as one AND. Every conjunct drops a row of the join that the other three keep: s.v > m.k drops (1, 10),
    // s.v < m.k + 8 drops (1, 12), s.v > m.y drops (2, 11), and s.v + m.y < 10 drops (2, 13).
    @Test
    public void testSeveralConjuncts() throws Exception {
        assertMemoryLeak(() -> {
            createConjunctTables();
            final String rows = """
                    id\tid1
                    1\t11
                    1\t13
                    3\t14
                    """;
            assertQuery("SELECT m.id, s.id FROM m JOIN s ON s.k = m.k WHERE s.v::DECIMAL(3,0) > m.k AND s.v::DECIMAL(3,0) < m.k + 8 AND s.v > m.y AND s.v + m.y < 10 ORDER BY 1, 2")
                    .noLeakCheck()
                    .withPlanContaining(
                            "filter: (s.k::DECIMAL(10,0)<s.v::DECIMAL(3,0) and s.v::DECIMAL(3,0)<s.k+8",
                            "Filter filter: (m.y<s.v and s.v+m.y<10)"
                    )
                    .withBatchPlanContaining(
                            "─Filter",
                            "filter: s.v > m.y AND s.v + m.y < 10",
                            "condition: m.k = s.k\n      filter: s.v::DECIMAL(3,0) > s.k::DECIMAL(10,0) AND s.v::DECIMAL(3,0) < (s.k + 8)::DECIMAL(10,0)"
                    )
                    .returns(rows);
            assertQuery("SELECT m.id, s.id FROM m JOIN s ON s.k = m.k WHERE s.v > m.k AND s.v < m.k + 8 AND s.v > m.y AND s.v + m.y < 10 ORDER BY 1, 2")
                    .noLeakCheck()
                    .withPlanContaining("filter: (k<v and v<k+8)\n", "Filter filter: (m.y<s.v and s.v+m.y<10)")
                    .withBatchPlanContaining("─Filter", "filter: s.v > m.y AND s.v + m.y < 10", "Table Scan | s", "filter: s.v > s.k AND s.v < s.k + 8\n")
                    .returns(rows);
        });
    }

    // s has more rows than m, so "FROM s JOIN m" hashes m, its slave, and checks the condition for each m row
    // of the hash chain of an s row: m.y > m.k * 10 keeps m rows 2 and 3 for s rows 10 and 11 (k = 1), and m
    // row 4 for s rows 12 and 13 (k = 2). The rows come in the order of s. The cast keeps the condition out of
    // the scan of m.
    @Test
    public void testSlaveHashed() throws Exception {
        assertMemoryLeak(() -> {
            createTables();
            assertQuery("SELECT s.id, m.id FROM s JOIN m ON m.k = s.k WHERE m.y::DECIMAL(3,0) > s.k * 10")
                    .noLeakCheck()
                    .noRandomAccess()
                    .withPlanContaining("Hash Join Light", "condition: m.k=s.k", "filter: m.k*10::DECIMAL(10,0)<m.y::DECIMAL(3,0)")
                    .withPlanNotContaining("Filter filter")
                    .withBatchPlanContaining("Hash Join", "condition: s.k = m.k\n      filter: m.y::DECIMAL(3,0) > (m.k * 10)::DECIMAL(10,0)")
                    .withBatchPlanNotContaining("─Filter")
                    .returns("""
                            id\tid1
                            10\t3
                            10\t2
                            11\t3
                            11\t2
                            12\t4
                            13\t4
                            """);
        });
    }

    // s has more rows than m, so the join hashes m and reads s row by row: s rows 11 and 13 pass s.v > s.k, and
    // the rows come in the order of s, each with the m rows of its key, newest first. The cast keeps the condition
    // out of the scan of s, whose filter would leave the size of s unknown and make the join hash s.
    @Test
    public void testSlaveReadRowByRow() throws Exception {
        assertMemoryLeak(() -> {
            createTables();
            assertQuery("SELECT m.id, s.id FROM m JOIN s ON s.k = m.k WHERE s.v::DECIMAL(3,0) > m.k")
                    .noLeakCheck()
                    .noRandomAccess()
                    .withPlanContaining("Hash Join Light", "condition: s.k=m.k", "filter: s.k::DECIMAL(10,0)<s.v::DECIMAL(3,0)")
                    .withPlanNotContaining("Filter filter")
                    .withBatchPlanContaining("Hash Join", "condition: m.k = s.k\n      filter: s.v::DECIMAL(3,0) > s.k::DECIMAL(10,0)")
                    .withBatchPlanNotContaining("─Filter")
                    .returns("""
                            id\tid1
                            3\t11
                            2\t11
                            1\t11
                            4\t13
                            """);
            // the scan of s filters it, so the join hashes s, and the rows come in the order of m
            assertQuery("SELECT m.id, s.id FROM m JOIN s ON s.k = m.k WHERE s.v > m.k")
                    .noLeakCheck()
                    .noRandomAccess()
                    .withPlanContaining("Hash Join Light", "condition: s.k=m.k", "filter: k<v\n")
                    .withPlanNotContaining("Filter filter")
                    .withBatchPlanContaining("Hash Join", "condition: m.k = s.k", "Table Scan | s", "filter: s.v > s.k\n")
                    .withBatchPlanNotContaining("─Filter", "condition: m.k = s.k\n      filter:")
                    .returns("""
                            id\tid1
                            1\t11
                            2\t11
                            3\t11
                            4\t13
                            """);
        });
    }

    private static void assertCalculateSizeAfterEachRow(String sql, long rowCount) throws Exception {
        try (RecordCursorFactory factory = select(sql); RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
            for (long skip = 0; skip <= rowCount; skip++) {
                cursor.toTop();
                for (long i = 0; i < skip; i++) {
                    Assert.assertTrue(cursor.hasNext());
                }
                final RecordCursor.Counter counter = new RecordCursor.Counter();
                cursor.calculateSize(sqlExecutionContext.getCircuitBreaker(), counter);
                Assert.assertEquals(sql + ", skip " + skip, rowCount - skip, counter.get());
            }
        }
    }

    // Compiles the query with each of its test_throwing_filter() calls failing in turn, in the order of the query,
    // which is the order in which they compile, once each. Checks the error, and that the compile stopped and freed
    // the function of each call before the failing one, and each test_close_counter() function once. Then compiles
    // the query with every call succeeding, and checks that the factory owns the function of each call, and frees it.
    private static void assertCompileFailures(String sql) throws Exception {
        int callCount = 0;
        for (int position = sql.indexOf("test_throwing_filter"); position > -1; position = sql.indexOf("test_throwing_filter", position + 1)) {
            callCount++;
            TestThrowingFilterFunctionFactory.reset(callCount);
            TestCloseCounterFunctionFactory.reset();
            assertExceptionNoLeakCheck(sql, position, "test_throwing_filter: configured to throw on call " + callCount);
            Assert.assertEquals(sql, callCount, TestThrowingFilterFunctionFactory.CONSTRUCT_COUNT.get());
            Assert.assertEquals(sql, callCount - 1, TestThrowingFilterFunctionFactory.CLOSE_COUNT.get());
            Assert.assertEquals(sql, TestCloseCounterFunctionFactory.created(), TestCloseCounterFunctionFactory.closeCalls());
            Assert.assertEquals(sql, 0, TestCloseCounterFunctionFactory.multiClosed());
        }
        TestThrowingFilterFunctionFactory.reset(-1);
        TestCloseCounterFunctionFactory.reset();
        try (RecordCursorFactory ignore = select(sql)) {
            Assert.assertEquals(sql, callCount, TestThrowingFilterFunctionFactory.CONSTRUCT_COUNT.get());
            Assert.assertEquals(sql, 0, TestThrowingFilterFunctionFactory.CLOSE_COUNT.get());
        }
        Assert.assertEquals(sql, callCount, TestThrowingFilterFunctionFactory.CLOSE_COUNT.get());
        Assert.assertEquals(sql, TestCloseCounterFunctionFactory.created(), TestCloseCounterFunctionFactory.closeCalls());
        Assert.assertEquals(sql, 0, TestCloseCounterFunctionFactory.multiClosed());
    }

    // Compiles the query, and checks that it made one test_close_counter('<tag>') function for each of the tags, and no
    // other, and that the factory frees each of them once.
    private static void assertCompiledFunctions(String sql, String... tags) throws Exception {
        TestCloseCounterFunctionFactory.reset();
        try (RecordCursorFactory ignore = select(sql)) {
            for (String tag : tags) {
                Assert.assertEquals(tag, 1, TestCloseCounterFunctionFactory.created(tag));
                Assert.assertEquals(tag, 0, TestCloseCounterFunctionFactory.closeCalls(tag));
            }
            Assert.assertEquals(tags.length, TestCloseCounterFunctionFactory.created());
        }
        for (String tag : tags) {
            Assert.assertEquals(tag, 1, TestCloseCounterFunctionFactory.closeCalls(tag));
        }
        Assert.assertEquals(0, TestCloseCounterFunctionFactory.multiClosed());
    }

    // Reads the rows of the query once, and checks the number of evaluations of test_timestamp_counter() and of rows
    private static void assertEvaluations(long expectedEvaluations, long expectedRows, String sql) throws Exception {
        TestTimestampCounterFactory.COUNTER.set(0);
        long rows = 0;
        try (RecordCursorFactory factory = select(sql); RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
            while (cursor.hasNext()) {
                rows++;
            }
        }
        Assert.assertEquals(sql, expectedRows, rows);
        Assert.assertEquals(sql, expectedEvaluations, TestTimestampCounterFactory.COUNTER.get());
    }

    // The query fails as it does with full-fat joins, which keep every condition after the join, in the order of the
    // query: with the same message, which holds the given one, at the same position
    private static void assertFailsAsAfterFullFatJoin(String sql, String message) throws Exception {
        final FlyweightMessageContainer fullFatFailure = failureOf(sql, true);
        final String fullFatMessage = fullFatFailure.getFlyweightMessage().toString();
        final int fullFatPosition = fullFatFailure.getPosition();
        TestUtils.assertContains(fullFatMessage, message);
        final FlyweightMessageContainer failure = failureOf(sql, false);
        TestUtils.assertEquals(sql, fullFatMessage, failure.getFlyweightMessage());
        Assert.assertEquals(sql, fullFatPosition, failure.getPosition());
    }

    // Counts the pairs of rows of m (x from 1 to 5,000) and s (x from 1 to 20,000) that the join matches, = matching
    // NULL to NULL, and that the condition keeps
    private static long countPairs(LongFunction<Integer> masterKey, LongFunction<Integer> slaveKey, BiPredicate<Long, Long> condition) {
        final Map<Integer, List<Long>> slaveRowsByKey = new HashMap<>();
        for (long x = 1; x <= 20_000; x++) {
            slaveRowsByKey.computeIfAbsent(slaveKey.apply(x), key -> new ArrayList<>()).add(x);
        }
        long count = 0;
        for (long x = 1; x <= 5_000; x++) {
            for (long slaveX : slaveRowsByKey.getOrDefault(masterKey.apply(x), List.of())) {
                if (condition.test(x, slaveX)) {
                    count++;
                }
            }
        }
        return count;
    }

    // m rows 1 and 2 have k = 1 and y 0 and 5, m row 3 has k = 2 and y 0. s rows 10 to 13 have k = 1 and v 1, 4, 9
    // and 6, s row 14 has k = 2 and v 3.
    private static void createConjunctTables() throws Exception {
        execute("CREATE TABLE m (id INT, k INT, y INT)");
        execute("CREATE TABLE s (id INT, k INT, v INT)");
        execute("INSERT INTO m VALUES (1, 1, 0), (2, 1, 5), (3, 2, 0)");
        execute("INSERT INTO s VALUES (10, 1, 1), (11, 1, 4), (12, 1, 9), (13, 1, 6), (14, 2, 3)");
    }

    // m.k has the master type, s.k and s.k2 the slave type. m rows 1, 2 and 3 have v1, v2 and NULL; s rows 10 to
    // 16 have (k, k2) of (v1, v1), (v1, v2), (v2, v2), (v2, NULL), (NULL, v1), (NULL, NULL) and (v1, NULL).
    private static void createKeyTypeTables(String masterType, String slaveType, String v1, String v2) throws Exception {
        execute("CREATE TABLE m (id INT, k " + masterType + ")");
        execute("CREATE TABLE s (id INT, k " + slaveType + ", k2 " + slaveType + ")");
        execute("INSERT INTO m VALUES (1, " + v1 + "), (2, " + v2 + "), (3, NULL)");
        execute("INSERT INTO s VALUES (10, " + v1 + ", " + v1 + "), (11, " + v1 + ", " + v2 + "), (12, " + v2 + ", " + v2 + "), "
                + "(13, " + v2 + ", NULL), (14, NULL, " + v1 + "), (15, NULL, NULL), (16, " + v1 + ", NULL)");
    }

    // m rows 1, 2 and 3 share k = 1, m row 4 has k = 2 and m row 5 a NULL k. s rows 10 and 11 have k = 1, s rows
    // 12 and 13 k = 2, s rows 14 and 15 a NULL k, and s rows 16 and 17 k = 3, which m does not have.
    private static void createTables() throws Exception {
        execute("CREATE TABLE m (id INT, k INT, y INT, ts TIMESTAMP)");
        execute("CREATE TABLE s (id INT, k INT, v INT, ts TIMESTAMP)");
        execute("INSERT INTO m VALUES (1, 1, 10, 1::TIMESTAMP), (2, 1, 20, 2::TIMESTAMP), (3, 1, 30, 3::TIMESTAMP), "
                + "(4, 2, 40, 4::TIMESTAMP), (5, NULL, 50, 5::TIMESTAMP)");
        execute("INSERT INTO s VALUES (10, 1, 0, 10::TIMESTAMP), (11, 1, 5, 11::TIMESTAMP), (12, 2, 1, 12::TIMESTAMP), "
                + "(13, 2, 3, 13::TIMESTAMP), (14, NULL, 7, 14::TIMESTAMP), (15, NULL, NULL, 15::TIMESTAMP), "
                + "(16, 3, 9, 16::TIMESTAMP), (17, 3, 2, 17::TIMESTAMP)");
    }

    private static void dropKeyTypeTables() throws Exception {
        execute("DROP TABLE m");
        execute("DROP TABLE s");
    }

    // The failure of the query, which must fail
    private static FlyweightMessageContainer failureOf(String sql, boolean isFullFat) throws Exception {
        try {
            TestUtils.assertException(engine, sqlExecutionContext, isFullFat, sql, sink);
        } catch (Throwable e) {
            if (e instanceof FlyweightMessageContainer failure) {
                return failure;
            }
            throw e;
        }
        throw new AssertionError("assertException() returns only on a failure: " + sql);
    }

    // length() of the SYMBOL that the key makes, -1 for NULL
    private static int symbolLength(Integer key) {
        return key == null ? -1 : String.valueOf(key).length();
    }

    // The join evaluates s.k2 != m.k on s.k when an OR of a cast that may fail, and holds on no row, keeps the
    // condition out of the scan of s, and the scan evaluates it on s.k otherwise: both return the rows
    private void assertKeyTypeConditionInJoinAndScan(String rows) throws Exception {
        assertQuery("SELECT m.id, s.id FROM m JOIN s ON s.k = m.k WHERE (s.k2 != m.k OR s.id::DECIMAL(3,0) < 0) ORDER BY 1, 2")
                .noLeakCheck()
                .withPlanContaining("Hash Join Light", "filter: (s.k2!=s.k or s.id::DECIMAL(3,0)<0")
                .withPlanNotContaining("Filter filter")
                .withBatchPlanContaining("Hash Join", "condition: m.k = s.k\n      filter: s.k2 != s.k OR s.id::DECIMAL(3,0) < DECIMAL(1,0) constant")
                .withBatchPlanNotContaining("─Filter")
                .returns(rows);
        assertQuery("SELECT m.id, s.id FROM m JOIN s ON s.k = m.k WHERE s.k2 != m.k ORDER BY 1, 2")
                .noLeakCheck()
                .withPlanContaining("Hash Join Light", "filter: k2!=k\n")
                .withPlanNotContaining("Filter filter", "s.k2!=")
                .withBatchPlanContaining("Hash Join", "Table Scan | s", "filter: s.k2 != s.k\n")
                .withBatchPlanNotContaining("─Filter", "condition: m.k = s.k\n      filter:")
                .returns(rows);
    }

    // The join moves the condition into itself, or into the scan of its slave, returns the rows of the reference,
    // which keeps the condition after the join, in the same order, and as many as expected
    private void assertManyRows(String sql, String reference, String movedFilter, String batchMovedFilter, long expectedRowCount) throws Exception {
        assertQuery(sql).noLeakCheck().withBatchPlanContaining(batchMovedFilter).assertsPlanContaining(movedFilter);
        assertQuery(sql).noLeakCheck().withBatchPlanNotContaining("─Filter").assertsPlanNotContaining("Filter filter");
        assertQuery(reference).noLeakCheck().withBatchPlanContaining("─Filter").assertsPlanContaining("Filter filter");
        assertSqlCursors(reference, sql);
        long rowCount = 0;
        try (RecordCursorFactory factory = select(sql); RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
            while (cursor.hasNext()) {
                rowCount++;
            }
        }
        Assert.assertEquals(sql, expectedRowCount, rowCount);
    }
}
