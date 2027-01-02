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

package io.questdb.test.griffin.batch;

import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.griffin.QueryEngine;
import io.questdb.griffin.engine.functions.test.TestLatchedCounterFunctionFactory;
import io.questdb.test.AbstractCairoTest;
import io.questdb.test.QueryAssertion;
import org.junit.Assert;
import org.junit.Before;
import org.junit.Test;

/**
 * The batch engine evaluates a filter in the scans that its columns come from: it crosses set operations, computed
 * projections, the keys of a GROUP BY and a LATEST ON, and DISTINCT. The LEGACY engine, which evaluates it above them,
 * gives the reference of the rows.
 */
public class ConjunctSubstitutionTest extends AbstractCairoTest {

    @Before
    @Override
    public void setUp() {
        super.setUp();
        sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
    }

    @Test
    public void testBranchLiterals() throws Exception {
        assertMemoryLeak(() -> {
            createTables();
            final String channels = "SELECT * FROM (SELECT 'store' channel, s, x FROM a UNION ALL SELECT 'web', s, x FROM b) WHERE ";
            // a branch whose literal fails the filter reads no table
            rows(channels + "channel = 'web' AND x > 95 ORDER BY x, s", "Empty Scan | a", "filter: x > 95").returns("""
                    channel\ts\tx
                    web\ts0\t96
                    web\ts1\t97
                    web\ts2\t98
                    web\t\t99
                    web\ts0\t100
                    """);
            // the literal decides which side of the OR each branch tests
            rows(channels + "(channel = 'web' AND x > 98) OR (channel = 'store' AND x < 3) ORDER BY channel, x", "filter: x < 3", "filter: x > 98").returns("""
                    channel\ts\tx
                    store\ts1\t1
                    store\ts2\t2
                    web\t\t99
                    web\ts0\t100
                    """);
            rows(channels + "length(channel) = 5 AND x = 7", "filter: x = 7", "Empty Scan | b").noRandomAccess().returns("""
                    channel\ts\tx
                    store\ts2\t7
                    """);
        });
    }

    @Test
    public void testBranchesOfOtherTypes() throws Exception {
        assertMemoryLeak(() -> {
            createTables();
            // INT under LONG, SYMBOL and VARCHAR under STRING: the branch compares its own column
            assertCount(4, "SELECT * FROM (SELECT x y, s::STRING t FROM a UNION ALL SELECT x, s::STRING FROM b) WHERE y > 90 AND t = 's1'", "filter: x > 90 AND s = 's1'");
            assertCount(35, "SELECT * FROM (SELECT s, x FROM a UNION ALL SELECT v, x FROM b) WHERE s IN ('s1', 'v2')", "filter: s IN ('s1', 'v2')", "filter: v IN ('s1', 'v2')");
            assertCount(45, "SELECT * FROM (SELECT s, x FROM a UNION ALL SELECT s, x FROM b) WHERE s IS NULL", "filter: s IS NULL");
            // a comparison of a SHORT with NULL keeps the conversion, which has no NULL to find
            assertCount(200, "SELECT * FROM (SELECT x::SHORT y FROM a UNION ALL SELECT x FROM b) WHERE y != NULL");
            // the NULL of a branch
            rows("SELECT y, x FROM (SELECT NULL y, x FROM a UNION ALL SELECT x, x FROM b) WHERE y > 99", "Empty Scan | a", "filter: x > 99").noRandomAccess().returns("y\tx\n100\t100\n");
            assertCount(100, "SELECT * FROM (SELECT NULL y, x FROM a UNION ALL SELECT x, x FROM b) WHERE y IS NULL");
            assertCount(7, "SELECT * FROM (SELECT NULL y, x FROM a UNION ALL SELECT x, x FROM b) WHERE coalesce(y, 5) = 5 AND x < 7");
            // DATE and TIMESTAMP_NS under a column that is no designated timestamp
            assertCount(42, "SELECT * FROM (SELECT ts::DATE t, x FROM a UNION ALL SELECT ts::TIMESTAMP_NS, x FROM b) WHERE t < '1970-01-02' AND x > 2");
        });
    }

    @Test
    public void testComputedProjection() throws Exception {
        assertMemoryLeak(() -> {
            createTables();
            rows("SELECT * FROM (SELECT x * 2 y, s, d FROM a) WHERE y > 194 AND s = 's3'", "filter: x * 2 > 194 AND s = 's3'").returns("""
                    y\ts\td
                    196\ts3\t49.0
                    """);
            // through two projections, into the one input of a join that the value reads
            rows("SELECT y, z FROM (SELECT y + 1 z, y FROM (SELECT a.x * 2 y, c.v FROM a JOIN a c ON a.x = c.x)) WHERE z = 7", "filter: a.x * 2 + 1 = 7").noRandomAccess().returns("""
                    y\tz
                    6\t7
                    """);
            // an offset of the timestamp reads an interval, also beside another computed value
            rows("SELECT t, y FROM (SELECT dateadd('h', 1, ts) t, x * 2 y FROM a) WHERE t < '1970-01-01T03' AND y > 0", "Interval Scan").timestamp("t").returns("""
                    t\ty
                    1970-01-01T02:00:00.000000Z\t2
                    """);
            // a sub-query moves with the filter
            rows("SELECT y FROM (SELECT x * 2 y FROM a) WHERE y > (SELECT max(x) + 97 FROM b)", "filter: x * 2 > ").returns("y\n198\n200\n");
            // a value that differs from read to read stays the one that the row returns
            assertCount(50, "SELECT * FROM (SELECT rnd_int(0, 9, 0) r, x FROM a) WHERE r BETWEEN 0 AND 9 AND x > 50",
                    "filter: x > 50");
        });
    }

    @Test
    public void testConjunctsThatOthersObserveStay() throws Exception {
        assertMemoryLeak(() -> {
            createTables();
            // a call for each of the rows s1, s2, s3 and NULL of the operator, whatever number of rows it reads
            for (String input : new String[]{"SELECT s, sum(x) FROM a GROUP BY s", "SELECT DISTINCT s FROM a"}) {
                final String sql = "SELECT s FROM (" + input + ") WHERE CASE WHEN s = 's0' THEN false ELSE test_latched_counter() END";
                final QueryEngine previous = sqlExecutionContext.getQueryEngine();
                for (QueryEngine queryEngine : QueryEngine.values()) {
                    TestLatchedCounterFunctionFactory.reset(null);
                    int rowCount = 0;
                    sqlExecutionContext.setQueryEngine(queryEngine);
                    try (RecordCursorFactory factory = select(sql); RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                        while (cursor.hasNext()) {
                            rowCount++;
                        }
                    } finally {
                        sqlExecutionContext.setQueryEngine(previous);
                    }
                    Assert.assertEquals(queryEngine + ": " + sql, 4, rowCount);
                }
                Assert.assertEquals(sql, 4, TestLatchedCounterFunctionFactory.getCount());
            }
        });
    }

    @Test
    public void testConvertedIntegers() throws Exception {
        // a cast that widens an integer keeps each value, one that narrows it makes 5 of 65_541 and 0 of NULL
        assertMemoryLeak(() -> {
            execute("CREATE TABLE n (id INT, b BYTE, s SHORT, i INT, l LONG)");
            execute("INSERT INTO n VALUES (1, 5, 5, 5, 5), (2, 0, 0, 0, 0), (3, 1, 261, 65_541, 4_294_967_301L), (4, 0, 0, NULL, NULL), (5, -1, -32_768, -2_147_483_647, -9_223_372_036_854_775_807L)");
            final String[] columns = {"b", "s", "i", "l"};
            final String[] types = {"BYTE", "SHORT", "INT", "LONG"};
            for (int c = 0; c < columns.length; c++) {
                for (int t = 0; t < types.length; t++) {
                    final String select = "SELECT id FROM (SELECT id, " + columns[c] + "::" + types[t] + " v FROM n) WHERE v ";
                    // 5 comes from the ids 1 and, as the low bytes of a wider integer, 3
                    rows(select + "= 5").returns(t < c ? "id\n1\n3\n" : "id\n1\n");
                    // a NULL becomes the 0 of a BYTE or a SHORT; these low bytes of the last row are 0 or 1
                    rows(select + "= 0").returns(switch (c) {
                        case 0 -> "id\n2\n4\n";
                        case 1 -> t == 0 ? "id\n2\n4\n5\n" : "id\n2\n4\n";
                        default -> t < 2 ? "id\n2\n4\n" : "id\n2\n";
                    });
                    rows(select + "> 200").returns(t == 0 || t < c || c == 0 ? "id\n" : "id\n3\n");
                }
            }
            rows("SELECT id FROM (SELECT id, i::LONG v FROM n) WHERE v > 5", "filter: i > 5").returns("id\n3\n");
            rows("SELECT id FROM (SELECT id, b::SHORT v FROM n) WHERE v = 5", "filter: b = 5").returns("id\n1\n");
            rows("SELECT id FROM (SELECT id, i::SHORT v FROM n) WHERE v = 5", "filter: i::SHORT = 5").returns("id\n1\n3\n");
        });
    }

    @Test
    public void testDistinct() throws Exception {
        assertMemoryLeak(() -> {
            createTables();
            assertCount(1, "SELECT * FROM (SELECT DISTINCT s, x % 5 m FROM a) WHERE s = 's1' AND m > 0",
                    "filter: s = 's1' AND x % 5 > 0");
            assertCount(20, "SELECT * FROM (SELECT DISTINCT ts, s FROM a) WHERE s = 's1'", "filter: s = 's1'");
        });
    }

    @Test
    public void testExceptAndIntersect() throws Exception {
        assertMemoryLeak(() -> {
            createTables();
            assertCount(7, "SELECT * FROM (SELECT s, x FROM a EXCEPT SELECT s, x FROM b) WHERE s = 's1' AND x < 50",
                    "filter: s = 's1' AND x < 50");
            assertCount(3, "SELECT * FROM (SELECT s, x FROM a INTERSECT SELECT s, x FROM b) WHERE s = 's1' AND x < 50",
                    "filter: s = 's1' AND x < 50");
            assertCount(39, "SELECT * FROM (SELECT s, x FROM a EXCEPT ALL SELECT s, x FROM b) WHERE x < 50", "filter: x < 50");
        });
    }

    @Test
    public void testGroupingKeys() throws Exception {
        assertMemoryLeak(() -> {
            createTables();
            rows("SELECT k, c FROM (SELECT x % 3 k, s, count() c FROM a) WHERE k = 1 AND s = 's1' AND c > 2", "filter: c > 2", "filter: x % 3 = 1 AND s = 's1'").returns("k\tc\n1\t7\n");
            // a grouping set that rolls the key up keeps the filter above
            assertCount(6, "SELECT * FROM (SELECT k, s, count() c FROM (SELECT x % 3 k, s FROM a) GROUP BY ROLLUP(k, s)) WHERE k = 1", "filter: k = 1");
            // the rows of every key decide which buckets a fill makes, 100 here and not the 97 of the key
            rows("SELECT count() c, count(d) d FROM (SELECT ts, x % 4 k, sum(d) d FROM a SAMPLE BY 1h FILL(NULL)) WHERE k = 1", "filter: k = 1").expectSize().noRandomAccess().returns("c\td\n100\t25\n");
        });
    }

    @Test
    public void testLatestOn() throws Exception {
        assertMemoryLeak(() -> {
            createTables();
            rows("SELECT s, v, x FROM (SELECT * FROM a LATEST ON ts PARTITION BY s, v) WHERE v = 'v1' AND s != 's1' AND x > 80", "filter: x > 80", "filter: v = 'v1' AND s != 's1'").returns("""
                    s\tv\tx
                    s3\tv1\t88
                    \tv1\t94
                    s2\tv1\t97
                    s0\tv1\t100
                    """);
            // the latest row of a key, not the latest one that passes the filter
            rows("SELECT s, x FROM (SELECT * FROM a LATEST ON ts PARTITION BY s) WHERE s IN ('s1', 's3') AND x > 97").returns("s\tx\ns3\t98\n");
        });
    }

    @Test
    public void testLimitKeepsTheFilterAbove() throws Exception {
        assertMemoryLeak(() -> {
            createTables();
            rows("SELECT s, x FROM ((SELECT s, x FROM a LIMIT 3) UNION ALL (SELECT s, x FROM b LIMIT 3)) WHERE s = 's2'", "filter: s = 's2'").noRandomAccess().returns("s\tx\ns2\t2\ns2\t2\n");
            rows("SELECT y FROM (SELECT x * 2 y FROM a LIMIT 3) WHERE y > 4").returns("y\n6\n");
        });
    }

    @Test
    public void testRepeatedExecutions() throws Exception {
        assertMemoryLeak(() -> {
            createTables();
            bindVariableService.clear();
            bindVariableService.setStr("s", "s1");
            bindVariableService.setLong("x", 98);
            final String sql = "SELECT s, y FROM (SELECT s, x * 2 y FROM a UNION ALL SELECT s, x * 2 FROM b) WHERE s = :s AND y > :x ORDER BY y, s LIMIT 2";
            rows(sql).expectSize().returns("s\ty\ns1\t102\ns1\t106\n");
            bindVariableService.setStr("s", "s2");
            rows(sql).expectSize().returns("s\ty\ns2\t100\ns2\t104\n");
            bindVariableService.setStr("s", null);
            rows(sql).expectSize().returns("s\ty\n\t102\n\t108\n");
        });
    }

    @Test
    public void testConjunctThatFailsStaysBehindOneThatDropsItsRow() throws Exception {
        // 'bad' is no number: whatever lies between, the query needs no row of it
        assertMemoryLeak(() -> {
            execute("CREATE TABLE n (s STRING, x INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("INSERT INTO n VALUES ('7', 1, 0), ('7', 2, 1), ('bad', 3, 2), ('8', 90, 3)");
            batch("SELECT s, c FROM (SELECT s, count() c FROM n GROUP BY s) WHERE c > 1 AND s > 5").returns("s\tc\n7\t2\n");
            batch("SELECT s, x FROM (SELECT * FROM n LATEST ON ts PARTITION BY s) WHERE x != 3 AND s > 7").returns("s\tx\n8\t90\n");
            batch("SELECT s, r FROM (SELECT s, x, row_number() OVER (PARTITION BY s ORDER BY ts) r FROM n) WHERE x != 3 AND r > 1 AND s > 5")
                    .returns("s\tr\n7\t2\n");
            batch("SELECT * FROM (SELECT s, x FROM n UNION ALL SELECT s, x FROM n) WHERE x > 3 AND s > 5").returns("s\tx\n8\t90\n8\t90\n");
            batch("SELECT * FROM (SELECT DISTINCT s, x > 3 b FROM n) WHERE b AND s > 5").returns("s\tb\n8\ttrue\n");
            batch("SELECT s, y FROM (SELECT s, x + 1 y FROM n) WHERE y > 4 AND s > 5").returns("s\ty\n8\t91\n");
            batch("SELECT * FROM (SELECT s FROM n EXCEPT SELECT s FROM n WHERE x = 3) WHERE s > 7").returns("s\n8\n");
            // a random conjunct stays, and what may fail behind it too
            for (String input : new String[]{"SELECT DISTINCT s FROM n", "SELECT s, x + 1 y FROM n", "SELECT s, count() c FROM n GROUP BY s",
                    "SELECT s, x FROM n UNION ALL SELECT s, x FROM n", "SELECT s, x FROM n LATEST ON ts PARTITION BY s"}) {
                batch("SELECT s FROM (" + input + ") WHERE rnd_int(0, 1, 0) < 0 AND s > 5").returns("s\n");
            }
            // the first conjunct reaches every row, wherever it is
            for (String input : new String[]{"SELECT DISTINCT s FROM n", "SELECT s, x + 1 y FROM n", "SELECT s, count() x FROM n GROUP BY s",
                    "SELECT s, x FROM n UNION ALL SELECT s, x FROM n", "SELECT s, x FROM n LATEST ON ts PARTITION BY s"}) {
                assertQuery("SELECT s FROM (" + input + ") WHERE s > 5 AND rnd_int(0, 1, 0) >= 0").noLeakCheck()
                        .failsWith("inconvertible value: `bad` [STRING -> INT]");
            }
        });
    }

    private void assertCount(int expected, String sql, String... planParts) throws Exception {
        rows("SELECT count() FROM (" + sql + ")", planParts).expectSize().noRandomAccess().returns("count\n" + expected + "\n");
    }

    private QueryAssertion batch(String sql) {
        return assertQuery(sql).noLeakCheck().inferRandomAccess().sizeMayVary();
    }

    private QueryAssertion rows(String sql, String... planParts) {
        return assertQuery(sql).noLeakCheck().noRandomAccess().sizeMayVary().withBatchPlanContaining(planParts);
    }

    // a: s0 .. s3 and NULL by x % 5, v0 .. v2; b: s0 .. s2 and NULL by x % 4, v0 .. v6, x is LONG there
    private static void createTables() throws Exception {
        execute("CREATE TABLE a (ts TIMESTAMP, s SYMBOL, x INT, v STRING, d DOUBLE) TIMESTAMP(ts) PARTITION BY DAY");
        execute("CREATE TABLE b (ts TIMESTAMP, s SYMBOL, x LONG, v VARCHAR, d DOUBLE) TIMESTAMP(ts) PARTITION BY DAY");
        execute("""
                INSERT INTO a SELECT (x * 3_600_000_000L)::TIMESTAMP, CASE WHEN x % 5 < 4 THEN 's' || (x % 5) END, x, 'v' || (x % 3), x / 2.0
                FROM long_sequence(100)
                """);
        execute("""
                INSERT INTO b SELECT (x * 3_600_000_000L)::TIMESTAMP, CASE WHEN x % 4 < 3 THEN 's' || (x % 4) END, x, 'v' || (x % 7), x / 3.0
                FROM long_sequence(100)
                """);
    }
}
