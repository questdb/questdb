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

import io.questdb.std.Numbers;
import io.questdb.std.ObjList;
import io.questdb.test.AbstractCairoTest;
import io.questdb.test.tools.BindVarTuple;
import org.junit.Test;

import java.util.List;

public class TimestampIntervalPrecisionTest extends AbstractCairoTest {
    private static final long[] BOUNDS = {
            -1, 0, 1, 999, 1000, 1001, 1999, 2000, Long.MIN_VALUE + 1, Long.MAX_VALUE, Numbers.LONG_NULL
    };
    private static final List<String> OPERATORS = List.of("=", "!=", "<", "<=", ">", ">=");

    @Test
    public void testBindReopens() throws Exception {
        assertMemoryLeak(() -> {
            createTable();
            for (String op : OPERATORS) {
                ObjList<BindVarTuple> cases = new ObjList<>();
                for (long nanos : BOUNDS) {
                    cases.add(BindVarTuple.ok(op + " " + nanos, expected(op, nanos), b -> b.setTimestampNano(0, nanos)));
                }
                assertQuery("SELECT i FROM t WHERE ts " + op + " $1").assertBinds(cases);
            }
        });
    }

    @Test
    public void testCaseBounds() throws Exception {
        assertMemoryLeak(() -> {
            createTable();
            for (String bound : List.of(
                    "(CASE WHEN false THEN ts ELSE 1001::TIMESTAMP_NS END)",
                    "(CASE 1 WHEN 2 THEN ts ELSE 1001::TIMESTAMP_NS END)"
            )) {
                assertQuery("SELECT i FROM t WHERE ts = " + bound).returns("i\n");
                assertQuery("SELECT i FROM t WHERE " + bound + " > ts")
                        .withPlanContaining("Interval forward scan on: t")
                        .withPlanNotContaining("filter:")
                        .returns("i\n0\n1\n");
            }
        });
    }

    @Test
    public void testConstantBounds() throws Exception {
        assertMemoryLeak(() -> {
            createTable();
            for (String op : OPERATORS) {
                for (long nanos : BOUNDS) {
                    String value = nanos == Numbers.LONG_NULL ? "NULL" : "(" + nanos + "L)";
                    assertQuery("SELECT i FROM t WHERE ts " + op + " " + value + "::TIMESTAMP_NS")
                            .expectSize(op.equals("!=") && (nanos == Numbers.LONG_NULL || nanos % 1000 != 0))
                            .returns(expected(op, nanos));
                }
            }
        });
    }

    @Test
    public void testEmptyEqualityWithRuntimeKey() throws Exception {
        assertMemoryLeak(() -> {
            createTable();
            bindVariableService.setTimestampNano(0, 1000);
            assertQuery("SELECT i FROM t WHERE ts IN ($1) AND ts = 1001::TIMESTAMP_NS")
                    .withPlanContaining("Empty table")
                    .returns("i\n");
            assertQuery("SELECT i FROM t WHERE ts IN ($1) AND ts = 1000::TIMESTAMP_NS").returns("i\n1\n");
        });
    }

    @Test
    public void testLastMicrosecondInNanoRange() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t (ts TIMESTAMP, i INT) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("INSERT INTO t VALUES (9_223_372_036_854_775L, 1), (9_223_372_036_854_776L, 2)");
            drainWalQueue();
            assertQuery("SELECT i FROM t WHERE ts < 9_223_372_036_854_775_807L::TIMESTAMP_NS")
                    .withPlanContaining("Interval forward scan on: t")
                    .returns("i\n1\n");
            assertQuery("SELECT i FROM t WHERE ts >= (SELECT 9_223_372_036_854_775_807L::TIMESTAMP_NS)")
                    .returns("i\n2\n");
        });
    }

    @Test
    public void testMonotonicBounds() throws Exception {
        assertMemoryLeak(() -> {
            createTable();
            bindVariableService.setTimestampNano(0, 1001);
            for (String bound : List.of("1001::TIMESTAMP_NS", "$1", "(SELECT 1001::TIMESTAMP_NS)")) {
                assertQuery("SELECT i FROM t WHERE ts + 1 < " + bound)
                        .withPlanContaining("Interval forward scan on: t")
                        .returns("i\n0\n");
                assertQuery("SELECT i FROM t WHERE ts + 1 >= " + bound).returns("i\n1\n2\n");
                assertQuery("SELECT i FROM t WHERE ts + 1 > " + bound).returns("i\n1\n2\n");
                assertQuery("SELECT i FROM t WHERE ts + 1 = " + bound).returns("i\n");
            }
        });
    }

    @Test
    public void testMonotonicExactPointAndNull() throws Exception {
        assertMemoryLeak(() -> {
            createTable();
            bindVariableService.setTimestampNano(0, 1000);
            assertQuery("SELECT i FROM t WHERE ts + 1 = $1")
                    .withPlanContaining("Interval forward scan on: t")
                    .returns("i\n0\n");
            bindVariableService.setTimestampNano(0, Numbers.LONG_NULL);
            assertQuery("SELECT i FROM t WHERE ts + 1 <= $1").returns("i\n");
            assertQuery("SELECT i FROM t WHERE ts = ts + 1").returns("i\n");
        });
    }

    @Test
    public void testMonotonicNullAndColumnBounds() throws Exception {
        assertMemoryLeak(() -> {
            createTable();
            // The column-dependent side stays a filter. The other side can still prune.
            for (String op : List.of("<", ">=")) {
                for (String bound : List.of("NULL", "NULL::TIMESTAMP_NS")) {
                    assertQuery("SELECT i FROM t WHERE ts + 1 " + op + " " + bound).returns("i\n");
                }
            }
            assertQuery("SELECT i FROM t WHERE ts + 1 >= ts AND ts + 1 < 1001::TIMESTAMP_NS").returns("i\n0\n");
            assertQuery("SELECT i FROM t WHERE ts + 1 < ts + 2 AND ts + 1 >= 1001::TIMESTAMP_NS").returns("i\n1\n2\n");
        });
    }

    @Test
    public void testNanoColumnAndMicroBounds() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t (ts TIMESTAMP_NS, i INT) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL");
            execute("INSERT INTO t VALUES (1, 0), (1000, 1), (1001, 2)");
            // Convert the microsecond arm to 1000 ns before taking the union.
            assertQuery("SELECT i FROM t WHERE ts = 1::TIMESTAMP OR ts = 1001::TIMESTAMP_NS")
                    .withPlanContaining("Interval forward scan on: t")
                    .returns("i\n1\n2\n");
        });
    }

    @Test
    public void testNotInSingleTimestamp() throws Exception {
        assertMemoryLeak(() -> {
            createTable();
            bindVariableService.setTimestampNano(0, 1001);
            for (String bound : List.of(
                    "CASE WHEN false THEN ts ELSE 1::TIMESTAMP END",
                    "CASE 1 WHEN 2 THEN ts ELSE 1::TIMESTAMP END",
                    "1001::TIMESTAMP_NS",
                    "$1"
            )) {
                assertQuery("SELECT i FROM t WHERE ts NOT IN (" + bound + ")").returns("i\n0\n2\n");
            }
            assertQuery("SELECT i FROM t WHERE ts NOT IN (NULL::TIMESTAMP)").expectSize().returns("i\n0\n1\n2\n");
        });
    }

    @Test
    public void testNullStringInterval() throws Exception {
        assertMemoryLeak(() -> {
            createTable();
            for (String bound : List.of(
                    "NULL::STRING",
                    "NULL::VARCHAR",
                    "CASE WHEN false THEN i::STRING END",
                    "CASE 1 WHEN 2 THEN i::VARCHAR END"
            )) {
                assertQuery("SELECT i FROM t WHERE ts IN (" + bound + ")").returns("i\n");
                assertQuery("SELECT i FROM t WHERE ts NOT IN (" + bound + ")").expectSize().returns("i\n0\n1\n2\n");
            }
        });
    }

    @Test
    public void testOrAndMembership() throws Exception {
        assertMemoryLeak(() -> {
            createTable();
            bindVariableService.setTimestampNano(0, 1001);
            for (String bound : List.of("$1", "1001::TIMESTAMP_NS", "(SELECT 1001::TIMESTAMP_NS)")) {
                assertQuery("SELECT i FROM t WHERE ts = " + bound + " OR ts = 2000::TIMESTAMP_NS")
                        .withPlanContaining("Interval forward scan on: t")
                        .returns("i\n2\n");
                assertQuery("SELECT i FROM t WHERE ts != " + bound + " AND ts <= 1::TIMESTAMP").returns("i\n0\n1\n");
            }
            // IN and BETWEEN convert their arguments to the left operand's precision.
            for (String bound : List.of("$1", "1001::TIMESTAMP_NS")) {
                assertQuery("SELECT i FROM t WHERE ts IN (" + bound + ")").returns("i\n1\n");
                assertQuery("SELECT i FROM t WHERE ts IN (" + bound + ") OR ts = 2000::TIMESTAMP_NS").returns("i\n1\n2\n");
                assertQuery("SELECT i FROM t WHERE ts BETWEEN " + bound + " AND 2000::TIMESTAMP_NS").returns("i\n1\n2\n");
                assertQuery("SELECT i FROM t WHERE ts + 1 BETWEEN " + bound + " AND 2000::TIMESTAMP_NS").returns("i\n0\n1\n");
                assertQuery("SELECT i FROM t WHERE ts NOT BETWEEN " + bound + " AND 2000::TIMESTAMP_NS").returns("i\n0\n");
            }
        });
    }

    @Test
    public void testOrWithMultipleKeysAndRowFilters() throws Exception {
        assertMemoryLeak(() -> {
            createTable();
            assertQuery("SELECT i FROM t WHERE ts IN (1001::TIMESTAMP_NS, 2000::TIMESTAMP_NS)").returns("i\n1\n2\n");
            assertQuery("SELECT i FROM t WHERE ts IN (1001::TIMESTAMP_NS, 2000::TIMESTAMP_NS) OR ts = 1::TIMESTAMP_NS")
                    .returns("i\n1\n2\n");
            for (String predicate : List.of("ts = ts + 1", "ts IN (ts + 1)", "ts IN (ts + 1, ts + 2)")) {
                assertQuery("SELECT i FROM t WHERE ts = 1001::TIMESTAMP_NS OR " + predicate).returns("i\n");
            }
        });
    }

    @Test
    public void testRightJoinTimestampPoint() throws Exception {
        assertMemoryLeak(() -> {
            createTable();
            execute("CREATE TABLE keys (k INT)");
            execute("INSERT INTO keys VALUES (0), (1), (2), (3)");
            // The join can copy a safe bound to the scan. Widening a microsecond
            // bind to nanoseconds can overflow, so that comparison stays after the join.
            final String query = "SELECT count(*) FROM t RIGHT JOIN keys ON keys.k = t.i WHERE t.ts = $1";
            bindVariableService.setTimestampNano(0, 1001);
            assertQuery(query).noRandomAccess().expectSize()
                    .withPlanContaining("Interval forward scan on: t")
                    .returns("count\n0\n");
            execute("CREATE TABLE n (ts TIMESTAMP_NS, i INT) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL");
            execute("INSERT INTO n VALUES (1000, 1), (1001, 2)");
            bindVariableService.clear();
            bindVariableService.setTimestamp(0, 1);
            assertQuery("SELECT count(*) FROM n RIGHT JOIN keys ON keys.k = n.i WHERE n.ts = $1")
                    .noRandomAccess().expectSize()
                    .withPlanNotContaining("Interval forward scan on: n")
                    .returns("count\n1\n");
        });
    }

    @Test
    public void testScalarBounds() throws Exception {
        assertMemoryLeak(() -> {
            createTable();
            for (String op : OPERATORS) {
                for (long nanos : new long[]{1001, -1, 1000}) {
                    assertQuery("SELECT i FROM t WHERE ts " + op + " (SELECT (" + nanos + ")::TIMESTAMP_NS)")
                            .returns(expected(op, nanos));
                }
            }
        });
    }

    @Test
    public void testScalarCardinalityBeforeRounding() throws Exception {
        assertMemoryLeak(() -> {
            createTable();
            String sql = "SELECT i FROM t WHERE ts < (SELECT 1001::TIMESTAMP_NS FROM t LIMIT 2)";
            assertQuery(sql).fails(sql.lastIndexOf("SELECT"), "scalar sub-query returned more than one row");
            assertQuery("SELECT i FROM t WHERE ts < (SELECT 1001::TIMESTAMP_NS FROM t LIMIT 1)").returns("i\n0\n1\n");
        });
    }

    @Test
    public void testStringIntervalsAndInvalidPoint() throws Exception {
        assertMemoryLeak(() -> {
            createTable();
            String sql = "SELECT i FROM t WHERE ts = lower('INVALID')";
            assertException(sql, sql.indexOf("lower"), "Invalid date [str=invalid]");
            String bound = "(CASE WHEN false THEN i::STRING ELSE '1970-01-01T00:00:00.000001Z' END)";
            assertQuery("SELECT i FROM t WHERE ts IN " + bound).returns("i\n1\n");
            assertQuery("SELECT i FROM t WHERE ts NOT IN " + bound).returns("i\n0\n2\n");
        });
    }

    @Test
    public void testUnrepresentablePoints() throws Exception {
        assertMemoryLeak(() -> {
            createTable();
            assertQuery("SELECT i FROM t WHERE ts = 1001::TIMESTAMP_NS OR ts = 2001::TIMESTAMP_NS")
                    .withPlanContaining("Empty table")
                    .returns("i\n");
            assertQuery("SELECT i FROM t WHERE ts = 1001::TIMESTAMP_NS OR ts = 2000::TIMESTAMP_NS")
                    .withPlanContaining("intervals: [(\"1970-01-01T00:00:00.000002Z\",\"1970-01-01T00:00:00.000002Z\")]")
                    .returns("i\n2\n");
            assertQuery("SELECT i FROM t WHERE ts != 1001::TIMESTAMP_NS")
                    .withPlanNotContaining("Interval forward scan")
                    .expectSize()
                    .returns("i\n0\n1\n2\n");
        });
    }

    private static void createTable() throws Exception {
        execute("CREATE TABLE t (ts TIMESTAMP, i INT) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL");
        execute("INSERT INTO t VALUES (0, 0), (1, 1), (2, 2)");
    }

    private static String expected(String op, long nanos) {
        StringBuilder rows = new StringBuilder("i\n");
        // Compare in nanoseconds independently of the scan's microsecond bounds.
        for (int i = 0; i <= 2; i++) {
            long ts = i * 1000L;
            boolean isMatch = nanos == Numbers.LONG_NULL ? op.equals("!=") : switch (op) {
                case "=" -> ts == nanos;
                case "!=" -> ts != nanos;
                case "<" -> ts < nanos;
                case "<=" -> ts <= nanos;
                case ">" -> ts > nanos;
                case ">=" -> ts >= nanos;
                default -> throw new AssertionError(op);
            };
            if (isMatch) {
                rows.append(i).append('\n');
            }
        }
        return rows.toString();
    }
}
