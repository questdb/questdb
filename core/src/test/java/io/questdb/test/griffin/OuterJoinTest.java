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

import io.questdb.cairo.ColumnType;
import io.questdb.cairo.SqlJitMode;
import io.questdb.cairo.sql.Record;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.cairo.sql.SqlExecutionCircuitBreaker;
import io.questdb.griffin.SqlCompilerImpl;
import io.questdb.griffin.SqlExecutionContextImpl;
import io.questdb.griffin.engine.functions.test.TestLatchedCounterFunctionFactory;
import io.questdb.std.Numbers;
import io.questdb.std.ObjList;
import io.questdb.test.AbstractCairoTest;
import io.questdb.test.tools.CountingSqlExecutionCircuitBreaker;
import io.questdb.test.tools.TestUtils;
import org.junit.Assert;
import org.junit.Test;

public class OuterJoinTest extends AbstractCairoTest {
    private static final String KEY_TABLE = "keyTable: c.k=b.k";
    private static final String NULL_KEY_GATE = "Null key gate";

    @Test
    public void testFullJoinReducedByWhereRunsFusedGroupBy() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE l (sym SYMBOL, k INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE r (sym SYMBOL, k INT, lk LONG, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("""
                    INSERT INTO l VALUES
                    ('a', 1, '2024-01-01'),
                    ('a', NULL, '2024-01-02'),
                    ('b', 3, '2024-01-03'),
                    ('c', 4, '2024-01-04'),
                    (NULL, 5, '2024-01-05')
                    """);
            execute("""
                    INSERT INTO r VALUES
                    ('a', 1, 5, '2024-01-01'),
                    ('a', NULL, 6, '2024-01-02'),
                    ('b', 3, 7, '2024-01-03'),
                    ('d', 4, 9, '2024-01-04'),
                    (NULL, 5, 9, '2024-01-05'),
                    ('b', 8, NULL, '2024-01-06')
                    """);
            final String query = "SELECT max(l.ts) a0, count() a1, count(r.k) a2, count(l.k) a3 FROM l FULL JOIN r ON r.sym = l.sym";
            // each conjunct drops the rows one side NULL-extends: 2 x 2 pairs of a, 1 of b and 1 of NULL are left
            assertQuery(query + " WHERE l.ts < '2024-10-05' AND r.lk > 4")
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .withPlanContaining("Async JIT Hash Join Group By", "logicalJoinType: inner")
                    .withBatchPlanContaining("Group By", "Hash Join", "Interval Scan", "filter: r.lk > 4")
                    .withBatchPlanNotContaining("Hash Right Join", "Hash Left Join", "Hash Full Join")
                    .returns("a0\ta1\ta2\ta3\n2024-01-05T00:00:00.000000Z\t6\t4\t4\n");
            // row d of r keeps its NULL-extended row
            assertQuery(query + " WHERE r.lk > 4")
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .withPlanContaining("Hash Right Outer Join Light")
                    .withBatchPlanContaining("Group By", "Hash Right Join", "filter: r.lk > 4")
                    .returns("a0\ta1\ta2\ta3\n2024-01-05T00:00:00.000000Z\t7\t5\t4\n");
            assertQuery(query)
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .withPlanContaining("Hash Full Outer Join Light")
                    .withBatchPlanContaining("Group By", "Hash Full Join")
                    .returns("a0\ta1\ta2\ta3\n2024-01-05T00:00:00.000000Z\t9\t6\t6\n");
        });
    }

    @Test
    public void testInListTextThatConvertsToNullOnOuterJoin() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE a (x INT, ip IPv4, d DOUBLE, l LONG, h LONG256)");
            execute("CREATE TABLE b (k INT)");
            execute("""
                    INSERT INTO a VALUES
                    (1, '10.0.0.1', 1.0, 10, '0x01'),
                    (2, '10.0.0.2', 2.0, 20, '0x02'),
                    (3, NULL, NULL, NULL, NULL)
                    """);
            execute("INSERT INTO b VALUES (1), (2), (3), (4)");
            // Key 1 matches a row that fails the predicate. Filtering a first would
            // replace it with a NULL-extended row, which passes the predicate.
            final String expected = """
                    x\tk
                    2\t2
                    3\t3
                    null\t4
                    """;
            final ObjList<String> predicates = new ObjList<>(
                    "ip IN ('0.0.0.0'%s, '10.0.0.2')",
                    "d IN ('NaN'%s, '2.0')",
                    "l IN ('-9223372036854775808'%s, '20')",
                    "h IN ('0x" + "8000000000000000".repeat(4) + "'%s, '0x02')"
            );
            final ObjList<String> suffixes = new ObjList<>("", "::VARCHAR", "::SYMBOL");
            for (int i = 0; i < predicates.size(); i++) {
                final String predicate = predicates.getQuick(i);
                for (int j = 0; j < suffixes.size(); j++) {
                    final String suffix = suffixes.getQuick(j);
                    final String filter = " WHERE a." + predicate.formatted(suffix) + " ORDER BY b.k";
                    assertQuery("SELECT a.x, b.k FROM a RIGHT JOIN b ON a.x = b.k" + filter)
                            .noLeakCheck().inferRandomAccess().returns(expected);
                    assertQuery("SELECT a.x, b.k FROM b LEFT JOIN a ON a.x = b.k" + filter)
                            .noLeakCheck().inferRandomAccess().returns(expected);
                    assertQuery("SELECT a.x, b.k FROM a FULL JOIN b ON a.x = b.k" + filter)
                            .noLeakCheck().inferRandomAccess().returns(expected);
                }
            }
        });
    }

    @Test
    public void testIntervalTextThatSearchesNullOnOuterJoin() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE a (x INT, ts TIMESTAMP, d DATE, n TIMESTAMP_NS)");
            execute("CREATE TABLE b (k INT)");
            execute("""
                    INSERT INTO a VALUES
                    (1, '2024-01-01T00:00:00.000000Z', '2024-01-01T00:00:00.000Z', '2024-01-01T00:00:00.000000000Z'),
                    (2, '2024-01-02T00:00:00.000000Z', '2024-01-02T00:00:00.000Z', '2024-01-02T00:00:00.000000000Z'),
                    (3, NULL, NULL, NULL)
                    """);
            execute("INSERT INTO b VALUES (1), (2), (3), (4)");
            // The interval text holds the NULL point, so the NULL-extended row of key 4 passes it.
            // Keys 1 and 2 match rows that fail it: filtering a first would replace them with
            // NULL-extended rows, which pass it too.
            final String nullOnly = """
                    x\tk
                    3\t3
                    null\t4
                    """;
            final String nullOrSecondDay = """
                    x\tk
                    2\t2
                    3\t3
                    null\t4
                    """;
            final String[][] predicates = {
                    {"a.ts IN '-9223372036854775808'", nullOnly},
                    {"a.ts IN ('-9223372036854775808')", nullOnly},
                    {"a.ts IN '-9223372036854775808'::VARCHAR", nullOnly},
                    {"a.d IN '-9223372036854775808'", nullOnly},
                    {"a.n IN '-9223372036854775808'", nullOnly},
                    {"a.ts + 1 IN '-9223372036854775808'", nullOnly},
                    {"a.ts IN '[-9223372036854775808,1]'", nullOnly},
                    {"a.ts IN '[$today, -9223372036854775808]'", nullOnly},
                    {"a.ts IN ('[-9223372036854775808,1]', '2024-01-02')", nullOrSecondDay},
                    {"a.d IN ('[-9223372036854775808,1]', '2024-01-02')", nullOrSecondDay},
                    {"a.n IN ('[-9223372036854775808,1]', '2024-01-02')", nullOrSecondDay},
                    {"a.ts IN ('-9223372036854775808', '2024-01-02')", nullOrSecondDay},
                    {"a.ts IN ('[1,2]', a.ts + 1)", nullOnly},
                    {"a.ts IN '-9223372036854775808' OR a.x = 2", nullOrSecondDay},
                    {"a.ts NOT IN '-9223372036854775808'", "x\tk\n1\t1\n2\t2\n"},
                    {"a.ts NOT IN ('[-9223372036854775808,1]', '2024-01-02')", "x\tk\n1\t1\n"},
                    {"a.ts IN '2024-01-02'", "x\tk\n2\t2\n"}
            };
            final String[] joins = {"a RIGHT JOIN b", "b LEFT JOIN a", "a FULL JOIN b"};
            for (String[] predicate : predicates) {
                for (String join : joins) {
                    final String query = "SELECT a.x, b.k FROM " + join + " ON a.x = b.k WHERE " + predicate[0] + " ORDER BY b.k";
                    assertQuery(query).noLeakCheck().inferRandomAccess().returns(predicate[1]);
                    assertSqlCursors(
                            "SELECT x, k FROM (SELECT a.x, b.k, " + predicate[0] + " m FROM " + join + " ON a.x = b.k LIMIT 100) WHERE m ORDER BY k",
                            query
                    );
                }
            }
            assertQuery("SELECT a.x, b.k FROM a RIGHT JOIN b ON a.x = b.k WHERE a.ts IN '-9223372036854775808' ORDER BY b.k")
                    .noLeakCheck()
                    .withBatchPlan("""
                            ------------------------------------------------
                            | Id | Operation             | Table | Workers |
                            ------------------------------------------------
                            |  0 | Sort                  |       |       1 |
                            |  1 | └─Projection          |       |       1 |
                            |* 2 |   └─Filter            |       |       1 |
                            |* 3 |     └─Hash Right Join |       |       1 |
                            |  4 |       ├─Table Scan    | a     |       1 |
                            |  5 |       └─Hash Build    |       |       1 |
                            |  6 |         └─Table Scan  | b     |       1 |
                            ------------------------------------------------
                            
                              0 - keys: [k]
                              1 - columns: [a.x, b.k]
                              2 - filter: a.ts IN ('-9223372036854775808')
                              3 - condition: a.x = b.k
                            """)
                    .assertsPlan("""
                            Encode sort
                              keys: [k]
                                SelectedRecord
                                    Filter filter: a.ts in [null,null]
                                        Hash Right Outer Join Light
                                          condition: b.k=a.x
                                            PageFrame
                                                Row forward scan
                                                Frame forward scan on: a
                                            Hash
                                                PageFrame
                                                    Row forward scan
                                                    Frame forward scan on: b
                            """);
            assertQuery("SELECT a.x, b.k FROM a RIGHT JOIN b ON a.x = b.k WHERE a.ts IN '2024-01-02' ORDER BY b.k")
                    .noLeakCheck()
                    .withBatchPlan("""
                            ---------------------------------------------
                            | Id | Operation          | Table | Workers |
                            ---------------------------------------------
                            |  0 | Sort               |       |       1 |
                            |  1 | └─Projection       |       |       1 |
                            |* 2 |   └─Hash Join      |       |       1 |
                            |  3 |     ├─Table Scan   | b     |       1 |
                            |  4 |     └─Hash Build   |       |       1 |
                            |* 5 |       └─Table Scan | a     |       1 |
                            ---------------------------------------------
                            
                              0 - keys: [k]
                              1 - columns: [a.x, b.k]
                              2 - condition: a.x = b.k
                              5 - filter: a.ts IN ('2024-01-02')
                            """)
                    .assertsPlan("""
                            Encode sort
                              keys: [k]
                                SelectedRecord
                                    Hash Join Light
                                      condition: b.k=a.x
                                        PageFrame
                                            Row forward scan
                                            Frame forward scan on: b
                                        Hash
                                            Async JIT Filter workers: 1
                                              filter: ts in [1704153600000000,1704239999999999]
                                                PageFrame
                                                    Row forward scan
                                                    Frame forward scan on: a
                            """);
            final String[] bound = {"a.ts IN $1", "a.ts IN ($1, '2024-01-02')"};
            final String[] boundExpected = {nullOnly, nullOrSecondDay};
            for (int i = 0; i < bound.length; i++) {
                for (String join : joins) {
                    bindVariableService.clear();
                    bindVariableService.setStr(0, "-9223372036854775808");
                    assertQuery("SELECT a.x, b.k FROM " + join + " ON a.x = b.k WHERE " + bound[i] + " ORDER BY b.k")
                            .noLeakCheck()
                            .inferRandomAccess()
                            .returns(boundExpected[i]);
                }
            }
        });
    }

    @Test
    public void testIPv4SubnetOfZeroNetworkOnOuterJoin() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE a (x INT, ip IPv4)");
            execute("CREATE TABLE b (k INT)");
            execute("""
                    INSERT INTO a VALUES
                    (1, '200.0.0.1'),
                    (2, '10.0.0.1'),
                    (3, NULL),
                    (5, '10.0.0.5')
                    """);
            execute("INSERT INTO b VALUES (1), (2), (3), (4)");
            // NULL ip reads as 0.0.0.0, which a subnet whose network bits are zero holds, so the NULL-extended row
            // of key 4 passes such a filter. Key 1 matches a row that fails it: filtering a first would replace it
            // with a NULL-extended row, which passes it too.
            final String zeroNetwork = """
                    x\tk
                    2\t2
                    3\t3
                    null\t4
                    """;
            final String zeroNetworkFull = """
                    x\tk
                    5\tnull
                    2\t2
                    3\t3
                    null\t4
                    """;
            final String nullOnly = """
                    x\tk
                    3\t3
                    null\t4
                    """;
            final String everyRow = """
                    x\tk
                    1\t1
                    2\t2
                    3\t3
                    null\t4
                    """;
            final String everyRowFull = """
                    x\tk
                    5\tnull
                    1\t1
                    2\t2
                    3\t3
                    null\t4
                    """;
            final String tenNetwork = """
                    x\tk
                    2\t2
                    """;
            final String tenNetworkFull = """
                    x\tk
                    5\tnull
                    2\t2
                    """;
            final String[][] predicates = {
                    {"a.ip << '0.0.0.0/1'", zeroNetwork, zeroNetworkFull},
                    {"a.ip << '0.0.0.0/1'::VARCHAR", zeroNetwork, zeroNetworkFull},
                    {"'0.0.0.0/1' >> a.ip", zeroNetwork, zeroNetworkFull},
                    {"'0.0.0.0/1'::VARCHAR >> a.ip", zeroNetwork, zeroNetworkFull},
                    {"a.ip <<= '0.0.0.0/8'", nullOnly, nullOnly},
                    {"a.ip <<= '0.0.0.0/8'::VARCHAR", nullOnly, nullOnly},
                    {"'0.0.0.0/8' >>= a.ip", nullOnly, nullOnly},
                    {"'0.0.0.0/8'::VARCHAR >>= a.ip", nullOnly, nullOnly},
                    {"a.ip << '0.0.0.0/8'", nullOnly, nullOnly},
                    {"a.ip <<= '0.0.0.0'", nullOnly, nullOnly},
                    {"a.ip << '0.0.0.0'", "x\tk\n", "x\tk\n"},
                    {"a.ip << '0.0.0.0/0'", everyRow, everyRowFull},
                    {"NOT (a.ip << '0.0.0.0/1')", "x\tk\n1\t1\n", "x\tk\n1\t1\n"},
                    {"a.ip << '10.0.0.0/8'", tenNetwork, tenNetworkFull},
                    {"'10.0.0.0/8'::VARCHAR >>= a.ip", tenNetwork, tenNetworkFull},
                    {"a.ip << NULL::VARCHAR", "x\tk\n", "x\tk\n"},
                    {"a.ip = '0.0.0.0'", nullOnly, nullOnly},
                    {"a.ip >= '0.0.0.0'", nullOnly, nullOnly},
                    {"a.ip < '11.0.0.0'", tenNetwork, tenNetworkFull}
            };
            final String[] joins = {"a RIGHT JOIN b", "b LEFT JOIN a", "a FULL JOIN b"};
            for (String[] predicate : predicates) {
                for (int i = 0; i < joins.length; i++) {
                    final String join = joins[i];
                    final String query = "SELECT a.x, b.k FROM " + join + " ON a.x = b.k WHERE " + predicate[0]
                            + " ORDER BY b.k";
                    assertQuery(query).noLeakCheck().inferRandomAccess().returns(predicate[i < 2 ? 1 : 2]);
                    assertSqlCursors(
                            "SELECT x, k FROM (SELECT a.x, b.k, " + predicate[0] + " m FROM " + join
                                    + " ON a.x = b.k LIMIT 100) WHERE m ORDER BY k",
                            query
                    );
                }
            }
            final String[][] bound = {
                    {"a.ip << $1", "0.0.0.0/1", zeroNetwork, zeroNetworkFull},
                    {"$1 >> a.ip", "0.0.0.0/1", zeroNetwork, zeroNetworkFull},
                    {"a.ip <<= $1", "10.0.0.0/8", tenNetwork, tenNetworkFull}
            };
            for (String[] predicate : bound) {
                for (int i = 0; i < joins.length; i++) {
                    bindVariableService.clear();
                    bindVariableService.setStr(0, predicate[1]);
                    assertQuery("SELECT a.x, b.k FROM " + joins[i] + " ON a.x = b.k WHERE " + predicate[0]
                            + " ORDER BY b.k")
                            .noLeakCheck()
                            .inferRandomAccess()
                            .returns(predicate[i < 2 ? 2 : 3]);
                }
            }
            bindVariableService.clear();
            assertQuery("SELECT a.x, b.k FROM a RIGHT JOIN b ON a.x = b.k WHERE a.ip << '0.0.0.0/1' ORDER BY b.k")
                    .noLeakCheck()
                    .withBatchPlan("""
                            ------------------------------------------------
                            | Id | Operation             | Table | Workers |
                            ------------------------------------------------
                            |  0 | Sort                  |       |       1 |
                            |  1 | └─Projection          |       |       1 |
                            |* 2 |   └─Filter            |       |       1 |
                            |* 3 |     └─Hash Right Join |       |       1 |
                            |  4 |       ├─Table Scan    | a     |       1 |
                            |  5 |       └─Hash Build    |       |       1 |
                            |  6 |         └─Table Scan  | b     |       1 |
                            ------------------------------------------------
                            
                              0 - keys: [k]
                              1 - columns: [a.x, b.k]
                              2 - filter: a.ip << '0.0.0.0/1'
                              3 - condition: a.x = b.k
                            """)
                    .assertsPlan("""
                            Encode sort
                              keys: [k]
                                SelectedRecord
                                    Filter filter: a.ip<<0'
                                        Hash Right Outer Join Light
                                          condition: b.k=a.x
                                            PageFrame
                                                Row forward scan
                                                Frame forward scan on: a
                                            Hash
                                                PageFrame
                                                    Row forward scan
                                                    Frame forward scan on: b
                            """);
            assertQuery("SELECT a.x, b.k FROM a RIGHT JOIN b ON a.x = b.k WHERE a.ip << '10.0.0.0/8' ORDER BY b.k")
                    .noLeakCheck()
                    .withBatchPlan("""
                            ---------------------------------------------
                            | Id | Operation          | Table | Workers |
                            ---------------------------------------------
                            |  0 | Sort               |       |       1 |
                            |  1 | └─Projection       |       |       1 |
                            |* 2 |   └─Hash Join      |       |       1 |
                            |  3 |     ├─Table Scan   | b     |       1 |
                            |  4 |     └─Hash Build   |       |       1 |
                            |* 5 |       └─Table Scan | a     |       1 |
                            ---------------------------------------------
                            
                              0 - keys: [k]
                              1 - columns: [a.x, b.k]
                              2 - condition: a.x = b.k
                              5 - filter: a.ip << '10.0.0.0/8'
                            """)
                    .assertsPlan("""
                            Encode sort
                              keys: [k]
                                SelectedRecord
                                    Hash Join Light
                                      condition: b.k=a.x
                                        PageFrame
                                            Row forward scan
                                            Frame forward scan on: b
                                        Hash
                                            Async Filter workers: 1
                                              filter: ip<<167772160'
                                                PageFrame
                                                    Row forward scan
                                                    Frame forward scan on: a
                            """);
        });
    }

    @Test
    public void testSymbolSpellingLongNullOnOuterJoin() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE a (x INT, l LONG, i INT)");
            execute("CREATE TABLE b (k INT)");
            execute("""
                    INSERT INTO a VALUES
                    (1, 5, 5),
                    (2, 7, 7),
                    (3, NULL, NULL),
                    (5, 5, 5),
                    (6, 7, 7)
                    """);
            execute("INSERT INTO b VALUES (1), (2), (3), (4)");
            // = compares a SYMBOL with the decimal text of a LONG, so no symbol equals a NULL LONG, the text of
            // Long.MIN_VALUE included. Key 1 matches a row that fails the predicate: filtering a first would replace
            // it with a NULL-extended row, which passes it.
            final String sentinel = """
                    x\tk
                    2\t2
                    3\t3
                    null\t4
                    """;
            final String sentinelFull = """
                    x\tk
                    6\tnull
                    2\t2
                    3\t3
                    null\t4
                    """;
            final String nullOnly = """
                    x\tk
                    3\t3
                    null\t4
                    """;
            final String seven = """
                    x\tk
                    2\t2
                    """;
            final String sevenFull = """
                    x\tk
                    6\tnull
                    2\t2
                    """;
            final String[] shapes = {
                    "(%2$s != a.%1$s) = (a.%1$s != 5)",
                    "(%2$s <> a.%1$s) = (a.%1$s <> 5)",
                    "(a.%1$s != %2$s) = (a.%1$s != 5)",
                    "(a.%1$s = %2$s) = (a.%1$s = 5)",
                    "(%2$s = a.%1$s) = (a.%1$s = 5)",
                    "NOT (a.%1$s = %2$s OR a.%1$s = 5)",
                    "NOT (%2$s = a.%1$s OR a.%1$s = 5)"
            };
            final String[][] texts = {
                    {"-9223372036854775808", sentinel, sentinelFull},
                    {"-9223372036854775808L", sentinel, sentinelFull},
                    {"-9_223_372_036_854_775_808", sentinel, sentinelFull},
                    {"7", nullOnly, nullOnly}
            };
            final String[] columns = {"l", "i"};
            final String[] joins = {"a RIGHT JOIN b", "b LEFT JOIN a", "a FULL JOIN b"};
            final int jitMode = sqlExecutionContext.getJitMode();
            try {
                for (int jit : new int[]{SqlJitMode.JIT_MODE_ENABLED, SqlJitMode.JIT_MODE_DISABLED}) {
                    sqlExecutionContext.setJitMode(jit);
                    for (String column : columns) {
                        for (String[] text : texts) {
                            for (String shape : shapes) {
                                final String predicate = shape.formatted(column, "'" + text[0] + "'::SYMBOL");
                                for (int j = 0; j < joins.length; j++) {
                                    final String query = "SELECT a.x, b.k FROM " + joins[j] + " ON a.x = b.k WHERE "
                                            + predicate + " ORDER BY b.k, a.x";
                                    assertQuery(query).noLeakCheck().inferRandomAccess().returns(text[j < 2 ? 1 : 2]);
                                    assertSqlCursors(
                                            "SELECT x, k FROM (SELECT a.x, b.k, " + predicate + " m FROM " + joins[j]
                                                    + " ON a.x = b.k LIMIT 100) WHERE m ORDER BY k, x",
                                            query
                                    );
                                    bindVariableService.clear();
                                    bindVariableService.setStr(0, text[0]);
                                    assertQuery("SELECT a.x, b.k FROM " + joins[j] + " ON a.x = b.k WHERE "
                                            + shape.formatted(column, "$1::SYMBOL") + " ORDER BY b.k, a.x")
                                            .noLeakCheck()
                                            .inferRandomAccess()
                                            .returns(text[j < 2 ? 1 : 2]);
                                    bindVariableService.clear();
                                }
                            }
                        }
                        for (int j = 0; j < joins.length; j++) {
                            assertQuery("SELECT a.x, b.k FROM " + joins[j] + " ON a.x = b.k WHERE a." + column
                                    + " = '7'::SYMBOL ORDER BY b.k, a.x")
                                    .noLeakCheck()
                                    .inferRandomAccess()
                                    .returns(j < 2 ? seven : sevenFull);
                        }
                    }
                    // a STRING converts to the number it spells, and the text of the NULL of the column's type
                    // reads as NULL
                    final String[][] nullTexts = {{"l", "'-9223372036854775808'"}, {"i", "'-2147483648'"}};
                    for (String[] nullText : nullTexts) {
                        for (String shape : shapes) {
                            final String predicate = shape.formatted(nullText[0], nullText[1]);
                            for (int j = 0; j < joins.length; j++) {
                                final String query = "SELECT a.x, b.k FROM " + joins[j] + " ON a.x = b.k WHERE "
                                        + predicate + " ORDER BY b.k, a.x";
                                assertQuery(query).noLeakCheck().inferRandomAccess().returns(j < 2 ? seven : sevenFull);
                                assertSqlCursors(
                                        "SELECT x, k FROM (SELECT a.x, b.k, " + predicate + " m FROM " + joins[j]
                                                + " ON a.x = b.k LIMIT 100) WHERE m ORDER BY k, x",
                                        query
                                );
                            }
                        }
                    }
                }
            } finally {
                sqlExecutionContext.setJitMode(jitMode);
            }
            assertQuery("""
                    SELECT a.x, b.k FROM a RIGHT JOIN b ON a.x = b.k
                    WHERE ('-9223372036854775808'::SYMBOL != a.l) = (a.l != 5) ORDER BY b.k, a.x""")
                    .noLeakCheck()
                    .withBatchPlan("""
                            ------------------------------------------------
                            | Id | Operation             | Table | Workers |
                            ------------------------------------------------
                            |  0 | Sort                  |       |       1 |
                            |  1 | └─Projection          |       |       1 |
                            |* 2 |   └─Filter            |       |       1 |
                            |* 3 |     └─Hash Right Join |       |       1 |
                            |  4 |       ├─Table Scan    | a     |       1 |
                            |  5 |       └─Hash Build    |       |       1 |
                            |  6 |         └─Table Scan  | b     |       1 |
                            ------------------------------------------------
                            
                              0 - keys: [k, x]
                              1 - columns: [a.x, b.k]
                              2 - filter: ('-9223372036854775808' != a.l) = (a.l != 5)
                              3 - condition: a.x = b.k
                            """)
                    .assertsPlan("""
                            Encode sort
                              keys: [k, x]
                                SelectedRecord
                                    Filter filter: '-9223372036854775808'!=a.l=a.l!=5
                                        Hash Right Outer Join Light
                                          condition: b.k=a.x
                                            PageFrame
                                                Row forward scan
                                                Frame forward scan on: a
                                            Hash
                                                PageFrame
                                                    Row forward scan
                                                    Frame forward scan on: b
                            """);
            assertQuery("SELECT a.x, b.k FROM a RIGHT JOIN b ON a.x = b.k WHERE a.l = '7'::SYMBOL ORDER BY b.k, a.x")
                    .noLeakCheck()
                    .withBatchPlan("""
                            ---------------------------------------------
                            | Id | Operation          | Table | Workers |
                            ---------------------------------------------
                            |  0 | Sort               |       |       1 |
                            |  1 | └─Projection       |       |       1 |
                            |* 2 |   └─Hash Join      |       |       1 |
                            |* 3 |     ├─Table Scan   | a     |       1 |
                            |  4 |     └─Hash Build   |       |       1 |
                            |  5 |       └─Table Scan | b     |       1 |
                            ---------------------------------------------
                            
                              0 - keys: [k, x]
                              1 - columns: [a.x, b.k]
                              2 - condition: a.x = b.k
                              3 - filter: a.l = '7'
                            """)
                    .assertsPlan("""
                            Encode sort
                              keys: [k, x]
                                SelectedRecord
                                    Hash Join Light
                                      condition: b.k=a.x
                                        Async Filter workers: 1
                                          filter: '7'=l
                                            PageFrame
                                                Row forward scan
                                                Frame forward scan on: a
                                        Hash
                                            PageFrame
                                                Row forward scan
                                                Frame forward scan on: b
                            """);
        });
    }

    @Test
    public void testBetweenAndInListOverRuntimeValuesStayRuntimeOn() throws Exception {
        assertMemoryLeak(() -> {
            createRows();
            bindVariableService.setInt(0, 1);
            final String matched = """
                    lid\txid
                    1\t10
                    1\t10
                    1\t11
                    1\t11
                    3\t12
                    4\t13
                    """;
            final String[][] predicates = {
                    {"$1 BETWEEN 0 AND 2", "$0::int between 0 and 2", matched, "$1 BETWEEN 0 AND 2"},
                    {"$1 IN (2, 3)", "$0::int in [2,3]", "lid\txid\n", "$1 IN (2, 3)"},
                    {"now() BETWEEN '2020' AND '2100'", "now() between 1577836800000000 and 4102444800000000", matched, "now() BETWEEN '2020'::TIMESTAMP AND '2100'::TIMESTAMP"},
                    {"now() IN ('2020', '2030')", "now() in [1577836800000000,1893456000000000]", "lid\txid\n", "now() IN ('2020'::TIMESTAMP, '2030'::TIMESTAMP)"}
            };
            for (boolean isFullFat : new boolean[]{false, true}) {
                final String light = isFullFat ? "" : " Light";
                for (String[] predicate : predicates) {
                    final String query = "SELECT l.id lid, x.id xid FROM lp_outer_l l JOIN lp_outer_r r ON r.k = l.k AND "
                            + predicate[0] + " %s lp_outer_r x ON x.k = r.k ORDER BY lid, xid";
                    assertRows(query.formatted("JOIN"), isFullFat, """
                            SelectedRecord
                                    Filter filter: %s
                                        Hash Join%s
                                          condition: x.k=r.k
                            """.formatted(predicate[1], light), """
                            Filter workers: 1
                                      filter: %s
                                        Hash Join workers: 1
                                          condition: r.k = x.k
                            """.formatted(predicate[3]), predicate[2]);
                    assertRows(query.formatted("LEFT JOIN"), isFullFat, """
                            Hash Left Outer Join%s
                                      condition: x.k=r.k
                                        Filter filter: %s
                                            Hash Join%s
                            """.formatted(light, predicate[1], light), """
                            Hash Left Join workers: 1
                                      condition: r.k = x.k
                                        Filter workers: 1
                                          filter: %s
                                            Hash Join workers: 1
                            """.formatted(predicate[3]), predicate[2]);
                }
            }
        });
    }

    @Test
    public void testNullRejectingOnReducesNullingJoin() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE nr_a (k INT, s SYMBOL, v VARCHAR, ts TIMESTAMP, x DOUBLE, i INT, ip IPv4)");
            execute("""
                    INSERT INTO nr_a VALUES
                        (1, 'apple', 'apple', '2024-06-01T00:00:00.000000Z', 1.5, 10, '10.0.0.1'),
                        (2, 'banana', 'banana', '2023-06-01T00:00:00.000000Z', 2.5, 20, '10.0.0.2')
                    """);
            execute("CREATE TABLE nr_d (k INT)");
            execute("INSERT INTO nr_d VALUES (1), (2)");
            execute("CREATE TABLE nr_c (k INT)");
            execute("INSERT INTO nr_c VALUES (1), (2), (3)");
            execute("CREATE TABLE nr_b (k INT)");
            execute("INSERT INTO nr_b VALUES (1), (2)");
            final String apple = "k\ts\n1\tapple\n";
            final String banana = "k\ts\n2\tbanana\n";
            final String[][] predicates = {
                    {"a.s LIKE 'a%'", apple},
                    {"a.v ILIKE 'B%'", banana},
                    {"a.v ~ 'an'", banana},
                    {"a.ts BETWEEN '2024-01-01' AND '2025-01-01'", apple},
                    {"a.ts > '2024-01-01'", apple},
                    {"a.ts <= '2024-01-01'", banana},
                    {"a.s = 'banana'", banana},
                    {"a.s IN ('apple', 'cherry')", apple},
                    {"a.x > 2", banana},
                    {"a.i < 15L", apple},
                    {"a.ip = '10.0.0.2'", banana},
                    {"a.ip < '10.0.0.2'", apple},
                    {"a.ip <<= '10.0.0.0/31'", apple},
                    {"starts_with(a.v, 'ban')", banana}
            };
            for (String[] predicate : predicates) {
                final String sql = """
                        SELECT c.k, a.s
                        FROM nr_a a
                        JOIN nr_d d ON d.k = a.k
                        RIGHT JOIN nr_c c ON c.k = a.k
                        JOIN nr_b b ON b.k = a.k AND %s
                        ORDER BY c.k
                        """.formatted(predicate[0]);
                // the ON conjunct drops every row the RIGHT JOIN NULL-extends, so all joins are INNER and it filters nr_a
                assertQuery(sql)
                        .withPlanContaining("condition: b.k=a.k\n", "condition: c.k=a.k\n", "condition: d.k=a.k\n", "filter: ")
                        .withPlanNotContaining("Outer Join", "Filter filter:")
                        .withBatchPlanContaining("condition: a.k = b.k\n", "condition: a.k = c.k\n", "condition: a.k = d.k\n", "7 - filter: ")
                        .withBatchPlanNotContaining("Hash Left Join", "Hash Right Join", "Hash Full Join", "└─Filter")
                        .returns(predicate[1]);
            }
        });
    }

    @Test
    public void testWhereCopyBelowNullingJoinKeepsConjunctOrder() throws Exception {
        // The guard keeps a.s > 100 from reading 'bad', the row that b row 2 joins, as AND evaluates its
        // conjuncts in order. A copy of a.s > 100 alone below the RIGHT JOIN read it: the guard is not
        // NULL-rejecting with a bind variable. Each case counts b row 1, with a.s 200; the guard drops the
        // row of b 9 that the join NULL-extends, or, with a NULL bind value, a.s > 100 does.
        assertMemoryLeak(() -> {
            execute("CREATE TABLE ga (id INT, s STRING)");
            execute("INSERT INTO ga VALUES (1, '200'), (2, 'bad'), (3, NULL)");
            execute("CREATE TABLE gb (id INT, val INT)");
            execute("INSERT INTO gb VALUES (1, 10), (2, 20), (9, 90)");
            final String guarded = "SELECT count(*) FROM ga a RIGHT JOIN gb b ON a.id = b.id WHERE (a.s ~ '^[0-9]+$' OR a.id = %s) AND a.s > 100";
            bindVariableService.clear();
            bindVariableService.setInt(0, 999);
            assertQuery(guarded.formatted("$1")).noLeakCheck().noRandomAccess().expectSize().returns("count\n1\n");
            bindVariableService.setInt(0, Numbers.INT_NULL);
            assertQuery(guarded.formatted("$1")).noLeakCheck().noRandomAccess().expectSize().returns("count\n1\n");
            assertQuery(guarded.formatted("999")).noLeakCheck().noRandomAccess().expectSize().returns("count\n1\n");
            // a.s > 100 may fail on a row of a that the RIGHT JOIN drops, so it filters the joined rows, after the
            // guard filtered a, while an INNER JOIN filters a in the written order and reads 'bad'
            assertQuery("SELECT count(*) FROM ga a RIGHT JOIN gb b ON a.id = b.id WHERE a.s > 100 AND (a.s ~ '^[0-9]+$' OR a.id = 999)")
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .returns("count\n1\n");
            assertQuery("SELECT count(*) FROM ga a JOIN gb b ON a.id = b.id WHERE a.s > 100 AND (a.s ~ '^[0-9]+$' OR a.id = 999)")
                    .noLeakCheck()
                    .failsWith("inconvertible value: `bad`");
        });
    }

    @Test
    public void testWhereReadsCharAsNumberOnNullExtendedRow() throws Exception {
        // A comparison reads a CHAR as a number only when it is a digit, and CHAR NULL is '\0': each
        // condition fails on a row that the join NULL-extends, so it can neither turn the join into an
        // INNER one nor filter ca below it. Without such a row, each returns the rows it holds for.
        assertMemoryLeak(() -> {
            execute("CREATE TABLE ca (id INT, ch CHAR)");
            execute("INSERT INTO ca VALUES (1, '1'), (2, '5')");
            execute("CREATE TABLE cb (id INT)");
            execute("INSERT INTO cb VALUES (1), (2)");
            final String[][] conditions = {
                    {"ca.id < ca.ch", "2\t5\t2\n"},
                    {"ca.ch < 9", "1\t1\t1\n2\t5\t2\n"},
                    {"ca.ch > 1L", "2\t5\t2\n"},
                    {"ca.ch < 9.5", "1\t1\t1\n2\t5\t2\n"},
            };
            for (String join : new String[]{"RIGHT", "FULL"}) {
                for (String[] condition : conditions) {
                    assertQuery("SELECT ca.id aid, ca.ch, cb.id bid FROM ca " + join + " JOIN cb ON ca.id = cb.id WHERE " + condition[0] + " ORDER BY bid")
                            .noLeakCheck()
                            .returns("aid\tch\tbid\n" + condition[1]);
                }
            }
            execute("INSERT INTO cb VALUES (3)");
            for (String join : new String[]{"RIGHT", "FULL"}) {
                for (String[] condition : conditions) {
                    assertQuery("SELECT ca.id aid, ca.ch, cb.id bid FROM ca " + join + " JOIN cb ON ca.id = cb.id WHERE " + condition[0])
                            .noLeakCheck()
                            .failsWith("[CHAR -> ");
                }
            }
        });
    }

    @Test
    public void testWhereReadsInvalidBindTextAtCursorOpen() throws Exception {
        // Bind text that spells no timestamp fails the query when its cursor opens, whether or not a row reaches the
        // comparison, and also where the RIGHT JOIN filters a copy of the WHERE below it.
        assertMemoryLeak(() -> {
            execute("CREATE TABLE e0 (k INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE e2 (k INT)");
            final String[] conjuncts = {"e0.ts >= $1", "e0.ts >= $1 AND e0.k > 0", "e0.k > 0 AND e0.ts >= $1"};
            final String[] counts = {"count\n0\n", "count\n1\n"};
            for (String count : counts) {
                for (String conjunct : conjuncts) {
                    final String sql = "SELECT count(*) FROM e0 RIGHT JOIN e2 ON e2.k = e0.k WHERE " + conjunct;
                    bindVariableService.clear();
                    bindVariableService.setStr(0, "2024-01-05");
                    assertQuery(sql).noLeakCheck().noRandomAccess().expectSize().returns(count);
                    bindVariableService.setStr(0, "not-a-timestamp");
                    assertQuery(sql).noLeakCheck().fails(sql.indexOf("$1"), "inconvertible value: `not-a-timestamp` [STRING -> TIMESTAMP]");
                }
                execute("INSERT INTO e0 VALUES (1, '2024-01-04'), (2, '2024-01-06')");
                execute("INSERT INTO e2 VALUES (1), (2), (3)");
            }
        });
    }

    @Test
    public void testBindVariableInnerOnBeforeRightOrFullJoin() throws Exception {
        assertInnerOnBeforeRightOrFullJoin(":has_match");
    }

    @Test
    public void testConstantFalseOnEmptiesUnmatchableSide() throws Exception {
        assertMemoryLeak(() -> {
            createRows();
            for (boolean isFullFat : new boolean[]{false, true}) {
                final String light = isFullFat ? "" : " Light";
                assertRows("SELECT l.id lid,r.id rid FROM lp_outer_l l LEFT JOIN "
                                + "(SELECT * FROM lp_outer_r UNION ALL SELECT * FROM lp_outer_r) r ON l.k=r.k AND false ORDER BY lid,rid",
                        isFullFat, """
                                Hash Left Outer Join%s
                                          condition: r.k=l.k
                                          filter: false
                                            PageFrame
                                                Row forward scan
                                                Frame forward scan on: lp_outer_l
                                            Hash
                                                Empty table
                                """.formatted(light), """
                                Hash Left Join workers: 1
                                          condition: l.k = r.k
                                          filter: false
                                            Table Scan table: lp_outer_l workers: 1
                                            Hash Build workers: 1
                                                Empty Scan workers: 1
                                """,
                        """
                                lid	rid
                                1	null
                                2	null
                                3	null
                                4	null
                                5	null
                                """);
                assertRows("SELECT l.id lid,r.id rid FROM (SELECT * FROM lp_outer_l UNION ALL SELECT * FROM lp_outer_l) l "
                                + "RIGHT JOIN lp_outer_r r ON l.k=r.k AND false ORDER BY lid,rid",
                        isFullFat, """
                                Hash Right Outer Join%s
                                          condition: r.k=l.k
                                          filter: false
                                            Empty table
                                            Hash
                                                PageFrame
                                                    Row forward scan
                                                    Frame forward scan on: lp_outer_r
                                """.formatted(light), """
                                Hash Right Join workers: 1
                                          condition: l.k = r.k
                                          filter: false
                                            Empty Scan workers: 1
                                            Hash Build workers: 1
                                                Table Scan table: lp_outer_r workers: 1
                                """,
                        """
                                lid	rid
                                null	10
                                null	11
                                null	12
                                null	13
                                null	14
                                """);
                assertRows("SELECT l.id lid,r.id rid FROM lp_outer_l l LEFT JOIN lp_outer_r r ON false ORDER BY lid,rid",
                        isFullFat, """
                                Nested Loop Left Join
                                          filter: false
                                            PageFrame
                                                Row forward scan
                                                Frame forward scan on: lp_outer_l
                                            PageFrame
                                                Row forward scan
                                                Frame forward scan on: lp_outer_r
                                """, """
                                Nested Loop Left Join workers: 1
                                          filter: false
                                            Table Scan table: lp_outer_l workers: 1
                                            Build workers: 1
                                                Table Scan table: lp_outer_r workers: 1
                                """,
                        """
                                lid	rid
                                1	null
                                2	null
                                3	null
                                4	null
                                5	null
                                """);
            }
        });
    }

    @Test
    public void testConstantInnerOnBeforeRightOrFullJoin() throws Exception {
        assertInnerOnBeforeRightOrFullJoin("false");
    }

    @Test
    public void testConstantInnerOnBeforeRightOrFullJoinErrors() throws Exception {
        assertMemoryLeak(() -> {
            createInnerOnRows();
            final String prefix = "SELECT a.id FROM a JOIN c ON ";
            for (String join : new String[]{"RIGHT", "FULL"}) {
                assertQuery(prefix + "NULL " + join + " JOIN b ON a.k = b.k").noLeakCheck()
                        .fails(29, "boolean expression expected");
                assertQuery(prefix + "1 " + join + " JOIN b ON a.k = b.k").noLeakCheck()
                        .fails(29, "boolean expression expected");
                assertQuery(prefix + "true JOIN c c2 ON NULL " + join + " JOIN b ON a.k = b.k").noLeakCheck()
                        .fails(47, "boolean expression expected");
                assertQuery(prefix + "1 " + join + " JOIN b ON a.k = b.k WHERE true").noLeakCheck()
                        .fails(29, "expression type mismatch, expected: BOOLEAN, actual: INT");
                assertQuery(prefix + "NULL JOIN c c2 ON 1 " + join + " JOIN b ON a.k = b.k").noLeakCheck()
                        .fails(29, "expression type mismatch, expected: BOOLEAN, actual: NULL");
                for (String on : new String[]{"1 ", "true "}) {
                    final String sql = prefix + on + join + " JOIN b ON a.k = b.k WHERE 1";
                    assertQuery(sql).noLeakCheck().fails(sql.length() - 1, "expression type mismatch, expected: BOOLEAN, actual: INT");
                }
                final String keyMismatch = prefix + "1 + true " + join + " JOIN b ON a.k = b.l";
                assertQuery(keyMismatch).noLeakCheck().fails(keyMismatch.length() - 3, "join column type mismatch");
                final String twoTypeErrors = prefix + "1 + true " + join + " JOIN b ON a.k = b.k JOIN c c2 ON 2 + true";
                assertQuery(twoTypeErrors).noLeakCheck()
                        .fails(twoTypeErrors.lastIndexOf('+'), "there is no matching operator `+` with the argument types: INT + BOOLEAN");
                assertQuery(prefix + "(SELECT false) " + join + " JOIN b ON a.k = b.k").noLeakCheck()
                        .fails(30, "query is not allowed here");
            }
        });
    }

    @Test
    public void testConstantInnerOnWithLeftJoin() throws Exception {
        assertMemoryLeak(() -> {
            createRows();
            bindVariableService.setInt(0, 1);
            final String query = "SELECT l.id lid, x.id xid FROM lp_outer_l l JOIN lp_outer_r r ON r.k = l.k AND %s = %d "
                    + "LEFT JOIN lp_outer_r x ON x.k = r.k ORDER BY lid, xid";
            for (boolean isFullFat : new boolean[]{false, true}) {
                final String light = isFullFat ? "" : " Light";
                assertRows(query.formatted("1", 0), isFullFat, """
                        SelectedRecord
                                Empty table
                        """, "Empty Scan workers: 1", "lid\txid\n");
                assertRows(query.formatted("1", 0).replace(" ORDER BY", " WHERE l.id + x.id > (SELECT max(id) FROM lp_outer_r) ORDER BY"),
                        isFullFat, """
                                SelectedRecord
                                        Empty table
                                """, "Empty Scan workers: 1", "lid\txid\n");
                assertRows(query.formatted("$1", 0), isFullFat, """
                        Hash Left Outer Join%s
                                  condition: x.k=r.k
                                    Filter filter: $0::int=0
                                        Hash Join%s
                        """.formatted(light, light), """
                        Hash Left Join workers: 1
                                  condition: r.k = x.k
                                    Filter workers: 1
                                      filter: $1 = 0
                                        Hash Join workers: 1
                        """, "lid\txid\n");
                final String matched = """
                        lid\txid
                        1\t10
                        1\t10
                        1\t11
                        1\t11
                        3\t12
                        4\t13
                        """;
                assertRows(query.formatted("1", 1), isFullFat, """
                        Hash Left Outer Join%s
                                  condition: x.k=r.k
                                    Hash Join%s
                        """.formatted(light, light), """
                        Hash Left Join workers: 1
                                  condition: r.k = x.k
                                    Hash Join workers: 1
                        """, matched);
                assertRows(query.formatted("$1", 1), isFullFat, """
                        Hash Left Outer Join%s
                                  condition: x.k=r.k
                                    Filter filter: $0::int=1
                                        Hash Join%s
                        """.formatted(light, light), """
                        Hash Left Join workers: 1
                                  condition: r.k = x.k
                                    Filter workers: 1
                                      filter: $1 = 1
                                        Hash Join workers: 1
                        """, matched);
            }
        });
    }

    @Test
    public void testConstantInnerOnsAroundRightOrFullJoin() throws Exception {
        assertMemoryLeak(() -> {
            createInnerOnRows();
            final String rightRows = """
                    aid\tbid
                    null\t20
                    null\t21
                    """;
            final String select = "SELECT a.id aid, b.id bid FROM a JOIN c ON ";
            for (boolean isFullFat : new boolean[]{false, true}) {
                for (String join : new String[]{"RIGHT", "FULL"}) {
                    final String outerJoin = "Hash " + (join.equals("RIGHT") ? "Right" : "Full") + " Outer Join" + (isFullFat ? "" : " Light");
                    final String batchOuterJoin = "Hash " + (join.equals("RIGHT") ? "Right" : "Full") + " Join workers: 1";
                    final String on = " " + join + " JOIN b ON a.k = b.k";
                    assertRows(select + "true JOIN c c2 ON 1 = 2" + on + " ORDER BY aid, bid", isFullFat, """
                            %s
                                      condition: b.k=a.k
                                        Empty table
                            """.formatted(outerJoin), """
                            %s
                                      condition: a.k = b.k
                                        Empty Scan workers: 1
                            """.formatted(batchOuterJoin), rightRows);
                    assertRows(select + "1 = 2 JOIN c c2 ON true" + on + " ORDER BY aid, bid", isFullFat, """
                            %s
                                      condition: b.k=a.k
                                        Empty table
                            """.formatted(outerJoin), """
                            %s
                                      condition: a.k = b.k
                                        Empty Scan workers: 1
                            """.formatted(batchOuterJoin), rightRows);
                    assertRows(select + "NULL AND true" + on + " ORDER BY aid, bid", isFullFat, """
                            %s
                                      condition: b.k=a.k
                                        Empty table
                            """.formatted(outerJoin), """
                            %s
                                      condition: a.k = b.k
                                        Empty Scan workers: 1
                            """.formatted(batchOuterJoin), rightRows);
                    assertRows(select + "1 = 1" + on + " WHERE 2 > 1 ORDER BY aid, bid", isFullFat, """
                            %s
                                      condition: b.k=a.k
                                        Cross Join
                                            PageFrame
                            """.formatted(outerJoin), """
                            %s
                                      condition: a.k = b.k
                                        Cross Join workers: 1
                            """.formatted(batchOuterJoin), """
                            aid\tbid
                            10\t20
                            11\t21
                            """);
                    assertRows(select + "1 = 2" + on + " JOIN c c2 ON 2 > 1 ORDER BY aid, bid", isFullFat, """
                            Cross Join
                                        %s
                                          condition: b.k=a.k
                                            Empty table
                            """.formatted(outerJoin), """
                            Cross Join workers: 1
                                        %s
                                          condition: a.k = b.k
                                            Empty Scan workers: 1
                            """.formatted(batchOuterJoin), rightRows);
                    assertRows(select + "true" + on + " JOIN c c2 ON 1 = 2 ORDER BY aid, bid", isFullFat, """
                            SelectedRecord
                                    Empty table
                            """, "Empty Scan workers: 1", "aid\tbid\n");
                    assertRows(select + "false" + on + " WHERE (SELECT true) ORDER BY aid, bid", isFullFat, null, rightRows);
                }
            }
        });
    }

    @Test
    public void testConstantNullInnerOnBeforeRightOrFullJoinWithFalseWhere() throws Exception {
        assertMemoryLeak(() -> {
            createRows();
            for (int joinMode = 0; joinMode < 2; joinMode++) {
                final String join = joinMode == 0 ? "RIGHT" : "FULL";
                assertQuery("SELECT l.id FROM lp_outer_l l JOIN lp_outer_r r ON l.k = r.k AND NULL "
                        + join + " JOIN lp_outer_r x ON r.k = x.k WHERE false")
                        .noLeakCheck().returns("id\n");
            }
        });
    }

    @Test
    public void testDemotedKeysOfTwoOuterJoinsStayWithTheirOwnJoin() throws Exception {
        // ja.i = jb.d cannot key the join, an INT on a DOUBLE, and shares jb.d with a key that can, so each LEFT JOIN
        // tests it on its own ON residual, and only its own
        assertMemoryLeak(() -> {
            execute("CREATE TABLE ja (i INT, x DOUBLE)");
            execute("INSERT INTO ja VALUES (1, 1.0), (2, 5.0), (3, 3.0)");
            execute("CREATE TABLE jb (d DOUBLE, v INT)");
            execute("INSERT INTO jb VALUES (1.0, 10), (3.0, 30), (5.0, 50)");
            execute("CREATE TABLE jc (d DOUBLE, w INT)");
            execute("INSERT INTO jc VALUES (1.0, 100), (2.0, 200), (5.0, 500)");
            assertQuery("""
                    SELECT ja.i, jb.v, jc.w FROM ja
                    LEFT JOIN jb ON ja.i = jb.d AND ja.x = jb.d
                    LEFT JOIN jc ON ja.i = jc.d AND ja.x = jc.d
                    ORDER BY ja.i""")
                    .returns("""
                            i\tv\tw
                            1\t10\t100
                            2\tnull\tnull
                            3\t30\tnull
                            """);
        });
    }

    @Test
    public void testEmptyInputsAndConstantFalsePreserveOuterRows() throws Exception {
        assertMemoryLeak(() -> {
            createRows();
            {
                final String join = " RIGHT JOIN ";
                for (boolean isFullFat : new boolean[]{false, true}) {
                    assertRows("SELECT l.id lid,r.id rid FROM lp_outer_l l" + join
                                    + "lp_outer_r r ON l.k=r.k AND false ORDER BY lid,rid", isFullFat, null,
                            """
                                    lid	rid
                                    null	10
                                    null	11
                                    null	12
                                    null	13
                                    null	14
                                    """);
                    assertRows("SELECT l.id lid,r.id rid FROM (SELECT * FROM lp_outer_l WHERE false) l" + join
                                    + "lp_outer_r r ON l.k=r.k ORDER BY lid,rid", isFullFat, null,
                            """
                                    lid	rid
                                    null	10
                                    null	11
                                    null	12
                                    null	13
                                    null	14
                                    """);
                    assertRows("SELECT l.id lid,r.id rid FROM lp_outer_l l" + join
                                    + "(SELECT * FROM lp_outer_r WHERE false) r ON l.k=r.k ORDER BY lid,rid", isFullFat, null,
                            "lid\trid\n");
                    assertRows("SELECT l.id lid,r.id rid FROM (SELECT * FROM lp_outer_l WHERE false) l" + join
                                    + "(SELECT * FROM lp_outer_r WHERE false) r ON l.k=r.k ORDER BY lid,rid", isFullFat, null,
                            "lid\trid\n");
                }
            }
            {
                final String join = " FULL JOIN ";
                for (boolean isFullFat : new boolean[]{false, true}) {
                    assertRows("SELECT l.id lid,r.id rid FROM lp_outer_l l" + join
                                    + "lp_outer_r r ON l.k=r.k AND false ORDER BY lid,rid", isFullFat, null,
                            """
                                    lid	rid
                                    null	10
                                    null	11
                                    null	12
                                    null	13
                                    null	14
                                    1	null
                                    2	null
                                    3	null
                                    4	null
                                    5	null
                                    """);
                    assertRows("SELECT l.id lid,r.id rid FROM (SELECT * FROM lp_outer_l WHERE false) l" + join
                                    + "lp_outer_r r ON l.k=r.k ORDER BY lid,rid", isFullFat, null,
                            """
                                    lid	rid
                                    null	10
                                    null	11
                                    null	12
                                    null	13
                                    null	14
                                    """);
                    assertRows("SELECT l.id lid,r.id rid FROM lp_outer_l l" + join
                                    + "(SELECT * FROM lp_outer_r WHERE false) r ON l.k=r.k ORDER BY lid,rid", isFullFat, null,
                            """
                                    lid	rid
                                    1	null
                                    2	null
                                    3	null
                                    4	null
                                    5	null
                                    """);
                    assertRows("SELECT l.id lid,r.id rid FROM (SELECT * FROM lp_outer_l WHERE false) l" + join
                                    + "(SELECT * FROM lp_outer_r WHERE false) r ON l.k=r.k ORDER BY lid,rid", isFullFat, null,
                            "lid\trid\n");
                }
            }
        });
    }

    @Test
    public void testFoldedConstantConjunctsFilterAsConstants() throws Exception {
        assertMemoryLeak(() -> {
            createRows();
            final String select = "SELECT l.id lid, r.id rid, x.id xid FROM lp_outer_l l JOIN lp_outer_r r ON r.k = l.k AND ";
            final String order = " ORDER BY lid, rid, xid";
            final String rightRows = """
                    lid\trid\txid
                    null\tnull\t10
                    null\tnull\t11
                    null\tnull\t12
                    null\tnull\t13
                    null\tnull\t14
                    """;
            final String emptied = """
                    SelectedRecord
                            Empty table
                    """;
            final String batchEmptied = "Empty Scan workers: 1";
            for (boolean isFullFat : new boolean[]{false, true}) {
                final String light = isFullFat ? "" : " Light";
                for (String folded : new String[]{"abs(1) = 2", "r.v > l.v AND abs(1) = 2"}) {
                    assertRows("SELECT l.id lid, r.id rid FROM lp_outer_l l JOIN lp_outer_r r ON r.k = l.k AND " + folded + " ORDER BY lid, rid",
                            isFullFat, emptied, batchEmptied, "lid\trid\n");
                    assertRows(select + folded + " JOIN lp_outer_r x ON x.k = r.k" + order, isFullFat, emptied, batchEmptied, "lid\trid\txid\n");
                    assertRows(select + folded + " LEFT JOIN lp_outer_r x ON x.k = r.k" + order, isFullFat, emptied, batchEmptied, "lid\trid\txid\n");
                    for (String join : new String[]{"RIGHT", "FULL"}) {
                        final String label = join.equals("RIGHT") ? "Right" : "Full";
                        assertRows(select + folded + " " + join + " JOIN lp_outer_r x ON x.k = r.k" + order, isFullFat, """
                                Hash %s Outer Join%s
                                          condition: x.k=r.k
                                            Empty table
                                """.formatted(label, light), """
                                Hash %s Join workers: 1
                                          condition: r.k = x.k
                                            Empty Scan workers: 1
                                """.formatted(label), rightRows);
                        assertRows(select + "true " + join + " JOIN lp_outer_r x ON x.k = r.k WHERE " + folded.replace("r.v > l.v", "x.v > 0") + order,
                                isFullFat, emptied, batchEmptied, "lid\trid\txid\n");
                    }
                }
                assertRows(select + "abs(1) = 1 LEFT JOIN lp_outer_r x ON x.k = r.k" + order, isFullFat, """
                        Hash Left Outer Join%s
                                  condition: x.k=r.k
                                    Hash Join%s
                        """.formatted(light, light), """
                        Hash Left Join workers: 1
                                  condition: r.k = x.k
                                    Hash Join workers: 1
                        """, """
                        lid\trid\txid
                        1\t10\t10
                        1\t10\t11
                        1\t11\t10
                        1\t11\t11
                        3\t12\t12
                        4\t13\t13
                        """);
            }
        });
    }

    @Test
    public void testImpliedGeoHashKeyNullExtendsByOnClause() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE ga (id INT, w GEOHASH(4c))");
            execute("CREATE TABLE gb (id INT, x INT, k GEOHASH(4c))");
            execute("CREATE TABLE gc (id INT, k GEOHASH(4c))");
            execute("INSERT INTO ga VALUES (1, NULL), (2, #u33d), (3, #u33e)");
            execute("INSERT INTO gb VALUES (10, 2, #u33d), (11, 0, NULL), (12, 3, #zzzz), (13, 3, NULL)");
            execute("INSERT INTO gc VALUES (20, NULL), (21, #u33d), (22, #zzzz)");
            final String query = "SELECT a.id, b.id, c.id FROM ga a %s JOIN gb b ON b.x > 1 JOIN gc c ON a.w = c.k AND b.k = c.k ORDER BY 1, 2, 3";
            assertQuery(query.formatted("LEFT"))
                    .withPlanContaining("Hash Left Outer Join", "condition: b.k=a.w")
                    .withBatchPlanContaining("Hash Left Join", "condition: a.w = b.k", "filter: b.x > 1")
                    .returns("""
                            id\tid1\tid2
                            1\t13\t20
                            2\t10\t21
                            """);
            final String nullExtended = """
                    id\tid1\tid2
                    null\t11\t20
                    1\t13\t20
                    2\t10\t21
                    """;
            assertQuery(query.formatted("RIGHT"))
                    .withPlanContaining("Hash Right Outer Join", "condition: b.k=a.w")
                    .withBatchPlanContaining("Hash Right Join", "condition: a.w = b.k", "filter: b.x > 1")
                    .returns(nullExtended);
            assertQuery(query.formatted("FULL"))
                    .withPlanContaining("Hash Full Outer Join", "condition: b.k=a.w")
                    .withBatchPlanContaining("Hash Full Join", "condition: a.w = b.k", "filter: b.x > 1")
                    .returns(nullExtended);
        });
    }

    @Test
    public void testImpliedKeyDerivesSlaveFilterFromNullRejectingFact() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE df_a (id INT, w INT, x INT)");
            execute("CREATE TABLE df_b (id INT, k INT, y INT)");
            execute("CREATE TABLE df_c (id INT, k INT)");
            execute("INSERT INTO df_a VALUES (1, NULL, 0), (2, 1, 0), (3, NULL, 20), (4, 1, 20)");
            execute("INSERT INTO df_b VALUES (10, 1, 10), (11, NULL, 30), (12, 1, 5)");
            execute("INSERT INTO df_c VALUES (20, NULL), (21, 1)");
            final String impliedKeyRows = """
                    aid\tbid\tcid
                    4\t10\t21
                    4\t12\t21
                    """;
            final String impliedKeyQuery = "SELECT a.id aid, b.id bid, c.id cid FROM df_a a LEFT JOIN df_b b ON a.x > b.y JOIN df_c c ON c.k = a.w AND c.k = b.k WHERE a.w = %s ORDER BY 1, 2, 3";
            assertQuery(impliedKeyQuery.formatted("1"))
                    .withPlanContaining("condition: b.k=a.w", "filter: k=1")
                    .withBatchPlanContaining("condition: a.w = b.k", "filter: a.w = 1", "filter: b.k = 1")
                    .returns(impliedKeyRows);
            bindVariableService.clear();
            bindVariableService.setInt(0, 1);
            assertQuery(impliedKeyQuery.formatted("$1"))
                    .withPlanContaining("condition: b.k=a.w")
                    .withPlanNotContaining("filter: k=$")
                    .withBatchPlanContaining("condition: a.w = b.k", "filter: a.w = $1")
                    .withBatchPlanNotContaining("filter: b.k = $1")
                    .returns(impliedKeyRows);
            assertQuery("SELECT a.id aid, b.id bid FROM df_a a LEFT JOIN df_b b ON a.w = b.k AND a.x > b.y WHERE a.w = $1 ORDER BY 1, 2")
                    .withPlanContaining("filter: k=$0::int")
                    .withBatchPlanContaining("condition: a.w = b.k", "filter: a.w = $1", "filter: b.k = $1")
                    .returns("""
                            aid\tbid
                            2\tnull
                            4\t10
                            4\t12
                            """);
        });
    }

    @Test
    public void testImpliedKeyEvaluatesMasterOnlyOnResidualOncePerMasterRow() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE em_a (id INT, x INT, w INT)");
            execute("CREATE TABLE em_a2 (id INT, x INT, w INT)");
            execute("CREATE TABLE em_b (id INT, x INT, k INT)");
            execute("CREATE TABLE em_b0 (id INT, x INT, k INT)");
            execute("CREATE TABLE em_b2 (id INT, x INT, k INT)");
            execute("CREATE TABLE em_c (id INT, k INT)");
            execute("INSERT INTO em_a VALUES (1, 1, NULL), (2, 0, NULL), (3, NULL, NULL), (4, 1, 100), (5, 0, 101)");
            // keys no row of b or c holds, so that em_a outgrows em_b and a FULL join hashes em_b
            execute("INSERT INTO em_a SELECT x::INT + 29, 0, x::INT + 4_999 FROM long_sequence(7)");
            execute("INSERT INTO em_a2 VALUES (6, 0, 100), (7, 0, 101), (8, NULL, 102)");
            execute("INSERT INTO em_b SELECT x::INT + 9, 0, CASE WHEN x = 1 THEN 100 ELSE x::INT + 1_000 END FROM long_sequence(10)");
            execute("INSERT INTO em_b2 SELECT x::INT + 9, 0, CASE WHEN x = 1 THEN 100 END FROM long_sequence(10)");
            execute("INSERT INTO em_c VALUES (20, NULL), (21, 100)");
            final String query = "SELECT a.id aid, b.x bx, c.id cid FROM %s a %s JOIN %s b ON test_latched_counter() OR a.x = 1 "
                    + "JOIN em_c c ON a.w = c.k AND b.k = c.k";
            final String header = "aid\tbx\tcid\n";
            final String keyedRows = header + """
                    2\tnull\t20
                    3\tnull\t20
                    4\t0\t21
                    """;
            final String emptyRightRows = header + """
                    1\tnull\t20
                    2\tnull\t20
                    3\tnull\t20
                    """;
            final String nullKeyRows = header + "1\t0\t20\n".repeat(9) + """
                    2\tnull\t20
                    3\tnull\t20
                    4\t0\t21
                    """;
            final String rightNullKeyRows = header + "1\t0\t20\n".repeat(9) + "4\t0\t21\n";
            final String unmatchedRows = header + "null\t0\t20\n".repeat(9);
            try {
                for (boolean isFullFat : new boolean[]{false, true}) {
                    assertOnResidualEvaluations(query.formatted("em_a", "LEFT", "em_b"), isFullFat, keyedRows, 4, 4);
                    assertOnResidualEvaluations(query.formatted("em_a", "FULL", "em_b"), isFullFat, keyedRows, 4, 4);
                    assertOnResidualEvaluations(query.formatted("em_a", "LEFT", "em_b0"), isFullFat, emptyRightRows, 0, 0);
                    assertOnResidualEvaluations(query.formatted("em_a", "FULL", "em_b0"), isFullFat, emptyRightRows, 0, 0);
                    // once for each of rows 1 to 4, which find a hash chain, whatever its length, and once more for rows 2
                    // and 3, which fail it there, to learn whether they match a row of b that the chain does not hold
                    assertOnResidualEvaluations(query.formatted("em_a", "LEFT", "em_b2"), isFullFat, nullKeyRows, 6, 6);
                    assertOnResidualEvaluations(query.formatted("em_a", "FULL", "em_b2"), isFullFat, nullKeyRows, 31, 30);
                    assertOnResidualEvaluations(query.formatted("em_a", "RIGHT", "em_b2"), isFullFat, rightNullKeyRows, 29, 28);
                    // only the light factory hashes the smaller input, em_a2, whose answer for the ON residual a re-read keeps
                    assertOnResidualEvaluations(query.formatted("em_a2", "RIGHT", "em_b2"), isFullFat, unmatchedRows, 4, isFullFat ? 4 : 1);
                    assertOnResidualEvaluations(query.formatted("em_a2", "FULL", "em_b2"), isFullFat, unmatchedRows, 4, isFullFat ? 4 : 1);
                }
            } finally {
                TestLatchedCounterFunctionFactory.reset(null);
            }
        });
    }

    @Test
    public void testImpliedKeyEvaluatesSlaveOnlyOnResidualOncePerSlaveRow() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE ev_a (id INT, w INT)");
            execute("CREATE TABLE ev_a2 (id INT, w INT)");
            execute("CREATE TABLE ev_b (id INT, x INT, k INT)");
            execute("CREATE TABLE ev_b2 (id INT, x INT, k INT)");
            execute("CREATE TABLE ev_c (id INT, k INT)");
            execute("INSERT INTO ev_a VALUES (1, NULL), (2, NULL), (3, NULL), (4, 100), (5, 101)");
            execute("INSERT INTO ev_a2 VALUES (1, 100), (2, 101), (3, 102)");
            execute("INSERT INTO ev_b VALUES (10, 0, 7), (11, 0, 8), (12, 0, 9), (13, 0, 10)");
            execute("INSERT INTO ev_b2 VALUES (10, 0, NULL), (11, 0, NULL), (12, 0, NULL), (13, 0, NULL)");
            execute("INSERT INTO ev_c VALUES (20, NULL)");
            final String query = "SELECT a.id aid, b.x bx, c.id cid FROM %s a %s JOIN %s b ON b.x = 0 AND test_latched_counter() "
                    + "JOIN ev_c c ON a.w = c.k AND b.k = c.k";
            final String masterRows = """
                    aid\tbx\tcid
                    1\tnull\t20
                    2\tnull\t20
                    3\tnull\t20
                    """;
            final String slaveRows = """
                    aid\tbx\tcid
                    null\t0\t20
                    null\t0\t20
                    null\t0\t20
                    null\t0\t20
                    """;
            try {
                for (boolean isFullFat : new boolean[]{false, true}) {
                    assertOnResidualEvaluations(query.formatted("ev_a", "LEFT", "ev_b"), isFullFat, masterRows, 4, 0);
                    assertOnResidualEvaluations(query.formatted("ev_a", "FULL", "ev_b"), isFullFat, masterRows, 4, 0);
                    assertOnResidualEvaluations(query.formatted("ev_a2", "RIGHT", "ev_b2"), isFullFat, slaveRows, 4, 4);
                    assertOnResidualEvaluations(query.formatted("ev_a2", "FULL", "ev_b2"), isFullFat, slaveRows, 4, 4);
                }
            } finally {
                TestLatchedCounterFunctionFactory.reset(null);
            }
        });
    }

    @Test
    public void testImpliedKeyFactMatchingNullRecordKeepsNullExtension() throws Exception {
        assertMemoryLeak(() -> {
            bindVariableService.clear();
            bindVariableService.setInt(0, Numbers.INT_NULL);
            final String[] queries = {
                    "SELECT a.id aid, b.id bid, c.id cid FROM nf_a a LEFT JOIN nf_b b ON a.x > b.y JOIN nf_c c ON c.k = a.k AND c.k = b.k WHERE a.k = %s ORDER BY 1, 2, 3",
                    "SELECT a.id aid, b.id bid, c.id cid FROM nf_a a LEFT JOIN nf_b b ON a.x > b.y JOIN nf_c c ON c.k = a.k AND c.k = b.k AND a.k = %s ORDER BY 1, 2, 3",
                    """
                            SELECT aid, bid, cid
                            FROM (SELECT a.id aid, a.k ak, b.id bid, c.id cid FROM nf_a a LEFT JOIN nf_b b ON a.x > b.y JOIN nf_c c ON c.k = a.k AND c.k = b.k)
                            WHERE ak = %s
                            ORDER BY 1, 2, 3
                            """
            };
            for (String[] type : new String[][]{{"BOOLEAN", "false", "true", "false"}, {"BYTE", "0", "1", "0::BYTE"}, {"SHORT", "0", "1", "0::SHORT"}, {"INT", "NULL", "1", "$1"}}) {
                execute("CREATE TABLE nf_a (id INT, k %s, x INT)".formatted(type[0]));
                execute("CREATE TABLE nf_b (id INT, k %s, y INT)".formatted(type[0]));
                execute("CREATE TABLE nf_c (id INT, k %s)".formatted(type[0]));
                execute("INSERT INTO nf_a VALUES (1, %1$s, 0), (2, %2$s, 0), (3, %1$s, 20), (4, %2$s, 20)".formatted(type[1], type[2]));
                execute("INSERT INTO nf_b VALUES (10, %2$s, 10), (11, %1$s, 30), (12, %2$s, 5)".formatted(type[1], type[2]));
                execute("INSERT INTO nf_c VALUES (20, %s), (21, %s)".formatted(type[1], type[2]));
                for (String query : queries) {
                    for (boolean isFullFat : new boolean[]{false, true}) {
                        assertRows(query.formatted(type[3]), isFullFat, "condition: b.k=a.k", "condition: a.k = b.k", """
                                aid\tbid\tcid
                                1\tnull\t20
                                """);
                    }
                }
                execute("DROP TABLE nf_a");
                execute("DROP TABLE nf_b");
                execute("DROP TABLE nf_c");
            }
        });
    }

    @Test
    public void testImpliedKeyFullJoinHashesEitherInput() throws Exception {
        assertMemoryLeak(() -> {
            final String[][] cases = {
                    {"b.x > 1", """
                            null\t11\t20
                            null\t15\t20
                            1\t13\t20
                            2\t10\t21
                            2\t14\t21
                            3\t10\t21
                            3\t14\t21
                            4\t13\t20
                            """},
                    {"a.x = 1", """
                            1\t11\t20
                            1\t13\t20
                            1\t15\t20
                            2\t10\t21
                            2\t14\t21
                            4\tnull\t20
                            """},
                    {"b.x > a.x", """
                            null\t11\t20
                            null\t15\t20
                            1\t13\t20
                            2\t10\t21
                            2\t14\t21
                            3\t10\t21
                            3\t14\t21
                            4\tnull\t20
                            """},
                    {"b.x > 100", """
                            null\t11\t20
                            null\t13\t20
                            null\t15\t20
                            1\tnull\t20
                            4\tnull\t20
                            """},
                    {"a.x > 100", """
                            null\t11\t20
                            null\t13\t20
                            null\t15\t20
                            1\tnull\t20
                            4\tnull\t20
                            """}
            };
            final String emptyMasterRows = """
                    null\t11\t20
                    null\t13\t20
                    null\t15\t20
                    """;
            // Every row of fh_b whose key is NULL pairs with a row of fh_n, whose keys are never NULL, or with none.
            final String[][] nonNullMasterCases = {
                    {"b.x > 1", """
                            null\t11\t20
                            null\t15\t20
                            2\t10\t21
                            2\t14\t21
                            3\t10\t21
                            3\t14\t21
                            """},
                    {"a.x = 1", """
                            2\t10\t21
                            2\t14\t21
                            """}
            };
            for (String[] types : new String[][]{{"INT", "INT", "INT"}, {"SHORT", "SHORT", "SHORT"}, {"SYMBOL", "SYMBOL", "SYMBOL"}, {"SYMBOL", "VARCHAR", "STRING"}}) {
                final String q = "INT".equals(types[0]) || "SHORT".equals(types[0]) ? "" : "'";
                execute("CREATE TABLE fh_a (id INT, x INT, w %s)".formatted(types[0]));
                execute("CREATE TABLE fh_e (id INT, x INT, w %s)".formatted(types[0]));
                execute("CREATE TABLE fh_n (id INT, x INT, w %s)".formatted(types[0]));
                execute("CREATE TABLE fh_b (id INT, x INT, k %s)".formatted(types[1]));
                execute("CREATE TABLE fh_c (id INT, k %s)".formatted(types[2]));
                execute("INSERT INTO fh_a VALUES (1, 1, NULL), (2, 1, %1$s5%1$s), (3, 0, %1$s5%1$s), (4, NULL, NULL), (5, 1, %1$s7%1$s)".formatted(q));
                execute("INSERT INTO fh_b VALUES (10, 2, %1$s5%1$s), (11, 0, NULL), (12, 3, %1$s9%1$s), (13, 3, NULL), (14, 2, %1$s5%1$s), (15, NULL, NULL)".formatted(q));
                execute("INSERT INTO fh_c VALUES (20, NULL), (21, %1$s5%1$s), (22, %1$s9%1$s), (23, %1$s7%1$s)".formatted(q));
                execute("INSERT INTO fh_n VALUES (2, 1, %1$s5%1$s), (3, 0, %1$s5%1$s)".formatted(q));
                // fh_a holds fewer rows than fh_b until it gains rows that pass no ON clause, so each spelling hashes
                // each table once.
                for (int pass = 0; pass < 2; pass++) {
                    for (String[] testCase : cases) {
                        assertImpliedKeyFullJoin("fh_a", testCase[0], "aid\tbid\tcid\n" + testCase[1]);
                    }
                    execute("INSERT INTO fh_a VALUES (100, NULL, %1$s1000%1$s), (101, NULL, %1$s1001%1$s), (102, NULL, %1$s1002%1$s)".formatted(q));
                }
                for (String[] testCase : cases) {
                    assertImpliedKeyFullJoin("fh_e", testCase[0], "aid\tbid\tcid\n" + emptyMasterRows);
                }
                for (String[] testCase : nonNullMasterCases) {
                    assertImpliedKeyFullJoin("fh_n", testCase[0], "aid\tbid\tcid\n" + testCase[1]);
                }
                // Two implied keys share the slave column b.k, which the NULL key check of the slave reads once.
                execute("CREATE TABLE fh_d (id INT, x INT, w %1$s, v %1$s)".formatted(types[0]));
                execute("INSERT INTO fh_d VALUES (1, 1, NULL, NULL), (2, 1, %1$s5%1$s, %1$s5%1$s), (3, 1, %1$s5%1$s, %1$s7%1$s), (4, 1, NULL, %1$s5%1$s)".formatted(q));
                assertRows("SELECT a.id aid, b.id bid, c.id cid FROM fh_d a FULL JOIN fh_b b ON b.x > 1 JOIN fh_c c ON a.w = c.k AND a.v = c.k AND b.k = c.k ORDER BY 1, 2, 3",
                        false, "condition: b.k=a.w and b.k=a.v", "condition: a.w = b.k AND a.v = b.k", """
                                aid\tbid\tcid
                                null\t11\t20
                                null\t15\t20
                                1\t13\t20
                                2\t10\t21
                                2\t14\t21
                                """);
                // fh_m holds fewer rows than fh_d, so the join hashes fh_m and probes it with fh_d, whose NULL key check
                // reads both slave columns of the two implied keys.
                execute("CREATE TABLE fh_m (id INT, w %1$s, v %1$s)".formatted(types[0]));
                execute("INSERT INTO fh_m VALUES (1, %1$s5%1$s, %1$s5%1$s), (2, NULL, NULL), (3, NULL, %1$s5%1$s)".formatted(q));
                assertRows("""
                                SELECT a.id aid, b.id bid, c.id cid, c2.id c2id
                                FROM fh_m a FULL JOIN fh_d b ON b.id > 1
                                JOIN fh_c c ON a.w = c.k AND b.w = c.k JOIN fh_c c2 ON a.v = c2.k AND b.v = c2.k
                                ORDER BY 1, 2, 3, 4
                                """,
                        false, "condition: b.w=a.w and b.v=a.v", "condition: a.w = b.w AND a.v = b.v", """
                                aid\tbid\tcid\tc2id
                                null\t1\t20\t20
                                1\t2\t21\t21
                                3\t4\t20\t21
                                """);
                execute("DROP TABLE fh_m");
                execute("DROP TABLE fh_a");
                execute("DROP TABLE fh_e");
                execute("DROP TABLE fh_n");
                execute("DROP TABLE fh_d");
                execute("DROP TABLE fh_b");
                execute("DROP TABLE fh_c");
            }
        });
    }

    @Test
    public void testImpliedKeyFullJoinNullExtendsByOnClause() throws Exception {
        assertMemoryLeak(() -> {
            createImpliedKeyRows();
            assertQuery("SELECT a.id, b.id, c.id FROM ik_a a FULL JOIN ik_b b ON b.x > 1 JOIN ik_c c ON a.w = c.k AND b.k = c.k ORDER BY 1, 2, 3")
                    .withPlanContaining("Hash Full Outer Join", "condition: b.k=a.w")
                    .withBatchPlanContaining("Hash Full Join", "condition: a.w = b.k", "filter: b.x > 1")
                    .returns("""
                            id\tid1\tid2
                            null\t11\t20
                            1\t13\t20
                            2\t10\t21
                            4\t13\t20
                            """);
            assertQuery("SELECT a.id, b.id, c.id FROM ik_a a FULL JOIN ik_b2 b ON b.x > 1 JOIN ik_c c ON a.w = c.k AND b.k = c.k ORDER BY 1, 2, 3")
                    .returns("""
                            id\tid1\tid2
                            null\t11\t20
                            2\t10\t21
                            """);
            assertQuery("SELECT a.id, b.id, c.id FROM ik_a a FULL JOIN ik_b b ON a.x = 1 JOIN ik_c c ON a.w = c.k AND b.k = c.k ORDER BY 1, 2, 3")
                    .returns("""
                            id\tid1\tid2
                            1\t11\t20
                            1\t13\t20
                            2\t10\t21
                            4\tnull\t20
                            """);
        });
    }

    @Test
    public void testImpliedKeyKeepsCrossInputBeforeOuterStep() throws Exception {
        assertMemoryLeak(() -> {
            createImpliedCrossKeyRows();
            final String query = "SELECT a.id, m.id, b.id, c.id FROM ia a CROSS JOIN im m %s JOIN ib b ON b.i = a.l "
                    + "JOIN ic c ON c.x = m.k AND c.x = b.k ORDER BY 1, 2, 3, 4";
            final String expected = """
                    id\tid1\tid2\tid3
                    1\t10\t20\t30
                    1\t12\t23\t32
                    2\t11\t21\t31
                    3\t12\t24\t32
                    """;
            assertQuery(query.formatted("RIGHT"))
                    .withPlanContaining("Hash Right Outer Join", "condition: b.k=m.k", "filter: a.l=b.i")
                    .withBatchPlanContaining("Hash Right Join", "condition: m.k = b.k", "filter: a.l = b.i")
                    .returns(expected);
            assertQuery(query.formatted("FULL"))
                    .withPlanContaining("Hash Full Outer Join", "condition: b.k=m.k", "filter: a.l=b.i")
                    .withBatchPlanContaining("Hash Full Join", "condition: m.k = b.k", "filter: a.l = b.i")
                    .returns(expected);
            assertQuery(query.formatted("LEFT"))
                    .withPlanContaining("Hash Left Outer Join", "condition: b.k=m.k", "filter: a.l=b.i")
                    .withBatchPlanContaining("Hash Left Join", "condition: m.k = b.k", "filter: a.l = b.i")
                    .returns(expected);
        });
    }

    @Test
    public void testImpliedKeyKeepsCrossInputBeforeUnkeyedOuterStep() throws Exception {
        assertMemoryLeak(() -> {
            createImpliedCrossKeyRows();
            final String query = "SELECT a.id, m.id, b.id, c.id FROM ia a CROSS JOIN im m %s JOIN ib b ON b.i <= a.l "
                    + "JOIN ic c ON c.x = m.k AND c.x = b.k ORDER BY 1, 2, 3, 4";
            final String expected = """
                    id\tid1\tid2\tid3
                    1\t10\t20\t30
                    1\t12\t23\t32
                    2\t10\t20\t30
                    2\t11\t21\t31
                    2\t12\t23\t32
                    3\t12\t24\t32
                    """;
            assertQuery(query.formatted("RIGHT"))
                    .withPlanContaining("Hash Right Outer Join", "condition: b.k=m.k", "filter: a.l>=b.i")
                    .withBatchPlanContaining("Hash Right Join", "condition: m.k = b.k", "filter: b.i <= a.l")
                    .returns(expected);
            assertQuery(query.formatted("FULL"))
                    .withPlanContaining("Hash Full Outer Join", "condition: b.k=m.k", "filter: a.l>=b.i")
                    .withBatchPlanContaining("Hash Full Join", "condition: m.k = b.k", "filter: b.i <= a.l")
                    .returns(expected);
        });
    }

    @Test
    public void testImpliedKeyLeftJoinNullExtendsByOnClause() throws Exception {
        assertMemoryLeak(() -> {
            createImpliedKeyRows();
            assertQuery("SELECT a.id, b.id, c.id FROM ik_a a LEFT JOIN ik_b b ON b.x > 1 JOIN ik_c c ON a.w = c.k AND b.k = c.k ORDER BY 1, 2, 3")
                    .withPlanContaining("Hash Left Outer Join", "condition: b.k=a.w")
                    .withBatchPlanContaining("Hash Left Join", "condition: a.w = b.k", "filter: b.x > 1")
                    .returns("""
                            id\tid1\tid2
                            1\t13\t20
                            2\t10\t21
                            4\t13\t20
                            """);
            assertQuery("SELECT a.id, b.id, c.id FROM ik_a a LEFT JOIN ik_b2 b ON b.x > 1 JOIN ik_c c ON a.w = c.k AND b.k = c.k ORDER BY 1, 2, 3")
                    .returns("""
                            id\tid1\tid2
                            2\t10\t21
                            """);
            assertQuery("SELECT a.id, b.id, c.id FROM ik_a a LEFT JOIN ik_b b ON b.x > 100 JOIN ik_c c ON a.w = c.k AND b.k = c.k ORDER BY 1, 2, 3")
                    .returns("""
                            id\tid1\tid2
                            1\tnull\t20
                            4\tnull\t20
                            """);
            assertQuery("SELECT a.id, b.id, c.id FROM ik_a a LEFT JOIN ik_b b ON a.x = 1 JOIN ik_c c ON a.w = c.k AND b.k = c.k ORDER BY 1, 2, 3")
                    .returns("""
                            id\tid1\tid2
                            1\t11\t20
                            1\t13\t20
                            2\t10\t21
                            4\tnull\t20
                            """);
            assertQuery("SELECT a.id, b.id, c.id FROM ik_a a LEFT JOIN ik_b b ON b.x > 1 JOIN ik_c c ON a.w = c.k AND b.k = c.k WHERE b.u > 2 ORDER BY 1, 2, 3")
                    .returns("""
                            id\tid1\tid2
                            2\t10\t21
                            """);
        });
    }

    @Test
    public void testImpliedKeyMixedTextTypes() throws Exception {
        assertMemoryLeak(() -> {
            for (String[] types : new String[][]{{"SYMBOL", "VARCHAR"}, {"VARCHAR", "SYMBOL"}}) {
                createImpliedKeyRows(types[0], types[1], "STRING");
                assertImpliedKeyNullExtension();
                execute("DROP TABLE ik_a");
                execute("DROP TABLE ik_a2");
                execute("DROP TABLE ik_b");
                execute("DROP TABLE ik_b2");
                execute("DROP TABLE ik_c");
            }
        });
    }

    @Test
    public void testImpliedKeyNoNullSentinelTypes() throws Exception {
        // NULL stores as 0 in these types, in every table alike, and the NULL record reads 0 for them, so each row
        // keeps the partners it has under INT keys, where NULL equals NULL.
        assertMemoryLeak(() -> {
            for (String type : new String[]{"BYTE", "SHORT", "CHAR"}) {
                createImpliedKeyRows(type, type, type);
                assertImpliedKeyNullExtension();
                execute("DROP TABLE ik_a");
                execute("DROP TABLE ik_a2");
                execute("DROP TABLE ik_b");
                execute("DROP TABLE ik_b2");
                execute("DROP TABLE ik_c");
            }
        });
    }

    @Test
    public void testImpliedKeyNullExtensionInBothHashJoinFactories() throws Exception {
        assertMemoryLeak(() -> {
            createImpliedKeyRows();
            assertImpliedKeyNullExtension();
        });
    }

    @Test
    public void testImpliedKeyNullKeyGateDropsRowsNoGateRowJoins() throws Exception {
        assertMemoryLeak(() -> {
            // the key table of the INNER join answers for the gate when the implied key pairs exact types; a
            // TIMESTAMP_NS master key pairs with none, so the LEFT join keeps its gate
            for (String[] types : new String[][]{
                    {"INT", "INT", "INT", KEY_TABLE},
                    {"SHORT", "SHORT", "SHORT", KEY_TABLE},
                    {"SYMBOL", "VARCHAR", "STRING", KEY_TABLE},
                    {"TIMESTAMP_NS", "TIMESTAMP", "TIMESTAMP", NULL_KEY_GATE}
            }) {
                createImpliedKeyRows(types[0], types[1], types[2]);
                execute("CREATE TABLE ik_c3 AS (SELECT * FROM ik_c WHERE id <> 20)");
                final String query = "SELECT a.id, b.id, c.id FROM %s a %s JOIN %s b ON b.x > %d JOIN ik_c3 c ON a.w = c.k AND b.k = c.k ORDER BY 1, 2, 3";
                final String keyedRows = """
                        id\tid1\tid2
                        2\t10\t21
                        """;
                for (boolean isFullFat : new boolean[]{false, true}) {
                    assertGatedRows(query.formatted("ik_a", "LEFT", "ik_b", 1), isFullFat, types[3], keyedRows, """
                            id\tid1\tid2
                            1\t13\t20
                            2\t10\t21
                            4\t13\t20
                            """);
                    assertGatedRows(query.formatted("ik_a", "LEFT", "ik_b", 100), isFullFat, types[3], "id\tid1\tid2\n", """
                            id\tid1\tid2
                            1\tnull\t20
                            4\tnull\t20
                            """);
                    assertGatedRows(query.formatted("ik_a", "RIGHT", "ik_b", 1), isFullFat, types[3], keyedRows, """
                            id\tid1\tid2
                            null\t11\t20
                            1\t13\t20
                            2\t10\t21
                            4\t13\t20
                            """);
                    assertGatedRows(query.formatted("ik_a2", "RIGHT", "ik_b", 1), isFullFat, types[3], keyedRows, """
                            id\tid1\tid2
                            null\t11\t20
                            2\t10\t21
                            """);
                    assertGatedRows(query.formatted("ik_a", "FULL", "ik_b", 1), isFullFat, types[3], keyedRows, """
                            id\tid1\tid2
                            null\t11\t20
                            1\t13\t20
                            2\t10\t21
                            4\t13\t20
                            """);
                    assertGatedRows(query.formatted("ik_a", "FULL", "ik_b2", 1), isFullFat, types[3], keyedRows, """
                            id\tid1\tid2
                            null\t11\t20
                            2\t10\t21
                            """);
                }
                execute("DROP TABLE ik_a");
                execute("DROP TABLE ik_a2");
                execute("DROP TABLE ik_b");
                execute("DROP TABLE ik_b2");
                execute("DROP TABLE ik_c");
                execute("DROP TABLE ik_c3");
            }
        });
    }

    @Test
    public void testImpliedKeyNullKeyGateFailureClosesEveryOwnerOnce() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE gate_c (id INT)");
            execute("CREATE TABLE gate_c_ts (id TIMESTAMP)");
            // a TIMESTAMP_NS master key pairs with no exact type, so the LEFT join skips no chain off the key table of c,
            // looks up in it only the rows it NULL-extends, and keeps its gate
            final int[][] keyTypes = {{ColumnType.INT, ColumnType.INT}, {ColumnType.TIMESTAMP_NANO, ColumnType.TIMESTAMP}};
            final String[] slaves = {"gate_c", "gate_c_ts"};
            final String[] gates = {"keyTable: c.id=b.id", NULL_KEY_GATE};
            for (int i = 0; i < keyTypes.length; i++) {
                try (
                        OwnershipFixture fixture = new OwnershipFixture(engine);
                        SqlCompilerImpl compiler = new SqlCompilerImpl(engine)
                ) {
                    final OwnershipFixture.TableSpec master = fixture.table("id", keyTypes[i][0], "v", ColumnType.INT);
                    fixture.table("id", keyTypes[i][1], "v", ColumnType.INT);
                    final String query = "SELECT * FROM owned_table(0) a LEFT JOIN owned_table(1) b ON b.v > 1 JOIN " + slaves[i] + " c ON a.id = c.id AND b.id = c.id";
                    for (boolean isFullFat : new boolean[]{false, true}) {
                        compiler.setFullFatJoins(isFullFat);
                        master.closeFailure = null;
                        fixture.reset();
                        try (RecordCursorFactory factory = compiler.compile(query, sqlExecutionContext).getRecordCursorFactory()) {
                            TestUtils.assertContains(planText(factory), isBatchEngine() ? "condition: a.id = b.id" : gates[i]);
                            Assert.assertEquals(2, fixture.tableCount());
                        }
                        fixture.assertAllClosedOnce();
                        master.closeFailure = new RuntimeException("master close");
                        fixture.assertMetadataFaultSweep(compiler, sqlExecutionContext, query);
                    }
                }
            }
        });
    }

    @Test
    public void testImpliedKeyNullKeyGateReadsRowsAtOpen() throws Exception {
        assertMemoryLeak(() -> {
            // a TIMESTAMP_NS master key pairs with no exact type, so the LEFT join skips no chain off the key table of c,
            // looks up in it only the rows it NULL-extends, and keeps its gate
            for (String[] types : new String[][]{{"INT", "INT", KEY_TABLE}, {"TIMESTAMP_NS", "TIMESTAMP", NULL_KEY_GATE}}) {
                createImpliedKeyRows(types[0], types[1], types[1]);
                execute("CREATE TABLE ik_cw (id INT, k " + types[1] + ", ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
                final String query = "SELECT a.id, b.id, c.id FROM ik_a a LEFT JOIN ik_b b ON b.x > 100 JOIN %s c ON a.w = c.k AND b.k = c.k";
                final String nullExtended = """
                        id\tid1\tid2
                        1\tnull\t20
                        4\tnull\t20
                        """;
                final String five = keyLiteral(types[1], 5);
                final String nine = keyLiteral(types[1], 9);
                for (String c : new String[]{"ik_c", "ik_cw"}) {
                    final boolean isWal = "ik_cw".equals(c);
                    for (boolean isFullFat : new boolean[]{false, true}) {
                        execute("TRUNCATE TABLE " + c);
                        execute("INSERT INTO " + c + (isWal ? " VALUES (20, NULL, 0), (21, %s, 0), (22, %s, 0)" : " VALUES (20, NULL), (21, %s), (22, %s)").formatted(five, nine));
                        if (isWal) {
                            drainWalQueue();
                        }
                        assertGateRowsAtOpen(query.formatted(c), isFullFat, isWal, types[2], "UPDATE " + c + " SET k = " + five + " WHERE id = 20", nullExtended);
                        assertGateRowsAtOpen(query.formatted(c), isFullFat, isWal, types[2], "INSERT INTO " + c + (isWal ? " VALUES (23, NULL, 0)" : " VALUES (23, NULL)"), "id\tid1\tid2\n");
                        assertGateRowsAtOpen(query.formatted(c), isFullFat, isWal, types[2], "UPDATE " + c + " SET k = " + keyLiteral(types[1], 1) + " WHERE id = 23", """
                                id\tid1\tid2
                                1\tnull\t23
                                4\tnull\t23
                                """);
                    }
                }
                for (String table : new String[]{"ik_a", "ik_a2", "ik_b", "ik_b2", "ik_c", "ik_cw"}) {
                    execute("DROP TABLE " + table);
                }
            }
        });
    }

    @Test
    public void testImpliedKeyNullKeyGatePlan() throws Exception {
        assertMemoryLeak(() -> {
            // a TIMESTAMP_NS master key pairs with no exact type, so the LEFT join skips no chain off the key table of c,
            // looks up in it only the rows it NULL-extends, and keeps its gate
            createImpliedKeyRows("TIMESTAMP_NS", "TIMESTAMP", "TIMESTAMP");
            execute("CREATE TABLE ts_a (id INT, x INT, w TIMESTAMP)");
            execute("CREATE TABLE ts_b (id INT, x INT, k TIMESTAMP)");
            execute("CREATE TABLE ts_c (id INT, k TIMESTAMP_NS)");
            execute("INSERT INTO ts_a VALUES (1, 1, NULL), (2, 1, '2024-01-01T00:00:05.000000Z'), (3, 9, NULL)");
            execute("INSERT INTO ts_b VALUES (10, 2, '2024-01-01T00:00:05.000000Z'), (11, 0, NULL), (13, 3, NULL)");
            execute("INSERT INTO ts_c VALUES (20, NULL), (21, '2024-01-01T00:00:05.000000000Z')");
            assertQuery("SELECT a.id, b.id, c.id FROM ik_a a LEFT JOIN ik_b b ON b.x > 1 JOIN ik_c c ON a.w = c.k AND b.k = c.k")
                    // the INNER join keeps c.k=a.w, as a.w is TIMESTAMP_NS, and the gate spells its TIMESTAMP check null=k
                    .withBatchPlan("""
                            ---------------------------------------------
                            | Id | Operation          | Table | Workers |
                            ---------------------------------------------
                            |  0 | Projection         |       |       1 |
                            |* 1 | └─Hash Join        |       |       1 |
                            |* 2 |   ├─Hash Left Join |       |       1 |
                            |  3 |   │ ├─Table Scan   | ik_a  |       1 |
                            |  4 |   │ └─Hash Build   |       |       1 |
                            |* 5 |   │   └─Table Scan | ik_b  |       1 |
                            |  6 |   └─Hash Build     |       |       1 |
                            |  7 |     └─Table Scan   | ik_c  |       1 |
                            ---------------------------------------------
                            
                              0 - columns: [a.id, b.id AS id1, c.id AS id2]
                              1 - condition: a.w = c.k AND b.k = c.k
                              2 - condition: a.w = b.k
                                  filter: true
                              5 - filter: b.x > 1
                            """)
                    .assertsPlan("""
                            SelectedRecord
                                Hash Join Light
                                  condition: c.k=a.w and c.k=b.k
                                    Hash Left Outer Join Light
                                      condition: b.k=a.w
                                      impliedKey: true
                                      keyTable: c.k=a.w and c.k=b.k
                                      filter: 1<b.x
                                        PageFrame
                                            Row forward scan
                                            Frame forward scan on: ik_a
                                        Hash
                                            PageFrame
                                                Row forward scan
                                                Frame forward scan on: ik_b
                                        Null key gate
                                            Async JIT Filter workers: 1
                                              filter: null=k
                                                PageFrame
                                                    Row forward scan
                                                    Frame forward scan on: ik_c
                                    Hash
                                        PageFrame
                                            Row forward scan
                                            Frame forward scan on: ik_c
                            """);
            assertQuery("SELECT a.id, b.id, c.id FROM ik_a a LEFT JOIN ik_b b ON b.x > 1 JOIN ik_a2 d ON d.x = a.x JOIN ik_c c ON a.w = c.k AND b.k = c.k ORDER BY 1, 2, 3")
                    .withPlanContaining("Null key gate", "filter: null=k")
                    .withBatchPlanContaining("Hash Left Join", "condition: a.w = b.k", "condition: a.w = c.k AND b.k = c.k")
                    .returns("""
                            id\tid1\tid2
                            1\t13\t20
                            1\t13\t20
                            2\t10\t21
                            2\t10\t21
                            """);
            assertQuery("SELECT a.id, b.id, c.id FROM ts_a a LEFT JOIN ts_b b ON b.x > a.x JOIN ts_c c ON a.w = c.k AND b.k = c.k ORDER BY 1, 2, 3")
                    .withPlanContaining("condition: b.k=a.w")
                    .withPlanNotContaining("Null key gate")
                    .withBatchPlanContaining("Hash Left Join", "condition: a.w = b.k", "condition: b.k = c.k")
                    .returns("""
                            id\tid1\tid2
                            1\t13\t20
                            2\t10\t21
                            3\tnull\t20
                            """);
            final String inputQuery = "SELECT a.id, b.id, c.id FROM ik_a a LEFT JOIN ik_b b ON b.x > 1 JOIN %s c ON a.w = c.k AND b.k = c.k ORDER BY 1, 2, 3";
            final String inputRows = """
                    id\tid1\tid2
                    1\t13\t20
                    2\t10\t21
                    4\t13\t20
                    """;
            final String[] inputs = {
                    "(SELECT id, k FROM ik_c ORDER BY id LIMIT 10)",
                    "(SELECT k, min(id) id FROM ik_c GROUP BY k)",
                    "(SELECT c1.id, c1.k FROM ik_c c1 JOIN ik_c c2 ON c1.id = c2.id)"
            };
            for (int i = 0; i < inputs.length; i++) {
                assertQuery(inputQuery.formatted(inputs[i]))
                        .expectSize(i == 2)
                        .withPlanContaining("condition: b.k=a.w")
                        .withPlanNotContaining("Null key gate")
                        .withBatchPlanContaining("Hash Left Join", "condition: a.w = b.k", "condition: a.w = c.k AND b.k = c.k")
                        .returns(inputRows);
            }
            assertQuery(inputQuery.formatted("(SELECT id, k, id + 1 n FROM ik_c WHERE id < 22)"))
                    .withPlanContaining("Null key gate", "null=k")
                    .withBatchPlanContaining("Hash Left Join", "condition: a.w = b.k", "filter: id < 22")
                    .returns(inputRows);
            sqlExecutionContext.setParallelFilterEnabled(false);
            try {
                assertQuery(inputQuery.formatted("ik_c"))
                        .withPlanContaining("Null key gate", "Filter filter: null=k")
                        .withBatchPlanContaining("Hash Left Join", "condition: a.w = b.k", "condition: a.w = c.k AND b.k = c.k")
                        .returns(inputRows);
            } finally {
                sqlExecutionContext.setParallelFilterEnabled(true);
            }
            assertQuery("""
                    SELECT a.id, b.id, c.id
                    FROM ik_a a
                    LEFT JOIN ik_b b ON b.x > 1
                    JOIN (SELECT id, k FROM ik_c WHERE rnd_int(1, 2, 0) > 0) c ON a.w = c.k AND b.k = c.k
                    ORDER BY 1, 2, 3
                    """)
                    .withPlanContaining("condition: b.k=a.w")
                    .withPlanNotContaining("Null key gate")
                    .withBatchPlanContaining("Hash Left Join", "condition: a.w = b.k", "filter: rnd_int(1, 2, 0) > 0")
                    .returns("""
                            id\tid1\tid2
                            1\t13\t20
                            2\t10\t21
                            4\t13\t20
                            """);
            assertQuery("""
                    SELECT a.id, b.id, c.id, r.id, e.id
                    FROM ik_a a
                    LEFT JOIN ik_b b ON b.x > 1
                    JOIN (SELECT id, k FROM ik_c WHERE rnd_int(1, 2, 0) > 0) c ON a.w = c.k AND b.k = c.k
                    RIGHT JOIN ik_a2 r ON r.id = a.id
                    JOIN ik_c e ON e.k = b.k
                    ORDER BY 4
                    """)
                    .withPlanContaining("condition: b.k=a.w")
                    .withPlanNotContaining("Null key gate")
                    .withBatchPlanContaining("Hash Left Join", "condition: a.w = b.k", "Hash Right Join", "filter: rnd_int(1, 2, 0) > 0")
                    .returns("""
                            id\tid1\tid2\tid3\tid4
                            2\t10\t21\t2\t21
                            null\tnull\tnull\t3\t20
                            """);
        });
    }

    @Test
    public void testImpliedKeyNullKeyGateSkipsScanOfNullKeyRows() throws Exception {
        final int n = 2_000;
        final long maxLinearChecks = 50_000L;
        assertMemoryLeak(() -> {
            execute("CREATE TABLE a_left (x INT, w INT)");
            execute("INSERT INTO a_left SELECT CASE WHEN x % 2 = 0 THEN (-x)::INT ELSE 100 END, CASE WHEN x % 2 = 0 THEN NULL ELSE x::INT END FROM long_sequence(" + n + ")");
            execute("CREATE TABLE b_left (x INT, k INT, u INT)");
            execute("INSERT INTO b_left SELECT x::INT, x::INT, 10 FROM long_sequence(" + n + ")");
            execute("CREATE TABLE c_no_null (k INT)");
            execute("INSERT INTO c_no_null SELECT x::INT FROM long_sequence(" + n + ")");
            execute("CREATE TABLE a_right (x INT, w INT)");
            execute("INSERT INTO a_right SELECT 10, x::INT FROM long_sequence(" + n + ")");
            execute("CREATE TABLE b_right (x INT, k INT, u INT)");
            execute("INSERT INTO b_right SELECT x::INT, CASE WHEN x % 2 = 0 THEN NULL ELSE x::INT END, CASE WHEN x % 2 = 0 THEN (100 + x)::INT ELSE 0 END FROM long_sequence(" + n + ")");
            execute("CREATE TABLE d_extra (k INT)");
            execute("INSERT INTO d_extra VALUES (1)");
            execute("CREATE TABLE a_short (x INT, w SHORT)");
            execute("INSERT INTO a_short SELECT CASE WHEN x % 2 = 0 THEN (-x)::INT ELSE 100 END, CASE WHEN x % 2 = 0 THEN 0::SHORT ELSE x::SHORT END FROM long_sequence(" + n + ")");
            execute("CREATE TABLE b_short (x INT, k SHORT, u INT)");
            execute("INSERT INTO b_short SELECT x::INT, x::SHORT, 10 FROM long_sequence(" + n + ")");
            execute("CREATE TABLE c_short (k SHORT)");
            execute("INSERT INTO c_short SELECT x::SHORT FROM long_sequence(" + n + ")");
            execute("CREATE TABLE a_ns (x INT, w TIMESTAMP_NS)");
            execute("INSERT INTO a_ns SELECT CASE WHEN x % 2 = 0 THEN (-x)::INT ELSE 100 END, CASE WHEN x % 2 = 0 THEN NULL ELSE (x * 1_000)::TIMESTAMP_NS END FROM long_sequence(" + n + ")");
            execute("CREATE TABLE b_ts (x INT, k TIMESTAMP, u INT)");
            execute("INSERT INTO b_ts SELECT x::INT, x::TIMESTAMP, 10 FROM long_sequence(" + n + ")");
            execute("CREATE TABLE c_ts (k TIMESTAMP)");
            execute("INSERT INTO c_ts SELECT x::TIMESTAMP FROM long_sequence(" + n + ")");
            final String[] queries = {
                    "SELECT a.x, b.k FROM a_left a LEFT JOIN b_left b ON a.x > b.u JOIN c_no_null c ON a.w = c.k AND b.k = c.k",
                    "SELECT a.x, b.k FROM a_right a RIGHT JOIN b_right b ON a.x > b.u JOIN c_no_null c ON a.w = c.k AND b.k = c.k",
                    "SELECT a.x, b.k FROM a_right a FULL JOIN b_right b ON a.x > b.u JOIN c_no_null c ON a.w = c.k AND b.k = c.k",
                    "SELECT a.x, b.k FROM a_left a LEFT JOIN b_left b ON a.x > b.u JOIN c_no_null c ON a.w = c.k AND b.k = c.k WHERE (b.u IS NULL OR b.u > 0) AND (SELECT count() > 0 FROM d_extra)",
                    "SELECT a.x, b.k FROM a_left a LEFT JOIN b_left b ON a.x > b.u LEFT JOIN d_extra d ON d.k = a.x JOIN c_no_null c ON a.w = c.k AND b.k = c.k",
                    "SELECT a.x, b.k FROM a_short a LEFT JOIN b_short b ON a.x > b.u JOIN c_short c ON a.w = c.k AND b.k = c.k",
                    "SELECT count() FROM a_left a LEFT JOIN b_left b ON a.x > b.u JOIN c_no_null c ON a.w = c.k AND b.k = c.k",
                    "SELECT a.x, b.k FROM a_ns a LEFT JOIN b_ts b ON a.x > b.u JOIN c_ts c ON a.w = c.k AND b.k = c.k"
            };
            final long[] rowCounts = {n / 2, n / 2, n / 2, n / 2, n / 2, n / 2, 1, n / 2};
            // the key table of the INNER join answers for the gate where the implied key pairs exact types; a
            // TIMESTAMP_NS master key pairs with none, so the LEFT join keeps its gate
            final String[] gates = {KEY_TABLE, KEY_TABLE, KEY_TABLE, KEY_TABLE, KEY_TABLE, KEY_TABLE, KEY_TABLE, NULL_KEY_GATE};
            for (boolean isFullFat : new boolean[]{false, true}) {
                for (int i = 0; i < queries.length; i++) {
                    final String query = queries[i];
                    final SqlExecutionCircuitBreaker original = sqlExecutionContext.getCircuitBreaker();
                    final CountingSqlExecutionCircuitBreaker counting = new CountingSqlExecutionCircuitBreaker(original);
                    try (SqlCompilerImpl compiler = new SqlCompilerImpl(engine)) {
                        compiler.setFullFatJoins(isFullFat);
                        try (RecordCursorFactory factory = compiler.compile(query, sqlExecutionContext).getRecordCursorFactory()) {
                            TestUtils.assertContains(planText(factory), isBatchEngine() ? "condition: a.w = b.k" : gates[i]);
                            ((SqlExecutionContextImpl) sqlExecutionContext).with(counting);
                            long rows = 0;
                            try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                                while (cursor.hasNext()) {
                                    rows++;
                                }
                            }
                            Assert.assertEquals(query, rowCounts[i], rows);
                        }
                    } finally {
                        ((SqlExecutionContextImpl) sqlExecutionContext).with(original);
                    }
                    Assert.assertTrue(query + " checked the circuit breaker " + counting.getCheckCount() + " times",
                            counting.getCheckCount() < maxLinearChecks);
                }
            }
        });
    }

    @Test
    public void testImpliedKeyReplacesMixedTypeOnKey() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE s0 (id INT, k INT, x INT, j LONG)");
            execute("CREATE TABLE s1 (id INT, k INT, x INT, j LONG)");
            execute("CREATE TABLE s2 (id INT, k INT, x INT, j LONG)");
            execute("INSERT INTO s0 VALUES (1, 1, 1, 1), (2, 2, 2, 1), (3, 2, 1, 2), (4, NULL, 1, NULL), (5, 1, NULL, 1), (6, NULL, 1, 5)");
            execute("INSERT INTO s1 VALUES (10, 1, 1, 1), (11, 2, 1, 2), (12, NULL, 1, NULL), (13, 3, 1, 3)");
            execute("INSERT INTO s2 VALUES (20, 1, 0, 1), (21, 2, 0, 2), (22, NULL, 0, NULL)");
            final String query = "SELECT a0.id, a1.id, a2.id FROM s0 a0 %s JOIN s1 a1 ON a0.j = a1.k JOIN s2 a2 ON a2.k = a1.k AND a2.k = a0.k %s ORDER BY 1, 2, 3";
            assertQuery(query.formatted("RIGHT", ""))
                    .withPlanContaining("Hash Right Outer Join", "condition: a1.k=a0.k", "filter: a0.j=a1.k")
                    .withBatchPlanContaining("Hash Right Join", "condition: a0.k = a1.k", "filter: a0.j = a1.k")
                    .returns("""
                            id\tid1\tid2
                            1\t10\t20
                            3\t11\t21
                            4\t12\t22
                            5\t10\t20
                            """);
            assertQuery(query.formatted("LEFT", ""))
                    .returns("""
                            id\tid1\tid2
                            1\t10\t20
                            3\t11\t21
                            4\t12\t22
                            5\t10\t20
                            6\tnull\t22
                            """);
            assertQuery(query.formatted("FULL", ""))
                    .returns("""
                            id\tid1\tid2
                            1\t10\t20
                            3\t11\t21
                            4\t12\t22
                            5\t10\t20
                            6\tnull\t22
                            """);
            final String rejected = """
                    id\tid1\tid2
                    1\t10\t20
                    3\t11\t21
                    4\t12\t22
                    """;
            assertQuery(query.formatted("RIGHT", "WHERE a0.x + a0.id > 1")).returns(rejected);
            assertQuery(query.formatted("RIGHT", "WHERE a0.x IN (1, 2)")).returns(rejected);
            assertQuery("SELECT a0.id, a1.id FROM s0 a0 RIGHT JOIN s1 a1 ON a0.j = a1.k ORDER BY 1, 2")
                    .fails(58, "join column type mismatch");
        });
    }

    @Test
    public void testImpliedKeyRightJoinNullExtendsByOnClause() throws Exception {
        assertMemoryLeak(() -> {
            createImpliedKeyRows();
            assertQuery("SELECT a.id, b.id, c.id FROM ik_a a RIGHT JOIN ik_b b ON b.x > 1 JOIN ik_c c ON a.w = c.k AND b.k = c.k ORDER BY 1, 2, 3")
                    .withPlanContaining("Hash Right Outer Join", "condition: b.k=a.w")
                    .withBatchPlanContaining("Hash Right Join", "condition: a.w = b.k", "filter: b.x > 1")
                    .returns("""
                            id\tid1\tid2
                            null\t11\t20
                            1\t13\t20
                            2\t10\t21
                            4\t13\t20
                            """);
            assertQuery("SELECT a.id, b.id, c.id FROM ik_a2 a RIGHT JOIN ik_b b ON b.x > 1 JOIN ik_c c ON a.w = c.k AND b.k = c.k ORDER BY 1, 2, 3")
                    .returns("""
                            id\tid1\tid2
                            null\t11\t20
                            2\t10\t21
                            """);
            assertQuery("SELECT a.id, b.id, c.id FROM ik_a a RIGHT JOIN ik_b b ON a.x = 1 JOIN ik_c c ON a.w = c.k AND b.k = c.k ORDER BY 1, 2, 3")
                    .returns("""
                            id\tid1\tid2
                            1\t11\t20
                            1\t13\t20
                            2\t10\t21
                            """);
            assertQuery("SELECT a.id, b.id, c.id FROM ik_a a RIGHT JOIN ik_b b ON b.x > 1 JOIN ik_c c ON a.w = c.k AND b.k = c.k WHERE a.x > 0 ORDER BY 1, 2, 3")
                    .returns("""
                            id\tid1\tid2
                            1\t13\t20
                            2\t10\t21
                            """);
        });
    }

    @Test
    public void testImpliedKeyWithoutNullSentinelNullExtendsByOnClause() throws Exception {
        assertMemoryLeak(() -> {
            final String[][] cases = {
                    {"LEFT", "a.x > b.y", """
                            1\tnull\t20
                            4\t10\t21
                            4\t12\t21
                            """},
                    {"LEFT", "a.x > 15", """
                            1\tnull\t20
                            3\t11\t20
                            4\t10\t21
                            4\t12\t21
                            """},
                    {"LEFT", "b.y > 7", """
                            1\t11\t20
                            2\t10\t21
                            3\t11\t20
                            4\t10\t21
                            """},
                    {"LEFT", "b.y > 100", """
                            1\tnull\t20
                            3\tnull\t20
                            """},
                    {"RIGHT", "a.x > b.y", """
                            null\t11\t20
                            4\t10\t21
                            4\t12\t21
                            """},
                    {"RIGHT", "a.x > 15", """
                            3\t11\t20
                            4\t10\t21
                            4\t12\t21
                            """},
                    {"RIGHT", "b.y > 7", """
                            1\t11\t20
                            2\t10\t21
                            3\t11\t20
                            4\t10\t21
                            """},
                    {"RIGHT", "b.y > 100", """
                            null\t11\t20
                            """},
                    {"FULL", "a.x > b.y", """
                            null\t11\t20
                            1\tnull\t20
                            4\t10\t21
                            4\t12\t21
                            """},
                    {"FULL", "a.x > 15", """
                            1\tnull\t20
                            3\t11\t20
                            4\t10\t21
                            4\t12\t21
                            """},
                    {"FULL", "b.y > 7", """
                            1\t11\t20
                            2\t10\t21
                            3\t11\t20
                            4\t10\t21
                            """},
                    {"FULL", "b.y > 100", """
                            null\t11\t20
                            1\tnull\t20
                            3\tnull\t20
                            """}
            };
            for (String[] type : new String[][]{{"BOOLEAN", "false", "true"}, {"BYTE", "0", "1"}, {"SHORT", "0", "1"}}) {
                execute("CREATE TABLE ns_a (id INT, k %s, x INT)".formatted(type[0]));
                execute("CREATE TABLE ns_b (id INT, k %s, y INT)".formatted(type[0]));
                execute("CREATE TABLE ns_c (id INT, k %s)".formatted(type[0]));
                execute("INSERT INTO ns_a VALUES (1, %1$s, 0), (2, %2$s, 0), (3, %1$s, 20), (4, %2$s, 20)".formatted(type[1], type[2]));
                execute("INSERT INTO ns_b VALUES (10, %2$s, 10), (11, %1$s, 30), (12, %2$s, 5)".formatted(type[1], type[2]));
                execute("INSERT INTO ns_c VALUES (20, %s), (21, %s)".formatted(type[1], type[2]));
                for (String[] testCase : cases) {
                    final String expected = "aid\tbid\tcid\n" + testCase[2];
                    for (boolean isFullFat : new boolean[]{false, true}) {
                        assertRows("SELECT a.id aid, b.id bid, c.id cid FROM ns_a a %s JOIN ns_b b ON %s JOIN ns_c c ON c.k = a.k AND c.k = b.k ORDER BY 1, 2, 3"
                                .formatted(testCase[0], testCase[1]), isFullFat, "condition: b.k=a.k", "condition: a.k = b.k", expected);
                        assertRows("""
                                SELECT ab.aid, ab.bid, c.id cid
                                FROM (SELECT a.id aid, a.k ak, b.id bid, b.k bk FROM ns_a a %s JOIN ns_b b ON %s LIMIT 1_000_000) ab
                                JOIN ns_c c ON c.k = ab.ak AND c.k = ab.bk
                                ORDER BY 1, 2, 3
                                """.formatted(testCase[0], testCase[1]), isFullFat, null, expected);
                    }
                }
                execute("DROP TABLE ns_a");
                execute("DROP TABLE ns_b");
                execute("DROP TABLE ns_c");
            }
        });
    }

    @Test
    public void testImpliedSymbolKeyNullExtendsByOnClause() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE sa (id INT, w SYMBOL)");
            execute("CREATE TABLE sa2 (id INT, w SYMBOL)");
            execute("CREATE TABLE sb (id INT, x INT, k SYMBOL)");
            execute("CREATE TABLE sb2 (id INT, x INT, k SYMBOL)");
            execute("CREATE TABLE sc (id INT, k SYMBOL)");
            execute("INSERT INTO sa VALUES (1, NULL), (2, 'p'), (3, 'q')");
            execute("INSERT INTO sa2 VALUES (2, 'p'), (3, 'q')");
            execute("INSERT INTO sb VALUES (10, 2, 'p'), (11, 0, NULL), (12, 3, 'z'), (13, 3, NULL)");
            execute("INSERT INTO sb2 VALUES (10, 2, 'p'), (11, 0, NULL), (12, 3, 'z')");
            execute("INSERT INTO sc VALUES (20, NULL), (21, 'p'), (22, 'z')");
            final String query = "SELECT a.id, b.id, c.id FROM %s a %s JOIN %s b ON b.x > 1 JOIN sc c ON a.w = c.k AND b.k = c.k ORDER BY 1, 2, 3";
            assertQuery(query.formatted("sa", "LEFT", "sb"))
                    .withPlanContaining("Hash Left Outer Join", "condition: b.k=a.w")
                    .withBatchPlanContaining("Hash Left Join", "condition: a.w = b.k", "filter: b.x > 1")
                    .returns("""
                            id\tid1\tid2
                            1\t13\t20
                            2\t10\t21
                            """);
            assertQuery(query.formatted("sa", "LEFT", "sb2"))
                    .returns("""
                            id\tid1\tid2
                            2\t10\t21
                            """);
            assertQuery(query.formatted("sa", "RIGHT", "sb"))
                    .returns("""
                            id\tid1\tid2
                            null\t11\t20
                            1\t13\t20
                            2\t10\t21
                            """);
            assertQuery(query.formatted("sa2", "RIGHT", "sb"))
                    .returns("""
                            id\tid1\tid2
                            null\t11\t20
                            2\t10\t21
                            """);
            assertQuery(query.formatted("sa2", "FULL", "sb"))
                    .returns("""
                            id\tid1\tid2
                            null\t11\t20
                            2\t10\t21
                            """);
        });
    }

    @Test
    public void testInnerOnReadingNoInputFiltersItsStepOnlyWithOuterJoin() throws Exception {
        assertMemoryLeak(() -> {
            createRows();
            bindVariableService.setBoolean("has_match", true);
            final String expected = """
                    lid\txid
                    1\t10
                    1\t10
                    1\t11
                    1\t11
                    3\t12
                    4\t13
                    """;
            for (boolean isFullFat : new boolean[]{false, true}) {
                final String light = isFullFat ? "" : " Light";
                final String query = "SELECT l.id lid, x.id xid FROM lp_outer_l l JOIN lp_outer_r r ON r.k = l.k AND :has_match %s "
                        + "lp_outer_r x ON x.k = r.k ORDER BY lid, xid";
                assertRows(query.formatted("JOIN"), isFullFat, """
                        SelectedRecord
                                Filter filter: :has_match::boolean
                                    Hash Join%s
                                      condition: x.k=r.k
                        """.formatted(light), """
                        Filter workers: 1
                                  filter: :has_match
                                    Hash Join workers: 1
                                      condition: r.k = x.k
                        """, expected);
                assertRows(query.formatted("LEFT JOIN"), isFullFat, """
                        Hash Left Outer Join%s
                                  condition: x.k=r.k
                                    Filter filter: :has_match::boolean
                                        Hash Join%s
                        """.formatted(light, light), """
                        Hash Left Join workers: 1
                                  condition: r.k = x.k
                                    Filter workers: 1
                                      filter: :has_match
                                        Hash Join workers: 1
                        """, expected);
            }
        });
    }

    @Test
    public void testKeyedOuterPredicatesAndNativeIn() throws Exception {
        assertMemoryLeak(() -> {
            createRows();
            {
                final String join = " RIGHT JOIN ";
                final String label = "Right";
                for (boolean isFullFat : new boolean[]{false, true}) {
                    final String plan = isBatchEngine() ? "Hash " + label + " Join" : "Hash " + label + " Outer Join" + (isFullFat ? "" : " Light");
                    final String prefix = "SELECT l.id lid,r.id rid FROM lp_outer_l l" + join + "lp_outer_r r ON ";
                    assertRows(prefix + "l.k=r.k ORDER BY lid,rid", isFullFat, plan,
                            """
                                    lid	rid
                                    null	14
                                    1	10
                                    1	11
                                    3	12
                                    4	13
                                    """);
                    assertRows(prefix + "l.k=r.k AND l.v<r.v ORDER BY lid,rid", isFullFat, plan,
                            """
                                    lid	rid
                                    null	13
                                    null	14
                                    1	10
                                    1	11
                                    3	12
                                    """);
                    assertRows(prefix + "l.k=r.k AND r.v IN (11,31) ORDER BY lid,rid", isFullFat, plan,
                            """
                                    lid	rid
                                    null	11
                                    null	13
                                    null	14
                                    1	10
                                    3	12
                                    """);
                    assertRows(prefix + "l.k=r.k WHERE r.v IN (11,31) ORDER BY lid,rid", isFullFat, plan,
                            """
                                    lid	rid
                                    1	10
                                    3	12
                                    """);
                    assertRows(prefix + "l.k=r.k WHERE l.id=null ORDER BY lid,rid", isFullFat, plan,
                            """
                                    lid	rid
                                    null	14
                                    """);
                    assertRows(prefix + "l.k=r.k WHERE r.id=null ORDER BY lid,rid", isFullFat, plan, "lid\trid\n");
                    assertRows("SELECT l.id lid,r.id rid,l.s ls,r.s rs FROM lp_outer_l l" + join
                                    + "lp_outer_r r ON l.s=r.s ORDER BY lid,rid", isFullFat, plan,
                            """
                                    lid	rid	ls	rs
                                    null	14		f
                                    1	10	a	a
                                    1	11	a	a
                                    3	12	c	c
                                    4	13	\t
                                    """);
                }
            }
            {
                final String join = " FULL JOIN ";
                final String label = "Full";
                for (boolean isFullFat : new boolean[]{false, true}) {
                    final String plan = isBatchEngine() ? "Hash " + label + " Join" : "Hash " + label + " Outer Join" + (isFullFat ? "" : " Light");
                    final String prefix = "SELECT l.id lid,r.id rid FROM lp_outer_l l" + join + "lp_outer_r r ON ";
                    assertRows(prefix + "l.k=r.k ORDER BY lid,rid", isFullFat, plan,
                            """
                                    lid	rid
                                    null	14
                                    1	10
                                    1	11
                                    2	null
                                    3	12
                                    4	13
                                    5	null
                                    """);
                    assertRows(prefix + "l.k=r.k AND l.v<r.v ORDER BY lid,rid", isFullFat, plan,
                            """
                                    lid	rid
                                    null	13
                                    null	14
                                    1	10
                                    1	11
                                    2	null
                                    3	12
                                    4	null
                                    5	null
                                    """);
                    assertRows(prefix + "l.k=r.k AND r.v IN (11,31) ORDER BY lid,rid", isFullFat, plan,
                            """
                                    lid	rid
                                    null	11
                                    null	13
                                    null	14
                                    1	10
                                    2	null
                                    3	12
                                    4	null
                                    5	null
                                    """);
                    // the WHERE drops every row without a match in r, so only the rows of r are left to NULL-extend
                    assertRows(prefix + "l.k=r.k WHERE r.v IN (11,31) ORDER BY lid,rid", isFullFat,
                            "Hash Right Outer Join" + (isFullFat ? "" : " Light"),
                            "Hash Right Join",
                            """
                                    lid	rid
                                    1	10
                                    3	12
                                    """);
                    assertRows(prefix + "l.k=r.k WHERE l.id=null ORDER BY lid,rid", isFullFat, plan,
                            """
                                    lid	rid
                                    null	14
                                    """);
                    assertRows(prefix + "l.k=r.k WHERE r.id=null ORDER BY lid,rid", isFullFat, plan,
                            """
                                    lid	rid
                                    2	null
                                    5	null
                                    """);
                    assertRows("SELECT l.id lid,r.id rid,l.s ls,r.s rs FROM lp_outer_l l" + join
                                    + "lp_outer_r r ON l.s=r.s ORDER BY lid,rid", isFullFat, plan,
                            """
                                    lid	rid	ls	rs
                                    null	14		f
                                    1	10	a	a
                                    1	11	a	a
                                    2	null	b\t
                                    3	12	c	c
                                    4	13	\t
                                    5	null	e\t
                                    """);
                }
            }
        });
    }

    @Test
    public void testNestedLoopFullJoinOverSlaveWithoutUniqueRowIds() throws Exception {
        assertMemoryLeak(() -> {
            createRows();
            execute("CREATE TABLE lp_outer_u(id INT,v INT,s SYMBOL,ts TIMESTAMP) TIMESTAMP(ts)");
            execute("INSERT INTO lp_outer_u VALUES (20,12,'a','2020-01-01'),(21,25,'g','2020-01-02'),(22,5,'h','2020-01-03')");
            final String plan = "Nested Loop Full Join";
            final String unionAll = "SELECT v,s FROM lp_outer_r UNION ALL SELECT v,s FROM lp_outer_u";
            final String unionAllExpected = """
                    lid	rv
                    null	null
                    null	5
                    1	11
                    1	12
                    1	12
                    1	25
                    1	31
                    1	60
                    2	25
                    2	31
                    2	60
                    3	31
                    3	60
                    4	null
                    5	60
                    """;
            assertRows("SELECT count() FROM lp_outer_l l FULL JOIN (" + unionAll + ") r ON true", false, plan, "count\n40\n");
            assertRows("SELECT count() FROM lp_outer_l l FULL JOIN (SELECT s FROM lp_outer_r UNION ALL SELECT s FROM lp_outer_u) r ON true",
                    false, plan, "count\n40\n");
            assertRows("SELECT l.id lid,r.v rv FROM lp_outer_l l FULL JOIN (" + unionAll + ") r ON l.v<r.v ORDER BY lid,rv",
                    false, plan, unionAllExpected);
            assertRows("SELECT l.id lid,r.v rv FROM lp_outer_l l FULL JOIN (SELECT v FROM lp_outer_r UNION ALL SELECT v::LONG v FROM lp_outer_u) r "
                    + "ON l.v<r.v ORDER BY lid,rv", false, plan, unionAllExpected);
            assertRows("SELECT l.id lid,r.s rs FROM lp_outer_l l FULL JOIN (" + unionAll + ") r ON l.s=r.s OR r.s='g' ORDER BY lid,rs",
                    false, plan,
                    """
                            lid	rs
                            null	f
                            null	h
                            1	a
                            1	a
                            1	a
                            1	g
                            2	g
                            3	c
                            3	g
                            4\t
                            4	g
                            5	g
                            """);
            assertRows("SELECT l.id lid,r.v rv FROM (SELECT * FROM lp_outer_l WHERE id>100) l FULL JOIN (" + unionAll + ") r "
                            + "ON l.v<r.v ORDER BY lid,rv", false, plan,
                    """
                            lid	rv
                            null	null
                            null	5
                            null	11
                            null	12
                            null	12
                            null	25
                            null	31
                            null	60
                            """);
            assertRows("SELECT l.id lid,r.v rv FROM lp_outer_l l FULL JOIN "
                            + "(SELECT v FROM lp_outer_r WHERE id>100 UNION ALL SELECT v FROM lp_outer_u WHERE id>100) r ON l.v<r.v ORDER BY lid,rv",
                    false, plan,
                    """
                            lid	rv
                            1	null
                            2	null
                            3	null
                            4	null
                            5	null
                            """);
            assertRows("SELECT l.id lid,r.v rv FROM lp_outer_l l FULL JOIN (SELECT v FROM lp_outer_r UNION SELECT v FROM lp_outer_u) r "
                            + "ON l.v<r.v ORDER BY lid,rv", false, plan,
                    """
                            lid	rv
                            null	null
                            null	5
                            1	11
                            1	12
                            1	25
                            1	31
                            1	60
                            2	25
                            2	31
                            2	60
                            3	31
                            3	60
                            4	null
                            5	60
                            """);
            assertRows("SELECT l.id lid,r.s rs FROM lp_outer_l l FULL JOIN (SELECT s FROM lp_outer_r UNION SELECT s FROM lp_outer_u) r "
                            + "ON l.s=r.s OR r.s='g' ORDER BY lid,rs", false, plan,
                    """
                            lid	rs
                            null	f
                            null	h
                            1	a
                            1	g
                            2	g
                            3	c
                            3	g
                            4\t
                            4	g
                            5	g
                            """);
            assertRows("SELECT l.id lid,r.v rv FROM lp_outer_l l FULL JOIN "
                            + "(SELECT v FROM (" + unionAll + ") EXCEPT SELECT v FROM lp_outer_r WHERE id=11) r ON l.v<r.v ORDER BY lid,rv",
                    false, plan,
                    """
                            lid	rv
                            null	null
                            null	5
                            1	11
                            1	25
                            1	31
                            1	60
                            2	25
                            2	31
                            2	60
                            3	31
                            3	60
                            4	null
                            5	60
                            """);
            assertRows("SELECT l.id lid,r.v rv FROM lp_outer_l l FULL JOIN "
                            + "(SELECT v FROM (" + unionAll + ") INTERSECT SELECT v FROM lp_outer_r) r ON l.v<r.v ORDER BY lid,rv",
                    false, plan,
                    """
                            lid	rv
                            null	null
                            1	11
                            1	12
                            1	31
                            1	60
                            2	31
                            2	60
                            3	31
                            3	60
                            4	null
                            5	60
                            """);
            assertRows("SELECT count() FROM lp_outer_l l FULL JOIN "
                    + "(SELECT s FROM (" + unionAll + ") EXCEPT SELECT s FROM lp_outer_r WHERE id=14) r ON true", false, plan, "count\n25\n");
            assertRows("SELECT count() FROM lp_outer_l l FULL JOIN "
                    + "(SELECT s FROM (" + unionAll + ") INTERSECT SELECT s FROM lp_outer_u) r ON true", false, plan, "count\n15\n");
            assertRows("SELECT l.id lid,r.k rk FROM (SELECT * FROM lp_outer_l WHERE id=1) l FULL JOIN "
                            + "(SELECT a.v+b.v k FROM lp_outer_u a CROSS JOIN lp_outer_u b) r ON l.v+10<r.k ORDER BY lid,rk", false, plan,
                    """
                            lid	rk
                            null	10
                            null	17
                            null	17
                            1	24
                            1	30
                            1	30
                            1	37
                            1	37
                            1	50
                            """);
        });
    }

    @Test
    public void testNestedLoopFullJoinRewindsAfterUnmatchedMasterRow() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE lp_nl_m(k LONG)");
            execute("INSERT INTO lp_nl_m VALUES (1),(7),(5),(2)");
            execute("CREATE TABLE lp_nl_s(k LONG)");
            execute("INSERT INTO lp_nl_s VALUES (2),(3)");
            assertQuery("SELECT x,mk,sk FROM long_sequence(2) CROSS JOIN "
                    + "(SELECT m.k mk,s.k sk FROM lp_nl_m m FULL JOIN lp_nl_s s ON m.k<s.k LIMIT 3)")
                    .noLeakCheck()
                    .noRandomAccess()
                    .returns("""
                            x	mk	sk
                            1	1	2
                            1	1	3
                            1	7	null
                            2	1	2
                            2	1	3
                            2	7	null
                            """);
        });
    }

    @Test
    public void testNestedLoopOuterJoinReopensAfterEarlyClose() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE lp_nl_m(k LONG)");
            execute("INSERT INTO lp_nl_m VALUES (7),(5),(2)");
            execute("CREATE TABLE lp_nl_s(k LONG)");
            execute("INSERT INTO lp_nl_s VALUES (2),(3)");
            assertRowsAfterEarlyClose("SELECT m.k mk,s.k sk FROM lp_nl_m m LEFT JOIN lp_nl_s s ON m.k<s.k", "Nested Loop Left Join",
                    """
                            mk	sk
                            7	null
                            5	null
                            2	3
                            """);
            assertRowsAfterEarlyClose("SELECT s.k sk,m.k mk FROM lp_nl_s s RIGHT JOIN lp_nl_m m ON s.k>m.k",
                    isBatchEngine() ? "Nested Loop Left Join" : "Nested Loop Right Join",
                    """
                            sk	mk
                            null	7
                            null	5
                            3	2
                            """);
            assertRowsAfterEarlyClose("SELECT m.k mk,s.k sk FROM lp_nl_m m FULL JOIN lp_nl_s s ON m.k<s.k", "Nested Loop Full Join",
                    """
                            mk	sk
                            7	null
                            5	null
                            2	3
                            null	2
                            """);
        });
    }

    @Test
    public void testNestedLoopOuterPredicatesAndConstantConditions() throws Exception {
        assertMemoryLeak(() -> {
            createRows();
            {
                final String join = " RIGHT JOIN ";
                // BATCH rewrites keyless RIGHT JOIN into Nested Loop Left Join by probing the preserved right side.
                final String plan = isBatchEngine() ? "Nested Loop Left Join" : "Nested Loop Right Join";
                final String prefix = "SELECT l.id lid,r.id rid FROM lp_outer_l l" + join + "lp_outer_r r ON ";
                assertRows(prefix + "l.v<r.v ORDER BY lid,rid", false, plan,
                        """
                                lid	rid
                                null	13
                                1	10
                                1	11
                                1	12
                                1	14
                                2	12
                                2	14
                                3	12
                                3	14
                                5	14
                                """);
                assertRows(prefix + "false ORDER BY lid,rid", false, plan,
                        """
                                lid	rid
                                null	10
                                null	11
                                null	12
                                null	13
                                null	14
                                """);
                assertRows(prefix + "true ORDER BY lid,rid", false, plan,
                        """
                                lid	rid
                                1	10
                                1	11
                                1	12
                                1	13
                                1	14
                                2	10
                                2	11
                                2	12
                                2	13
                                2	14
                                3	10
                                3	11
                                3	12
                                3	13
                                3	14
                                4	10
                                4	11
                                4	12
                                4	13
                                4	14
                                5	10
                                5	11
                                5	12
                                5	13
                                5	14
                                """);
                assertRows(prefix + "l.v<r.v WHERE l.id=null OR r.id=null ORDER BY lid,rid", false, plan,
                        """
                                lid	rid
                                null	13
                                """);
                assertRows("SELECT l.id lid,r.id rid FROM (SELECT * FROM lp_outer_l WHERE false) l" + join
                                + "lp_outer_r r ON l.v<r.v ORDER BY lid,rid", false, plan,
                        """
                                lid	rid
                                null	10
                                null	11
                                null	12
                                null	13
                                null	14
                                """);
                assertRows("SELECT l.id lid,r.id rid FROM lp_outer_l l" + join
                                + "(SELECT * FROM lp_outer_r WHERE false) r ON l.v<r.v ORDER BY lid,rid", false, plan,
                        "lid\trid\n");
            }
            {
                final String join = " FULL JOIN ";
                final String plan = "Nested Loop Full Join";
                final String prefix = "SELECT l.id lid,r.id rid FROM lp_outer_l l" + join + "lp_outer_r r ON ";
                assertRows(prefix + "l.v<r.v ORDER BY lid,rid", false, plan,
                        """
                                lid	rid
                                null	13
                                1	10
                                1	11
                                1	12
                                1	14
                                2	12
                                2	14
                                3	12
                                3	14
                                4	null
                                5	14
                                """);
                assertRows(prefix + "false ORDER BY lid,rid", false, plan,
                        """
                                lid	rid
                                null	10
                                null	11
                                null	12
                                null	13
                                null	14
                                1	null
                                2	null
                                3	null
                                4	null
                                5	null
                                """);
                assertRows(prefix + "true ORDER BY lid,rid", false, plan,
                        """
                                lid	rid
                                1	10
                                1	11
                                1	12
                                1	13
                                1	14
                                2	10
                                2	11
                                2	12
                                2	13
                                2	14
                                3	10
                                3	11
                                3	12
                                3	13
                                3	14
                                4	10
                                4	11
                                4	12
                                4	13
                                4	14
                                5	10
                                5	11
                                5	12
                                5	13
                                5	14
                                """);
                assertRows(prefix + "l.v<r.v WHERE l.id=null OR r.id=null ORDER BY lid,rid", false, plan,
                        """
                                lid	rid
                                null	13
                                4	null
                                """);
                assertRows("SELECT l.id lid,r.id rid FROM (SELECT * FROM lp_outer_l WHERE false) l" + join
                                + "lp_outer_r r ON l.v<r.v ORDER BY lid,rid", false, plan,
                        """
                                lid	rid
                                null	10
                                null	11
                                null	12
                                null	13
                                null	14
                                """);
                assertRows("SELECT l.id lid,r.id rid FROM lp_outer_l l" + join
                                + "(SELECT * FROM lp_outer_r WHERE false) r ON l.v<r.v ORDER BY lid,rid", false, plan,
                        """
                                lid	rid
                                1	null
                                2	null
                                3	null
                                4	null
                                5	null
                                """);
            }
        });
    }

    @Test
    public void testOuterFactoryAndExplainSurviveCompilerReuse() throws Exception {
        assertMemoryLeak(() -> {
            createRows();
            final String sql = "SELECT l.id lid,r.id rid FROM lp_outer_l l FULL JOIN lp_outer_r r "
                    + "ON l.k=r.k AND r.v IN (11,31) ORDER BY lid,rid";
            final RecordCursorFactory retained;
            final String expected = """
                    lid	rid
                    null	11
                    null	13
                    null	14
                    1	10
                    2	null
                    3	12
                    4	null
                    5	null
                    """;
            final String expectedPlan;
            try (SqlCompilerImpl compiler = new SqlCompilerImpl(engine)) {
                try (RecordCursorFactory factory = compiler.compile(sql, sqlExecutionContext).getRecordCursorFactory()) {
                    assertFactory(factory).withContext(sqlExecutionContext).inferTimestamp().inferRandomAccess().sizeMayVary().returns(expected);
                }
                retained = compiler.compile(sql, sqlExecutionContext).getRecordCursorFactory();
                try {
                    expectedPlan = planText(retained);
                    try (RecordCursorFactory ignored = compiler.compile("SELECT count() FROM lp_outer_l", sqlExecutionContext).getRecordCursorFactory()) {
                        Assert.assertNotNull(compiler.getPlanForTesting());
                    }
                } catch (Throwable th) {
                    retained.close();
                    throw th;
                }
            }
            try (RecordCursorFactory factory = retained) {
                assertFactory(factory).withContext(sqlExecutionContext).inferRandomAccess().inferTimestamp().sizeMayVary().returns(expected);
                TestUtils.assertEquals(expectedPlan, planText(factory));
            }
        });
    }

    @Test
    public void testOuterJoinDemotedKeyBesideWhereEquality() throws Exception {
        assertMemoryLeak(() -> {
            createDemotedKeyTables();
            final String query = "SELECT x, y FROM dn_a a %s JOIN dn_b b ON a.k = b.k%s WHERE a.k = b.d ORDER BY y, x";
            for (String join : new String[]{"LEFT", "RIGHT", "FULL"}) {
                for (String on : new String[]{"", " AND a.k = b.d"}) {
                    assertQuery(query.formatted(join, on))
                            .returns("""
                                    x\ty
                                    1\t10
                                    """);
                }
            }
        });
    }

    @Test
    public void testOuterJoinResidualConditionOnDuplicateKeys() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE lp_dup_l (id INT, k INT, v INT)");
            execute("CREATE TABLE lp_dup_r (id INT, k INT, v INT)");
            execute("INSERT INTO lp_dup_l VALUES (1, 1, 20), (2, 1, 10), (3, 0, 30), (4, NULL, 40), (5, NULL, 5)");
            execute("""
                    INSERT INTO lp_dup_r VALUES (10, 1, 5), (11, 1, 25), (12, 0, 35), (13, 0, 1),
                        (14, NULL, 50), (15, NULL, 2), (16, 2, 60), (17, 1, 30)
                    """);
            final String fullNoMatch = """
                    lid	rid
                    null	10
                    null	11
                    null	12
                    null	13
                    null	14
                    null	15
                    null	16
                    null	17
                    1	null
                    2	null
                    3	null
                    4	null
                    5	null
                    """;
            final String fullLeftResidual = """
                    lid	rid
                    null	16
                    1	10
                    1	11
                    1	17
                    2	null
                    3	12
                    3	13
                    4	14
                    4	15
                    5	null
                    """;
            final String crossResidual = """
                    lid	rid
                    null	10
                    null	13
                    null	15
                    null	16
                    1	11
                    1	17
                    2	11
                    2	17
                    3	12
                    4	14
                    5	14
                    """;
            final String rightNoMatch = """
                    lid	rid
                    null	10
                    null	11
                    null	12
                    null	13
                    null	14
                    null	15
                    null	16
                    null	17
                    """;
            final String rightLeftResidual = """
                    lid	rid
                    null	16
                    1	10
                    1	11
                    1	17
                    3	12
                    3	13
                    4	14
                    4	15
                    """;
            for (boolean isFullFat : new boolean[]{false, true}) {
                final String light = isFullFat ? "" : " Light";
                // The left side is the smaller one, so the light FULL join hashes it and streams the right side.
                assertResidualOuterJoin("lp_dup_l l FULL JOIN lp_dup_r r ON l.k = r.k", isFullFat,
                        isBatchEngine() ? "Hash Full Join" : "Hash Full Outer Join" + light,
                        fullNoMatch, fullLeftResidual, crossResidual);
                assertResidualOuterJoin("lp_dup_r r FULL JOIN lp_dup_l l ON l.k = r.k", isFullFat,
                        isBatchEngine() ? "Hash Full Join" : "Hash Full Outer Join" + light,
                        fullNoMatch, fullLeftResidual, crossResidual);
                assertResidualOuterJoin("lp_dup_l l RIGHT JOIN lp_dup_r r ON l.k = r.k", isFullFat,
                        isBatchEngine() ? "Hash Right Join" : "Hash Right Outer Join" + light,
                        rightNoMatch, rightLeftResidual, crossResidual);
            }
            // BATCH hashes computed equality keys (l.k + 0 = r.k) rather than falling back to a nested loop.
            assertResidualOuterJoin("lp_dup_l l FULL JOIN lp_dup_r r ON l.k + 0 = r.k", false,
                    isBatchEngine() ? "Hash Full Join" : "Nested Loop Full Join",
                    fullNoMatch, fullLeftResidual, crossResidual);
            assertResidualOuterJoin("lp_dup_l l RIGHT JOIN lp_dup_r r ON l.k + 0 = r.k", false,
                    isBatchEngine() ? "Hash Right Join" : "Nested Loop Right Join",
                    rightNoMatch, rightLeftResidual, crossResidual);
        });
    }

    @Test
    public void testRightAndFullJoinDemotedKeyBesideNullConjunct() throws Exception {
        assertMemoryLeak(() -> {
            createDemotedKeyTables();
            final String select = "SELECT x, y FROM dn_a a %s JOIN dn_b b ON ";
            assertQuery(select.formatted("RIGHT") + "a.k = b.k AND a.k = b.d AND NULL ORDER BY y, x")
                    .returns("""
                            x\ty
                            null\t10
                            null\t20
                            """);
            assertQuery(select.formatted("FULL") + "a.k = b.k AND a.k = b.d AND NULL ORDER BY y, x")
                    .returns("""
                            x\ty
                            1\tnull
                            2\tnull
                            null\t10
                            null\t20
                            """);
            final String right = select.formatted("RIGHT");
            assertQuery(right + "a.k = b.k AND a.k = b.d AND b.y").noLeakCheck()
                    .fails(right.length() + "a.k = b.k AND a.k = b.d AND ".length(), "expression type mismatch, expected: BOOLEAN, actual: INT");
            assertQuery(right + "a.k = b.k AND b.y").noLeakCheck()
                    .fails(right.length() + "a.k = b.k AND ".length(), "boolean expression expected");
            assertQuery(right + "a.k = b.k AND NULL").noLeakCheck()
                    .fails(right.length() + "a.k = b.k AND ".length(), "boolean expression expected");
        });
    }

    @Test
    public void testRightAndFullJoinDemotedKeyUnderAnyNames() throws Exception {
        assertMemoryLeak(() -> {
            createDemotedKeyTables();
            final String[][] joins = {
                    {"(SELECT k \"k.k\", x FROM dn_a) a", "dn_b b", "\"k.k\" = b.k AND \"k.k\" = b.d"},
                    {"(SELECT k \"k.k\", x FROM dn_a) a", "dn_b b", "a.\"k.k\" = b.k AND a.\"k.k\" = b.d"},
                    {"(SELECT k \"k\"\"k\", x FROM dn_a) a", "dn_b b", "\"k\"\"k\" = b.k AND \"k\"\"k\" = b.d"},
                    {"dn_a a", "(SELECT k \"k.k\", d, y FROM dn_b) b", "a.k = \"k.k\" AND a.k = d"},
                    {"dn_a \"\"\"a\"\"\"", "dn_b b", "\"\"\"a\"\"\".k = b.k AND \"\"\"a\"\"\".k = b.d"},
                    {"dn_a a", "dn_b \"\"\"b\"\"\"", "a.k = \"\"\"b\"\"\".k AND a.k = \"\"\"b\"\"\".d"},
                    {"dn_a \"a.b\"", "dn_b \"c.d\"", "\"a.b\".k = \"c.d\".k AND \"a.b\".k = \"c.d\".d"},
                    {"dn_a \"a\"\"b\"", "dn_b \"c\"\"d\"", "\"a\"\"b\".k = \"c\"\"d\".k AND \"a\"\"b\".k = \"c\"\"d\".d"},
                    {"dn_a \"Select\"", "dn_b \"From\"", "\"Select\".k = \"From\".k AND \"Select\".k = \"From\".d"},
            };
            for (String[] join : joins) {
                assertQuery("SELECT x, y FROM " + join[0] + " RIGHT JOIN " + join[1] + " ON " + join[2] + " ORDER BY y, x")
                        .returns("""
                                x\ty
                                1\t10
                                null\t20
                                """);
                assertQuery("SELECT x, y FROM " + join[0] + " FULL JOIN " + join[1] + " ON " + join[2] + " ORDER BY y, x")
                        .returns("""
                                x\ty
                                2\tnull
                                1\t10
                                null\t20
                                """);
            }
        });
    }

    @Test
    public void testRightAndFullJoinKeyBothSlaveColumnsOfOneMasterColumn() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE dk_a (id INT, k DOUBLE)");
            execute("CREATE TABLE dk_b (id INT, x DOUBLE, y DOUBLE)");
            execute("INSERT INTO dk_a VALUES (1, 0.0), (2, 1.0), (3, 2.0), (4, NULL)");
            execute("INSERT INTO dk_b VALUES (10, 0.0, 0.0), (11, 1.0, 2.0), (12, 2.0, 2.0), (13, NULL, NULL), (14, 1.0, NULL)");
            final String query = "SELECT a.id aid, b.id bid FROM dk_a a %s JOIN dk_b b ON a.k = b.x AND a.k = b.y ORDER BY aid, bid";
            assertQuery(query.formatted("RIGHT"))
                    .withPlanContaining("Hash Right Outer Join Light", "condition: b.x=a.k and b.y=a.k")
                    .withBatchPlanContaining("Hash Right Join", "condition: a.k = b.x AND a.k = b.y")
                    .returns("""
                            aid\tbid
                            null\t11
                            null\t14
                            1\t10
                            3\t12
                            4\t13
                            """);
            assertQuery(query.formatted("FULL"))
                    .withPlanContaining("Hash Full Outer Join Light", "condition: b.x=a.k and b.y=a.k")
                    .withBatchPlanContaining("Hash Full Join", "condition: a.k = b.x AND a.k = b.y")
                    .returns("""
                            aid\tbid
                            null\t11
                            null\t14
                            1\t10
                            2\tnull
                            3\t12
                            4\t13
                            """);
        });
    }

    @Test
    public void testTimestampDesignationClearedForBothOuterSides() throws Exception {
        assertMemoryLeak(() -> {
            createRows();
            {
                final String join = " RIGHT JOIN ";
                assertRowsWithoutTimestamp("SELECT l.ts lts,r.ts rts FROM lp_outer_l l" + join + "lp_outer_r r ON l.k=r.k",
                        """
                                lts	rts
                                2020-01-01T00:00:00.000000Z	2020-01-02T00:00:00.000000Z
                                2020-01-01T00:00:00.000000Z	2020-01-01T00:00:00.000000Z
                                2020-01-03T00:00:00.000000Z	2020-01-03T00:00:00.000000Z
                                2020-01-04T00:00:00.000000Z	2020-01-04T00:00:00.000000Z
                                	2020-01-05T00:00:00.000000Z
                                """);
                assertRowsWithoutTimestamp("SELECT l.ts lts,r.ts rts FROM lp_outer_l l" + join + "lp_outer_r r ON l.v<r.v",
                        """
                                lts	rts
                                2020-01-01T00:00:00.000000Z	2020-01-01T00:00:00.000000Z
                                2020-01-01T00:00:00.000000Z	2020-01-02T00:00:00.000000Z
                                2020-01-01T00:00:00.000000Z	2020-01-03T00:00:00.000000Z
                                2020-01-02T00:00:00.000000Z	2020-01-03T00:00:00.000000Z
                                2020-01-03T00:00:00.000000Z	2020-01-03T00:00:00.000000Z
                                	2020-01-04T00:00:00.000000Z
                                2020-01-01T00:00:00.000000Z	2020-01-05T00:00:00.000000Z
                                2020-01-02T00:00:00.000000Z	2020-01-05T00:00:00.000000Z
                                2020-01-03T00:00:00.000000Z	2020-01-05T00:00:00.000000Z
                                2020-01-05T00:00:00.000000Z	2020-01-05T00:00:00.000000Z
                                """);
            }
            {
                final String join = " FULL JOIN ";
                assertRowsWithoutTimestamp("SELECT l.ts lts,r.ts rts FROM lp_outer_l l" + join + "lp_outer_r r ON l.k=r.k",
                        """
                                lts	rts
                                2020-01-01T00:00:00.000000Z	2020-01-02T00:00:00.000000Z
                                2020-01-01T00:00:00.000000Z	2020-01-01T00:00:00.000000Z
                                2020-01-02T00:00:00.000000Z\t
                                2020-01-03T00:00:00.000000Z	2020-01-03T00:00:00.000000Z
                                2020-01-04T00:00:00.000000Z	2020-01-04T00:00:00.000000Z
                                2020-01-05T00:00:00.000000Z\t
                                	2020-01-05T00:00:00.000000Z
                                """);
                assertRowsWithoutTimestamp("SELECT l.ts lts,r.ts rts FROM lp_outer_l l" + join + "lp_outer_r r ON l.v<r.v",
                        """
                                lts	rts
                                2020-01-01T00:00:00.000000Z	2020-01-01T00:00:00.000000Z
                                2020-01-01T00:00:00.000000Z	2020-01-02T00:00:00.000000Z
                                2020-01-01T00:00:00.000000Z	2020-01-03T00:00:00.000000Z
                                2020-01-01T00:00:00.000000Z	2020-01-05T00:00:00.000000Z
                                2020-01-02T00:00:00.000000Z	2020-01-03T00:00:00.000000Z
                                2020-01-02T00:00:00.000000Z	2020-01-05T00:00:00.000000Z
                                2020-01-03T00:00:00.000000Z	2020-01-03T00:00:00.000000Z
                                2020-01-03T00:00:00.000000Z	2020-01-05T00:00:00.000000Z
                                2020-01-04T00:00:00.000000Z\t
                                2020-01-05T00:00:00.000000Z	2020-01-05T00:00:00.000000Z
                                	2020-01-04T00:00:00.000000Z
                                """);
            }
        });
    }

    private static String keyLiteral(String type, int value) {
        return switch (type) {
            case "INT" -> Integer.toString(value);
            case "TIMESTAMP" -> value + "::TIMESTAMP";
            case "TIMESTAMP_NS" -> value * 1_000 + "::TIMESTAMP_NS";
            default -> "'" + value + "'";
        };
    }

    private void assertImpliedKeyFullJoin(String a, String on, String expected) throws Exception {
        for (boolean isFullFat : new boolean[]{false, true}) {
            assertRows("SELECT a.id aid, b.id bid, c.id cid FROM %s a FULL JOIN fh_b b ON %s JOIN fh_c c ON a.w = c.k AND b.k = c.k ORDER BY 1, 2, 3"
                    .formatted(a, on), isFullFat, "condition: b.k=a.w", "condition: a.w = b.k", expected);
            assertRows("SELECT a.id aid, b.id bid, c.id cid FROM fh_b b FULL JOIN %s a ON %s JOIN fh_c c ON a.w = c.k AND b.k = c.k ORDER BY 1, 2, 3"
                    .formatted(a, on), isFullFat, "condition: a.w=b.k", "condition: b.k = a.w", expected);
        }
        assertRows("""
                SELECT ab.aid, ab.bid, c.id cid
                FROM (SELECT a.id aid, a.w aw, b.id bid, b.k bk FROM %s a FULL JOIN fh_b b ON %s LIMIT 1_000_000) ab
                JOIN fh_c c ON c.k = ab.aw AND c.k = ab.bk
                ORDER BY 1, 2, 3
                """.formatted(a, on), false, null, expected);
    }

    private void assertGatedRows(String sql, boolean isFullFat, String gate, String withoutGateRow, String withGateRow) throws Exception {
        try (SqlCompilerImpl compiler = new SqlCompilerImpl(engine)) {
            compiler.setFullFatJoins(isFullFat);
            try (RecordCursorFactory factory = compiler.compile(sql, sqlExecutionContext).getRecordCursorFactory()) {
                TestUtils.assertContains(planText(factory), isBatchEngine() ? "condition: a.w = b.k" : gate);
                assertFactory(factory).withContext(sqlExecutionContext).inferRandomAccess().inferTimestamp().sizeMayVary().returns(withoutGateRow);
                execute("INSERT INTO ik_c3 VALUES (20, NULL)");
                assertFactory(factory).withContext(sqlExecutionContext).inferRandomAccess().inferTimestamp().sizeMayVary().returns(withGateRow);
                execute("TRUNCATE TABLE ik_c3");
                execute("INSERT INTO ik_c3 SELECT * FROM ik_c WHERE id <> 20");
            }
        }
    }

    private void assertImpliedKeyNullExtension() throws Exception {
        final String query = "SELECT a.id, b.id, c.id FROM %s a %s JOIN %s b ON b.x > %d JOIN ik_c c ON a.w = c.k AND b.k = c.k ORDER BY 1, 2, 3";
        for (boolean isFullFat : new boolean[]{false, true}) {
            final String light = isFullFat ? "" : " Light";
            assertRows(query.formatted("ik_a", "LEFT", "ik_b", 1), isFullFat, "Hash Left Outer Join" + light + "\n", "Hash Left Join workers:", """
                    id\tid1\tid2
                    1\t13\t20
                    2\t10\t21
                    4\t13\t20
                    """);
            assertRows(query.formatted("ik_a", "LEFT", "ik_b2", 1), isFullFat, null, """
                    id\tid1\tid2
                    2\t10\t21
                    """);
            assertRows(query.formatted("ik_a", "LEFT", "ik_b", 100), isFullFat, null, """
                    id\tid1\tid2
                    1\tnull\t20
                    4\tnull\t20
                    """);
            assertRows(query.formatted("ik_a", "RIGHT", "ik_b", 1), isFullFat, "Hash Right Outer Join" + light + "\n", "Hash Right Join workers:", """
                    id\tid1\tid2
                    null\t11\t20
                    1\t13\t20
                    2\t10\t21
                    4\t13\t20
                    """);
            assertRows(query.formatted("ik_a2", "RIGHT", "ik_b", 1), isFullFat, null, """
                    id\tid1\tid2
                    null\t11\t20
                    2\t10\t21
                    """);
            assertRows(query.formatted("ik_a", "FULL", "ik_b", 1), isFullFat, "Hash Full Outer Join" + light + "\n", "Hash Full Join workers:", """
                    id\tid1\tid2
                    null\t11\t20
                    1\t13\t20
                    2\t10\t21
                    4\t13\t20
                    """);
            assertRows(query.formatted("ik_a", "FULL", "ik_b2", 1), isFullFat, null, """
                    id\tid1\tid2
                    null\t11\t20
                    2\t10\t21
                    """);
        }
    }

    private void assertResidualOuterJoin(
            String join,
            boolean isFullFat,
            String expectedPlan,
            String expectedNoMatch,
            String expectedLeftResidual,
            String expectedCrossResidual
    ) throws Exception {
        final String prefix = "SELECT l.id lid, r.id rid FROM " + join + " AND ";
        assertRows(prefix + "r.v > 1000 ORDER BY lid, rid", isFullFat, expectedPlan, expectedNoMatch);
        assertRows(prefix + "l.v > 15 ORDER BY lid, rid", isFullFat, expectedPlan, expectedLeftResidual);
        assertRows(prefix + "l.v < r.v ORDER BY lid, rid", isFullFat, expectedPlan, expectedCrossResidual);
    }

    private void assertInnerOnBeforeRightOrFullJoin(String predicate) throws Exception {
        assertMemoryLeak(() -> {
            createInnerOnRows();
            bindVariableService.setBoolean("has_match", false);
            try (SqlCompilerImpl compiler = new SqlCompilerImpl(engine)) {
                for (boolean isFullFat : new boolean[]{false, true}) {
                    compiler.setFullFatJoins(isFullFat);
                    for (int joinMode = 0; joinMode < 2; joinMode++) {
                        final String join = joinMode == 0 ? "RIGHT" : "FULL";
                        final String query = "SELECT a.id aid, b.id bid FROM a JOIN c ON " + predicate
                                + " " + join + " JOIN b ON a.k = b.k";
                        assertQuery(query + " ORDER BY aid, bid").withCompiler(compiler).noLeakCheck().returns("""
                                aid\tbid
                                null\t20
                                null\t21
                                """);
                        assertQuery(query + " WHERE " + predicate + " ORDER BY aid, bid")
                                .withCompiler(compiler).noLeakCheck().returns("aid\tbid\n");
                        assertQuery(query + " WHERE b.k IS NULL ORDER BY aid, bid")
                                .withCompiler(compiler).noLeakCheck().returns("""
                                        aid\tbid
                                        null\t21
                                        """);
                    }
                }
            }
        });
    }

    private void assertRows(String sql, boolean isFullFat, String expectedPlan, String expected) throws Exception {
        assertRows(sql, isFullFat, expectedPlan, expectedPlan, expected);
    }

    private void assertRows(String sql, boolean isFullFat, String expectedPlan, String expectedBatchPlan, String expected) throws Exception {
        try (SqlCompilerImpl compiler = new SqlCompilerImpl(engine)) {
            compiler.setFullFatJoins(isFullFat);
            try (RecordCursorFactory factory = compiler.compile(sql, sqlExecutionContext).getRecordCursorFactory()) {
                assertFactory(factory).withContext(sqlExecutionContext).inferRandomAccess().inferTimestamp().sizeMayVary().returns(expected);
                final String planToCheck = isBatchEngine() ? expectedBatchPlan : expectedPlan;
                if (planToCheck != null) {
                    TestUtils.assertContains(planText(factory), planToCheck);
                }
            }
        }
    }

    private void assertRowsAfterEarlyClose(String sql, String expectedPlan, String expected) throws Exception {
        try (RecordCursorFactory factory = select(sql)) {
            TestUtils.assertContains(planText(factory), expectedPlan);
            try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                Assert.assertTrue(cursor.hasNext());
            }
            assertFactory(factory).withContext(sqlExecutionContext).inferRandomAccess().inferTimestamp().sizeMayVary().returns(expected);
        }
    }

    private void assertRowsWithoutTimestamp(String sql, String expected) throws Exception {
        try (RecordCursorFactory factory = select(sql)) {
            Assert.assertEquals(-1, factory.getMetadata().getTimestampIndex());
        }
        if (isBatchEngine()) {
            // Unordered outer joins may emit duplicate-key matches in a different order under the batch engine.
            assertQuery(sql).noLeakCheck().noRandomAccess().sizeMayVary().returns(expected);
        } else {
            assertRows(sql, false, null, expected);
        }
    }

    private void assertOnResidualEvaluations(String sql, boolean isFullFat, String expected, int evaluations, int rereadEvaluations) throws Exception {
        TestLatchedCounterFunctionFactory.reset(new TestLatchedCounterFunctionFactory.Callback() {
            @Override
            public boolean onGet(Record rec, int count) {
                return false;
            }
        });
        try (SqlCompilerImpl compiler = new SqlCompilerImpl(engine)) {
            compiler.setFullFatJoins(isFullFat);
            try (RecordCursorFactory factory = compiler.compile(sql, sqlExecutionContext).getRecordCursorFactory()) {
                TestUtils.assertContains(planText(factory), isBatchEngine() ? "condition: a.w = b.k" : "condition: b.k=a.w");
                for (int execution = 0; execution < 2; execution++) {
                    final int executed = execution * (evaluations + rereadEvaluations);
                    try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                        TestUtils.assertCursor(expected, cursor, factory.getMetadata(), true, sink);
                        if (!isBatchEngine()) {
                            // Batch optimization gap: batch evaluates single-side ON residuals per matched pair
                            // rather than hoisting them to once per master or slave row.
                            Assert.assertEquals(executed + evaluations, TestLatchedCounterFunctionFactory.getCount());
                        }
                        cursor.toTop();
                        TestUtils.assertCursor(expected, cursor, factory.getMetadata(), true, sink);
                    }
                    if (!isBatchEngine()) {
                        // Batch optimization gap: batch evaluates ON residuals per matched pair rather than hoisting across toTop() rereads.
                        Assert.assertEquals(executed + evaluations + rereadEvaluations, TestLatchedCounterFunctionFactory.getCount());
                    }
                }
            }
        }
    }

    private void createDemotedKeyTables() throws Exception {
        execute("CREATE TABLE dn_a (x INT, k LONG)");
        execute("INSERT INTO dn_a VALUES (1, 5), (2, 6)");
        execute("CREATE TABLE dn_b (k LONG, d DOUBLE, y INT)");
        execute("INSERT INTO dn_b VALUES (5, 5.0, 10), (6, 7.0, 20)");
    }

    private void createImpliedCrossKeyRows() throws Exception {
        execute("CREATE TABLE ia (id INT, l LONG)");
        execute("CREATE TABLE im (id INT, k INT)");
        execute("CREATE TABLE ib (id INT, i INT, k INT)");
        execute("CREATE TABLE ic (id INT, x INT)");
        execute("INSERT INTO ia VALUES (1, 1), (2, 2), (3, NULL)");
        execute("INSERT INTO im VALUES (10, 5), (11, 6), (12, NULL)");
        execute("INSERT INTO ib VALUES (20, 1, 5), (21, 2, 6), (22, 3, 5), (23, 1, NULL), (24, NULL, NULL)");
        execute("INSERT INTO ic VALUES (30, 5), (31, 6), (32, NULL)");
    }

    private void assertGateRowsAtOpen(String query, boolean isFullFat, boolean isWal, String gate, String write, String expected) throws Exception {
        try (SqlCompilerImpl compiler = new SqlCompilerImpl(engine)) {
            compiler.setFullFatJoins(isFullFat);
            try (RecordCursorFactory factory = compiler.compile(query, sqlExecutionContext).getRecordCursorFactory()) {
                TestUtils.assertContains(planText(factory), isBatchEngine() ? "condition: a.w = b.k" : gate);
                try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                    execute(write);
                    if (isWal) {
                        drainWalQueue();
                    }
                    TestUtils.assertCursor(expected, cursor, factory.getMetadata(), true, sink);
                }
            }
        }
    }

    private void createImpliedKeyRows() throws Exception {
        createImpliedKeyRows("INT", "INT", "INT");
    }

    private void createImpliedKeyRows(String masterType, String stepType, String slaveType) throws Exception {
        execute("CREATE TABLE ik_a (id INT, x INT, w %s)".formatted(masterType));
        execute("CREATE TABLE ik_a2 (id INT, x INT, w %s)".formatted(masterType));
        execute("CREATE TABLE ik_b (id INT, x INT, k %s, u INT)".formatted(stepType));
        execute("CREATE TABLE ik_b2 (id INT, x INT, k %s, u INT)".formatted(stepType));
        execute("CREATE TABLE ik_c (id INT, k %s)".formatted(slaveType));
        final String five = keyLiteral(masterType, 5);
        final String seven = keyLiteral(masterType, 7);
        execute("INSERT INTO ik_a VALUES (1, 1, NULL), (2, 1, %s), (3, 1, %s), (4, NULL, NULL)".formatted(five, seven));
        execute("INSERT INTO ik_a2 VALUES (2, 1, %s), (3, 1, %s)".formatted(five, seven));
        final String stepFive = keyLiteral(stepType, 5);
        final String stepNine = keyLiteral(stepType, 9);
        execute("INSERT INTO ik_b VALUES (10, 2, %s, 3), (11, 0, NULL, 3), (12, 3, %s, NULL), (13, 3, NULL, 1)".formatted(stepFive, stepNine));
        execute("INSERT INTO ik_b2 VALUES (10, 2, %s, 3), (11, 0, NULL, 3), (12, 3, %s, NULL)".formatted(stepFive, stepNine));
        execute("INSERT INTO ik_c VALUES (20, NULL), (21, %s), (22, %s)".formatted(keyLiteral(slaveType, 5), keyLiteral(slaveType, 9)));
    }

    private void createInnerOnRows() throws Exception {
        execute("CREATE TABLE a (id INT, k INT)");
        execute("CREATE TABLE b (id INT, k INT, l LONG)");
        execute("CREATE TABLE c (id INT)");
        execute("INSERT INTO a VALUES (10, 1), (11, NULL)");
        execute("INSERT INTO b VALUES (20, 1, 1), (21, NULL, NULL)");
        execute("INSERT INTO c VALUES (30)");
    }

    private void createRows() throws Exception {
        execute("CREATE TABLE lp_outer_l(id INT,k INT,v INT,s SYMBOL,ts TIMESTAMP) TIMESTAMP(ts)");
        execute("CREATE TABLE lp_outer_r(id INT,k INT,v INT,s SYMBOL,ts TIMESTAMP) TIMESTAMP(ts)");
        execute("INSERT INTO lp_outer_l VALUES (1,1,10,'a','2020-01-01'),(2,2,20,'b','2020-01-02'),"
                + "(3,3,30,'c','2020-01-03'),(4,null,null,null,'2020-01-04'),(5,5,50,'e','2020-01-05')");
        execute("INSERT INTO lp_outer_r VALUES (10,1,11,'a','2020-01-01'),(11,1,12,'a','2020-01-02'),"
                + "(12,3,31,'c','2020-01-03'),(13,null,null,null,'2020-01-04'),(14,6,60,'f','2020-01-05')");
    }

    @Test
    public void testWhereFailingOverNullExtendedRowKeepsJoinOuter() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE a (k INT, c CHAR, n INT, lat DOUBLE)");
            execute("CREATE TABLE b (k INT)");
            execute("CREATE TABLE b2 (k INT)");
            execute("INSERT INTO a VALUES (1, '5', 3, 0.5)");
            execute("INSERT INTO b VALUES (1)");
            execute("INSERT INTO b2 VALUES (1), (2)");
            // On a row the join NULL-extends, the cast of the NULL CHAR to DOUBLE fails, as lpad() does past its length
            // limit and geo_distance_meters() for a latitude past 90, so no WHERE is false there: the join stays outer,
            // and fails once it NULL-extends a row
            for (String join : new String[]{"RIGHT", "FULL"}) {
                final String outerJoin = "Hash " + (join.equals("RIGHT") ? "Right" : "Full") + " Outer Join Light";
                final String batchOuterJoin = "Hash " + (join.equals("RIGHT") ? "Right" : "Full") + " Join";
                assertQuery("SELECT a.k, a.c, b.k FROM a " + join + " JOIN b ON a.k = b.k WHERE a.c::double < 10")
                        .noLeakCheck()
                        .noRandomAccess()
                        .withPlanContaining(outerJoin)
                        .withBatchPlanContaining(batchOuterJoin)
                        .returns("""
                                k\tc\tk1
                                1\t5\t1
                                """);
                assertQuery("SELECT a.k, a.n, b.k FROM a " + join + " JOIN b ON a.k = b.k WHERE lpad('a', coalesce(a.n, 2_000_000_000)) = '  a'")
                        .noLeakCheck()
                        .noRandomAccess()
                        .withPlanContaining(outerJoin)
                        .withBatchPlanContaining(batchOuterJoin)
                        .returns("""
                                k\tn\tk1
                                1\t3\t1
                                """);
                assertQuery("SELECT a.k, a.lat, b.k FROM a " + join + " JOIN b ON a.k = b.k WHERE geo_distance_meters(0.0, 0.0, coalesce(a.lat, 100.0), 0.0) > 10")
                        .noLeakCheck()
                        .noRandomAccess()
                        .withPlanContaining(outerJoin)
                        .withBatchPlanContaining(batchOuterJoin)
                        .returns("""
                                k\tlat\tk1
                                1\t0.5\t1
                                """);
                assertExceptionNoLeakCheck(
                        "SELECT a.k, b2.k FROM a " + join + " JOIN b2 ON a.k = b2.k WHERE geo_distance_meters(0.0, 0.0, coalesce(a.lat, 100.0), 0.0) > 10",
                        -1,
                        "latitude must be between -90 and 90 [value=100.0]"
                );
                assertExceptionNoLeakCheck(
                        "SELECT a.k, b2.k FROM a " + join + " JOIN b2 ON a.k = b2.k WHERE a.c::double < 10",
                        -1,
                        "inconvertible value"
                );
                assertExceptionNoLeakCheck(
                        "SELECT a.k, b2.k FROM a " + join + " JOIN b2 ON a.k = b2.k WHERE lpad('a', coalesce(a.n, 2_000_000_000)) = '  a'",
                        -1,
                        "breached memory limit set for lpad(SI)"
                );
            }
        });
    }

    @Test
    public void testWhereFoldsConstantCallsOverNullExtendedRow() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE a (k INT, x DOUBLE, f FLOAT)");
            execute("CREATE TABLE b2 (k INT)");
            execute("INSERT INTO a VALUES (1, 5.0, 5.0)");
            execute("INSERT INTO b2 VALUES (1), (2)");
            for (String join : new String[]{"RIGHT", "FULL"}) {
                final String outerJoin = "Hash " + (join.equals("RIGHT") ? "Right" : "Full") + " Outer Join Light";
                final String batchOuterJoin = "Hash " + (join.equals("RIGHT") ? "Right" : "Full") + " Join";
                // on the row the join NULL-extends, ceil() reads the FLOAT 1.0 and the array its element 1.0, so the
                // WHERE holds there and the join stays outer
                assertQuery("SELECT a.k, a.f, b2.k FROM a " + join + " JOIN b2 ON a.k = b2.k WHERE ceil(coalesce(a.f, 0.5::float)) < 2")
                        .noLeakCheck()
                        .noRandomAccess()
                        .withPlanContaining(outerJoin)
                        .withBatchPlanContaining(batchOuterJoin)
                        .returns("""
                                k\tf\tk1
                                null\tnull\t2
                                """);
                assertQuery("SELECT a.k, a.x, b2.k FROM a " + join + " JOIN b2 ON a.k = b2.k WHERE ARRAY[coalesce(a.x, 1.0), 2.0][1] < 5")
                        .noLeakCheck()
                        .noRandomAccess()
                        .withPlanContaining(outerJoin)
                        .withBatchPlanContaining(batchOuterJoin)
                        .returns("""
                                k\tx\tk1
                                null\tnull\t2
                                """);
                // sqrt(-1) is NaN, which reads as NULL, so the WHERE is false on a row with no a: the RIGHT JOIN runs as
                // its INNER JOIN and the FULL JOIN as its LEFT JOIN
                assertQuery("SELECT a.k, a.x, b2.k FROM a " + join + " JOIN b2 ON a.k = b2.k WHERE sqrt(coalesce(a.x, -1.0)) < 10")
                        .noLeakCheck()
                        .noRandomAccess()
                        .withPlanNotContaining(join.equals("RIGHT") ? "Outer" : "Full")
                        .withBatchPlanContaining(join.equals("RIGHT") ? "Hash Join" : "Hash Left Join")
                        .withBatchPlanNotContaining("Hash Right Join", "Hash Full Join")
                        .returns("""
                                k\tx\tk1
                                1\t5.0\t1
                                """);
            }
        });
    }

    @Test
    public void testWhereReadsInfiniteOperandOfNullExtendedRow() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE a (k INT, x DOUBLE, s SHORT)");
            execute("CREATE TABLE b (k INT)");
            execute("CREATE TABLE b2 (k INT)");
            execute("CREATE TABLE o (g INT)");
            execute("INSERT INTO a VALUES (1, 5.0, 5::SHORT)");
            execute("INSERT INTO b VALUES (1)");
            execute("INSERT INTO b2 VALUES (1), (2)");
            execute("INSERT INTO o VALUES (1), (2), (3)");
            execute("CREATE TABLE b3 (k INT)");
            execute("CREATE TABLE c (k INT)");
            execute("INSERT INTO b3 VALUES (1), (2), (NULL)");
            execute("INSERT INTO c VALUES (1), (2), (NULL)");
            for (String join : new String[]{"RIGHT", "FULL"}) {
                assertQuery("SELECT a.k, a.x, b.k FROM a " + join + " JOIN b ON a.k = b.k WHERE ln(coalesce(a.x, 0)) < 0")
                        .noLeakCheck()
                        .noRandomAccess()
                        .returns("k\tx\tk1\n");
                assertQuery("SELECT a.k, a.s, b.k FROM a " + join + " JOIN b ON a.k = b.k WHERE ln(a.s) < 0")
                        .noLeakCheck()
                        .noRandomAccess()
                        .returns("k\ts\tk1\n");
                assertQuery("SELECT a.k, a.x, b2.k FROM a " + join + " JOIN b2 ON a.k = b2.k WHERE ln(coalesce(a.x, 0)) < 0")
                        .noLeakCheck()
                        .noRandomAccess()
                        .returns("""
                                k\tx\tk1
                                null\tnull\t2
                                """);
                assertQuery("SELECT a.k, a.s, b2.k FROM a " + join + " JOIN b2 ON a.k = b2.k WHERE ln(a.s) < 0")
                        .noLeakCheck()
                        .noRandomAccess()
                        .returns("""
                                k\ts\tk1
                                null\t0\t2
                                """);
                assertQuery("SELECT a.k, a.x, b2.k FROM a " + join + " JOIN b2 ON a.k = b2.k WHERE -ln(coalesce(a.x, 0)) > 0")
                        .noLeakCheck()
                        .noRandomAccess()
                        .returns("""
                                k\tx\tk1
                                null\tnull\t2
                                """);
                assertQuery("SELECT a.k, a.x, b2.k FROM a " + join + " JOIN b2 ON a.k = b2.k WHERE 0 > ln(coalesce(a.x, 0))")
                        .noLeakCheck()
                        .noRandomAccess()
                        .returns("""
                                k\tx\tk1
                                null\tnull\t2
                                """);
                // the later INNER JOIN implies the key a.k = b3.k, and its NULL key keeps the row with no a
                assertQuery("""
                        SELECT a.k, a.x, b3.k FROM a %s JOIN b3 ON a.k >= b3.k JOIN c ON a.k = c.k AND b3.k = c.k
                        WHERE ln(coalesce(a.x, 0)) < 0""".formatted(join))
                        .noLeakCheck()
                        .noRandomAccess()
                        .withPlanContaining("impliedKey: true")
                        .withBatchPlanContaining(join.equals("RIGHT") ? "Hash Right Join" : "Hash Full Join", "condition: a.k = b3.k", "filter: a.k >= b3.k")
                        .returns("""
                                k\tx\tk1
                                null\tnull\tnull
                                """);
            }
            for (int i = 0; i < 2; i++) {
                bindVariableService.clear();
                bindVariableService.setDouble(0, 0.0);
                assertQuery("SELECT a.k, a.x, b2.k FROM a RIGHT JOIN b2 ON a.k = b2.k WHERE ln(coalesce(a.x, 0)) < $1")
                        .noLeakCheck()
                        .noRandomAccess()
                        .returns("""
                                k\tx\tk1
                                null\tnull\t2
                                """);
            }
            bindVariableService.clear();
            assertQuery("""
                    SELECT o.g, l.ak, l.bk FROM o JOIN LATERAL (
                        SELECT a.k ak, b2.k bk FROM a RIGHT JOIN b2 ON a.k = b2.k AND b2.k = o.g WHERE ln(coalesce(a.x, 0)) < 0
                    ) l ORDER BY o.g, l.bk""")
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            g\tak\tbk
                            1\tnull\t2
                            2\tnull\t1
                            2\tnull\t2
                            3\tnull\t1
                            3\tnull\t2
                            """);
            assertQuery("""
                    SELECT o.g, l.ak, l.bk FROM o JOIN LATERAL (
                        SELECT a.k ak, b2.k bk FROM a RIGHT JOIN b2 ON a.k = b2.k WHERE ln(coalesce(a.x, 0)) < 0 AND b2.k = o.g
                    ) l ORDER BY o.g, l.bk""")
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            g\tak\tbk
                            2\tnull\t2
                            """);
        });
    }

    @Test
    public void testOperatorNamedColumnsAroundJoins() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE ta (\"and\" BOOLEAN, x INT)");
            execute("CREATE TABLE ua (x INT)");
            execute("CREATE TABLE td (\"AND\" DOUBLE, x INT)");
            execute("INSERT INTO ta VALUES (true, 1), (false, 2), (true, 3)");
            execute("INSERT INTO ua VALUES (1), (2), (6)");
            execute("INSERT INTO td VALUES (1.5, 1), (-1.0, 2)");
            execute("CREATE TABLE w (\"and\" BOOLEAN, \"or\" BOOLEAN, x INT)");
            execute("INSERT INTO w VALUES (true, false, 1), (false, true, 2)");
            assertQuery("SELECT w1.x FROM w w1 JOIN w w2 ON w1.x = w2.x WHERE w1.\"and\"")
                    .noLeakCheck()
                    .noRandomAccess()
                    .returns("x\n1\n");
            assertQuery("SELECT w1.x FROM w w1 LEFT JOIN w w2 ON w1.x = w2.x AND w2.\"or\" ORDER BY w1.x")
                    .noLeakCheck()
                    .returns("x\n1\n2\n");
            final String[][] cases = {
                    {"ta.\"and\"", "true\t1\t1\n", "true\t1\t1\ntrue\t3\tnull\n"},
                    {"ta.x > 0 AND ta.\"and\"", "true\t1\t1\n", "true\t1\t1\ntrue\t3\tnull\n"},
                    {"ta.\"and\" = true", "true\t1\t1\n", "true\t1\t1\ntrue\t3\tnull\n"},
                    {"NOT ta.\"and\" AND ta.x > 0", "false\t2\t2\n", "false\t2\t2\n"},
                    {"ta.\"and\" OR ta.x = 2", "true\t1\t1\nfalse\t2\t2\n", "true\t1\t1\nfalse\t2\t2\ntrue\t3\tnull\n"}
            };
            for (String[] c : cases) {
                assertQuery("SELECT * FROM ta RIGHT JOIN ua ON ta.x = ua.x WHERE " + c[0] + " ORDER BY ta.x")
                        .noLeakCheck()
                        .returns("and\tx\tx1\n" + c[1]);
                assertQuery("SELECT * FROM ta FULL JOIN ua ON ta.x = ua.x WHERE " + c[0] + " ORDER BY ta.x")
                        .noLeakCheck()
                        .returns("and\tx\tx1\n" + c[2]);
            }
            assertQuery("SELECT * FROM td RIGHT JOIN ua ON td.x = ua.x WHERE td.\"AND\" > 0")
                    .noLeakCheck()
                    .noRandomAccess()
                    .returns("""
                            AND\tx\tx1
                            1.5\t1\t1
                            """);
        });
    }
}
