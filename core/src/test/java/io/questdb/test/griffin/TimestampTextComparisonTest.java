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

import io.questdb.cairo.SqlJitMode;
import io.questdb.cairo.sql.BindVariableService;
import io.questdb.griffin.SqlException;
import io.questdb.std.ObjList;
import io.questdb.std.str.Utf8String;
import io.questdb.test.AbstractCairoTest;
import io.questdb.test.tools.BindVarTuple;
import io.questdb.test.tools.BindVariableTestSetter;
import org.junit.Test;

/**
 * A comparison of a TIMESTAMP with text that does not parse as a timestamp means the same, and fails with the same
 * error, whether interval extraction over the designated timestamp implements it, a filter above a LIMIT evaluates
 * it, the optimiser prunes or folds it, or CREATE VIEW validates it.
 */
public class TimestampTextComparisonTest extends AbstractCairoTest {
    private static final String ALL = """
            v
            1
            2
            3
            4
            5
            """;
    private static final String[] TABLES = {"x", "xn"};
    private static final String[] TEMPORAL_COLUMNS = {"t2", "tn", "d"};
    private static final String TEXT_COMPARISONS = """
            SELECT v, ? < :s lt, ? <= :s le, ? > :s gt, ? >= :s ge, ? = :s eq, ? != :s ne, :s < ? rlt, :s >= ? rge,
                ? BETWEEN :s AND :e bt
            FROM t
            """;
    private static final String[] TEXT_PREDICATES = {"? < :s", "? <= :s", "? > :s", "? >= :s", "? = :s", "? != :s", ":s < ?", "? BETWEEN :s AND :s"};
    private static final String[] TEXT_TYPES = {"STRING", "VARCHAR"};

    private static void createTables() throws Exception {
        for (String table : TABLES) {
            final String type = table.equals("x") ? "TIMESTAMP" : "TIMESTAMP_NS";
            execute("CREATE TABLE " + table + " (ts " + type + ", t2 " + type + ", v INT) TIMESTAMP(ts) PARTITION BY DAY");
            execute("INSERT INTO " + table + " VALUES " + """
                    ('2024-01-10', '2024-01-10', 1),
                    ('2024-01-31T23:00', '2024-01-31T23:00', 2),
                    ('2024-02-09', '2024-02-09', 3),
                    ('2024-03-01', '2024-03-01', 4),
                    ('2024-03-10', '2024-03-10', 5)
                    """);
        }
    }

    @Test
    public void testAlwaysInvalidText() throws Exception {
        assertMemoryLeak(() -> {
            createTables();
            for (String table : TABLES) {
                assertError(table, "ts = 'abc'", 5, "invalid timestamp");
                assertError(table, "'abc' = ts", 0, "invalid timestamp");
                assertError(table, "ts = 'a;b'", 5, "not a timestamp, use IN keyword with intervals");
                assertError(table, "ts < 'abc'", 5, "Invalid date [str='abc']");
                assertError(table, "ts >= 'abc'", 6, "Invalid date [str='abc']");
                assertError(table, "ts BETWEEN 'abc' AND '2024'", 11, "Invalid date");
                assertError(table, "ts = 'abc' OR ts = '2024'", 5, "invalid timestamp");
                assertError(table, "ts = 'ab' || 'c'", 10, "Invalid date [str=abc]");
                assertError(table, "ts = 'abc'::symbol", 10, "Invalid date [str=abc]");
                assertError(table, "ts < 'abc'::symbol", 10, "Invalid date [str=abc]");
                assertError(table, "ts != 'a;b'::symbol", 11, "Not a date, use IN keyword with intervals");
                assertError(table, "ts != '2024-01;' || '1d'", 17, "Not a date, use IN keyword with intervals");
                assertError(table, "ts != 'abc'", 6, "invalid timestamp");
                assertError(table, "ts <> '1583077401000000'", 6, "invalid timestamp");
                assertError(table, "ts IN ('2024-01;1d', 'abc')", 21, "Invalid date");
                assertError(table, "ts IN ('abc', 'def')", 14, "Invalid date");
                assertError(table, "ts IN ('$today', '2024')", 7, "Invalid date");
                assertError(table, "ts IN ('abc'::symbol, '2024')", 12, "Invalid date [str=abc]");
            }
        });
    }

    @Test
    public void testDateComparisonReportsParserErrors() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE xd (d DATE, ts TIMESTAMP, v INT) TIMESTAMP(ts) PARTITION BY DAY");
            assertError("xd", "d BETWEEN 'abc' AND '2014'", 10, "Invalid date [str=abc]");
            assertError("xd", "d BETWEEN '2014' AND 'abc'", 21, "Invalid date [str=abc]");
            assertError("xd", "d < 'abc'", 4, "Invalid date [str=abc]");
            assertError("xd", "'abc' >= d", 0, "Invalid date [str=abc]");
            assertError("xd", "d = 'abc'", 4, "Invalid date [str=abc]");
            assertError("xd", "d != 'abc'", 5, "Invalid date [str=abc]");
            assertError("xd", "d IN ('2014', 'abc')", 14, "Invalid date [str=abc]");
        });
    }

    @Test
    public void testInEpochLiteral() throws Exception {
        assertMemoryLeak(() -> {
            createTables();
            for (String table : TABLES) {
                assertError(table, "ts IN '1583077401000000'", 6, "Invalid date: 1583077401000000");
                assertError(table, "ts IN ('1583077401000000')", 7, "Invalid date: 1583077401000000");
                assertError(table, "ts NOT IN '1583077401000000'", 10, "Invalid date: 1583077401000000");
                assertError(table, "t2 IN '1583077401000000'", 6, "Invalid date: 1583077401000000");
                assertError(table, "t2 IN ('1583077401000000')", 7, "Invalid date: 1583077401000000");
                assertError(table, "ts IN ('1583077401000000', '2024')", 7, "Invalid date");
            }
        });
    }

    @Test
    public void testInEpochNumberOutsideTimestampLiteral() throws Exception {
        assertMemoryLeak(() -> {
            createTables();
            execute("CREATE TABLE xd (d DATE, ts TIMESTAMP, v INT) TIMESTAMP(ts) PARTITION BY DAY");
            execute("INSERT INTO xd VALUES ('2024-01-10', '2024-01-10', 1), ('2024-01-11', '2024-01-11', 2), (NULL, '2024-01-12', 3)");
            final int oldMode = sqlExecutionContext.getJitMode();
            try {
                for (int mode = SqlJitMode.JIT_MODE_DISABLED; mode >= SqlJitMode.JIT_MODE_ENABLED; mode--) {
                    sqlExecutionContext.setJitMode(mode);
                    for (String table : TABLES) {
                        final String epoch = table.equals("x") ? "1704844800000000" : "1704844800000000000";
                        for (String key : new String[]{"ts", "t2"}) {
                            assertQuery("SELECT v FROM " + table + " WHERE " + key + " IN '" + epoch + "'::VARCHAR").noLeakCheck().returns("v\n1\n");
                            assertQuery("SELECT v FROM " + table + " WHERE " + key + " IN concat('" + epoch.substring(0, 10) + "', '" + epoch.substring(10) + "')")
                                    .noLeakCheck()
                                    .returns("v\n1\n");
                            assertQuery("SELECT v FROM " + table + " WHERE " + key + " NOT IN '" + epoch + "'::VARCHAR").noLeakCheck().returns("v\n2\n3\n4\n5\n");
                            final String foldedList = "('2024-03-01', concat('" + epoch.substring(0, 10) + "', '" + epoch.substring(10) + "'))";
                            assertQuery("SELECT v FROM " + table + " WHERE " + key + " IN " + foldedList).noLeakCheck().returns("v\n1\n4\n");
                            assertQuery("SELECT v FROM " + table + " WHERE " + key + " NOT IN " + foldedList).noLeakCheck().returns("v\n2\n3\n5\n");
                        }
                        assertQuery("SELECT v FROM " + table + " WHERE t2 IN '" + epoch + "#Wed'").noLeakCheck().returns("v\n1\n");
                        assertQuery("SELECT v FROM " + table + " WHERE t2 IN ('2024-01-10', '2024-02-09')").noLeakCheck().returns("v\n1\n3\n");
                        bindVariableService.clear();
                        bindVariableService.setStr(0, epoch);
                        assertQuery("SELECT v FROM " + table + " WHERE t2 IN $1").noLeakCheck().returns("v\n1\n");
                        bindVariableService.clear();
                    }
                    assertQuery("SELECT v FROM xd WHERE d IN '1704844800000000'").noLeakCheck().returns("v\n1\n");
                    assertQuery("SELECT v FROM xd WHERE d IN ('1704844800000000')").noLeakCheck().returns("v\n1\n");
                    assertQuery("SELECT v FROM xd WHERE d NOT IN '1704844800000000'").noLeakCheck().returns("v\n2\n3\n");
                    assertQuery("SELECT v FROM xd WHERE d IN NULL::VARCHAR").noLeakCheck().returns("v\n3\n");
                    assertQuery("SELECT v FROM xd WHERE d NOT IN NULL::VARCHAR").noLeakCheck().returns("v\n1\n2\n");
                    for (String text : new String[]{"' 1704844800000000'", "'1704844800000000@+01:00'"}) {
                        final String sql = "SELECT v FROM xd WHERE d IN " + text + "::VARCHAR";
                        assertQuery(sql).noLeakCheck().fails(sql.indexOf("::"), "Invalid date: 1704844800000000");
                    }
                }
            } finally {
                sqlExecutionContext.setJitMode(oldMode);
            }
        });
    }

    @Test
    public void testNonAsciiVarcharText() throws Exception {
        assertMemoryLeak(() -> {
            createTables();
            for (String table : TABLES) {
                assertError(table, "ts = 'äö'::varchar", 9, "Invalid date [str=äö]");
                assertError(table, "ts < 'äö'::varchar", 9, "Invalid date [str=äö]");
                assertError(table, "ts IN ('2024'::varchar, 'äö'::varchar)", 28, "Invalid date [str=äö]");
            }
            execute("CREATE TABLE xd (d DATE, ts TIMESTAMP, v INT) TIMESTAMP(ts) PARTITION BY DAY");
            assertError("xd", "d IN ('2014'::varchar, 'äö'::varchar)", 27, "Invalid date [str=äö]");
        });
    }

    @Test
    public void testOneCharacterText() throws Exception {
        assertMemoryLeak(() -> {
            createTables();
            for (String table : TABLES) {
                assertError(table, "ts = 'a'", 5, "invalid timestamp");
                assertError(table, "'a' = ts", 0, "invalid timestamp");
                assertError(table, "ts != '1'", 6, "invalid timestamp");
                assertError(table, "ts = ';'", 5, "not a timestamp, use IN keyword with intervals");
                assertError(table, "ts < 'a'", 5, "Invalid date [str='a']");
                assertError(table, "ts >= '1'", 6, "Invalid date [str='1']");
                assertError(table, "t2 > 'a'", 5, "Invalid date [str='a']");
                assertError(table, "ts IN ('2024', 'a')", 15, "Invalid date");
                assertError(table, "ts IN ('a')", 7, "Invalid date");
                assertError(table, "ts NOT IN ('2024', 'a')", 19, "Invalid date");
                assertError(table, "ts BETWEEN 'a' AND 'b'", 11, "Invalid date");
                assertError(table, "ts BETWEEN '2024' AND 'b'", 22, "Invalid date");
            }
            execute("CREATE TABLE xd (d DATE, ts TIMESTAMP, v INT) TIMESTAMP(ts) PARTITION BY DAY");
            assertError("xd", "d = 'a'", 4, "Invalid date [str=a]");
            assertError("xd", "d < 'a'", 4, "Invalid date [str=a]");
            assertError("xd", "d IN ('2014', 'a')", 14, "Invalid date [str=a]");
            assertError("xd", "d BETWEEN 'a' AND '2014'", 10, "Invalid date [str=a]");
            assertQuery("SELECT 'a' = 'a' eq, 'a'::char c, 'a' < 'b' lt")
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            eq	c	lt
                            true	a	true
                            """);
        });
    }

    @Test
    public void testPartialTimestampText() throws Exception {
        assertMemoryLeak(() -> {
            createTables();
            for (String table : TABLES) {
                assertSameOnEveryPath(table, "ts != '2024-01'", ALL,
                        "[(\"MIN\",\"2023-12-31T23:59:59.999999Z\"),(\"2024-01-01T00:00:00.000001Z\",\"MAX\")]");
                assertSameOnEveryPath(table, "'2024-01' <> ts", ALL,
                        "[(\"MIN\",\"2023-12-31T23:59:59.999999Z\"),(\"2024-01-01T00:00:00.000001Z\",\"MAX\")]");
                assertSameOnEveryPath(table, "ts != '2024-01'::varchar", ALL,
                        "[(\"MIN\",\"2023-12-31T23:59:59.999999Z\"),(\"2024-01-01T00:00:00.000001Z\",\"MAX\")]");
                assertSameOnEveryPath(table, "ts != '2024-01-31T23'", """
                        v
                        1
                        3
                        4
                        5
                        """, "[(\"MIN\",\"2024-01-31T22:59:59.999999Z\"),(\"2024-01-31T23:00:00.000001Z\",\"MAX\")]");
                assertSameOnEveryPath(table, "ts != '2024-03'", """
                        v
                        1
                        2
                        3
                        5
                        """, "[(\"MIN\",\"2024-02-29T23:59:59.999999Z\"),(\"2024-03-01T00:00:00.000001Z\",\"MAX\")]");
                assertSameOnEveryPath(table, "ts != '2024-03-01T00:00:00.000000Z'", """
                        v
                        1
                        2
                        3
                        5
                        """, "[(\"MIN\",\"2024-02-29T23:59:59.999999");
                assertQuery("SELECT v FROM " + table + " WHERE ts != '2024-01'::symbol").noLeakCheck().returns(ALL);
                assertQuery("SELECT v FROM (SELECT * FROM " + table + " LIMIT 100) WHERE ts != '2024-01'::symbol").noLeakCheck().returns(ALL);
                assertQuery("SELECT v FROM " + table + " WHERE t2 != '2024-01'::symbol").noLeakCheck().returns(ALL);
                assertSameOnEveryPath(table, "ts = '2024-03-01'", """
                        v
                        4
                        """, "[(\"2024-03-01T00:00:00.000000Z\",\"2024-03-01T00:00:00.000000Z\")]");
                assertSameOnEveryPath(table, "ts = '2024-01'", "v\n", "[(\"2024-01-01T00:00:00.000000Z\",\"2024-01-01T00:00:00.000000Z\")]");
                assertSameOnEveryPath(table, "ts IN '2024-01'", """
                        v
                        1
                        2
                        """, "[(\"2024-01-01T00:00:00.000000Z\",\"2024-01-31T23:59:59.999999Z\")]");
                assertSameOnEveryPath(table, "ts IN ('2024-01')", """
                        v
                        1
                        2
                        """, "[(\"2024-01-01T00:00:00.000000Z\",\"2024-01-31T23:59:59.999999Z\")]");
                assertSameOnEveryPath(table, "ts NOT IN '2024-01'", """
                        v
                        3
                        4
                        5
                        """, "[(\"MIN\",\"2023-12-31T23:59:59.999999Z\"),(\"2024-02-01T00:00:00.000000Z\",\"MAX\")]");
                assertSameOnEveryPath(table, "ts IN ('2024-01', '2024-03-01')", """
                        v
                        4
                        """, "[(\"2024-01-01T00:00:00.000000Z\",\"2024-01-01T00:00:00.000000Z\"),(\"2024-03-01T00:00:00.000000Z\",\"2024-03-01T00:00:00.000000Z\")]");
                assertSameOnEveryPath(table, "ts NOT IN ('2024-01', '2024-03-01')", """
                        v
                        1
                        2
                        3
                        5
                        """, "[(\"MIN\",\"2023-12-31T23:59:59.999999Z\"),(\"2024-01-01T00:00:00.000001Z\",\"2024-02-29T23:59:59.999999Z\"),(\"2024-03-01T00:00:00.000001Z\",\"MAX\")]");
                assertSameOnEveryPath(table, "ts BETWEEN '2024-01' AND '2024-03'", """
                        v
                        1
                        2
                        3
                        4
                        """, "[(\"2024-01-01T00:00:00.000000Z\",\"2024-03-01T00:00:00.000000Z\")]");
                assertSameOnEveryPath(table, "ts <= '2024-03'", """
                        v
                        1
                        2
                        3
                        4
                        """, "[(\"MIN\",\"2024-03-01T00:00:00.000000Z\")]");
                assertSameOnEveryPath(table, "ts > '2024-01-31T23'", """
                        v
                        3
                        4
                        5
                        """, "[(\"2024-01-31T23:00:00.000001Z\",\"MAX\")]");
            }
        });
    }

    @Test
    public void testExclusionOfIntervalText() throws Exception {
        assertMemoryLeak(() -> {
            createTables();
            for (String table : TABLES) {
                assertError(table, "ts != '2024-01;1d'", 6, "not a timestamp, use IN keyword with intervals");
                assertError(table, "ts <> '2024-01;1d'", 6, "not a timestamp, use IN keyword with intervals");
                assertError(table, "'2024-01;1d' != ts", 0, "not a timestamp, use IN keyword with intervals");
                assertError(table, "t2 != '2024-01;1d'", 6, "not a timestamp, use IN keyword with intervals");
                assertError(table, "dateadd('d', 1, ts) != '2024-01;1d'", 23, "not a timestamp, use IN keyword with intervals");
                assertSameOnEveryPath(table, "ts NOT IN '2024-01;1d'", """
                        v
                        3
                        4
                        5
                        """, "[(\"MIN\",\"2023-12-31T23:59:59.999999Z\"),(\"2024-02-01T00:00:00.000000Z\",\"MAX\")]");
            }
        });
    }

    @Test
    public void testNegatedEqualityMatchesExclusion() throws Exception {
        assertMemoryLeak(() -> {
            createTables();
            for (String table : TABLES) {
                final String expected = """
                        v	b
                        1	true
                        2	true
                        3	true
                        4	false
                        5	true
                        """;
                assertQuery("SELECT v, NOT (ts = '2024-03') b FROM " + table).noLeakCheck().expectSize().returns(expected);
                assertQuery("SELECT v, ts != '2024-03' b FROM " + table).noLeakCheck().expectSize().returns(expected);
                assertQuery("SELECT v FROM " + table + " WHERE NOT (ts = '2024-03')").noLeakCheck().returns("""
                        v
                        1
                        2
                        3
                        5
                        """);
            }
        });
    }

    @Test
    public void testInListOfIntervalText() throws Exception {
        assertMemoryLeak(() -> {
            createTables();
            final String inside = """
                    v
                    1
                    2
                    4
                    """;
            final String outside = """
                    v
                    3
                    5
                    """;
            for (String table : TABLES) {
                assertSameEverywhere(table, "ts IN ('2024-01;1d', '2024-03-01')", inside, "intervals: [(\"2024-01-01T00:00:00.000000");
                assertSameEverywhere(table, "ts IN ('2024-01;1d'::varchar, '2024-03-01')", inside, "intervals: [(\"2024-01-01T00:00:00.000000");
                assertSameEverywhere(table, "ts NOT IN ('2024-01;1d', '2024-03-01')", outside, "intervals: [(\"MIN\",\"2023-12-31T23:59:59.999999");
                assertSameEverywhere(table, "ts IN ('2024-01;1d'::symbol)", """
                        v
                        1
                        2
                        """, "intervals: [(\"2024-01-01T00:00:00.000000");
                assertQuery("SELECT v FROM " + table + " WHERE t2 IN ('2024-01;1d', '2024-03-01')").noLeakCheck().returns(inside);
                assertQuery("SELECT v FROM " + table + " WHERE t2 IN ('2024-01;1d'::symbol)").noLeakCheck().returns("""
                        v
                        1
                        2
                        """);
                assertQuery("SELECT v FROM " + table + " WHERE ts IN (NULL, '2024-01;1d', '2024-03-01') OR ts = '2024-03-10'").noLeakCheck().returns("""
                        v
                        1
                        2
                        4
                        5
                        """);
            }
        });
    }

    @Test
    public void testRuntimeConstantInvalidTextFailsOnEmptyTable() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t (t2 TIMESTAMP, tn TIMESTAMP_NS, d DATE, v INT)");
            for (String column : TEMPORAL_COLUMNS) {
                for (String textType : TEXT_TYPES) {
                    for (String predicate : TEXT_PREDICATES) {
                        // text compared with a TIMESTAMP column converts at the column's precision and fails at the text
                        final boolean isDate = column.equals("d");
                        final String targetType = isDate ? (predicate.contains("BETWEEN") ? "TIMESTAMP_NS" : "DATE")
                                : column.equals("t2") ? "TIMESTAMP" : "TIMESTAMP_NS";
                        final String query = "SELECT v FROM t WHERE " + predicate.replace("?", column);
                        final ObjList<BindVarTuple> cases = new ObjList<>();
                        cases.add(BindVarTuple.ok("valid text", "v\n", texts(textType, "2024-01-02", null)));
                        cases.add(BindVarTuple.fails("invalid text", query.indexOf(":s"), "inconvertible value: `abc` [" + textType + " -> " + targetType + "]",
                                texts(textType, "abc", null)));
                        assertQuery(query).noLeakCheck().assertBinds(cases);
                    }
                }
            }
        });
    }

    @Test
    public void testRuntimeIntervalTextFailsAtItsPosition() throws Exception {
        assertMemoryLeak(() -> {
            createTables();
            execute("CREATE TABLE xd (d DATE, ts TIMESTAMP, v INT) TIMESTAMP(ts) PARTITION BY DAY");
            execute("INSERT INTO xd VALUES ('2024-01-10', '2024-01-10', 1), ('2024-03-01', '2024-03-01', 2), (NULL, '2024-03-10', 3)");
            final int oldMode = sqlExecutionContext.getJitMode();
            try {
                for (int mode = SqlJitMode.JIT_MODE_DISABLED; mode >= SqlJitMode.JIT_MODE_ENABLED; mode--) {
                    sqlExecutionContext.setJitMode(mode);
                    for (String table : TABLES) {
                        for (String key : new String[]{"ts", "t2"}) {
                            assertIntervalText(table, key + " IN ", "v\n1\n2\n", "v\n");
                            assertIntervalText(table, key + " NOT IN ", "v\n3\n4\n5\n", ALL);
                        }
                    }
                    assertIntervalText("xd", "d IN ", "v\n1\n", "v\n3\n");
                    assertIntervalText("xd", "d NOT IN ", "v\n2\n3\n", "v\n1\n2\n");
                }
            } finally {
                sqlExecutionContext.setJitMode(oldMode);
            }
        });
    }

    @Test
    public void testRuntimeConstantTextMatchesConstantText() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t (t2 TIMESTAMP, tn TIMESTAMP_NS, d DATE, v INT)");
            execute("""
                    INSERT INTO t VALUES
                        ('2024-01-01T23:59:59.999999Z', '2024-01-01T23:59:59.999999999Z', '2024-01-01T23:59:59.999Z', 1),
                        ('2024-01-02T00:00:00.000000Z', '2024-01-02T00:00:00.000000000Z', '2024-01-02T00:00:00.000Z', 2),
                        ('2024-01-02T00:00:00.000001Z', '2024-01-02T00:00:00.000000001Z', '2024-01-02T00:00:00.001Z', 3),
                        (NULL, NULL, NULL, 4)
                    """);
            final String atBoundary = """
                    v	lt	le	gt	ge	eq	ne	rlt	rge	bt
                    1	true	true	false	false	false	true	false	true	false
                    2	false	true	false	true	true	false	false	true	true
                    3	false	false	true	true	false	true	true	false	true
                    4	false	false	false	false	false	true	false	false	false
                    """;
            final String belowAll = """
                    v	lt	le	gt	ge	eq	ne	rlt	rge	bt
                    1	false	false	true	true	false	true	true	false	true
                    2	false	false	true	true	false	true	true	false	true
                    3	false	false	true	true	false	true	true	false	false
                    4	false	false	false	false	false	true	false	false	false
                    """;
            final String nullText = """
                    v	lt	le	gt	ge	eq	ne	rlt	rge	bt
                    1	false	false	false	false	false	true	false	false	false
                    2	false	false	false	false	false	true	false	false	false
                    3	false	false	false	false	false	true	false	false	false
                    4	false	true	false	true	true	false	false	true	false
                    """;
            for (String column : TEMPORAL_COLUMNS) {
                final String query = TEXT_COMPARISONS.replace("?", column);
                assertQuery(query.replace(":s", "'2024-01-02'").replace(":e", "'2024-01-03'"))
                        .noLeakCheck()
                        .expectSize()
                        .returns(atBoundary);
                final boolean isDate = column.equals("d");
                final String targetType = isDate ? "DATE" : column.equals("t2") ? "TIMESTAMP" : "TIMESTAMP_NS";
                for (String textType : TEXT_TYPES) {
                    final ObjList<BindVarTuple> cases = new ObjList<>();
                    cases.add(BindVarTuple.ok("text at boundary", atBoundary, texts(textType, "2024-01-02", "2024-01-03")));
                    cases.add(BindVarTuple.ok("text rebound below all rows", belowAll, texts(textType, "2024-01-01", "2024-01-02")));
                    cases.add(BindVarTuple.ok("null text", nullText, texts(textType, null, "2024-01-03")));
                    cases.add(BindVarTuple.fails("invalid text", query.indexOf(":s"), "inconvertible value: `abc` [" + textType + " -> " + targetType + "]",
                            texts(textType, "abc", "2024-01-03")));
                    assertQuery(query).noLeakCheck().expectSize().assertBinds(cases);
                }
            }
        });
    }

    private static void bindText(BindVariableService bindVariableService, String textType, String name, String value) throws SqlException {
        if (textType.equals("STRING")) {
            bindVariableService.setStr(name, value);
        } else {
            bindVariableService.setVarchar(name, value != null ? new Utf8String(value) : null);
        }
    }

    private static BindVariableTestSetter texts(String textType, String start, String end) {
        return bindVariableService -> {
            bindText(bindVariableService, textType, "s", start);
            if (end != null) {
                bindText(bindVariableService, textType, "e", end);
            }
        };
    }

    /**
     * Interval text that only execution knows, a function's value or a bind variable, searches the intervals it spells,
     * NULL text searches NULL, and text that spells no interval fails at the text whether the scan or the filter reads
     * it.
     */
    private void assertIntervalText(String table, String predicate, String inJanuary, String nullText) throws Exception {
        final String function = "SELECT v FROM " + table + " WHERE " + predicate + "current_user()";
        assertQuery(function).noLeakCheck().fails(function.indexOf("current_user"), "Invalid date: admin");
        final String limited = "SELECT v FROM (SELECT * FROM " + table + " LIMIT 100) WHERE " + predicate + "current_user()";
        assertQuery(limited).noLeakCheck().fails(limited.indexOf("current_user"), "Invalid date: admin");
        final String bound = "SELECT v FROM " + table + " WHERE " + predicate + "$1";
        for (String textType : TEXT_TYPES) {
            final ObjList<BindVarTuple> cases = new ObjList<>();
            cases.add(BindVarTuple.ok("month", inJanuary, bindVariableService -> bindText(bindVariableService, textType, 0, "2024-01")));
            cases.add(BindVarTuple.ok("null text", nullText, bindVariableService -> bindText(bindVariableService, textType, 0, null)));
            cases.add(BindVarTuple.fails("invalid text", bound.indexOf("$1"), "Invalid date: abc",
                    bindVariableService -> bindText(bindVariableService, textType, 0, "abc")));
            cases.add(BindVarTuple.ok("month rebound", inJanuary, bindVariableService -> bindText(bindVariableService, textType, 0, "2024-01")));
            assertQuery(bound).noLeakCheck().assertBinds(cases);
        }
    }

    private static void bindText(BindVariableService bindVariableService, String textType, int index, String value) throws SqlException {
        if (textType.equals("STRING")) {
            bindVariableService.setStr(index, value);
        } else {
            bindVariableService.setVarchar(index, value != null ? new Utf8String(value) : null);
        }
    }

    private void assertError(String table, String predicate, int offset, String message) throws Exception {
        final String direct = "SELECT v FROM " + table + " WHERE " + predicate;
        assertQuery(direct).noLeakCheck().fails(direct.indexOf(predicate) + offset, message);
        final String limited = "SELECT v FROM (SELECT * FROM " + table + " LIMIT 100) WHERE " + predicate;
        assertQuery(limited).noLeakCheck().fails(limited.indexOf(predicate) + offset, message);
        final String pruned = "SELECT v FROM (SELECT v, " + predicate + " b FROM " + table + ")";
        assertQuery(pruned).noLeakCheck().fails(pruned.indexOf(predicate) + offset, message);
        final String folded = direct + " OR true";
        assertQuery(folded).noLeakCheck().fails(folded.indexOf(predicate) + offset, message);
        final String view = "CREATE VIEW v AS (" + direct + ")";
        assertException(view, view.indexOf(predicate) + offset, message);
    }

    private static String atPrecision(String table, String intervals) {
        return table.equals("x") ? intervals : intervals
                .replace(".999999Z", ".999999999Z")
                .replace(".000000Z", ".000000000Z")
                .replace(".000001Z", ".000000001Z");
    }

    private void assertSameOnEveryPath(String table, String predicate, String expected, String intervals) throws Exception {
        assertSameEverywhere(table, predicate, expected, "intervals: " + atPrecision(table, intervals));
        assertQuery("SELECT v FROM " + table + " WHERE " + predicate.replaceAll("\\bts\\b", "t2")).noLeakCheck().returns(expected);
    }

    private void assertSameEverywhere(String table, String predicate, String expected, String intervals) throws Exception {
        final String direct = "SELECT v FROM " + table + " WHERE " + predicate;
        assertQuery(direct).noLeakCheck().withPlanContaining("Interval forward scan on: " + table, intervals).returns(expected);
        assertQuery("SELECT v FROM (SELECT * FROM " + table + " LIMIT 100) WHERE " + predicate).noLeakCheck().returns(expected);
        assertQuery("SELECT v FROM (SELECT v, " + predicate + " b FROM " + table + ")").noLeakCheck().expectSize().returns("""
                v
                1
                2
                3
                4
                5
                """);
        assertQuery(direct + " OR true").noLeakCheck().expectSize().returns("""
                v
                1
                2
                3
                4
                5
                """);
        execute("CREATE VIEW v AS (" + direct + ")");
        assertQuery("SELECT * FROM v").noLeakCheck().returns(expected);
        execute("DROP VIEW v");
    }

}
